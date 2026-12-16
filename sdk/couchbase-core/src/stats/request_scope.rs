/*
 *
 *  * Copyright (c) 2025 Couchbase, Inc.
 *  *
 *  * Licensed under the Apache License, Version 2.0 (the "License");
 *  * you may not use this file except in compliance with the License.
 *  * You may obtain a copy of the License at
 *  *
 *  *    http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

//! The request an attempt belongs to (SDK-RFC 87 "Terms"): the retry loop runs a request in a
//! [`scope`] ([`http_scope`] for HTTP), shared by the attempts made inside it:
//!
//! - In flight: counted from the start of the retry loop to its end. A streamed HTTP response
//!   takes the count over ([`take_in_flight`]) until its stream ends.
//! - Sampling: decided once, by the first attempt ("Sampling is per request").
//! - Phases (HTTP only; KV carries its timings in the request options): held by the scope and
//!   each attempt, and recorded when the last lets go, so a streamed request ends with its body.
//!
//! Outside a scope each attempt is its own request.

use crate::stats::{OwnedGaugeGuard, Phase, RequestTimings, StatsCollector, StatsService};
use std::cell::RefCell;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct RequestScope {
    stats: Arc<StatsCollector>,
    /// Until taken by a streamed response.
    in_flight: Option<OwnedGaugeGuard>,
    /// Decided by the first attempt.
    sampled: Option<bool>,
    http: Option<HttpScope>,
}

struct HttpScope {
    started: Instant,
    /// Once the service is known, if timed.
    phases: Option<Arc<HttpRequestPhases>>,
    /// Retry waits before the service was known.
    retry_before: Duration,
}

tokio::task_local! {
    static REQUEST: RefCell<RequestScope>;
}

/// Runs `request`, a whole retry loop, as one request. A nested loop is part of the outer one.
pub(crate) async fn scope<F: Future>(stats: &Arc<StatsCollector>, request: F) -> F::Output {
    scope_with(stats, false, request).await
}

/// As [`scope`], also timing the HTTP request's phases.
pub(crate) async fn http_scope<F: Future>(stats: &Arc<StatsCollector>, request: F) -> F::Output {
    scope_with(stats, true, request).await
}

async fn scope_with<F: Future>(stats: &Arc<StatsCollector>, http: bool, request: F) -> F::Output {
    if !stats.is_enabled() || in_request() {
        return request.await;
    }
    let scope = RequestScope {
        stats: stats.clone(),
        in_flight: Some(stats.in_flight_owned()),
        sampled: None,
        http: http.then(|| HttpScope {
            started: Instant::now(),
            phases: None,
            retry_before: Duration::ZERO,
        }),
    };
    REQUEST
        .scope(RefCell::new(scope), async {
            let out = request.await;
            // Completes when the last response body ends. A dropped loop never gets here, so
            // its request is recorded as not completed.
            let _ = REQUEST.try_with(|scope| {
                if let Some(phases) = scope.borrow().http.as_ref().and_then(|h| h.phases.as_ref()) {
                    phases.complete();
                }
            });
            out
        })
        .await
}

/// Called before each attempt and backoff: counts the request as in flight again if a response
/// had taken its count.
pub(crate) fn next_attempt() {
    let _ = REQUEST.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        if scope.in_flight.is_none() {
            scope.in_flight = Some(scope.stats.in_flight_owned());
        }
    });
}

#[inline]
pub(crate) fn in_request() -> bool {
    REQUEST.try_with(|_| ()).is_ok()
}

/// Takes the request's in-flight count, for a streamed response to hold until its stream ends.
pub(crate) fn take_in_flight() -> Option<OwnedGaugeGuard> {
    REQUEST
        .try_with(|scope| scope.borrow_mut().in_flight.take())
        .ok()
        .flatten()
}

/// Whether an attempt is timed: as the request's first attempt decided, or alone outside one.
pub(crate) fn sample(stats: &StatsCollector, service: StatsService) -> bool {
    REQUEST
        .try_with(|scope| {
            let mut scope = scope.borrow_mut();
            *scope.sampled.get_or_insert_with(|| stats.sample(service))
        })
        .unwrap_or_else(|_| stats.sample(service))
}

impl RequestScope {
    /// Made for `service` on first use. `None` if untimed or not an HTTP request.
    fn http_phases(&mut self, service: StatsService) -> Option<Arc<HttpRequestPhases>> {
        let http = self.http.as_mut()?;
        if http.phases.is_none() {
            let stats = &self.stats;
            if !*self.sampled.get_or_insert_with(|| stats.sample(service)) {
                return None;
            }
            let phases = HttpRequestPhases::new(stats.clone(), service, http.started);
            phases.add(Phase::Retry, http.retry_before);
            http.phases = Some(phases);
        }
        http.phases.clone()
    }
}

/// Names the HTTP request's service, so one that fails before any attempt (e.g. no node has the
/// service) still records its phases.
pub(crate) fn http_service(service: StatsService) {
    let _ = REQUEST.try_with(|scope| {
        scope.borrow_mut().http_phases(service);
    });
}

/// Whether an HTTP attempt is timed, and its request's phases. Outside an HTTP request the
/// attempt is its own request (`own`), which it completes when it ends.
pub(crate) fn http_attempt(
    stats: &Arc<StatsCollector>,
    service: StatsService,
    started: Instant,
) -> HttpAttemptTiming {
    let in_scope = REQUEST.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        match scope.http_phases(service) {
            Some(phases) => (true, Some(phases)),
            None => (
                *scope.sampled.get_or_insert_with(|| stats.sample(service)),
                None,
            ),
        }
    });
    match in_scope {
        Ok((timed, phases)) => HttpAttemptTiming {
            timed,
            phases,
            own: false,
        },
        Err(_) => {
            let timed = stats.sample(service);
            HttpAttemptTiming {
                timed,
                phases: timed.then(|| HttpRequestPhases::new(stats.clone(), service, started)),
                own: true,
            }
        }
    }
}

/// See [`http_attempt`].
pub(crate) struct HttpAttemptTiming {
    pub(crate) timed: bool,
    pub(crate) phases: Option<Arc<HttpRequestPhases>>,
    pub(crate) own: bool,
}

/// Runs `f`, the HTTP request body's encoding, timed as `encode`.
pub(crate) fn time_encode<T>(service: StatsService, f: impl FnOnce() -> T) -> T {
    let phases = REQUEST
        .try_with(|scope| scope.borrow_mut().http_phases(service))
        .ok()
        .flatten();
    match phases {
        Some(phases) => {
            let start = Instant::now();
            let out = f();
            phases.add(Phase::Encode, start.elapsed());
            out
        }
        None => f(),
    }
}

/// Awaits a backoff or polling pause, timed as the HTTP request's `retry` phase.
pub(crate) async fn retry_wait<F: Future>(wait: F) -> F::Output {
    let is_http = REQUEST
        .try_with(|scope| scope.borrow().http.is_some())
        .unwrap_or(false);
    if !is_http {
        return wait.await;
    }
    let start = Instant::now();
    let out = wait.await;
    let waited = start.elapsed();
    let _ = REQUEST.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        if let Some(http) = scope.http.as_mut() {
            match &http.phases {
                Some(phases) => phases.add(Phase::Retry, waited),
                None => http.retry_before += waited,
            }
        }
    });
    out
}

/// A timed HTTP request's phases, shared by its scope and attempts, recorded when the last lets
/// go (with `sdk` only if [`complete`](Self::complete)d).
pub(crate) struct HttpRequestPhases {
    stats: Arc<StatsCollector>,
    service: StatsService,
    timings: RequestTimings,
    completed: AtomicBool,
}

impl HttpRequestPhases {
    pub(crate) fn new(
        stats: Arc<StatsCollector>,
        service: StatsService,
        started: Instant,
    ) -> Arc<Self> {
        Arc::new(Self {
            stats,
            service,
            timings: RequestTimings::started_at(started),
            completed: AtomicBool::new(false),
        })
    }

    #[inline]
    pub(crate) fn add(&self, phase: Phase, d: Duration) {
        self.timings.add(phase, d);
    }

    /// The request returned its result, rather than being dropped while waiting.
    pub(crate) fn complete(&self) {
        self.completed.store(true, Ordering::Relaxed);
    }
}

impl Drop for HttpRequestPhases {
    fn drop(&mut self) {
        self.stats.record_request_phases(
            self.service,
            &self.timings,
            self.completed.load(Ordering::Relaxed),
        );
    }
}
