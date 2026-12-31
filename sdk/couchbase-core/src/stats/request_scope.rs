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

use crate::stats::{OwnedGaugeGuard, Phase, RequestTimings, StatsCollector, StatsService};
use std::cell::RefCell;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct RequestScope {
    stats: Arc<StatsCollector>,
    in_flight: Option<OwnedGaugeGuard>,
    sampled: Option<bool>,
    http: Option<HttpScope>,
}

struct HttpScope {
    started: Instant,
    phases: Option<Arc<HttpRequestPhases>>,
    retry_before: Duration,
}

tokio::task_local! {
    static REQUEST: RefCell<RequestScope>;
}

/// Runs a whole retry loop as one request: its attempts share the in-flight count and the
/// sampling decision. A nested loop is part of the outer one.
pub(crate) async fn scope<F: Future>(stats: &Arc<StatsCollector>, request: F) -> F::Output {
    scope_with(stats, false, request).await
}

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
            // A dropped loop never gets here, so its request is recorded as not completed.
            let _ = REQUEST.try_with(|scope| {
                if let Some(phases) = scope.borrow().http.as_ref().and_then(|h| h.phases.as_ref()) {
                    phases.complete();
                }
            });
            out
        })
        .await
}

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

/// For a streamed response to hold until its stream ends.
pub(crate) fn take_in_flight() -> Option<OwnedGaugeGuard> {
    REQUEST
        .try_with(|scope| scope.borrow_mut().in_flight.take())
        .ok()
        .flatten()
}

pub(crate) fn sample(stats: &StatsCollector, service: StatsService) -> bool {
    REQUEST
        .try_with(|scope| {
            let mut scope = scope.borrow_mut();
            *scope.sampled.get_or_insert_with(|| stats.sample(service))
        })
        .unwrap_or_else(|_| stats.sample(service))
}

impl RequestScope {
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

/// So a request that fails before any attempt still records its phases.
pub(crate) fn http_service(service: StatsService) {
    let _ = REQUEST.try_with(|scope| {
        scope.borrow_mut().http_phases(service);
    });
}

/// Outside an HTTP request the attempt is its own request (`own`).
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

pub(crate) struct HttpAttemptTiming {
    pub(crate) timed: bool,
    pub(crate) phases: Option<Arc<HttpRequestPhases>>,
    pub(crate) own: bool,
}

pub(crate) fn time_encode<T>(service: StatsService, f: impl FnOnce() -> T) -> T {
    let phases = REQUEST
        .try_with(|scope| scope.borrow_mut().http_phases(service))
        .ok()
        .flatten();
    match phases {
        Some(phases) => phases.timings.time(Phase::Encode, f),
        None => f(),
    }
}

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

/// Recorded when the last holder lets go, so a streamed request ends with its body.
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
