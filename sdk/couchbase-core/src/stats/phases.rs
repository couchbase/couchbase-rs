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

//! Request phases, for the `req` line of a breakdown (SDK-RFC 87).
//!
//! A [`RequestTimings`] follows one request across its retries, summing each phase over its
//! attempts. Per service and window the collector keeps the max of each phase independently.
//!
//! KV phases (the couchbase crate creates the timings and lends them to core):
//!
//! * `encode`: serializing the user's content.
//! * `sdk`: the time from the API call to its result not in any other phase. Not recorded for a
//!   request whose future was dropped, as its last phase never ended.
//! * `conn`: waiting for the bucket's agent, the collection ID and a connection to the node.
//! * `compress`: compressing the request and decompressing the response.
//! * `out`: waiting for the connection's shared writer and writing (the RFC's `io_wait` + `out`).
//! * `net`: from the request written to its response read, less `srv`.
//! * `srv`: the server-reported duration; `-` when none was reported.
//! * `retry`: waiting on retry backoffs.
//! * `wake`: from the read loop handing the response over to the request's task running again
//!   (Rust's closest equivalent of the RFC's `user`).
//!
//! A runtime whose worker threads are all blocked stalls the read loop too, so that shows as
//! `net` rather than `wake`; the `net` line's `sched_lag` is the signal for it.
//!
//! HTTP phases (core keeps the timings in the request's scope, see `request_scope`): `encode`
//! (the request body), `sdk`, `net` (to the response headers, including pooled connection waits
//! and connects, which the HTTP client hides; to the end of the body for non-streaming
//! services), `retry` (backoffs and polling pauses) and `stream` (headers to end of body,
//! including the application's backpressure).
//!
//! The RFC's `in` (not visible through tokio) and `decode` (lazy, in the application) are not
//! measured.

use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// See the [module docs](self).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Phase {
    Encode,
    Sdk,
    Conn,
    Compress,
    Out,
    Net,
    Srv,
    Retry,
    Stream,
    Wake,
}

impl Phase {
    /// In line order, as are the per-service sets below.
    pub const ALL: [Phase; 10] = [
        Phase::Encode,
        Phase::Sdk,
        Phase::Conn,
        Phase::Compress,
        Phase::Out,
        Phase::Net,
        Phase::Srv,
        Phase::Retry,
        Phase::Stream,
        Phase::Wake,
    ];

    pub const KV: [Phase; 9] = [
        Phase::Encode,
        Phase::Sdk,
        Phase::Conn,
        Phase::Compress,
        Phase::Out,
        Phase::Net,
        Phase::Srv,
        Phase::Retry,
        Phase::Wake,
    ];

    pub const HTTP_STREAMING: [Phase; 5] = [
        Phase::Encode,
        Phase::Sdk,
        Phase::Net,
        Phase::Retry,
        Phase::Stream,
    ];

    pub const HTTP: [Phase; 3] = [Phase::Sdk, Phase::Net, Phase::Retry];

    /// The phases `service` measures: those its `req` line shows.
    pub fn for_service(service: super::StatsService) -> &'static [Phase] {
        use super::StatsService;
        match service {
            StatsService::Kv => &Self::KV,
            s if s.is_streaming() => &Self::HTTP_STREAMING,
            _ => &Self::HTTP,
        }
    }

    pub(crate) const COUNT: usize = Self::ALL.len();

    pub(crate) fn index(self) -> usize {
        self as usize
    }

    /// Checked by `breakdownOnSdkDelay`: Rust's equivalents of the RFC's `sdk`, `io_wait` and
    /// `user`.
    pub const SDK_DELAY: [Phase; 3] = [Phase::Sdk, Phase::Out, Phase::Wake];

    pub fn label(self) -> &'static str {
        match self {
            Phase::Encode => "encode",
            Phase::Sdk => "sdk",
            Phase::Conn => "conn",
            Phase::Compress => "compress",
            Phase::Out => "out",
            Phase::Net => "net",
            Phase::Srv => "srv",
            Phase::Retry => "retry",
            Phase::Stream => "stream",
            Phase::Wake => "wake",
        }
    }
}

/// Where one request's time went. Atomics, so it can be shared by reference across the
/// request's (possibly concurrent) attempts.
pub struct RequestTimings {
    /// An unsampled request's timings record nothing, and its attempts aren't timed.
    sampled: bool,
    started: Instant,
    /// Nanoseconds per phase. `sdk` is derived when recording, so stays 0.
    phases: [AtomicU64; Phase::COUNT],
    srv_reported: AtomicBool,
}

impl RequestTimings {
    pub fn new() -> Self {
        Self::started_at(Instant::now())
    }

    pub fn started_at(started: Instant) -> Self {
        Self {
            sampled: true,
            started,
            phases: Default::default(),
            srv_reported: AtomicBool::new(false),
        }
    }

    /// Timings for a request that sampling leaves untimed.
    pub fn unsampled_at(started: Instant) -> Self {
        Self {
            sampled: false,
            ..Self::started_at(started)
        }
    }

    #[inline]
    pub fn is_sampled(&self) -> bool {
        self.sampled
    }

    pub fn started(&self) -> Instant {
        self.started
    }

    /// Adding to `sdk` (derived) or `srv` (see [`add_srv`](Self::add_srv)) is ignored.
    #[inline]
    pub fn add(&self, phase: Phase, d: Duration) {
        if !self.sampled || matches!(phase, Phase::Sdk | Phase::Srv) {
            return;
        }
        self.add_nanos(phase, d);
    }

    #[inline]
    fn add_nanos(&self, phase: Phase, d: Duration) {
        let nanos = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        self.phases[phase.index()].fetch_add(nanos, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_srv(&self, d: Duration) {
        if !self.sampled {
            return;
        }
        self.add_nanos(Phase::Srv, d);
        self.srv_reported.store(true, Ordering::Relaxed);
    }

    #[inline]
    pub fn time<T>(&self, phase: Phase, f: impl FnOnce() -> T) -> T {
        if !self.sampled {
            return f();
        }
        let start = Instant::now();
        let out = f();
        self.add(phase, start.elapsed());
        out
    }

    /// The time in `phase` so far; always zero for `sdk`, which is derived.
    pub fn get(&self, phase: Phase) -> Duration {
        Duration::from_nanos(self.phases[phase.index()].load(Ordering::Relaxed))
    }

    pub fn srv_reported(&self) -> bool {
        self.srv_reported.load(Ordering::Relaxed)
    }

    /// The time in each of `phases` for a request ending at `now`, `None` for the others, for
    /// `sdk` if it did not complete, and for `srv` if none was reported.
    pub(crate) fn phases_at(
        &self,
        now: Instant,
        completed: bool,
        phases: &[Phase],
    ) -> [Option<Duration>; Phase::COUNT] {
        let mut out = [None; Phase::COUNT];
        let mut measured = Duration::ZERO;
        for &phase in phases {
            let d = self.get(phase);
            match phase {
                Phase::Sdk => continue,
                Phase::Srv if !self.srv_reported() => continue,
                _ => {}
            }
            measured = measured.saturating_add(d);
            out[phase.index()] = Some(d);
        }
        if completed && phases.contains(&Phase::Sdk) {
            out[Phase::Sdk.index()] = Some(
                now.saturating_duration_since(self.started)
                    .saturating_sub(measured),
            );
        }
        out
    }
}

impl Default for RequestTimings {
    fn default() -> Self {
        Self::new()
    }
}

impl Debug for RequestTimings {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("RequestTimings");
        for phase in Phase::ALL {
            if phase != Phase::Sdk {
                s.field(phase.label(), &self.get(phase));
            }
        }
        s.finish()
    }
}

/// Awaits `fut`, timed as part of `phase` when there are timings. The clock is read only if the
/// first poll is pending, so a wait that doesn't happen costs nothing.
pub async fn wait_timed<F: std::future::Future>(
    timings: Option<&RequestTimings>,
    phase: Phase,
    fut: F,
) -> F::Output {
    let Some(timings) = timings.filter(|t| t.is_sampled()) else {
        return fut.await;
    };
    let mut fut = std::pin::pin!(fut);
    match futures::poll!(fut.as_mut()) {
        std::task::Poll::Ready(out) => out,
        std::task::Poll::Pending => {
            let start = Instant::now();
            let out = fut.await;
            timings.add(phase, start.elapsed());
            out
        }
    }
}

#[inline]
pub fn time_phase<T>(timings: Option<&RequestTimings>, phase: Phase, f: impl FnOnce() -> T) -> T {
    match timings {
        Some(t) => t.time(phase, f),
        None => f(),
    }
}

/// The max of each phase over a window's requests, each taken independently.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PhaseMaxes(pub(crate) [Option<Duration>; Phase::COUNT]);

impl PhaseMaxes {
    pub fn get(&self, phase: Phase) -> Option<Duration> {
        self.0[phase.index()]
    }

    pub fn is_empty(&self) -> bool {
        self.0.iter().all(Option::is_none)
    }

    pub(crate) fn merge(&mut self, other: &PhaseMaxes) {
        for (mine, theirs) in self.0.iter_mut().zip(other.0) {
            *mine = match (*mine, theirs) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
        }
    }

    /// The longest [`Phase::SDK_DELAY`] phase; on a tie, the first in line order.
    pub fn sdk_delay_max(&self) -> Option<(Phase, Duration)> {
        let mut best: Option<(Phase, Duration)> = None;
        for phase in Phase::SDK_DELAY {
            if let Some(d) = self.get(phase) {
                if best.is_none_or(|(_, b)| d > b) {
                    best = Some((phase, d));
                }
            }
        }
        best
    }
}

/// Records a request's phases on [`complete`](Self::complete), or without `sdk` on drop if its
/// future was dropped first.
#[must_use = "the phases are recorded when the recorder completes or drops"]
pub(crate) struct PhaseRecorder<'a> {
    pending: Option<(&'a super::StatsCollector, &'a RequestTimings)>,
    service: super::StatsService,
}

impl<'a> PhaseRecorder<'a> {
    #[inline]
    pub(crate) fn new(
        stats: &'a super::StatsCollector,
        service: super::StatsService,
        timings: Option<&'a RequestTimings>,
    ) -> Self {
        Self {
            pending: timings.filter(|t| t.is_sampled()).map(|t| (stats, t)),
            service,
        }
    }

    #[inline]
    pub(crate) fn complete(mut self) {
        if let Some((stats, timings)) = self.pending.take() {
            stats.record_request_phases(self.service, timings, true);
        }
    }
}

impl Drop for PhaseRecorder<'_> {
    fn drop(&mut self) {
        if let Some((stats, timings)) = self.pending.take() {
            stats.record_request_phases(self.service, timings, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::{StatsCollector, StatsService};

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    /// A request that started 100ms before `now`, with some time in each measured phase.
    fn request(now: Instant) -> RequestTimings {
        let t = RequestTimings::started_at(now - ms(100));
        t.add(Phase::Encode, ms(1));
        t.add(Phase::Conn, ms(2));
        t.add(Phase::Compress, ms(3));
        t.add(Phase::Out, ms(4));
        t.add(Phase::Net, ms(5));
        t.add_srv(ms(6));
        t.add(Phase::Retry, ms(7));
        t.add(Phase::Wake, ms(8));
        t
    }

    #[test]
    fn sdk_is_the_time_in_no_other_phase() {
        let now = Instant::now();
        let phases = request(now).phases_at(now, true, &Phase::KV);
        let mut expected = [1, 64, 2, 3, 4, 5, 6, 7, 0, 8].map(|n| Some(ms(n)));
        // KV has no stream phase.
        expected[Phase::Stream.index()] = None;
        assert_eq!(phases, expected);
    }

    #[test]
    fn phases_add_up_across_attempts() {
        let t = RequestTimings::new();
        t.add(Phase::Net, ms(5));
        t.add(Phase::Net, ms(6));
        t.add_srv(ms(1));
        t.add_srv(ms(2));
        assert_eq!(t.get(Phase::Net), ms(11));
        assert_eq!(t.get(Phase::Srv), ms(3));
        // sdk and srv are not added through `add`.
        t.add(Phase::Sdk, ms(1));
        t.add(Phase::Srv, ms(1));
        assert_eq!(t.get(Phase::Sdk), Duration::ZERO);
        assert_eq!(t.get(Phase::Srv), ms(3));
    }

    #[test]
    fn srv_is_absent_until_reported_and_sdk_until_completed() {
        let now = Instant::now();
        let t = RequestTimings::started_at(now - ms(10));
        t.add(Phase::Net, ms(4));
        let phases = t.phases_at(now, true, &Phase::KV);
        assert_eq!(phases[Phase::Srv.index()], None);
        assert_eq!(phases[Phase::Sdk.index()], Some(ms(6)));
        assert_eq!(phases[Phase::Net.index()], Some(ms(4)));
        assert_eq!(phases[Phase::Conn.index()], Some(Duration::ZERO));

        // A dropped request: its last phase never ended, so no sdk.
        assert_eq!(
            t.phases_at(now, false, &Phase::KV)[Phase::Sdk.index()],
            None
        );

        // More measured than elapsed (a clock oddity) gives zero, not a panic.
        t.add(Phase::Retry, ms(50));
        assert_eq!(
            t.phases_at(now, true, &Phase::KV)[Phase::Sdk.index()],
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn time_phase_times_only_with_timings() {
        let t = RequestTimings::new();
        let out = time_phase(Some(&t), Phase::Encode, || {
            std::thread::sleep(ms(2));
            7
        });
        assert_eq!(out, 7);
        assert!(t.get(Phase::Encode) >= ms(2));
        assert_eq!(time_phase(None, Phase::Encode, || 8), 8);
    }

    #[tokio::test]
    async fn wait_timed_reads_the_clock_only_for_a_real_wait() {
        let t = RequestTimings::new();
        assert_eq!(wait_timed(Some(&t), Phase::Conn, async { 1 }).await, 1);
        assert_eq!(t.get(Phase::Conn), Duration::ZERO);
        let out = wait_timed(Some(&t), Phase::Conn, async {
            tokio::time::sleep(ms(20)).await;
            2
        })
        .await;
        assert_eq!(out, 2);
        assert!(t.get(Phase::Conn) >= ms(20), "{t:?}");
        assert_eq!(wait_timed(None, Phase::Conn, async { 3 }).await, 3);
    }

    #[test]
    fn the_collector_keeps_each_phase_max_independently() {
        let c = StatsCollector::new(true);
        let now = Instant::now();
        c.record_request_phases_at(StatsService::Kv, &request(now), true, now);
        let other = RequestTimings::started_at(now - ms(10));
        other.add(Phase::Encode, ms(9));
        c.record_request_phases_at(StatsService::Kv, &other, true, now);

        let snap = c.rotate();
        let p = snap.service(StatsService::Kv).phases;
        assert_eq!(p.get(Phase::Encode), Some(ms(9)));
        assert_eq!(p.get(Phase::Sdk), Some(ms(64)));
        assert_eq!(p.get(Phase::Srv), Some(ms(6)));
        assert_eq!(p.get(Phase::Wake), Some(ms(8)));
        assert!(snap.service(StatsService::Query).phases.is_empty());
        // The next window starts empty.
        assert!(c.rotate().service(StatsService::Kv).phases.is_empty());
    }

    #[test]
    fn merging_windows_takes_each_max() {
        let mut a = PhaseMaxes::default();
        a.0[Phase::Net.index()] = Some(ms(5));
        a.0[Phase::Out.index()] = Some(ms(1));
        let mut b = PhaseMaxes::default();
        b.0[Phase::Net.index()] = Some(ms(3));
        b.0[Phase::Srv.index()] = Some(ms(2));
        a.merge(&b);
        assert_eq!(a.get(Phase::Net), Some(ms(5)));
        assert_eq!(a.get(Phase::Out), Some(ms(1)));
        assert_eq!(a.get(Phase::Srv), Some(ms(2)));
        assert_eq!(a.get(Phase::Wake), None);
    }

    #[test]
    fn sdk_delay_is_the_longest_of_sdk_out_and_wake() {
        let mut p = PhaseMaxes::default();
        assert_eq!(p.sdk_delay_max(), None);
        p.0[Phase::Net.index()] = Some(ms(900));
        p.0[Phase::Sdk.index()] = Some(ms(2));
        assert_eq!(p.sdk_delay_max(), Some((Phase::Sdk, ms(2))));
        p.0[Phase::Out.index()] = Some(ms(3));
        p.0[Phase::Wake.index()] = Some(ms(3));
        // A tie keeps the first in line order.
        assert_eq!(p.sdk_delay_max(), Some((Phase::Out, ms(3))));
        p.0[Phase::Wake.index()] = Some(ms(4));
        assert_eq!(p.sdk_delay_max(), Some((Phase::Wake, ms(4))));
    }

    #[test]
    fn the_recorder_records_once_on_complete_or_drop() {
        let c = StatsCollector::new(true);
        let t = RequestTimings::started_at(Instant::now() - ms(10));
        t.add(Phase::Net, ms(3));

        PhaseRecorder::new(&c, StatsService::Kv, Some(&t)).complete();
        let p = c.rotate().service(StatsService::Kv).phases;
        assert_eq!(p.get(Phase::Net), Some(ms(3)));
        assert!(p.get(Phase::Sdk).unwrap() >= ms(7));

        // Dropped: the request's future was dropped, so no sdk.
        drop(PhaseRecorder::new(&c, StatsService::Kv, Some(&t)));
        let p = c.rotate().service(StatsService::Kv).phases;
        assert_eq!(p.get(Phase::Net), Some(ms(3)));
        assert_eq!(p.get(Phase::Sdk), None);

        // Without timings, nothing.
        PhaseRecorder::new(&c, StatsService::Kv, None).complete();
        assert!(c.rotate().service(StatsService::Kv).phases.is_empty());
    }

    #[test]
    fn each_service_records_the_phases_it_measures() {
        assert_eq!(Phase::for_service(StatsService::Kv), &Phase::KV);
        for s in [
            StatsService::Query,
            StatsService::Search,
            StatsService::Analytics,
        ] {
            assert_eq!(Phase::for_service(s), &Phase::HTTP_STREAMING);
        }
        assert_eq!(Phase::for_service(StatsService::Management), &Phase::HTTP);
        // Every set is in line order, and only KV lacks `stream`.
        for set in [&Phase::KV[..], &Phase::HTTP_STREAMING, &Phase::HTTP] {
            let order: Vec<_> = Phase::ALL.iter().filter(|p| set.contains(p)).collect();
            assert_eq!(order, set.iter().collect::<Vec<_>>());
        }

        // A query request records only query's phases.
        let c = StatsCollector::new(true);
        let now = Instant::now();
        c.record_request_phases_at(StatsService::Query, &request(now), true, now);
        let p = c.rotate().service(StatsService::Query).phases;
        assert_eq!(p.get(Phase::Net), Some(ms(5)));
        assert_eq!(p.get(Phase::Stream), Some(Duration::ZERO));
        assert_eq!(p.get(Phase::Wake), None);
        assert_eq!(p.get(Phase::Srv), None);
        // sdk is the time in none of query's phases.
        assert_eq!(p.get(Phase::Sdk), Some(ms(100 - 1 - 5 - 7)));
    }

    #[test]
    fn disabled_records_nothing() {
        let c = StatsCollector::new(false);
        let now = Instant::now();
        c.record_request_phases_at(StatsService::Kv, &request(now), true, now);
        PhaseRecorder::new(&c, StatsService::Kv, Some(&request(now))).complete();
        c.set_enabled(true);
        assert!(c.rotate().service(StatsService::Kv).phases.is_empty());
    }
}
