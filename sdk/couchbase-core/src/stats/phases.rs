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

use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Where a request's time went, summed over its attempts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Phase {
    Encode,
    /// The request's time not in any other phase. Not recorded if its future was dropped.
    Sdk,
    /// Waiting for the bucket's agent, the collection ID and a connection.
    Conn,
    Compress,
    /// Waiting for the connection's shared writer, and writing.
    Out,
    /// From written to the response read, less `Srv`. For HTTP, to the response headers
    /// (including pooled connection waits), or to the end of the body if not streaming.
    Net,
    Srv,
    Retry,
    /// HTTP streaming: from the response headers to the end of the body.
    Stream,
    /// From the read loop handing over the response to the request's task running again.
    Wake,
}

impl Phase {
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

/// Atomics, so it can be shared across the request's concurrent attempts.
pub struct RequestTimings {
    sampled: bool,
    started: Instant,
    /// Nanoseconds. `sdk` is derived when recording, so stays 0.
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

    /// Adding to `sdk` or `srv` is ignored: use [`add_srv`](Self::add_srv).
    #[inline]
    pub fn add(&self, phase: Phase, d: Duration) {
        if !self.sampled || matches!(phase, Phase::Sdk | Phase::Srv) {
            return;
        }
        self.add_nanos(phase, d);
    }

    #[inline]
    fn add_nanos(&self, phase: Phase, d: Duration) {
        self.phases[phase.index()].fetch_add(super::as_nanos(d), Ordering::Relaxed);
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

    pub fn get(&self, phase: Phase) -> Duration {
        Duration::from_nanos(self.phases[phase.index()].load(Ordering::Relaxed))
    }

    pub fn srv_reported(&self) -> bool {
        self.srv_reported.load(Ordering::Relaxed)
    }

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

/// The clock is read only if the first poll is pending, so a wait that doesn't happen is free.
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
            *mine = (*mine).max(theirs);
        }
    }

    /// On a tie, the first in line order.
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

/// Records the phases on [`complete`](Self::complete), or without `sdk` if dropped first.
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
        expected[Phase::Stream.index()] = None;
        assert_eq!(phases, expected);

        let t = RequestTimings::started_at(now - ms(10));
        t.add(Phase::Net, ms(4));
        let phases = t.phases_at(now, true, &Phase::KV);
        assert_eq!(phases[Phase::Srv.index()], None, "not reported");
        assert_eq!(phases[Phase::Sdk.index()], Some(ms(6)));
        assert_eq!(phases[Phase::Conn.index()], Some(Duration::ZERO));
        assert_eq!(
            t.phases_at(now, false, &Phase::KV)[Phase::Sdk.index()],
            None
        );
        t.add(Phase::Retry, ms(50));
        assert_eq!(
            t.phases_at(now, true, &Phase::KV)[Phase::Sdk.index()],
            Some(Duration::ZERO)
        );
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
        t.add(Phase::Sdk, ms(1));
        t.add(Phase::Srv, ms(1));
        assert_eq!(t.get(Phase::Sdk), Duration::ZERO);
        assert_eq!(t.get(Phase::Srv), ms(3));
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
        assert!(c.rotate().service(StatsService::Kv).phases.is_empty());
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
        assert_eq!(p.sdk_delay_max(), Some((Phase::Out, ms(3))));
        p.0[Phase::Wake.index()] = Some(ms(4));
        assert_eq!(p.sdk_delay_max(), Some((Phase::Wake, ms(4))));
    }
}
