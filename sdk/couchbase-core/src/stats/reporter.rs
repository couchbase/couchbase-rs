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

//! The periodic stats reporter (SDK-RFC 87): one per SDK instance.
//!
//! A tokio task wakes at each sub-window boundary, aligned to the wall clock, rotates the
//! collector and samples process resources. At each interval boundary it delivers a
//! [`PeriodicStatsReport`]: logged at INFO and/or passed to the callback, per the mode. The same
//! task keeps a one-second tick to measure `sched_lag`.
//!
//! The task holds the collector weakly and stops once it is gone. Dropping the
//! [`PeriodicStatsHandle`] stops it too, after delivering the final, partial interval.

use super::histogram::lock;
use super::report::{
    BreakdownThresholds, IntervalData, IntervalSpec, PeriodicStatsReport, SubWindow,
};
use super::sched_lag::tick_and_measure;
use super::sys::{SysSampler, SysSummary};
use super::StatsCollector;
use crate::client_ids::InstanceId;
use crate::log_redaction::{not_sensitive, user_data};
use std::cell::Cell;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

pub const LOG_TARGET: &str = "couchbase::stats";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeriodicStatsMode {
    /// Collect, log at INFO, and deliver to the callback if there is one.
    #[default]
    Log,
    /// Collect and deliver to the callback, but do not log.
    CollectOnly,
    /// Do not collect.
    Disabled,
}

/// Receives each interval's report, on a runtime thread (the final one on the thread that drops
/// the SDK instance). It should return quickly: it holds up every other instance's report.
pub type PeriodicStatsCallback = Arc<dyn Fn(&PeriodicStatsReport) + Send + Sync>;

#[derive(Clone)]
pub struct PeriodicStatsConfig {
    pub instance_id: InstanceId,
    pub mode: PeriodicStatsMode,
    pub interval: Duration,
    /// Sub-windows per interval; 0 or 1 disables the breakdown.
    pub sub_windows: u32,
    /// RFC 0087 `sampleEvery`; 0 is taken as 1. Must match the collector's
    /// [`StatsCollector::set_sample_every`].
    pub sample_every: u32,
    pub thresholds: BreakdownThresholds,
    pub callback: Option<PeriodicStatsCallback>,
}

impl PeriodicStatsConfig {
    pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(5 * 60);
    pub const DEFAULT_SUB_WINDOWS: u32 = 5;

    pub fn new(instance_id: InstanceId) -> Self {
        Self {
            instance_id,
            mode: PeriodicStatsMode::default(),
            interval: Self::DEFAULT_INTERVAL,
            sub_windows: Self::DEFAULT_SUB_WINDOWS,
            sample_every: 1,
            thresholds: BreakdownThresholds::default(),
            callback: None,
        }
    }

    fn breakdowns_enabled(&self) -> bool {
        self.sub_windows > 1
    }
}

impl std::fmt::Debug for PeriodicStatsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeriodicStatsConfig")
            .field("instance_id", &self.instance_id)
            .field("mode", &self.mode)
            .field("interval", &self.interval)
            .field("sub_windows", &self.sub_windows)
            .field("sample_every", &self.sample_every)
            .field("thresholds", &self.thresholds)
            .field("callback", &self.callback.as_ref().map(|_| "set"))
            .finish()
    }
}

/// Injectable for tests. Scheduling sleeps on tokio's clock; boundaries are placed on this one.
pub(crate) trait WallClock: Send + Sync {
    fn now(&self) -> SystemTime;
}

struct SystemClock;

impl WallClock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// A sub-window boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Boundary {
    pub(crate) at: SystemTime,
    pub(crate) ends_interval: bool,
}

/// Intervals fall at multiples of the interval since the Unix epoch, sub-windows evenly within.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Schedule {
    interval: Duration,
    sub_windows: u32,
}

impl Schedule {
    pub(crate) fn new(interval: Duration, sub_windows: u32) -> Self {
        Self {
            // A zero interval would never advance.
            interval: interval.max(Duration::from_millis(1)),
            sub_windows: sub_windows.max(1),
        }
    }

    pub(crate) fn sub_window_len(&self) -> Duration {
        self.interval / self.sub_windows
    }

    /// The first boundary after `now`. If that is `just_done` (the clock read a little behind
    /// the boundary the reporter just handled), the one after it.
    pub(crate) fn next_after(&self, now: SystemTime, just_done: Option<SystemTime>) -> Boundary {
        let next = self.first_after(now);
        match just_done {
            Some(done)
                if next.at <= done
                    && done.duration_since(now).unwrap_or_default() < self.sub_window_len() =>
            {
                self.first_after(done)
            }
            _ => next,
        }
    }

    fn first_after(&self, now: SystemTime) -> Boundary {
        let iv = self.interval.as_nanos();
        let n = u128::from(self.sub_windows);
        let t = now
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let base = t / iv * iv;
        let offset = t - base;
        let mut k = offset * n / iv + 1;
        while iv * k / n <= offset {
            k += 1;
        }
        let at = base + iv * k / n;
        Boundary {
            at: UNIX_EPOCH + nanos(at),
            ends_interval: k == n,
        }
    }

    fn is_boundary(&self, t: SystemTime) -> bool {
        t.checked_sub(Duration::from_nanos(1))
            .is_some_and(|before| self.first_after(before).at == t)
    }

    /// Whether an interval boundary lies in `(from, to]`.
    pub(crate) fn interval_boundary_between(&self, from: SystemTime, to: SystemTime) -> bool {
        let since_epoch =
            |t: SystemTime| t.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let iv = self.interval.as_nanos();
        since_epoch(to) / iv > since_epoch(from) / iv
    }
}

fn nanos(n: u128) -> Duration {
    Duration::new((n / 1_000_000_000) as u64, (n % 1_000_000_000) as u32)
}

/// The interval being collected.
struct IntervalState {
    /// Set by the final flush; the task stops when it sees it.
    closed: bool,
    interval_start: SystemTime,
    sub_start: SystemTime,
    sub_start_aligned: bool,
    sub_windows: Vec<SubWindow>,
    sampler: SysSampler,
}

#[derive(Default)]
struct Outbox {
    queue: VecDeque<PeriodicStatsReport>,
    /// Some thread is delivering this reporter's queue.
    draining: bool,
}

/// Held across each delivery, so lines from several instances never interleave in the log.
static DELIVERY: Mutex<()> = Mutex::new(());

thread_local! {
    /// Set inside a delivery, so a callback that drops another SDK instance delivers its final
    /// interval nested, without taking [`DELIVERY`] again.
    static DELIVERING: Cell<bool> = const { Cell::new(false) };
}

struct DeliveringFlag(bool);

impl DeliveringFlag {
    fn set() -> Self {
        Self(DELIVERING.try_with(|d| d.replace(true)).unwrap_or(false))
    }
}

impl Drop for DeliveringFlag {
    fn drop(&mut self) {
        let _ = DELIVERING.try_with(|d| d.set(self.0));
    }
}

struct Shared {
    config: PeriodicStatsConfig,
    schedule: Schedule,
    clock: Arc<dyn WallClock>,
    stats: Weak<StatsCollector>,
    state: Mutex<IntervalState>,
    outbox: Mutex<Outbox>,
}

impl Shared {
    /// Closes the current sub-window at `end`, at wall time `now`. `aligned`: `end` is a
    /// scheduled boundary.
    fn rotate(
        &self,
        state: &mut IntervalState,
        stats: &StatsCollector,
        now: SystemTime,
        end: SystemTime,
        aligned: bool,
    ) {
        // Anchored on the time now, not `end`: the reporter can wake after the boundary.
        let window = stats.rotate_ending((Instant::now(), now), end);
        let mut sys = SysSummary::default();
        sys.add(&state.sampler.sample());
        state.sub_windows.push(SubWindow {
            start: state.sub_start,
            aligned: state.sub_start_aligned,
            window,
            sys,
        });
        state.sub_start = end;
        state.sub_start_aligned = aligned;
    }

    /// Called with the state locked, so reports queue in interval order.
    fn finish_interval(&self, state: &mut IntervalState, end: SystemTime, final_interval: bool) {
        let data = IntervalData::new(
            &self.spec(),
            state.interval_start,
            end,
            final_interval,
            std::mem::take(&mut state.sub_windows),
            &self.config.thresholds,
        );
        state.interval_start = end;
        lock(&self.outbox)
            .queue
            .push_back(PeriodicStatsReport::new(data));
    }

    fn spec(&self) -> IntervalSpec {
        IntervalSpec {
            instance_id: self.config.instance_id,
            interval: self.config.interval,
            sub_window_len: self.schedule.sub_window_len(),
            breakdowns_enabled: self.config.breakdowns_enabled(),
            sample_every: self.config.sample_every.max(1),
        }
    }

    /// Handles the boundary the task woke for. Returns `false` once the reporter should stop.
    ///
    /// Woken a sub-window or more late (suspended, or the wall clock stepped), the sub-window
    /// closes at `now`, so no window claims time it doesn't cover, and so does the interval if
    /// one of its boundaries passed.
    fn on_boundary(&self, boundary: Boundary, now: SystemTime) -> bool {
        let Some(stats) = self.stats.upgrade() else {
            return false;
        };
        let mut state = lock(&self.state);
        if state.closed {
            return false;
        }
        let late = now
            .duration_since(boundary.at)
            .is_ok_and(|by| by >= self.schedule.sub_window_len());
        if late {
            self.rotate(&mut state, &stats, now, now, false);
            if self
                .schedule
                .interval_boundary_between(state.interval_start, now)
            {
                self.finish_interval(&mut state, now, false);
            }
        } else {
            self.rotate(&mut state, &stats, now, boundary.at, true);
            if boundary.ends_interval {
                self.finish_interval(&mut state, boundary.at, false);
            }
        }
        true
    }

    /// Delivers the queued reports in order, unless another thread (or an outer frame on this
    /// one) already is. Never called with the state locked.
    fn drain(&self) {
        {
            let mut outbox = lock(&self.outbox);
            if outbox.draining {
                return;
            }
            outbox.draining = true;
        }
        loop {
            let report = {
                let mut outbox = lock(&self.outbox);
                match outbox.queue.pop_front() {
                    Some(report) => report,
                    None => {
                        outbox.draining = false;
                        return;
                    }
                }
            };
            self.deliver(&report);
        }
    }

    fn deliver(&self, report: &PeriodicStatsReport) {
        let nested = DELIVERING.try_with(|d| d.get()).unwrap_or(false);
        let _global = (!nested).then(|| lock(&DELIVERY));
        let _flag = DeliveringFlag::set();

        if self.config.mode == PeriodicStatsMode::Log {
            for line in report.text().lines() {
                // Counts, durations, service and reason names, and the SDK-generated instance
                // ID: no hostnames, buckets or user data.
                info!(target: LOG_TARGET, "{}", not_sensitive(line));
            }
        }
        if let Some(callback) = &self.config.callback {
            if let Err(panic) = std::panic::catch_unwind(AssertUnwindSafe(|| callback(report))) {
                let message = panic
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                warn!(
                    target: LOG_TARGET,
                    "The periodic stats callback panicked: {}",
                    // The application's own panic message.
                    user_data(&message)
                );
            }
        }
    }
}

/// Owns a running reporter. Dropping it delivers the final, partial interval synchronously. It
/// holds the collector weakly: drop it before the collector's last owner, or the final
/// sub-window is lost.
///
/// If a callback drops a handle, that handle's final interval is delivered on the same thread:
/// after the callback returns for the same reporter, nested inside it for another. A callback
/// holding its own non-reentrant lock meanwhile deadlocks on it.
pub struct PeriodicStatsHandle {
    shared: Arc<Shared>,
    task: JoinHandle<()>,
}

impl std::fmt::Debug for PeriodicStatsHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeriodicStatsHandle")
            .field("config", &self.shared.config)
            .finish()
    }
}

impl PeriodicStatsHandle {
    /// `None` in [`PeriodicStatsMode::Disabled`]. Must be called within a tokio runtime.
    pub fn start(config: PeriodicStatsConfig, stats: &Arc<StatsCollector>) -> Option<Self> {
        Self::start_with_clock(config, stats, Arc::new(SystemClock))
    }

    pub(crate) fn start_with_clock(
        config: PeriodicStatsConfig,
        stats: &Arc<StatsCollector>,
        clock: Arc<dyn WallClock>,
    ) -> Option<Self> {
        if config.mode == PeriodicStatsMode::Disabled {
            return None;
        }
        let now = clock.now();
        let schedule = Schedule::new(config.interval, config.sub_windows);
        let shared = Arc::new(Shared {
            schedule,
            config,
            clock,
            stats: Arc::downgrade(stats),
            state: Mutex::new(IntervalState {
                closed: false,
                interval_start: now,
                sub_start: now,
                sub_start_aligned: schedule.is_boundary(now),
                sub_windows: Vec::new(),
                sampler: SysSampler::new(),
            }),
            outbox: Mutex::new(Outbox::default()),
        });
        let task = tokio::spawn(run(shared.clone()));
        Some(Self { shared, task })
    }
}

impl Drop for PeriodicStatsHandle {
    fn drop(&mut self) {
        self.task.abort();
        {
            let mut state = lock(&self.shared.state);
            if state.closed {
                return;
            }
            state.closed = true;
            let end = self.shared.clock.now();
            if let Some(stats) = self.shared.stats.upgrade() {
                // The SDK is shutting down: its connections close after this, the last interval.
                stats.count_open_kv_closed_for_shutdown();
                self.shared.rotate(&mut state, &stats, end, end, false);
            }
            if state.sub_windows.is_empty() {
                // The collector went first, before any sub-window completed.
                return;
            }
            self.shared.finish_interval(&mut state, end, true);
        }
        // If the task is delivering the previous interval right now, it delivers this one next.
        self.shared.drain();
    }
}

async fn run(shared: Arc<Shared>) {
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut next = shared.schedule.next_after(shared.clock.now(), None);
    loop {
        let delay = next
            .at
            .duration_since(shared.clock.now())
            .unwrap_or_default();
        let sleep = tokio::time::sleep(delay);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                // Interval::tick is cancel safe, so losing the race to the boundary loses no tick.
                lag = tick_and_measure(&mut ticker) => match shared.stats.upgrade() {
                    Some(stats) => stats.record_sched_lag(lag),
                    None => return,
                },
                _ = &mut sleep => break,
            }
        }

        let now = shared.clock.now();
        if !shared.on_boundary(next, now) {
            return;
        }
        shared.drain();
        next = shared
            .schedule
            .next_after(shared.clock.now(), Some(next.at));
        // The reporter's own work (rotation, logging, the callback) is not scheduling lag.
        ticker.reset();
    }
}

#[cfg(test)]
#[path = "reporter_tests.rs"]
mod tests;
