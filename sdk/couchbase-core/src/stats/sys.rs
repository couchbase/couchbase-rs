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

//! Process and host resources for the `sys` line (SDK-RFC 87), read through the `sysinfo`
//! crate (see [`platform`]) plus the Linux cgroup memory limit (see [`cgroup`]). Anything a
//! platform cannot provide is `None`, and the line leaves it out, as the RFC allows.
//!
//! Sampled once per sub-window, so the max is the busiest sub-window. Sub-second windows are
//! noisy: Linux counts CPU in 10ms ticks, and macOS's host totals can stand still for ~0.75s.

#[cfg(any(target_os = "linux", test))]
mod cgroup;
mod platform;

use platform::Platform;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Readings {
    /// User + system, since the process started.
    pub(crate) process_cpu: Option<Duration>,
    /// Host CPU since the previous reading, as a percentage of all cores.
    pub(crate) host_cpu_percent: Option<f64>,
    pub(crate) rss_bytes: Option<u64>,
    pub(crate) memory_limit_bytes: Option<u64>,
}

/// The process's total CPU time (user + system) so far. For the KV hot-path benchmark.
#[cfg(test)]
pub(crate) fn process_cpu_time() -> Option<Duration> {
    Platform::new().read().process_cpu
}

/// The resources used over the time since the previous sample.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SysSample {
    /// Wall-clock (monotonic) time since the previous sample.
    pub elapsed: Duration,
    /// Process CPU over `elapsed`, as a percentage of `available_parallelism` cores. That rounds
    /// a fractional cgroup quota down, so this can exceed 100.
    pub process_cpu_percent: Option<f64>,
    /// Host CPU over `elapsed`.
    pub host_cpu_percent: Option<f64>,
    /// Resident memory now (the working set on Windows).
    pub rss_bytes: Option<u64>,
    /// The cgroup v2 memory limit, if set. Linux only.
    pub memory_limit_bytes: Option<u64>,
}

/// One per reporter. The core count and cgroup path are read once, in [`new`](Self::new).
pub struct SysSampler {
    platform: Platform,
    cores: usize,
    last_at: Instant,
    last: Readings,
}

impl Default for SysSampler {
    fn default() -> Self {
        Self::new()
    }
}

impl SysSampler {
    /// Takes the baseline reading, so the first [`sample`](Self::sample) has CPU percentages.
    pub fn new() -> Self {
        let mut platform = Platform::new();
        let last = platform.read();
        Self {
            platform,
            cores: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1),
            last_at: Instant::now(),
            last,
        }
    }

    /// CPU used since the previous sample, and current memory.
    pub fn sample(&mut self) -> SysSample {
        let now = self.platform.read();
        let at = Instant::now();
        let sample = compute_sample(&self.last, &now, at - self.last_at, self.cores);
        self.last = now;
        self.last_at = at;
        sample
    }
}

fn compute_sample(prev: &Readings, now: &Readings, elapsed: Duration, cores: usize) -> SysSample {
    SysSample {
        elapsed,
        process_cpu_percent: match (prev.process_cpu, now.process_cpu) {
            (Some(prev), Some(now)) => process_cpu_percent(prev, now, elapsed, cores),
            _ => None,
        },
        host_cpu_percent: now.host_cpu_percent,
        rss_bytes: now.rss_bytes,
        memory_limit_bytes: now.memory_limit_bytes,
    }
}

/// `None` if no time passed or the counter went backwards.
pub(crate) fn process_cpu_percent(
    prev: Duration,
    now: Duration,
    elapsed: Duration,
    cores: usize,
) -> Option<f64> {
    let used = now.checked_sub(prev)?;
    let capacity = elapsed.as_secs_f64() * cores.max(1) as f64;
    if capacity <= 0.0 {
        return None;
    }
    Some(used.as_secs_f64() / capacity * 100.0)
}

/// Time-weighted averages and maxima over [`SysSample`]s.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SysSummary {
    process_cpu: CpuSummary,
    host_cpu: CpuSummary,
    rss_max: Option<u64>,
    memory_limit: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct CpuSummary {
    /// Sum of percent * seconds, for a time-weighted mean.
    weighted: f64,
    seconds: f64,
    max: Option<f64>,
}

impl CpuSummary {
    fn add(&mut self, percent: Option<f64>, elapsed: Duration) {
        let Some(percent) = percent else {
            return;
        };
        let seconds = elapsed.as_secs_f64();
        self.weighted += percent * seconds;
        self.seconds += seconds;
        self.max = Some(self.max.map_or(percent, |m| m.max(percent)));
    }

    fn merge(&mut self, other: &CpuSummary) {
        self.weighted += other.weighted;
        self.seconds += other.seconds;
        self.max = max_opt(self.max, other.max);
    }

    fn avg(&self) -> Option<f64> {
        (self.seconds > 0.0).then(|| self.weighted / self.seconds)
    }
}

fn max_opt<T: PartialOrd>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(a), Some(b)) => Some(if b > a { b } else { a }),
        (a, None) => a,
        (None, b) => b,
    }
}

impl SysSummary {
    pub fn add(&mut self, sample: &SysSample) {
        self.process_cpu
            .add(sample.process_cpu_percent, sample.elapsed);
        self.host_cpu.add(sample.host_cpu_percent, sample.elapsed);
        self.rss_max = max_opt(self.rss_max, sample.rss_bytes);
        if sample.memory_limit_bytes.is_some() {
            self.memory_limit = sample.memory_limit_bytes;
        }
    }

    /// Folds in a later window (its memory limit wins).
    pub fn merge(&mut self, other: &SysSummary) {
        self.process_cpu.merge(&other.process_cpu);
        self.host_cpu.merge(&other.host_cpu);
        self.rss_max = max_opt(self.rss_max, other.rss_max);
        if other.memory_limit.is_some() {
            self.memory_limit = other.memory_limit;
        }
    }

    pub fn process_cpu_avg(&self) -> Option<f64> {
        self.process_cpu.avg()
    }

    /// The time the process CPU figures cover.
    pub fn process_cpu_sampled(&self) -> Duration {
        Duration::from_secs_f64(self.process_cpu.seconds.max(0.0))
    }

    pub fn process_cpu_max(&self) -> Option<f64> {
        self.process_cpu.max
    }

    pub fn host_cpu_avg(&self) -> Option<f64> {
        self.host_cpu.avg()
    }

    pub fn host_cpu_max(&self) -> Option<f64> {
        self.host_cpu.max
    }

    pub fn rss_max(&self) -> Option<u64> {
        self.rss_max
    }

    /// The most recent seen.
    pub fn memory_limit(&self) -> Option<u64> {
        self.memory_limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_cpu_is_a_share_of_all_cores() {
        let pct = process_cpu_percent(
            Duration::from_secs(10),
            Duration::from_secs(12),
            Duration::from_secs(1),
            4,
        );
        assert_eq!(pct, Some(50.0));
        // No time passed, or the counter went backwards.
        assert_eq!(
            process_cpu_percent(Duration::ZERO, Duration::from_secs(1), Duration::ZERO, 4),
            None
        );
        assert_eq!(
            process_cpu_percent(
                Duration::from_secs(2),
                Duration::from_secs(1),
                Duration::from_secs(1),
                4
            ),
            None
        );
    }

    #[test]
    fn sample_needs_both_readings_for_cpu() {
        let prev = Readings {
            process_cpu: None,
            host_cpu_percent: Some(10.0),
            rss_bytes: Some(1),
            memory_limit_bytes: None,
        };
        let now = Readings {
            process_cpu: Some(Duration::from_secs(1)),
            host_cpu_percent: Some(50.0),
            rss_bytes: Some(2),
            memory_limit_bytes: Some(3),
        };
        let s = compute_sample(&prev, &now, Duration::from_secs(1), 1);
        assert_eq!(s.process_cpu_percent, None);
        assert_eq!(s.host_cpu_percent, Some(50.0));
        assert_eq!(s.rss_bytes, Some(2));
        assert_eq!(s.memory_limit_bytes, Some(3));
    }

    #[test]
    fn summary_is_time_weighted_and_merges() {
        let mut a = SysSummary::default();
        a.add(&SysSample {
            elapsed: Duration::from_secs(1),
            process_cpu_percent: Some(90.0),
            host_cpu_percent: None,
            rss_bytes: Some(100),
            memory_limit_bytes: Some(1000),
        });
        a.add(&SysSample {
            elapsed: Duration::from_secs(3),
            process_cpu_percent: Some(10.0),
            host_cpu_percent: None,
            rss_bytes: Some(50),
            memory_limit_bytes: None,
        });
        assert_eq!(a.process_cpu_avg(), Some(30.0));
        assert_eq!(a.process_cpu_max(), Some(90.0));
        assert_eq!(a.host_cpu_avg(), None);
        assert_eq!(a.host_cpu_max(), None);
        assert_eq!(a.rss_max(), Some(100));
        assert_eq!(a.memory_limit(), Some(1000));

        let mut b = SysSummary::default();
        b.add(&SysSample {
            elapsed: Duration::from_secs(4),
            process_cpu_percent: Some(50.0),
            host_cpu_percent: Some(20.0),
            rss_bytes: Some(200),
            memory_limit_bytes: Some(2000),
        });
        a.merge(&b);
        assert_eq!(a.process_cpu_avg(), Some(40.0));
        assert_eq!(a.process_cpu_max(), Some(90.0));
        assert_eq!(a.host_cpu_avg(), Some(20.0));
        assert_eq!(a.rss_max(), Some(200));
        assert_eq!(a.memory_limit(), Some(2000));
    }

    fn burn_cpu(for_at_least: Duration) -> u64 {
        let start = Instant::now();
        let mut x: u64 = 1;
        while start.elapsed() < for_at_least {
            for i in 0..10_000u64 {
                x = std::hint::black_box(x.wrapping_mul(6364136223846793005).wrapping_add(i));
            }
        }
        x
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn sampler_reads_this_process() {
        let mut sampler = SysSampler::new();
        std::hint::black_box(burn_cpu(Duration::from_millis(300)));
        let s = sampler.sample();
        let cores = sampler.cores as f64;

        assert!(s.elapsed >= Duration::from_millis(300));
        let rss = s.rss_bytes.expect("rss");
        assert!(rss > 0, "rss {rss}");

        // One busy thread is about 100/cores percent; other test threads can add any amount.
        let proc_pct = s.process_cpu_percent.expect("process cpu");
        let one_core = 100.0 / cores;
        assert!(
            proc_pct >= one_core * 0.5 && proc_pct.is_finite(),
            "process cpu {proc_pct}%, one core is {one_core}%"
        );

        // An idle-ish follow-up sample still works, and is relative to the last one.
        let s2 = sampler.sample();
        assert!(s2.elapsed < s.elapsed);
        assert!(s2.rss_bytes.is_some());
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn sampler_reads_host_cpu() {
        // sysinfo ignores refreshes under 200ms apart, and macOS's host counters can stand still
        // for ~0.75s (reported as 0%): poll until they move.
        let mut sampler = SysSampler::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let host = loop {
            std::hint::black_box(burn_cpu(Duration::from_millis(250)));
            let s = sampler.sample();
            if let Some(host) = s.host_cpu_percent.filter(|h| *h > 0.0) {
                break host;
            }
            assert!(Instant::now() < deadline, "host CPU counters never moved");
        };
        assert!((0.0..=100.0).contains(&host), "host cpu {host}%");
        assert!(host > 0.0, "host cpu {host}% while this test burns CPU");
    }
}
