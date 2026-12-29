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

#[cfg(any(target_os = "linux", test))]
mod cgroup;
mod platform;

use platform::Platform;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Readings {
    pub(crate) process_cpu: Option<Duration>,
    pub(crate) host_cpu_percent: Option<f64>,
    pub(crate) rss_bytes: Option<u64>,
    pub(crate) memory_limit_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SysSample {
    pub elapsed: Duration,
    /// As a percentage of `available_parallelism` cores, which rounds a fractional cgroup quota
    /// down, so this can exceed 100.
    pub process_cpu_percent: Option<f64>,
    pub host_cpu_percent: Option<f64>,
    pub rss_bytes: Option<u64>,
    pub memory_limit_bytes: Option<u64>,
}

pub struct SysSampler {
    platform: Platform,
    cores: usize,
    last_at: Instant,
    last: Readings,
}

impl SysSampler {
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
        (self.seconds > 0.0).then_some(self.weighted / self.seconds)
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

    pub fn memory_limit(&self) -> Option<u64> {
        self.memory_limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_cpu_is_a_share_of_all_cores() {
        let secs = Duration::from_secs;
        assert_eq!(
            process_cpu_percent(secs(10), secs(12), secs(1), 4),
            Some(50.0)
        );
        assert_eq!(process_cpu_percent(secs(0), secs(1), secs(0), 4), None);
        assert_eq!(process_cpu_percent(secs(2), secs(1), secs(1), 4), None);
    }

    #[test]
    fn sample_needs_both_readings_for_cpu() {
        let now = Readings {
            process_cpu: Some(Duration::from_secs(1)),
            host_cpu_percent: Some(50.0),
            rss_bytes: Some(2),
            memory_limit_bytes: Some(3),
        };
        let s = compute_sample(&Readings::default(), &now, Duration::from_secs(1), 1);
        assert_eq!(s.process_cpu_percent, None);
        assert_eq!(
            (s.host_cpu_percent, s.rss_bytes, s.memory_limit_bytes),
            (Some(50.0), Some(2), Some(3))
        );
    }

    #[test]
    fn summary_is_time_weighted_and_merges() {
        let sample = |secs, process, host, rss, limit| SysSample {
            elapsed: Duration::from_secs(secs),
            process_cpu_percent: Some(process),
            host_cpu_percent: host,
            rss_bytes: Some(rss),
            memory_limit_bytes: limit,
        };
        let mut a = SysSummary::default();
        a.add(&sample(1, 90.0, None, 100, Some(1000)));
        a.add(&sample(3, 10.0, None, 50, None));
        assert_eq!(a.process_cpu_avg(), Some(30.0));
        assert_eq!(a.process_cpu_max(), Some(90.0));
        assert_eq!(a.host_cpu_avg(), None);
        assert_eq!(a.rss_max(), Some(100));
        assert_eq!(a.memory_limit(), Some(1000));

        let mut b = SysSummary::default();
        b.add(&sample(4, 50.0, Some(20.0), 200, Some(2000)));
        a.merge(&b);
        assert_eq!(a.process_cpu_avg(), Some(40.0));
        assert_eq!(a.process_cpu_max(), Some(90.0));
        assert_eq!(a.host_cpu_avg(), Some(20.0));
        assert_eq!(a.rss_max(), Some(200));
        assert_eq!(a.memory_limit(), Some(2000));
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn sampler_reads_this_process() {
        // sysinfo's first host CPU refresh has nothing to compare against.
        assert_eq!(platform::Platform::new().read().host_cpu_percent, None);

        let mut sampler = SysSampler::new();
        let start = Instant::now();
        let mut x: u64 = 1;
        while start.elapsed() < Duration::from_millis(300) {
            x = std::hint::black_box(x.wrapping_mul(6364136223846793005).wrapping_add(1));
        }
        let s = sampler.sample();

        assert!(s.elapsed >= Duration::from_millis(300));
        assert!(s.rss_bytes.is_some_and(|b| b > 0));
        assert!(s.host_cpu_percent.is_some());
        // One busy thread is about 100/cores percent; other test threads can add any amount.
        let proc_pct = s.process_cpu_percent.expect("process cpu");
        let one_core = 100.0 / sampler.cores as f64;
        assert!(
            proc_pct >= one_core * 0.5 && proc_pct.is_finite(),
            "process cpu {proc_pct}%, one core is {one_core}%"
        );

        // A follow-up sample is relative to the last one.
        assert!(sampler.sample().elapsed < s.elapsed);
    }
}
