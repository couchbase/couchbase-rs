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
//! Process and host CPU and resident memory, through the `sysinfo` crate, which makes the OS
//! calls (`/proc` on Linux, `proc_pidinfo` and `host_processor_info` on macOS, `GetProcessTimes`,
//! PDH and `GetProcessMemoryInfo` on Windows), so this crate needs no `unsafe` of its own.
//! Platforms sysinfo does not support return nothing.
//!
//! The memory limit comes from [`super::cgroup`] on Linux; other platforms have none.

use super::Readings;
use std::time::Duration;
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, RefreshKind, System};

pub(super) struct Platform {
    system: System,
    pid: Option<Pid>,
    /// Whether host CPU has been refreshed before: sysinfo's first refresh has no previous
    /// counters to compare against, so its percentage means nothing.
    host_started: bool,
}

impl Platform {
    pub(super) fn new() -> Self {
        Self {
            system: System::new_with_specifics(RefreshKind::nothing()),
            pid: sysinfo::get_current_pid().ok(),
            host_started: false,
        }
    }

    pub(super) fn read(&mut self) -> Readings {
        let (process_cpu, rss_bytes) = self.process();
        Readings {
            process_cpu,
            host_cpu_percent: self.host_cpu_percent(),
            rss_bytes,
            memory_limit_bytes: memory_limit_bytes(),
        }
    }

    /// Total CPU time (user + system) and resident memory (the working set on Windows).
    fn process(&mut self) -> (Option<Duration>, Option<u64>) {
        let Some(pid) = self.pid else {
            return (None, None);
        };
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            false,
            ProcessRefreshKind::nothing().with_cpu().with_memory(),
        );
        match self.system.process(pid) {
            Some(p) => (
                Some(Duration::from_millis(p.accumulated_cpu_time())),
                Some(p.memory()).filter(|bytes| *bytes > 0),
            ),
            None => (None, None),
        }
    }

    /// Host CPU since the previous call, as a percentage of all cores. sysinfo skips refreshes
    /// less than 200ms apart (keeping the previous value), and reports 0 if the OS counters did
    /// not move; sub-windows are at least a second, so neither matters here.
    fn host_cpu_percent(&mut self) -> Option<f64> {
        if !sysinfo::IS_SUPPORTED_SYSTEM {
            return None;
        }
        self.system.refresh_cpu_usage();
        let started = std::mem::replace(&mut self.host_started, true);
        let percent = f64::from(self.system.global_cpu_usage());
        (started && percent.is_finite()).then(|| percent.clamp(0.0, 100.0))
    }
}

#[cfg(target_os = "linux")]
fn memory_limit_bytes() -> Option<u64> {
    super::cgroup::memory_limit_bytes()
}

#[cfg(not(target_os = "linux"))]
fn memory_limit_bytes() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readings_are_present() {
        if !sysinfo::IS_SUPPORTED_SYSTEM {
            return;
        }
        let mut p = Platform::new();
        let first = p.read();
        assert!(first.process_cpu.is_some());
        assert!(first.rss_bytes.is_some_and(|b| b > 0));
        // No previous refresh to compare with.
        assert_eq!(first.host_cpu_percent, None);
        std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL);
        let second = p.read();
        assert!(second.host_cpu_percent.is_some());
        assert!(second.process_cpu >= first.process_cpu);
    }
}
