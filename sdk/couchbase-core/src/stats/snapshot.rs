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

use super::{PhaseMaxes, StatsService};
use crate::logging::outcome::ConnectFailureCategory;
use crate::retry::RetryReason;
use hdrhistogram::Histogram;
use std::time::{Duration, SystemTime};

/// `at` is when the attempt that first reached the max completed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaxAt {
    pub value: Duration,
    pub at: SystemTime,
}

impl MaxAt {
    /// On a tie, the earlier time.
    pub(super) fn merge(a: Option<MaxAt>, b: Option<MaxAt>) -> Option<MaxAt> {
        match (a, b) {
            (Some(a), Some(b)) => Some(
                if b.value > a.value || (b.value == a.value && b.at < a.at) {
                    b
                } else {
                    a
                },
            ),
            (a, None) => a,
            (None, b) => b,
        }
    }
}

/// A histogram in microseconds (about 1% error) and the exact max.
#[derive(Clone, Debug, Default)]
pub struct LatencySnapshot {
    pub(super) histogram: Option<Histogram<u64>>,
    pub(super) max: Option<MaxAt>,
}

impl LatencySnapshot {
    pub fn count(&self) -> u64 {
        self.histogram.as_ref().map_or(0, |h| h.len())
    }

    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    pub fn percentile(&self, quantile: f64) -> Option<Duration> {
        let h = self.histogram.as_ref().filter(|h| !h.is_empty())?;
        let p = Duration::from_micros(h.value_at_quantile(quantile));
        // A bucket's upper bound can be above the exact max.
        Some(match self.max {
            Some(max) => p.min(max.value),
            None => p,
        })
    }

    pub fn p50(&self) -> Option<Duration> {
        self.percentile(0.5)
    }

    pub fn p99(&self) -> Option<Duration> {
        self.percentile(0.99)
    }

    pub fn max(&self) -> Option<MaxAt> {
        self.max
    }

    pub(super) fn merge(&mut self, other: &LatencySnapshot) {
        if let Some(o) = other.histogram.as_ref().filter(|h| !h.is_empty()) {
            super::histogram::add_into(&mut self.histogram, o);
        }
        self.max = MaxAt::merge(self.max, other.max);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionSnapshot {
    pub connected: u64,
    pub connect_failed: Vec<(ConnectFailureCategory, u64)>,
    pub unexpected_disconnects: u64,
    /// Always 0 for HTTP services.
    pub closed: u64,
}

impl ConnectionSnapshot {
    pub fn connect_failed_total(&self) -> u64 {
        self.connect_failed.iter().map(|(_, n)| n).sum()
    }

    pub fn has_activity(&self) -> bool {
        self.connected != 0
            || !self.connect_failed.is_empty()
            || self.unexpected_disconnects != 0
            || self.closed != 0
    }

    pub(super) fn merge(&mut self, other: &ConnectionSnapshot) {
        self.connected += other.connected;
        merge_counts(&mut self.connect_failed, &other.connect_failed);
        self.connect_failed
            .sort_by_key(|(c, _)| super::connect_failure_index(*c));
        self.unexpected_disconnects += other.unexpected_disconnects;
        self.closed += other.closed;
    }
}

#[derive(Clone, Debug)]
pub struct ServiceSnapshot {
    pub service: StatsService,
    /// Each send to the server, retries included.
    pub attempts: u64,
    pub errors: Vec<(&'static str, u64)>,
    /// Also in `errors` as `RequestCanceled`.
    pub cancellations: u64,
    pub latency: LatencySnapshot,
    /// KV only.
    pub server_latency: LatencySnapshot,
    pub connections: ConnectionSnapshot,
    pub phases: PhaseMaxes,
}

impl ServiceSnapshot {
    pub(super) fn empty(service: StatsService) -> Self {
        Self {
            service,
            attempts: 0,
            errors: Vec::new(),
            cancellations: 0,
            latency: LatencySnapshot::default(),
            server_latency: LatencySnapshot::default(),
            connections: ConnectionSnapshot::default(),
            phases: PhaseMaxes::default(),
        }
    }

    pub fn error_count(&self) -> u64 {
        self.errors.iter().map(|(_, n)| n).sum()
    }

    pub fn has_activity(&self) -> bool {
        self.attempts != 0 || !self.errors.is_empty() || self.connections.has_activity()
    }

    pub(super) fn merge(&mut self, other: &ServiceSnapshot) {
        self.attempts += other.attempts;
        merge_counts(&mut self.errors, &other.errors);
        self.cancellations += other.cancellations;
        self.latency.merge(&other.latency);
        self.server_latency.merge(&other.server_latency);
        self.connections.merge(&other.connections);
        self.phases.merge(&other.phases);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NetSnapshot {
    pub retries: Vec<(RetryReason, u64)>,
    pub in_flight_peak: u64,
    pub retry_wait_peak: u64,
    pub sched_lag_max: Duration,
    pub write_buf_peak: u64,
}

impl NetSnapshot {
    pub(super) fn merge(&mut self, other: &NetSnapshot) {
        merge_counts(&mut self.retries, &other.retries);
        self.retries
            .sort_by_key(|(r, _)| super::retry_reason_index(*r));
        self.in_flight_peak = self.in_flight_peak.max(other.in_flight_peak);
        self.retry_wait_peak = self.retry_wait_peak.max(other.retry_wait_peak);
        self.sched_lag_max = self.sched_lag_max.max(other.sched_lag_max);
        self.write_buf_peak = self.write_buf_peak.max(other.write_buf_peak);
    }
}

#[derive(Clone, Debug)]
pub struct WindowSnapshot {
    pub start: SystemTime,
    pub end: SystemTime,
    /// In [`StatsService::ALL`] order, active or not.
    pub services: Vec<ServiceSnapshot>,
    pub net: NetSnapshot,
}

impl WindowSnapshot {
    pub(super) fn empty(start: SystemTime, end: SystemTime) -> Self {
        Self {
            start,
            end,
            services: StatsService::ALL
                .iter()
                .map(|s| ServiceSnapshot::empty(*s))
                .collect(),
            net: NetSnapshot::default(),
        }
    }

    pub fn service(&self, service: StatsService) -> &ServiceSnapshot {
        &self.services[service.index()]
    }

    pub(super) fn service_mut(&mut self, service: StatsService) -> &mut ServiceSnapshot {
        &mut self.services[service.index()]
    }

    pub fn active_services(&self) -> impl Iterator<Item = &ServiceSnapshot> {
        self.services.iter().filter(|s| s.has_activity())
    }

    pub fn merge(&mut self, other: &WindowSnapshot) {
        self.start = self.start.min(other.start);
        self.end = self.end.max(other.end);
        for (mine, theirs) in self.services.iter_mut().zip(&other.services) {
            mine.merge(theirs);
        }
        self.net.merge(&other.net);
    }
}

pub(super) fn merge_counts<K: PartialEq + Copy>(into: &mut Vec<(K, u64)>, from: &[(K, u64)]) {
    for (k, n) in from {
        match into.iter_mut().find(|(existing, _)| existing == k) {
            Some((_, total)) => *total += n,
            None => into.push((*k, *n)),
        }
    }
}
