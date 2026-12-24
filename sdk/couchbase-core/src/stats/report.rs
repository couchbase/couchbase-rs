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

//! One interval's periodic stats (SDK-RFC 87): breakdown triggers, the text lines as logged, and
//! the JSON export.
//!
//! The text follows the RFC's suggested style:
//!
//! ```text
//! Periodic stats for instance 0123456789ABCDEF, 2026-12-15 14:00:00 to 14:05:00 UTC (5m)
//! kv    n=1.2M err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.1 max=6/31@14:03:12 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0
//! query n=8.1k err=0 ms p50=12 p99=95 max=410@14:01:40 · connect ok=12 fail=0 · disconnect unexpected=0
//! net   inflight max=1.1k(retry_wait=0) · write_buf max=0B · sched_lag max=1ms
//! sys   cpu proc avg=22% max=41% host avg=35% max=60% · rss max=2.3GB/3GB
//! ```
//!
//! In a breakdown, each service line (interval and sub-window) where some request ended is
//! followed by a `req` line, the max of each [phase](super::phases) the service measures:
//!
//! ```text
//! kv    n=1.2M err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.1 max=6/2500@14:03:12 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0 · issue detected: kv sdk_delay wake=2.4s≥1s
//!       req max ms encode=0.8 sdk=0.4 conn=0 compress=0 out=0.1 net=61 srv=0.3 retry=0 wake=2400
//!  └ 14:00 kv    n=240k err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.0 max=5/28 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0
//!  └ 14:00 kv    req max ms encode=0.5 sdk=0.2 conn=0 compress=0 out=0.1 net=27 srv=0.2 retry=0 wake=0.2
//! query n=12 err=0 ms p50=12 p99=95 max=110@14:01:40 · connect ok=1 fail=0 · disconnect unexpected=0
//!       req max ms encode=0.1 sdk=0.3 net=12 retry=0 stream=95
//!  └ 14:00 query n=3 err=0 ms p50=11 p99=40 max=40 · connect ok=1 fail=0 · disconnect unexpected=0
//!  └ 14:00 query req max ms encode=0.1 sdk=0.2 net=9 retry=0 stream=40
//! ```
//!
//! Rust differences from the RFC's example: HTTP lines have no `closed`
//! ([`StatsService::counts_closes`]), `sys` has no heap or GC fields, the `req` line has Rust's
//! phases, and times are UTC.

use super::sys::SysSummary;
use super::{LatencySnapshot, Phase, PhaseMaxes, ServiceSnapshot, StatsService, WindowSnapshot};
use crate::client_ids::InstanceId;
use chrono::{DateTime, Utc};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use std::fmt::{Display, Formatter, Write};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

const SEP: &str = " · ";

/// Excluded from `breakdownOnRequestErrors`, as the RFC gives timeouts their own trigger. Rust
/// has no SDK-side timeouts, so that trigger is `breakdownOnRequestCancellations` instead.
const TIMEOUT_ERROR_NAMES: [&str; 3] = ["UnambiguousTimeout", "AmbiguousTimeout", "ServerTimeout"];

/// The breakdown thresholds, each met at or above; 0 turns a trigger off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BreakdownThresholds {
    /// Failed requests on one service, excluding timeouts, cancellations and expected errors.
    pub request_errors: u64,
    /// Requests on one service whose future the application dropped. Rust's equivalent of the
    /// RFC's `breakdownOnRequestTimeouts`, as the SDK has no timeouts of its own.
    pub request_cancellations: u64,
    /// Unexpected disconnects on one service.
    pub unexpected_disconnects: u64,
    /// Mean process CPU over the interval, as a percentage of all available cores.
    pub avg_process_cpu_percent: u32,
    /// The longest time any request spent in `sdk`, `out` or `wake` (Rust's equivalents of the
    /// RFC's `sdk`, `io_wait` and `user`).
    pub sdk_delay: Duration,
}

impl Default for BreakdownThresholds {
    fn default() -> Self {
        Self {
            request_errors: 1,
            request_cancellations: 10,
            unexpected_disconnects: 1,
            avg_process_cpu_percent: 90,
            sdk_delay: Duration::from_secs(1),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SubWindow {
    pub(crate) start: SystemTime,
    /// Whether `start` is a scheduled boundary (not reporting's start or a late wake-up).
    pub(crate) aligned: bool,
    pub(crate) window: WindowSnapshot,
    pub(crate) sys: SysSummary,
}

/// A breakdown trigger that was met.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Issue {
    RequestErrors {
        service: StatsService,
        count: u64,
        threshold: u64,
    },
    RequestCancellations {
        service: StatsService,
        count: u64,
        threshold: u64,
    },
    UnexpectedDisconnects {
        service: StatsService,
        count: u64,
        threshold: u64,
    },
    AvgProcessCpu {
        avg_percent: f64,
        threshold: u32,
    },
    SdkDelay {
        service: StatsService,
        phase: Phase,
        max: Duration,
        threshold: Duration,
    },
}

impl Display for Issue {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Issue::RequestErrors {
                service,
                count,
                threshold,
            } => write!(f, "{service} req_errors={count}≥{threshold}"),
            Issue::RequestCancellations {
                service,
                count,
                threshold,
            } => write!(f, "{service} req_cancellations={count}≥{threshold}"),
            Issue::UnexpectedDisconnects {
                service,
                count,
                threshold,
            } => write!(f, "{service} disconnects={count}≥{threshold}"),
            Issue::AvgProcessCpu {
                avg_percent,
                threshold,
            } => write!(f, "cpu proc avg={}≥{threshold}%", percent(*avg_percent)),
            Issue::SdkDelay {
                service,
                phase,
                max,
                threshold,
            } => write!(
                f,
                "{service} sdk_delay {}={}≥{}",
                phase.label(),
                duration(*max),
                duration(*threshold)
            ),
        }
    }
}

fn timeout_count(service: &ServiceSnapshot) -> u64 {
    service
        .errors
        .iter()
        .filter(|(name, _)| TIMEOUT_ERROR_NAMES.contains(name))
        .map(|(_, n)| n)
        .sum()
}

/// The CPU trigger needs this much sampled time: CPU over a very short first or final interval
/// is coarse (Linux counts 10ms ticks) and includes startup work.
pub(crate) fn cpu_trigger_min_sampled(interval: Duration) -> Duration {
    interval.min(Duration::from_secs(10))
}

/// The triggers met over an interval, per service in line order, then CPU.
pub(crate) fn evaluate_triggers(
    total: &WindowSnapshot,
    sys: &SysSummary,
    thresholds: &BreakdownThresholds,
    cpu_min_sampled: Duration,
) -> Vec<Issue> {
    let mut issues = Vec::new();
    let met = |value: u64, threshold: u64| threshold > 0 && value >= threshold;
    for service in total.active_services() {
        let timeouts = timeout_count(service);
        let cancellations = service.cancellations;
        let errors = service
            .error_count()
            .saturating_sub(timeouts)
            .saturating_sub(cancellations);
        if met(errors, thresholds.request_errors) {
            issues.push(Issue::RequestErrors {
                service: service.service,
                count: errors,
                threshold: thresholds.request_errors,
            });
        }
        if met(cancellations, thresholds.request_cancellations) {
            issues.push(Issue::RequestCancellations {
                service: service.service,
                count: cancellations,
                threshold: thresholds.request_cancellations,
            });
        }
        let disconnects = service.connections.unexpected_disconnects;
        if met(disconnects, thresholds.unexpected_disconnects) {
            issues.push(Issue::UnexpectedDisconnects {
                service: service.service,
                count: disconnects,
                threshold: thresholds.unexpected_disconnects,
            });
        }
        if let Some((phase, max)) = service.phases.sdk_delay_max() {
            if !thresholds.sdk_delay.is_zero() && max >= thresholds.sdk_delay {
                issues.push(Issue::SdkDelay {
                    service: service.service,
                    phase,
                    max,
                    threshold: thresholds.sdk_delay,
                });
            }
        }
    }
    if let Some(avg) = sys
        .process_cpu_avg()
        .filter(|_| sys.process_cpu_sampled() >= cpu_min_sampled)
    {
        let threshold = thresholds.avg_process_cpu_percent;
        if threshold > 0 && avg >= f64::from(threshold) {
            issues.push(Issue::AvgProcessCpu {
                avg_percent: avg,
                threshold,
            });
        }
    }
    issues
}

/// What an interval's report needs from the reporter's settings.
#[derive(Clone, Debug)]
pub(crate) struct IntervalSpec {
    pub(crate) instance_id: InstanceId,
    pub(crate) interval: Duration,
    pub(crate) sub_window_len: Duration,
    pub(crate) breakdowns_enabled: bool,
    pub(crate) sample_every: u32,
}

/// Everything one interval's report is made from.
#[derive(Clone, Debug)]
pub(crate) struct IntervalData {
    pub(crate) instance_id: InstanceId,
    /// `end` can be before `start` if the wall clock stepped back.
    pub(crate) start: SystemTime,
    pub(crate) end: SystemTime,
    /// The final interval, or any whose length isn't the configured one.
    pub(crate) partial: bool,
    pub(crate) sub_window_len: Duration,
    /// The sub-windows merged.
    pub(crate) total: WindowSnapshot,
    pub(crate) sys: SysSummary,
    pub(crate) sub_windows: Vec<SubWindow>,
    pub(crate) issues: Vec<Issue>,
    /// Some trigger was met and breakdowns are on: show the sub-window and `req` lines.
    pub(crate) breakdown: bool,
    /// Above 1, maxima are sampled and shown as `samp_max`.
    pub(crate) sample_every: u32,
}

impl IntervalData {
    /// Merges the sub-windows and evaluates the triggers.
    pub(crate) fn new(
        spec: &IntervalSpec,
        start: SystemTime,
        end: SystemTime,
        final_interval: bool,
        sub_windows: Vec<SubWindow>,
        thresholds: &BreakdownThresholds,
    ) -> Self {
        let partial = final_interval || end.duration_since(start).ok() != Some(spec.interval);
        let mut windows = sub_windows.iter();
        let (mut total, mut sys) = match windows.next() {
            Some(first) => (first.window.clone(), first.sys),
            None => (WindowSnapshot::empty(start, end), SysSummary::default()),
        };
        for sub in windows {
            total.merge(&sub.window);
            sys.merge(&sub.sys);
        }
        let issues = evaluate_triggers(
            &total,
            &sys,
            thresholds,
            cpu_trigger_min_sampled(spec.interval),
        );
        let breakdown = spec.breakdowns_enabled && !issues.is_empty();
        Self {
            instance_id: spec.instance_id,
            start,
            end,
            partial,
            sub_window_len: spec.sub_window_len,
            total,
            sys,
            sub_windows,
            issues,
            breakdown,
            sample_every: spec.sample_every,
        }
    }

    fn sampled(&self) -> bool {
        self.sample_every > 1
    }

    fn services(&self) -> Vec<StatsService> {
        self.total.active_services().map(|s| s.service).collect()
    }

    /// The report's lines, as logged.
    pub(crate) fn lines(&self) -> Vec<String> {
        let services = self.services();
        let width = services
            .iter()
            .map(|s| s.label().len())
            .max()
            .unwrap_or(0)
            .max(5);
        let sub_label_format = if self.sub_window_len.as_secs().is_multiple_of(60)
            && self.sub_window_len.subsec_nanos() == 0
            && !self.sub_window_len.is_zero()
        {
            "%H:%M"
        } else {
            "%H:%M:%S"
        };

        let sampled = self.sampled();
        let sub_row = |sub: &SubWindow, label: &str, fields: &str| {
            sub_line(sub, sub_label_format, label, width, fields)
        };

        let mut lines = vec![self.header()];
        for &service in &services {
            let total = self.total.service(service);
            lines.push(labelled(
                service.label(),
                width,
                &service_fields(total, Detail::Full, sampled),
            ));
            let req = self.breakdown && !total.phases.is_empty();
            if req {
                lines.push(labelled(
                    "",
                    width,
                    &req_fields(service, &total.phases, sampled),
                ));
            }
            if !self.breakdown {
                continue;
            }
            for sub in &self.sub_windows {
                let window = sub.window.service(service);
                lines.push(sub_row(
                    sub,
                    service.label(),
                    &service_fields(window, Detail::SubWindow, sampled),
                ));
                if req && !window.phases.is_empty() {
                    lines.push(sub_row(
                        sub,
                        service.label(),
                        &req_fields(service, &window.phases, sampled),
                    ));
                }
            }
        }

        lines.push(labelled("net", width, &net_fields(&self.total)));
        if self.breakdown {
            for sub in &self.sub_windows {
                lines.push(sub_row(sub, "net", &net_fields(&sub.window)));
            }
        }
        lines.push(labelled("sys", width, &sys_fields(&self.sys, Detail::Full)));
        if self.breakdown {
            for sub in &self.sub_windows {
                lines.push(sub_row(
                    sub,
                    "sys",
                    &sys_fields(&sub.sys, Detail::SubWindow),
                ));
            }
        }

        // On the first line after the header, even with breakdowns off.
        if !self.issues.is_empty() {
            let issues: Vec<_> = self.issues.iter().map(Issue::to_string).collect();
            let _ = write!(lines[1], "{SEP}issue detected: {}", issues.join(", "));
        }
        lines
    }

    fn header(&self) -> String {
        let length = self.end.duration_since(self.start).unwrap_or_default();
        let start = utc(self.start);
        let end = utc(self.end);
        let end_format = if start.date_naive() == end.date_naive() {
            "%H:%M:%S"
        } else {
            "%Y-%m-%d %H:%M:%S"
        };
        format!(
            "Periodic stats for instance {}, {} to {} UTC ({}{}){}",
            self.instance_id,
            start.format("%Y-%m-%d %H:%M:%S"),
            end.format(end_format),
            duration(length),
            if self.partial { ", partial" } else { "" },
            if self.sampled() {
                format!(" sample=1/{}", self.sample_every)
            } else {
                String::new()
            },
        )
    }

    pub(crate) fn json(&self) -> String {
        let services = self.services();
        let report = JsonReport {
            instance_id: self.instance_id.to_string(),
            start: rfc3339(self.start),
            end: rfc3339(self.end),
            partial: self.partial,
            sample_every: self.sample_every,
            issues: self.issues.iter().map(|i| i.to_string()).collect(),
            services: services
                .iter()
                .map(|s| JsonService::new(self.total.service(*s)))
                .collect(),
            net: JsonNet::new(&self.total),
            sys: JsonSys::new(&self.sys),
            sub_windows: self
                .sub_windows
                .iter()
                .map(|sub| JsonSubWindow {
                    start: rfc3339(sub.start),
                    services: services
                        .iter()
                        .map(|s| JsonService::new(sub.window.service(*s)))
                        .collect(),
                    net: JsonNet::new(&sub.window),
                    sys: JsonSys::new(&sub.sys),
                })
                .collect(),
        };
        // Plain data with string keys: serialization cannot fail.
        serde_json::to_string(&report).unwrap_or_default()
    }
}

/// One interval's periodic stats, as delivered to the application's callback.
///
/// **Unstable**: both formats are undefined and may change in any release. Store them as an
/// opaque blob for debugging; do not parse them.
// Cloning is cheap (one `Arc`), so the couchbase crate can wrap a clone in its own type.
#[derive(Clone)]
pub struct PeriodicStatsReport(Arc<ReportInner>);

struct ReportInner {
    text: String,
    data: IntervalData,
    json: OnceLock<String>,
}

impl PeriodicStatsReport {
    pub(crate) fn new(data: IntervalData) -> Self {
        Self(Arc::new(ReportInner {
            text: data.lines().join("\n"),
            data,
            json: OnceLock::new(),
        }))
    }

    /// The human-readable stats, exactly as logged (one line per log event), joined by `\n`.
    ///
    /// **Unstable**: the format may change in any release.
    pub fn text(&self) -> &str {
        &self.0.text
    }

    /// The stats as a JSON object.
    ///
    /// **Unstable**: the schema may change in any release.
    pub fn json(&self) -> &str {
        self.0.json.get_or_init(|| self.0.data.json())
    }

    pub(crate) fn data(&self) -> &IntervalData {
        &self.0.data
    }
}

impl std::fmt::Debug for PeriodicStatsReport {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeriodicStatsReport")
            .field("text", &self.0.text)
            .finish()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Detail {
    /// An interval line: maxes carry their `@time`, and memory its limit.
    Full,
    SubWindow,
}

fn labelled(label: &str, width: usize, fields: &str) -> String {
    format!("{label:<width$} {fields}")
}

/// An unaligned sub-window shows seconds, so it doesn't look like a whole one.
fn sub_line(sub: &SubWindow, format: &str, label: &str, width: usize, fields: &str) -> String {
    let format = if sub.aligned { format } else { "%H:%M:%S" };
    format!(
        " └ {} {}",
        utc(sub.start).format(format),
        labelled(label, width, fields)
    )
}

fn max_label(sampled: bool) -> &'static str {
    if sampled {
        "samp_max"
    } else {
        "max"
    }
}

fn service_fields(s: &ServiceSnapshot, detail: Detail, sampled: bool) -> String {
    let max = max_label(sampled);
    let mut out = format!("n={} err=", count(s.attempts));
    counts_field(&mut out, &s.errors);

    let at = |l: &LatencySnapshot| match (detail, l.max()) {
        (Detail::Full, Some(max)) => format!("@{}", utc(max.at).format("%H:%M:%S")),
        _ => String::new(),
    };
    let ms = |d: Option<Duration>| d.map_or_else(|| "-".to_string(), millis);
    if s.service == StatsService::Kv {
        let (srv, app) = (&s.server_latency, &s.latency);
        let _ = write!(
            out,
            " srv/app ms p50={}/{} p99={}/{} {max}={}/{}{}",
            ms(srv.p50()),
            ms(app.p50()),
            ms(srv.p99()),
            ms(app.p99()),
            ms(srv.max().map(|m| m.value)),
            ms(app.max().map(|m| m.value)),
            at(app),
        );
    } else {
        let app = &s.latency;
        let _ = write!(
            out,
            " ms p50={} p99={} {max}={}{}",
            ms(app.p50()),
            ms(app.p99()),
            ms(app.max().map(|m| m.value)),
            at(app),
        );
    }

    let c = &s.connections;
    let _ = write!(out, "{SEP}connect ok={} fail=", count(c.connected));
    counts_field(&mut out, &c.connect_failed);
    let _ = write!(
        out,
        "{SEP}disconnect unexpected={}",
        count(c.unexpected_disconnects)
    );
    if s.service.counts_closes() {
        let _ = write!(out, " closed={}", count(c.closed));
    }
    out
}

fn req_fields(service: StatsService, phases: &PhaseMaxes, sampled: bool) -> String {
    let mut out = format!("req {} ms", max_label(sampled));
    for &phase in Phase::for_service(service) {
        let _ = write!(
            out,
            " {}={}",
            phase.label(),
            phases.get(phase).map_or_else(|| "-".to_string(), millis)
        );
    }
    out
}

/// `total` alone when zero, else `total(name=n name=n)`.
fn counts_field<K: Display>(out: &mut String, by_name: &[(K, u64)]) {
    let total: u64 = by_name.iter().map(|(_, n)| n).sum();
    let _ = write!(out, "{}", count(total));
    if total == 0 {
        return;
    }
    out.push('(');
    for (i, (name, n)) in by_name.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let _ = write!(out, "{name}={}", count(*n));
    }
    out.push(')');
}

fn net_fields(w: &WindowSnapshot) -> String {
    let net = &w.net;
    let mut out = String::new();
    if !net.retries.is_empty() {
        out.push_str("retry");
        for (reason, n) in &net.retries {
            let _ = write!(out, " {reason}={}", count(*n));
        }
        out.push_str(SEP);
    }
    let _ = write!(
        out,
        "inflight max={}(retry_wait={}){SEP}write_buf max={}{SEP}sched_lag max={}",
        count(net.in_flight_peak),
        count(net.retry_wait_peak),
        bytes(net.write_buf_peak),
        duration(net.sched_lag_max),
    );
    out
}

fn sys_fields(sys: &SysSummary, detail: Detail) -> String {
    let mut groups = Vec::new();

    let mut cpu = String::new();
    if let Some(avg) = sys.process_cpu_avg() {
        let _ = write!(cpu, " proc avg={}", percent(avg));
        if let Some(max) = sys.process_cpu_max() {
            let _ = write!(cpu, " max={}", percent(max));
        }
    }
    if let Some(avg) = sys.host_cpu_avg() {
        let _ = write!(cpu, " host avg={}", percent(avg));
        if let Some(max) = sys.host_cpu_max() {
            let _ = write!(cpu, " max={}", percent(max));
        }
    }
    if !cpu.is_empty() {
        groups.push(format!("cpu{cpu}"));
    }

    if let Some(rss) = sys.rss_max() {
        let mut g = format!("rss max={}", bytes(rss));
        if let (Detail::Full, Some(limit)) = (detail, sys.memory_limit()) {
            let _ = write!(g, "/{}", bytes(limit));
        }
        groups.push(g);
    }

    if groups.is_empty() {
        "-".to_string()
    } else {
        groups.join(SEP)
    }
}

fn utc(t: SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(t)
}

fn rfc3339(t: SystemTime) -> String {
    utc(t).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// One decimal place, dropping a trailing `.0`.
fn one_decimal(v: f64) -> String {
    let r = (v * 10.0).round() / 10.0;
    if r.fract() == 0.0 {
        format!("{r:.0}")
    } else {
        format!("{r:.1}")
    }
}

/// A latency in milliseconds: one decimal place under 10ms (dropping a trailing `.0`), whole
/// milliseconds above.
pub(crate) fn millis(d: Duration) -> String {
    let ms = d.as_secs_f64() * 1000.0;
    if ms < 9.95 {
        one_decimal(ms)
    } else {
        format!("{ms:.0}")
    }
}

/// A duration with its unit: `450ms`, `1.4s`, `5m`, `2m30s`.
pub(crate) fn duration(d: Duration) -> String {
    let ms = (d.as_secs_f64() * 1000.0).round();
    if ms < 1000.0 {
        return format!("{ms:.0}ms");
    }
    let secs = (d.as_secs_f64() * 10.0).round() / 10.0;
    if secs < 60.0 {
        return format!("{}s", one_decimal(secs));
    }
    let secs = d.as_secs_f64().round() as u64;
    match (secs / 60, secs % 60) {
        (m, 0) => format!("{m}m"),
        (m, s) => format!("{m}m{s}s"),
    }
}

fn percent(p: f64) -> String {
    format!("{p:.0}%")
}

/// A count: exact under 1000, else `8.1k`, `240k`, `1.2M`.
pub(crate) fn count(n: u64) -> String {
    compact(n, 1000.0, &["", "k", "M", "G", "T"])
}

/// A size in bytes: `512B`, `48KB`, `1.2MB`, `2.3GB` (powers of 1024).
pub(crate) fn bytes(n: u64) -> String {
    compact(n, 1024.0, &["B", "KB", "MB", "GB", "TB"])
}

fn compact(n: u64, base: f64, units: &[&str]) -> String {
    let mut v = n as f64;
    let mut unit = 0;
    if v < base {
        return format!("{n}{}", units[0]);
    }
    while v >= base && unit < units.len() - 1 {
        v /= base;
        unit += 1;
    }
    if (v * 10.0).round() < 100.0 {
        return format!("{}{}", one_decimal(v), units[unit]);
    }
    let r = v.round();
    if r >= base && unit < units.len() - 1 {
        // e.g. 999.7k rounds to 1000k: show 1M instead.
        return format!("{}{}", one_decimal(r / base), units[unit + 1]);
    }
    format!("{r:.0}{}", units[unit])
}

/// Name/count pairs as a JSON object, in order.
struct OrderedCounts(Vec<(String, u64)>);

impl Serialize for OrderedCounts {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (k, v) in &self.0 {
            map.serialize_entry(k, v)?;
        }
        map.end()
    }
}

impl OrderedCounts {
    fn new<K: Display>(pairs: impl IntoIterator<Item = (K, u64)>) -> Self {
        Self(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }
}

#[derive(Serialize)]
struct JsonReport {
    instance_id: String,
    start: String,
    end: String,
    partial: bool,
    sample_every: u32,
    issues: Vec<String>,
    services: Vec<JsonService>,
    net: JsonNet,
    sys: JsonSys,
    sub_windows: Vec<JsonSubWindow>,
}

#[derive(Serialize)]
struct JsonSubWindow {
    start: String,
    services: Vec<JsonService>,
    net: JsonNet,
    sys: JsonSys,
}

#[derive(Serialize)]
struct JsonLatency {
    p50_us: Option<u64>,
    p99_us: Option<u64>,
    max_us: Option<u64>,
    max_at: Option<String>,
}

impl JsonLatency {
    fn new(l: &LatencySnapshot) -> Self {
        let us = |d: Option<Duration>| d.map(|d| d.as_micros() as u64);
        Self {
            p50_us: us(l.p50()),
            p99_us: us(l.p99()),
            max_us: us(l.max().map(|m| m.value)),
            max_at: l.max().map(|m| rfc3339(m.at)),
        }
    }
}

#[derive(Serialize)]
struct JsonService {
    service: &'static str,
    attempts: u64,
    errors: OrderedCounts,
    latency: JsonLatency,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_latency: Option<JsonLatency>,
    connected: u64,
    connect_failed: OrderedCounts,
    unexpected_disconnects: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    closed: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_phases_max_us: Option<JsonPhases>,
}

struct JsonPhases(StatsService, PhaseMaxes);

impl Serialize for JsonPhases {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let phases = Phase::for_service(self.0);
        let mut map = serializer.serialize_map(Some(phases.len()))?;
        for &phase in phases {
            map.serialize_entry(
                phase.label(),
                &self.1.get(phase).map(|d| d.as_micros() as u64),
            )?;
        }
        map.end()
    }
}

impl JsonService {
    fn new(s: &ServiceSnapshot) -> Self {
        let c = &s.connections;
        Self {
            service: s.service.label(),
            attempts: s.attempts,
            errors: OrderedCounts::new(s.errors.iter().copied()),
            latency: JsonLatency::new(&s.latency),
            server_latency: (s.service == StatsService::Kv)
                .then(|| JsonLatency::new(&s.server_latency)),
            connected: c.connected,
            connect_failed: OrderedCounts::new(c.connect_failed.iter().copied()),
            unexpected_disconnects: c.unexpected_disconnects,
            closed: s.service.counts_closes().then_some(c.closed),
            request_phases_max_us: (!s.phases.is_empty())
                .then_some(JsonPhases(s.service, s.phases)),
        }
    }
}

#[derive(Serialize)]
struct JsonNet {
    retries: OrderedCounts,
    in_flight_max: u64,
    retry_wait_max: u64,
    write_buf_max_bytes: u64,
    sched_lag_max_us: u64,
}

impl JsonNet {
    fn new(w: &WindowSnapshot) -> Self {
        let net = &w.net;
        Self {
            retries: OrderedCounts::new(net.retries.iter().copied()),
            in_flight_max: net.in_flight_peak,
            retry_wait_max: net.retry_wait_peak,
            write_buf_max_bytes: net.write_buf_peak,
            sched_lag_max_us: net.sched_lag_max.as_micros() as u64,
        }
    }
}

#[derive(Serialize)]
struct JsonSys {
    process_cpu_avg_percent: Option<f64>,
    process_cpu_max_percent: Option<f64>,
    host_cpu_avg_percent: Option<f64>,
    host_cpu_max_percent: Option<f64>,
    rss_max_bytes: Option<u64>,
    memory_limit_bytes: Option<u64>,
}

impl JsonSys {
    fn new(sys: &SysSummary) -> Self {
        Self {
            process_cpu_avg_percent: sys.process_cpu_avg(),
            process_cpu_max_percent: sys.process_cpu_max(),
            host_cpu_avg_percent: sys.host_cpu_avg(),
            host_cpu_max_percent: sys.host_cpu_max(),
            rss_max_bytes: sys.rss_max(),
            memory_limit_bytes: sys.memory_limit(),
        }
    }
}

#[cfg(test)]
#[path = "report_tests.rs"]
mod tests;
