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

/// Excluded from request errors. The SDK has no timeouts of its own, so cancellations have the
/// trigger the timeouts would have.
const TIMEOUT_ERROR_NAMES: [&str; 3] = ["UnambiguousTimeout", "AmbiguousTimeout", "ServerTimeout"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BreakdownThresholds {
    pub request_errors: u64,
    /// Requests whose future the application dropped.
    pub request_cancellations: u64,
    pub unexpected_disconnects: u64,
    pub avg_process_cpu_percent: u32,
    /// The longest `sdk`, `out` or `wake` phase of any request.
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Issue {
    Count {
        service: StatsService,
        name: &'static str,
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
            Issue::Count {
                service,
                name,
                count,
                threshold,
            } => write!(f, "{service} {name}={count}≥{threshold}"),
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

/// CPU over a very short first or final interval is coarse (Linux counts 10ms ticks) and
/// includes startup work.
pub(crate) fn cpu_trigger_min_sampled(interval: Duration) -> Duration {
    interval.min(Duration::from_secs(10))
}

pub(crate) fn evaluate_triggers(
    total: &WindowSnapshot,
    sys: &SysSummary,
    thresholds: &BreakdownThresholds,
    cpu_min_sampled: Duration,
) -> Vec<Issue> {
    let mut issues = Vec::new();
    for service in total.active_services() {
        let errors = service
            .error_count()
            .saturating_sub(timeout_count(service))
            .saturating_sub(service.cancellations);
        for (name, count, threshold) in [
            ("req_errors", errors, thresholds.request_errors),
            (
                "req_cancellations",
                service.cancellations,
                thresholds.request_cancellations,
            ),
            (
                "disconnects",
                service.connections.unexpected_disconnects,
                thresholds.unexpected_disconnects,
            ),
        ] {
            if threshold > 0 && count >= threshold {
                issues.push(Issue::Count {
                    service: service.service,
                    name,
                    count,
                    threshold,
                });
            }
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

#[derive(Clone, Debug)]
pub(crate) struct IntervalSpec {
    pub(crate) instance_id: InstanceId,
    pub(crate) interval: Duration,
    pub(crate) sub_window_len: Duration,
    pub(crate) breakdowns_enabled: bool,
    pub(crate) sample_every: u32,
}

#[derive(Clone, Debug)]
pub(crate) struct IntervalData {
    pub(crate) spec: IntervalSpec,
    /// `end` can be before `start` if the wall clock stepped back.
    pub(crate) start: SystemTime,
    pub(crate) end: SystemTime,
    pub(crate) partial: bool,
    pub(crate) total: WindowSnapshot,
    pub(crate) sys: SysSummary,
    pub(crate) sub_windows: Vec<SubWindow>,
    pub(crate) issues: Vec<Issue>,
    pub(crate) breakdown: bool,
}

impl IntervalData {
    pub(crate) fn new(
        spec: IntervalSpec,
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
            spec,
            start,
            end,
            partial,
            total,
            sys,
            sub_windows,
            issues,
            breakdown,
        }
    }

    fn sampled(&self) -> bool {
        self.spec.sample_every > 1
    }

    fn services(&self) -> Vec<StatsService> {
        self.total.active_services().map(|s| s.service).collect()
    }

    pub(crate) fn lines(&self) -> Vec<String> {
        let services = self.services();
        let width = services
            .iter()
            .map(|s| s.label().len())
            .max()
            .unwrap_or(0)
            .max(5);
        let len = self.spec.sub_window_len;
        let whole_minutes = len.as_secs().is_multiple_of(60) && len.subsec_nanos() == 0;
        let labelled = |label: &str, fields: &str| format!("{label:<width$} {fields}");
        let sub_row = |sub: &SubWindow, label: &str, fields: &str| {
            let format = if sub.aligned && whole_minutes && !len.is_zero() {
                "%H:%M"
            } else {
                "%H:%M:%S"
            };
            format!(
                " └ {} {}",
                utc(sub.start).format(format),
                labelled(label, fields)
            )
        };
        let subs: &[SubWindow] = if self.breakdown {
            &self.sub_windows
        } else {
            &[]
        };

        let sampled = self.sampled();
        let mut lines = vec![self.header()];
        for &service in &services {
            let total = self.total.service(service);
            lines.push(labelled(
                service.label(),
                &service_fields(total, Detail::Full, sampled),
            ));
            let req = self.breakdown && !total.phases.is_empty();
            if req {
                lines.push(labelled("", &req_fields(service, &total.phases, sampled)));
            }
            for sub in subs {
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

        lines.push(labelled("net", &net_fields(&self.total)));
        for sub in subs {
            lines.push(sub_row(sub, "net", &net_fields(&sub.window)));
        }
        lines.push(labelled("sys", &sys_fields(&self.sys, Detail::Full)));
        for sub in subs {
            lines.push(sub_row(
                sub,
                "sys",
                &sys_fields(&sub.sys, Detail::SubWindow),
            ));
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
            self.spec.instance_id,
            start.format("%Y-%m-%d %H:%M:%S"),
            end.format(end_format),
            duration(length),
            if self.partial { ", partial" } else { "" },
            if self.sampled() {
                format!(" sample=1/{}", self.spec.sample_every)
            } else {
                String::new()
            },
        )
    }

    pub(crate) fn json(&self) -> String {
        let services = self.services();
        let report = JsonReport {
            instance_id: self.spec.instance_id.to_string(),
            start: rfc3339(self.start),
            end: rfc3339(self.end),
            partial: self.partial,
            sample_every: self.spec.sample_every,
            issues: self.issues.iter().map(|i| i.to_string()).collect(),
            window: JsonWindow::new(&services, &self.total, &self.sys),
            sub_windows: self
                .sub_windows
                .iter()
                .map(|sub| JsonSubWindow {
                    start: rfc3339(sub.start),
                    window: JsonWindow::new(&services, &sub.window, &sub.sys),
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

    #[cfg(test)]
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
    Full,
    SubWindow,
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

fn counts_field<K: Display>(out: &mut String, by_name: &[(K, u64)]) {
    let total: u64 = by_name.iter().map(|(_, n)| n).sum();
    out.push_str(&count(total));
    if total > 0 {
        let names: Vec<_> = by_name
            .iter()
            .map(|(name, n)| format!("{name}={}", count(*n)))
            .collect();
        let _ = write!(out, "({})", names.join(" "));
    }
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
    for (name, avg, max) in [
        ("proc", sys.process_cpu_avg(), sys.process_cpu_max()),
        ("host", sys.host_cpu_avg(), sys.host_cpu_max()),
    ] {
        if let Some(avg) = avg {
            let _ = write!(cpu, " {name} avg={}", percent(avg));
            if let Some(max) = max {
                let _ = write!(cpu, " max={}", percent(max));
            }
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

fn one_decimal(v: f64) -> String {
    let r = (v * 10.0).round() / 10.0;
    if r.fract() == 0.0 {
        format!("{r:.0}")
    } else {
        format!("{r:.1}")
    }
}

pub(crate) fn millis(d: Duration) -> String {
    let ms = d.as_secs_f64() * 1000.0;
    if ms < 9.95 {
        one_decimal(ms)
    } else {
        format!("{ms:.0}")
    }
}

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

pub(crate) fn count(n: u64) -> String {
    compact(n, 1000.0, &["", "k", "M", "G", "T"])
}

pub(crate) fn bytes(n: u64) -> String {
    compact(n, 1024.0, &["B", "KB", "MB", "GB", "TB"])
}

fn compact(n: u64, base: f64, units: &[&str]) -> String {
    let mut v = n as f64;
    let mut unit = 0;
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
    #[serde(flatten)]
    window: JsonWindow,
    sub_windows: Vec<JsonSubWindow>,
}

#[derive(Serialize)]
struct JsonSubWindow {
    start: String,
    #[serde(flatten)]
    window: JsonWindow,
}

#[derive(Serialize)]
struct JsonWindow {
    services: Vec<JsonService>,
    net: JsonNet,
    sys: JsonSys,
}

impl JsonWindow {
    fn new(services: &[StatsService], window: &WindowSnapshot, sys: &SysSummary) -> Self {
        Self {
            services: services
                .iter()
                .map(|s| JsonService::new(window.service(*s)))
                .collect(),
            net: JsonNet::new(window),
            sys: JsonSys::new(sys),
        }
    }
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
