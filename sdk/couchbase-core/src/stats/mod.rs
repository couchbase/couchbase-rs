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

//! Periodic stats collection (SDK-RFC 87).
//!
//! One [`StatsCollector`] per SDK instance, shared by the cluster agent and every bucket agent.
//! Counters are atomics, histograms are sharded mutexes (one lock per attempt), and errors take a
//! small mutex as they are rare. When disabled, every recording call is a single branch.
//!
//! The hot path writes to the current slot of a two-slot ring. At each sub-window boundary the
//! reporter calls [`StatsCollector::rotate_ending`], which switches recording to the other slot
//! and drains the old one into a [`WindowSnapshot`]. The wall clock is read only when rotating.

mod histogram;
pub mod phases;
mod report;
mod reporter;
pub(crate) mod request_scope;
mod sched_lag;
mod snapshot;
pub mod sys;

pub use phases::{time_phase, wait_timed, Phase, PhaseMaxes, RequestTimings};
pub use report::{BreakdownThresholds, PeriodicStatsReport};
pub use reporter::{
    PeriodicStatsCallback, PeriodicStatsConfig, PeriodicStatsHandle, PeriodicStatsMode, LOG_TARGET,
};
use snapshot::merge_counts;
pub use snapshot::{
    ConnectionSnapshot, LatencySnapshot, MaxAt, NetSnapshot, ServiceSnapshot, WindowSnapshot,
};

use crate::connection_outcome::ConnectFailureCategory;
use crate::retry::RetryReason;
use crate::service_type::ServiceType;
use histogram::{as_micros, lock, Padded, ShardedHistograms};
use std::fmt::{Display, Formatter};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// The services that get a stats line, labelled with the RFC 0067 service identifiers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StatsService {
    Kv,
    Query,
    Search,
    Analytics,
    /// Never produced by [`StatsService::from_service_type`]; kept so the labels match RFC 0067.
    Views,
    Management,
    Eventing,
}

impl StatsService {
    /// In output order.
    pub const ALL: [StatsService; 7] = [
        StatsService::Kv,
        StatsService::Query,
        StatsService::Search,
        StatsService::Analytics,
        StatsService::Views,
        StatsService::Management,
        StatsService::Eventing,
    ];

    pub(crate) const COUNT: usize = Self::ALL.len();

    /// Only KV counts planned closes: reqwest closes pooled connections out of sight, so under
    /// RFC 0087's escape clause for platform HTTP clients the HTTP lines leave `closed` out.
    pub fn counts_closes(self) -> bool {
        self == StatsService::Kv
    }

    fn index(self) -> usize {
        self as usize
    }

    /// Streaming services' attempts run to the end of the stream, and have a `stream` phase.
    pub fn is_streaming(self) -> bool {
        matches!(
            self,
            StatsService::Query
                | StatsService::Search
                | StatsService::Analytics
                | StatsService::Views
        )
    }

    /// The RFC 0067 service identifier.
    pub fn label(self) -> &'static str {
        match self {
            StatsService::Kv => "kv",
            StatsService::Query => "query",
            StatsService::Search => "search",
            StatsService::Analytics => "analytics",
            StatsService::Views => "views",
            StatsService::Management => "management",
            StatsService::Eventing => "eventing",
        }
    }

    pub fn from_service_type(service: ServiceType) -> Option<Self> {
        Some(match service {
            ServiceType::MEMD => StatsService::Kv,
            ServiceType::QUERY => StatsService::Query,
            ServiceType::SEARCH => StatsService::Search,
            ServiceType::ANALYTICS => StatsService::Analytics,
            ServiceType::MGMT => StatsService::Management,
            ServiceType::EVENTING => StatsService::Eventing,
            _ => return None,
        })
    }
}

impl Display for StatsService {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// A connection event, as counted on the `connect` and `disconnect` fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionEvent {
    /// Ready for operations.
    Connected,
    ConnectFailed(ConnectFailureCategory),
    /// Dropped without the SDK asking for it.
    UnexpectedDisconnect,
    /// Closed by the SDK. Only counted for KV.
    Closed,
}

const CONNECT_FAILURE_CATEGORIES: [ConnectFailureCategory; 7] = [
    ConnectFailureCategory::ConnectTimeout,
    ConnectFailureCategory::ConnectionRefused,
    ConnectFailureCategory::TlsFailure,
    ConnectFailureCategory::AuthenticationFailure,
    ConnectFailureCategory::BucketNotAccessible,
    ConnectFailureCategory::BucketNotOnNode,
    ConnectFailureCategory::Other,
];

fn connect_failure_index(c: ConnectFailureCategory) -> usize {
    match c {
        ConnectFailureCategory::ConnectTimeout => 0,
        ConnectFailureCategory::ConnectionRefused => 1,
        ConnectFailureCategory::TlsFailure => 2,
        ConnectFailureCategory::AuthenticationFailure => 3,
        ConnectFailureCategory::BucketNotAccessible => 4,
        ConnectFailureCategory::BucketNotOnNode => 5,
        ConnectFailureCategory::Other => 6,
    }
}

const RETRY_REASONS: [RetryReason; 19] = [
    RetryReason::KvNotMyVbucket,
    RetryReason::KvInvalidVbucketMap,
    RetryReason::KvTemporaryFailure,
    RetryReason::KvCollectionOutdated,
    RetryReason::KvErrorMapRetryIndicated,
    RetryReason::KvLocked,
    RetryReason::KvSyncWriteInProgress,
    RetryReason::KvSyncWriteRecommitInProgress,
    RetryReason::ServiceNotAvailable,
    RetryReason::SocketClosedWhileInFlight,
    RetryReason::SocketNotAvailable,
    RetryReason::QueryPreparedStatementFailure,
    RetryReason::QueryIndexNotFound,
    RetryReason::QueryErrorRetryable,
    RetryReason::SearchTooManyRequests,
    RetryReason::HttpSendRequestFailed,
    RetryReason::HttpResponseNotReceived,
    RetryReason::HttpConnectFailed,
    RetryReason::NotReady,
];

/// Exhaustive, so a new reason fails to compile until it gets a slot.
fn retry_reason_index(r: RetryReason) -> usize {
    match r {
        RetryReason::KvNotMyVbucket => 0,
        RetryReason::KvInvalidVbucketMap => 1,
        RetryReason::KvTemporaryFailure => 2,
        RetryReason::KvCollectionOutdated => 3,
        RetryReason::KvErrorMapRetryIndicated => 4,
        RetryReason::KvLocked => 5,
        RetryReason::KvSyncWriteInProgress => 6,
        RetryReason::KvSyncWriteRecommitInProgress => 7,
        RetryReason::ServiceNotAvailable => 8,
        RetryReason::SocketClosedWhileInFlight => 9,
        RetryReason::SocketNotAvailable => 10,
        RetryReason::QueryPreparedStatementFailure => 11,
        RetryReason::QueryIndexNotFound => 12,
        RetryReason::QueryErrorRetryable => 13,
        RetryReason::SearchTooManyRequests => 14,
        RetryReason::HttpSendRequestFailed => 15,
        RetryReason::HttpResponseNotReceived => 16,
        RetryReason::HttpConnectFailed => 17,
        RetryReason::NotReady => 18,
    }
}

/// A write that races a rotation lands in the retired slot after it was drained; the next
/// rotation drains that slot again before reusing it, so the write is reported a window late
/// rather than lost.
const RING: usize = 2;

fn as_nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// Writes only on a new peak, so the common case is a shared read.
#[inline]
fn raise(peak: &AtomicU64, value: u64) {
    if value > peak.load(Ordering::Relaxed) {
        peak.fetch_max(value, Ordering::Relaxed);
    }
}

/// Converts a monotonic instant to wall-clock time, given one moment read on both clocks.
fn to_wall(at: Instant, anchor: (Instant, SystemTime)) -> SystemTime {
    let (now, wall) = anchor;
    if at <= now {
        wall.checked_sub(now - at).unwrap_or(wall)
    } else {
        wall.checked_add(at - now).unwrap_or(wall)
    }
}

/// The largest value recorded and when it was first reached. Not a new max: one atomic load.
#[derive(Default)]
struct MaxTracker {
    /// The max in nanoseconds plus one; 0 when empty.
    fast: AtomicU64,
    slow: Mutex<Option<(u64, Instant)>>,
}

impl MaxTracker {
    fn record(&self, value: Duration, at: Instant) {
        let v = as_nanos(value).saturating_add(1);
        if v <= self.fast.load(Ordering::Relaxed) {
            return;
        }
        let mut slow = lock(&self.slow);
        // Strictly greater, so a tie keeps the earlier time.
        if slow.is_none_or(|(cur, _)| v > cur) {
            *slow = Some((v, at));
            self.fast.fetch_max(v, Ordering::Relaxed);
        }
    }

    fn drain(&self, anchor: (Instant, SystemTime)) -> Option<MaxAt> {
        let mut slow = lock(&self.slow);
        self.fast.store(0, Ordering::Relaxed);
        slow.take().map(|(v, at)| MaxAt {
            value: Duration::from_nanos(v - 1),
            at: to_wall(at, anchor),
        })
    }
}

/// The error name an operation the application cancelled is counted under (RFC 0058).
pub const CANCELLED_ERROR_NAME: &str = "RequestCanceled";

fn take(counter: &AtomicU64) -> u64 {
    counter.swap(0, Ordering::Relaxed)
}

/// Takes each counter, pairing the non-zero ones with their key.
fn take_non_zero<K: Copy>(keys: &[K], counters: &[AtomicU64]) -> Vec<(K, u64)> {
    keys.iter()
        .zip(counters)
        .map(|(k, c)| (*k, take(c)))
        .filter(|(_, n)| *n != 0)
        .collect()
}

#[derive(Default)]
struct ServiceSlot {
    /// Attempts are the application histogram's count plus the unsampled count, so there is no
    /// separate shared counter to contend on.
    histograms: ShardedHistograms,
    latency_max: MaxTracker,
    server_max: MaxTracker,
    errors: Mutex<Vec<(&'static str, u64)>>,
    /// Also counted in `errors`.
    cancellations: AtomicU64,
    connected: AtomicU64,
    connect_failed: [AtomicU64; CONNECT_FAILURE_CATEGORIES.len()],
    unexpected_disconnects: AtomicU64,
    closed: AtomicU64,
    /// Nanoseconds plus one; 0 when no request recorded the phase.
    phase_max: [AtomicU64; Phase::COUNT],
}

impl ServiceSlot {
    fn drain_into(&self, snap: &mut ServiceSnapshot, anchor: (Instant, SystemTime)) {
        let mut latency = LatencySnapshot::default();
        let mut server = LatencySnapshot::default();
        self.histograms
            .drain_into(&mut latency.histogram, &mut server.histogram);
        latency.max = self.latency_max.drain(anchor);
        server.max = self.server_max.drain(anchor);
        snap.attempts += latency.count() + self.histograms.take_unsampled();
        snap.latency.merge(&latency);
        snap.server_latency.merge(&server);

        {
            let mut errors = lock(&self.errors);
            merge_counts(&mut snap.errors, &errors);
            errors.clear();
            // Under the errors lock, as a cancellation adds to both together.
            snap.cancellations += take(&self.cancellations);
        }

        snap.connections.merge(&ConnectionSnapshot {
            connected: take(&self.connected),
            connect_failed: take_non_zero(&CONNECT_FAILURE_CATEGORIES, &self.connect_failed),
            unexpected_disconnects: take(&self.unexpected_disconnects),
            closed: take(&self.closed),
        });

        let mut phases = PhaseMaxes::default();
        for (i, max) in self.phase_max.iter().enumerate() {
            phases.0[i] = match take(max) {
                0 => None,
                v => Some(Duration::from_nanos(v - 1)),
            };
        }
        snap.phases.merge(&phases);
    }
}

#[derive(Default)]
struct Slot {
    services: [ServiceSlot; StatsService::COUNT],
    retries: [AtomicU64; RETRY_REASONS.len()],
    in_flight_peak: AtomicU64,
    retry_wait_peak: AtomicU64,
    sched_lag_max_ns: AtomicU64,
    write_buf_peak: AtomicU64,
}

impl Slot {
    fn drain_into(&self, snap: &mut WindowSnapshot, anchor: (Instant, SystemTime)) {
        for service in StatsService::ALL {
            self.services[service.index()].drain_into(snap.service_mut(service), anchor);
        }

        snap.net.merge(&NetSnapshot {
            retries: take_non_zero(&RETRY_REASONS, &self.retries),
            in_flight_peak: take(&self.in_flight_peak),
            retry_wait_peak: take(&self.retry_wait_peak),
            sched_lag_max: Duration::from_nanos(take(&self.sched_lag_max_ns)),
            write_buf_peak: take(&self.write_buf_peak),
        });
    }
}

#[derive(Clone, Copy)]
enum Gauge {
    InFlight,
    RetryWait,
}

/// Read on every recording call, written only by `set_enabled` and `rotate`.
#[derive(Default)]
struct ReadMostly {
    enabled: AtomicBool,
    current: AtomicUsize,
    /// RFC 0087 `sampleEvery`; at least 1.
    sample_every: AtomicU32,
    /// Keys this collector's per-thread sampling counts.
    id: u64,
}

static NEXT_COLLECTOR_ID: AtomicU64 = AtomicU64::new(1);

/// A collector's sampling rate, cheap to copy. Each collector counts its own requests, so
/// clusters with different rates don't share a count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sampler {
    collector: u64,
    every: u32,
}

impl Sampler {
    /// Times every request.
    pub const EVERY_REQUEST: Sampler = Sampler {
        collector: 0,
        every: 1,
    };

    /// Whether to time the `service` request starting now: every `every`th request on the
    /// service, counted per thread so it needs no shared counter. Counting per service keeps a
    /// quiet service from being crowded out by a busy one.
    #[inline]
    pub fn sample(&self, service: StatsService) -> bool {
        if self.every <= 1 {
            return true;
        }
        SAMPLE_TICKS
            .try_with(|ticks| {
                let Ok(mut ticks) = ticks.try_borrow_mut() else {
                    return true;
                };
                let i = match ticks.iter().position(|(id, _)| *id == self.collector) {
                    Some(i) => i,
                    None => {
                        if ticks.len() >= SAMPLERS_PER_THREAD {
                            ticks.remove(0);
                        }
                        ticks.push((self.collector, [0; StatsService::COUNT]));
                        ticks.len() - 1
                    }
                };
                let tick = &mut ticks[i].1[service.index()];
                *tick += 1;
                if *tick >= self.every {
                    *tick = 0;
                    true
                } else {
                    false
                }
            })
            .unwrap_or(true)
    }
}

/// Collectors whose sampling counts each thread keeps (the most recent).
const SAMPLERS_PER_THREAD: usize = 8;

thread_local! {
    static SAMPLE_TICKS: std::cell::RefCell<Vec<(u64, [u32; StatsService::COUNT])>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Written on every request.
#[derive(Default)]
struct Gauges {
    in_flight: AtomicU64,
    retry_waiting: AtomicU64,
    /// Bytes queued for or being written to connections.
    write_buf: AtomicU64,
    /// Open KV connections, counted as closed at shutdown.
    open_kv: AtomicU64,
    /// Connection events after shutdown are ignored.
    shut_down: AtomicBool,
}

/// Collects periodic stats for one SDK instance. See the [module docs](self).
pub struct StatsCollector {
    // Separate cache lines, so gauge updates don't invalidate the line every call reads.
    read_mostly: Padded<ReadMostly>,
    gauges: Padded<Gauges>,
    slots: [Slot; RING],
    /// When the current window opened. Also serialises rotations.
    window_start: Mutex<SystemTime>,
}

impl Default for StatsCollector {
    /// Disabled, so a path that misses the instance's collector records nothing.
    fn default() -> Self {
        Self::new(false)
    }
}

impl std::fmt::Debug for StatsCollector {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatsCollector")
            .field("enabled", &self.is_enabled())
            .finish_non_exhaustive()
    }
}

impl StatsCollector {
    pub fn new(enabled: bool) -> Self {
        Self {
            read_mostly: Padded(ReadMostly {
                enabled: AtomicBool::new(enabled),
                current: AtomicUsize::new(0),
                sample_every: AtomicU32::new(1),
                id: NEXT_COLLECTOR_ID.fetch_add(1, Ordering::Relaxed),
            }),
            gauges: Padded::default(),
            slots: Default::default(),
            window_start: Mutex::new(SystemTime::now()),
        }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.read_mostly.enabled.load(Ordering::Relaxed)
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.read_mostly.enabled.store(enabled, Ordering::Relaxed);
    }

    /// RFC 0087 `sampleEvery`; 0 is taken as 1. Counts stay exact; latencies and phases come
    /// from the timed requests.
    pub fn set_sample_every(&self, every: u32) {
        self.read_mostly
            .sample_every
            .store(every.max(1), Ordering::Relaxed);
    }

    pub fn sample_every(&self) -> u32 {
        self.read_mostly.sample_every.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn sample(&self, service: StatsService) -> bool {
        self.sampler().sample(service)
    }

    pub fn sampler(&self) -> Sampler {
        Sampler {
            collector: self.read_mostly.id,
            every: self.sample_every(),
        }
    }

    /// An attempt not timed because of sampling: adds to `n` only.
    #[inline]
    pub fn record_unsampled_attempt(&self, service: StatsService) {
        if !self.is_enabled() {
            return;
        }
        self.service_slot(service).histograms.record_unsampled();
    }

    #[inline]
    fn slot(&self) -> &Slot {
        // Relaxed: nothing non-atomic is published through the index.
        &self.slots[self.read_mostly.current.load(Ordering::Relaxed)]
    }

    #[inline]
    fn service_slot(&self, service: StatsService) -> &ServiceSlot {
        &self.slot().services[service.index()]
    }

    /// Records one timed attempt (one send and its response; for streaming services, to the end
    /// of the stream) that completed at `completed_at`. `server_duration` is KV's, if reported.
    #[inline]
    pub fn record_attempt_at(
        &self,
        service: StatsService,
        latency: Duration,
        server_duration: Option<Duration>,
        completed_at: Instant,
    ) {
        if !self.is_enabled() {
            return;
        }
        let s = self.service_slot(service);
        s.histograms
            .record(as_micros(latency), server_duration.map(as_micros));
        s.latency_max.record(latency, completed_at);
        if let Some(srv) = server_duration {
            s.server_max.record(srv, completed_at);
        }
    }

    /// Records one request's phase times (the `req` line) as it ends now. `completed` is false
    /// for a request whose future was dropped, which gets no `sdk` phase.
    #[inline]
    pub fn record_request_phases(
        &self,
        service: StatsService,
        timings: &RequestTimings,
        completed: bool,
    ) {
        if !self.is_enabled() {
            return;
        }
        self.record_request_phases_at(service, timings, completed, Instant::now());
    }

    pub fn record_request_phases_at(
        &self,
        service: StatsService,
        timings: &RequestTimings,
        completed: bool,
        now: Instant,
    ) {
        if !self.is_enabled() || !timings.is_sampled() {
            return;
        }
        let s = self.service_slot(service);
        let phases = timings.phases_at(now, completed, Phase::for_service(service));
        for (max, value) in s.phase_max.iter().zip(phases) {
            if let Some(d) = value {
                raise(max, as_nanos(d).saturating_add(1));
            }
        }
    }

    /// Records an error by its RFC 0058 name. Callers apply the RFC's exclusion list.
    pub fn record_error(&self, service: StatsService, name: &'static str) {
        if !self.is_enabled() {
            return;
        }
        self.add_error(self.service_slot(service), name, false);
    }

    /// Both under the errors lock, so a rotation never takes a cancellation's error without its
    /// cancellation, which would trip the errors trigger.
    fn add_error(&self, slot: &ServiceSlot, name: &'static str, cancelled: bool) {
        let mut errors = lock(&slot.errors);
        match errors.iter_mut().find(|(e, _)| *e == name) {
            Some((_, n)) => *n += 1,
            None => errors.push((name, 1)),
        }
        if cancelled {
            slot.cancellations.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// An operation whose future the application dropped. Counts as a [`CANCELLED_ERROR_NAME`]
    /// error, and towards the cancellations trigger rather than the errors one.
    pub fn record_cancellation(&self, service: StatsService) {
        if !self.is_enabled() {
            return;
        }
        self.add_error(self.service_slot(service), CANCELLED_ERROR_NAME, true);
    }

    #[inline]
    pub fn record_connection_event(&self, service: StatsService, event: ConnectionEvent) {
        if !self.is_enabled() || self.gauges.shut_down.load(Ordering::Relaxed) {
            return;
        }
        if service == StatsService::Kv {
            let open = &self.gauges.open_kv;
            match event {
                ConnectionEvent::Connected => {
                    open.fetch_add(1, Ordering::Relaxed);
                }
                ConnectionEvent::UnexpectedDisconnect | ConnectionEvent::Closed => {
                    // Saturating, for one ending as shutdown counts it: counted once, there.
                    let mut n = open.load(Ordering::Relaxed);
                    while n > 0 {
                        match open.compare_exchange_weak(
                            n,
                            n - 1,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        ) {
                            Ok(_) => break,
                            Err(current) => n = current,
                        }
                    }
                }
                ConnectionEvent::ConnectFailed(_) => {}
            }
        }
        let s = self.service_slot(service);
        let counter = match event {
            ConnectionEvent::Connected => &s.connected,
            ConnectionEvent::ConnectFailed(c) => &s.connect_failed[connect_failure_index(c)],
            ConnectionEvent::UnexpectedDisconnect => &s.unexpected_disconnects,
            ConnectionEvent::Closed => &s.closed,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Just before the final interval: counts the open KV connections as closed (RFC 0087: once
    /// the SDK decides to close a connection, it counts as closed), as they end too late to be
    /// reported. Later connection events are ignored.
    pub fn count_open_kv_closed_for_shutdown(&self) {
        if !self.is_enabled() || self.gauges.shut_down.swap(true, Ordering::Relaxed) {
            return;
        }
        let open = self.gauges.open_kv.swap(0, Ordering::Relaxed);
        self.service_slot(StatsService::Kv)
            .closed
            .fetch_add(open, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_retry(&self, reason: RetryReason) {
        if !self.is_enabled() {
            return;
        }
        self.slot().retries[retry_reason_index(reason)].fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_sched_lag(&self, lag: Duration) {
        if !self.is_enabled() {
            return;
        }
        raise(&self.slot().sched_lag_max_ns, as_nanos(lag));
    }

    /// Counts `bytes` as buffered for writing (`write_buf`) until the guard drops.
    #[inline]
    pub fn write_buf(&self, bytes: u64) -> WriteBufGuard<'_> {
        if !self.is_enabled() {
            return WriteBufGuard { held: None };
        }
        let gauge = &self.gauges.write_buf;
        let value = gauge.fetch_add(bytes, Ordering::Relaxed) + bytes;
        raise(&self.slot().write_buf_peak, value);
        WriteBufGuard {
            held: Some((gauge, bytes)),
        }
    }

    /// Counts a request as in flight until the guard drops.
    #[inline]
    pub fn in_flight(&self) -> GaugeGuard<'_> {
        self.guard(Gauge::InFlight)
    }

    /// Counts a request as waiting on a retry backoff until the guard drops.
    #[inline]
    pub fn retry_wait(&self) -> GaugeGuard<'_> {
        self.guard(Gauge::RetryWait)
    }

    /// As [`in_flight`](Self::in_flight), for holders that must be `'static`.
    pub fn in_flight_owned(self: &Arc<Self>) -> OwnedGaugeGuard {
        OwnedGaugeGuard {
            held: self.enter(Gauge::InFlight).then(|| self.clone()),
        }
    }

    #[inline]
    fn guard(&self, gauge: Gauge) -> GaugeGuard<'_> {
        GaugeGuard {
            held: self.enter(gauge).then(|| self.gauge(gauge)),
        }
    }

    fn gauge(&self, gauge: Gauge) -> &AtomicU64 {
        match gauge {
            Gauge::InFlight => &self.gauges.in_flight,
            Gauge::RetryWait => &self.gauges.retry_waiting,
        }
    }

    fn peak(slot: &Slot, gauge: Gauge) -> &AtomicU64 {
        match gauge {
            Gauge::InFlight => &slot.in_flight_peak,
            Gauge::RetryWait => &slot.retry_wait_peak,
        }
    }

    /// Increments the gauge and raises the window's peak. Returns whether the guard must
    /// decrement.
    #[inline]
    fn enter(&self, gauge: Gauge) -> bool {
        if !self.is_enabled() {
            return false;
        }
        let value = self.gauge(gauge).fetch_add(1, Ordering::Relaxed) + 1;
        raise(Self::peak(self.slot(), gauge), value);
        true
    }

    /// Closes the current window and opens the next, returning the closed window's stats.
    pub fn rotate(&self) -> WindowSnapshot {
        self.rotate_at(Instant::now(), SystemTime::now())
    }

    /// As [`rotate`](Self::rotate), with the current time read on both clocks. If the wall clock
    /// stepped back, `end` can be before `start`.
    pub fn rotate_at(&self, now: Instant, wall: SystemTime) -> WindowSnapshot {
        self.rotate_ending((now, wall), wall)
    }

    /// As [`rotate_at`](Self::rotate_at), but the window ends at `wall`, which may be a boundary
    /// the reporter woke up after. `now` places the maxes on the wall clock.
    pub fn rotate_ending(&self, now: (Instant, SystemTime), wall: SystemTime) -> WindowSnapshot {
        let mut start = lock(&self.window_start);
        let current = self.read_mostly.current.load(Ordering::Relaxed);
        let next = (current + 1) % RING;
        let mut snap = WindowSnapshot::empty(*start, wall);

        // Anything in `next` arrived just after it was drained at the previous rotation.
        self.slots[next].drain_into(&mut snap, now);
        self.read_mostly.current.store(next, Ordering::Relaxed);
        // A gauge held across the boundary counts towards the new window's peak.
        for gauge in [Gauge::InFlight, Gauge::RetryWait] {
            let value = self.gauge(gauge).load(Ordering::Relaxed);
            Self::peak(&self.slots[next], gauge).fetch_max(value, Ordering::Relaxed);
        }
        let write_buf = self.gauges.write_buf.load(Ordering::Relaxed);
        self.slots[next]
            .write_buf_peak
            .fetch_max(write_buf, Ordering::Relaxed);
        self.slots[current].drain_into(&mut snap, now);

        *start = wall;
        snap
    }
}

/// Holds a gauge up until dropped. Inert if the collector was disabled when it was taken.
#[must_use = "the gauge is decremented when the guard drops"]
pub struct GaugeGuard<'a> {
    held: Option<&'a AtomicU64>,
}

impl Drop for GaugeGuard<'_> {
    fn drop(&mut self) {
        if let Some(g) = self.held {
            g.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Holds bytes in the `write_buf` gauge until dropped.
#[must_use = "the bytes are released when the guard drops"]
pub struct WriteBufGuard<'a> {
    held: Option<(&'a AtomicU64, u64)>,
}

impl Drop for WriteBufGuard<'_> {
    fn drop(&mut self) {
        if let Some((g, bytes)) = self.held {
            g.fetch_sub(bytes, Ordering::Relaxed);
        }
    }
}

/// An in-flight [`GaugeGuard`] that owns a reference to the collector.
#[must_use = "the gauge is decremented when the guard drops"]
pub struct OwnedGaugeGuard {
    held: Option<Arc<StatsCollector>>,
}

impl Drop for OwnedGaugeGuard {
    fn drop(&mut self) {
        if let Some(stats) = &self.held {
            stats.gauges.in_flight.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests;
