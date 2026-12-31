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

use super::*;
use std::sync::Arc;

fn t0() -> (Instant, SystemTime) {
    (
        Instant::now(),
        SystemTime::now() + Duration::from_secs(3600),
    )
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn within_one_percent(actual: Duration, expected: Duration) -> bool {
    let a = actual.as_micros() as f64;
    let e = expected.as_micros() as f64;
    (a - e).abs() <= e * 0.01
}

#[test]
fn slots_match_their_lists() {
    for (i, r) in RETRY_REASONS.iter().enumerate() {
        assert_eq!(retry_reason_index(*r), i, "{r}");
    }
    for (i, c) in CONNECT_FAILURE_CATEGORIES.iter().enumerate() {
        assert_eq!(connect_failure_index(*c), i, "{c}");
    }
}

#[test]
fn attempts_and_latencies_are_snapshotted() {
    let stats = StatsCollector::new(true);
    for i in 1..=100 {
        let srv = Duration::from_micros(i * 10);
        stats.record_attempt_at(StatsService::Kv, ms(i), Some(srv), Instant::now());
    }
    stats.record_attempt_at(StatsService::Query, ms(12), None, Instant::now());

    let snap = stats.rotate();
    let kv = snap.service(StatsService::Kv);
    assert_eq!(kv.attempts, 100);
    assert!(within_one_percent(kv.latency.p50().unwrap(), ms(50)));
    assert!(within_one_percent(kv.latency.p99().unwrap(), ms(99)));
    assert_eq!(kv.latency.max().unwrap().value, ms(100));
    assert_eq!(kv.server_latency.count(), 100);
    let srv_p50 = kv.server_latency.p50().unwrap();
    assert!(within_one_percent(srv_p50, Duration::from_micros(500)));
    assert_eq!(kv.server_latency.max().unwrap().value, ms(1));

    let query = snap.service(StatsService::Query);
    assert_eq!(query.attempts, 1);
    assert_eq!(query.server_latency.max(), None);
    let active: Vec<_> = snap.active_services().map(|s| s.service).collect();
    assert_eq!(active, [StatsService::Kv, StatsService::Query]);
}

#[test]
fn rotation_puts_counts_in_the_right_window_and_clears_old_slots() {
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();
    for window in 1..=(RING as u64 * 3 + 1) {
        for _ in 0..window {
            stats.record_attempt_at(StatsService::Search, ms(window), None, Instant::now());
            stats.record_retry(RetryReason::KvLocked);
        }
        stats.record_error(StatsService::Search, "UnambiguousTimeout");
        let end = wall + Duration::from_secs(60 * window);
        let snap = stats.rotate_at(now, end);
        if window > 1 {
            assert_eq!(snap.start, end - Duration::from_secs(60));
        }
        assert_eq!(snap.end, end);
        let search = snap.service(StatsService::Search);
        assert_eq!(search.attempts, window, "window {window}");
        assert_eq!(search.latency.count(), window);
        assert_eq!(search.latency.max().unwrap().value, ms(window));
        assert_eq!(search.errors, vec![("UnambiguousTimeout", 1)]);
        assert_eq!(snap.net.retries, vec![(RetryReason::KvLocked, window)]);
    }

    let snap = stats.rotate_at(now, wall + Duration::from_secs(3600));
    assert_eq!(snap.active_services().count(), 0);
    assert!(snap.net.retries.is_empty());
    assert_eq!(snap.service(StatsService::Search).latency.count(), 0);
}

#[test]
fn a_write_racing_a_rotation_is_reported_in_the_next_window() {
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();
    let retired = stats.read_mostly.current.load(Ordering::Relaxed);
    let _ = stats.rotate_at(now, wall);
    stats.slots[retired].services[StatsService::Kv.index()]
        .histograms
        .record_in_shard(0, 1000, None);
    stats.record_attempt_at(StatsService::Kv, ms(1), None, Instant::now());
    let snap = stats.rotate_at(now, wall + Duration::from_secs(60));
    assert_eq!(snap.service(StatsService::Kv).attempts, 2);
}

#[test]
fn max_keeps_the_time_it_was_first_reached() {
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();
    stats.record_attempt_at(StatsService::Kv, ms(5), Some(ms(1)), now);
    stats.record_attempt_at(StatsService::Kv, ms(9), Some(ms(2)), now + ms(1000));
    stats.record_attempt_at(StatsService::Kv, ms(9), Some(ms(2)), now + ms(2000));
    stats.record_attempt_at(StatsService::Kv, ms(3), Some(ms(1)), now + ms(3000));

    // Rotating late, after the boundary the window ends at.
    let snap = stats.rotate_ending((now + ms(10_000), wall + ms(5000)), wall);
    assert_eq!(snap.end, wall);
    let kv = snap.service(StatsService::Kv);
    let max = kv.latency.max().unwrap();
    assert_eq!(max.value, ms(9));
    assert_eq!(max.at, wall - ms(4000));
    let srv_max = kv.server_latency.max().unwrap();
    assert_eq!(srv_max.value, ms(2));
    assert_eq!(srv_max.at, wall - ms(4000));

    for latency in [Duration::ZERO, Duration::from_nanos(123_456_789)] {
        stats.record_attempt_at(StatsService::Kv, latency, None, Instant::now());
        let snap = stats.rotate();
        assert_eq!(
            snap.service(StatsService::Kv).latency.max().unwrap().value,
            latency
        );
    }
}

#[test]
fn gauges_track_peaks_including_across_a_rotation() {
    let stats = StatsCollector::new(true);
    let peaks = || {
        let net = stats.rotate().net;
        (net.in_flight_peak, net.retry_wait_peak)
    };
    let held = (stats.in_flight(), stats.in_flight(), stats.retry_wait());
    drop(stats.in_flight());
    assert_eq!(peaks(), (3, 1));
    assert_eq!(peaks(), (2, 1));
    drop(held);
    assert_eq!(peaks(), (2, 1));
    assert_eq!(peaks(), (0, 0));
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
}

#[test]
fn net_maxes() {
    let stats = StatsCollector::new(true);
    stats.record_sched_lag(ms(3));
    stats.record_sched_lag(ms(1));
    let a = stats.write_buf(100);
    {
        let _b = stats.write_buf(60);
    }
    let snap = stats.rotate();
    assert_eq!(snap.net.sched_lag_max, ms(3));
    assert_eq!(snap.net.write_buf_peak, 160);
    let snap = stats.rotate();
    assert_eq!(snap.net.sched_lag_max, Duration::ZERO);
    assert_eq!(snap.net.write_buf_peak, 100);
    drop(a);
    assert_eq!(stats.gauges.write_buf.load(Ordering::Relaxed), 0);
    assert_eq!(stats.rotate().net.write_buf_peak, 100);
    assert_eq!(stats.rotate().net.write_buf_peak, 0);
}

#[test]
fn connection_events_are_counted_by_category() {
    use ConnectFailureCategory::{ConnectTimeout, ConnectionRefused};
    let stats = StatsCollector::new(true);
    let kv = StatsService::Kv;
    for event in [
        ConnectionEvent::Connected,
        ConnectionEvent::ConnectFailed(ConnectionRefused),
        ConnectionEvent::ConnectFailed(ConnectTimeout),
        ConnectionEvent::ConnectFailed(ConnectTimeout),
        ConnectionEvent::UnexpectedDisconnect,
    ] {
        stats.record_connection_event(kv, event);
    }
    stats.record_connection_event(StatsService::Query, ConnectionEvent::Closed);

    let snap = stats.rotate();
    let c = &snap.service(kv).connections;
    let expected = vec![(ConnectTimeout, 2), (ConnectionRefused, 1)];
    assert_eq!((c.connected, &c.connect_failed), (1, &expected));
    assert_eq!((c.unexpected_disconnects, c.closed), (1, 0));
    let q = &snap.service(StatsService::Query);
    assert_eq!((q.connections.closed, q.attempts), (1, 0));
    assert!(q.has_activity());
}

#[test]
fn disabled_records_nothing() {
    let stats = StatsCollector::new(false);
    assert!(!stats.is_enabled());
    stats.record_attempt_at(StatsService::Kv, ms(1), Some(ms(1)), Instant::now());
    stats.record_error(StatsService::Kv, "RequestCanceled");
    stats.record_cancellation(StatsService::Kv);
    stats.record_connection_event(StatsService::Kv, ConnectionEvent::Connected);
    stats.record_retry(RetryReason::KvLocked);
    stats.record_sched_lag(ms(5));
    let b = stats.write_buf(5);
    let g = stats.in_flight();
    let w = stats.retry_wait();
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);

    let snap = stats.rotate();
    assert_eq!(snap.active_services().count(), 0);
    assert_eq!(snap.net, NetSnapshot::default());

    // A guard taken while enabled is released after disabling.
    stats.set_enabled(true);
    let enabled = stats.in_flight();
    drop((g, w, b));
    assert_eq!(stats.gauges.retry_waiting.load(Ordering::Relaxed), 0);
    assert_eq!(stats.gauges.write_buf.load(Ordering::Relaxed), 0);
    stats.set_enabled(false);
    drop(enabled);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
}

#[test]
fn concurrent_recording_across_rotations_loses_nothing() {
    const THREADS: u64 = 8;
    const PER_THREAD: u64 = 20_000;
    let stats = Arc::new(StatsCollector::new(true));
    let ready = Arc::new(std::sync::Barrier::new(THREADS as usize + 1));
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let (stats, ready) = (stats.clone(), ready.clone());
            std::thread::spawn(move || {
                let _held = stats.in_flight();
                ready.wait();
                for i in 0..PER_THREAD {
                    let latency = match (t, i) {
                        (3, 100) => ms(900),
                        _ => Duration::from_micros(50 + i % 100),
                    };
                    let srv = Some(Duration::from_micros(5));
                    stats.record_attempt_at(StatsService::Kv, latency, srv, Instant::now());
                    if i % 1000 == 0 {
                        stats.record_error(StatsService::Kv, "RequestCanceled");
                    }
                }
            })
        })
        .collect();
    ready.wait();

    let mut interval = stats.rotate();
    while !handles.iter().all(|h| h.is_finished()) {
        interval.merge(&stats.rotate());
    }
    handles.into_iter().for_each(|h| h.join().unwrap());
    for _ in 0..RING {
        interval.merge(&stats.rotate());
    }
    let kv = interval.service(StatsService::Kv);
    let total = THREADS * PER_THREAD;
    assert_eq!(kv.attempts, total);
    assert_eq!(kv.server_latency.count(), total);
    assert_eq!(kv.latency.max().unwrap().value, ms(900));
    assert_eq!(kv.errors, vec![("RequestCanceled", total / 1000)]);
    assert_eq!(interval.net.in_flight_peak, THREADS);
}

#[test]
fn percentiles_never_exceed_the_exact_max() {
    let stats = StatsCollector::new(true);
    let just_over_a_bucket = Duration::from_micros(1001);
    for _ in 0..100 {
        let srv = Some(just_over_a_bucket);
        stats.record_attempt_at(StatsService::Kv, just_over_a_bucket, srv, Instant::now());
    }
    let over_trackable = Duration::from_secs(5000);
    stats.record_attempt_at(StatsService::Query, over_trackable, None, Instant::now());
    let snap = stats.rotate();
    let kv = snap.service(StatsService::Kv);
    for latency in [&kv.latency, &kv.server_latency] {
        assert_eq!(latency.percentile(1.0), Some(just_over_a_bucket));
    }
    let query = &snap.service(StatsService::Query).latency;
    assert!(query.percentile(1.0).unwrap() <= over_trackable);
}

#[test]
fn sub_windows_merge_into_an_interval() {
    use ConnectFailureCategory::{ConnectTimeout, Other};
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();

    stats.record_attempt_at(StatsService::Kv, ms(10), Some(ms(1)), now);
    stats.record_error(StatsService::Kv, "RequestCanceled");
    stats.record_connection_event(StatsService::Kv, ConnectionEvent::ConnectFailed(Other));
    stats.record_retry(RetryReason::NotReady);
    let in_flight = (stats.in_flight(), stats.in_flight());
    let first = stats.rotate_at(now + ms(60_000), wall + ms(60_000));
    drop(in_flight);

    stats.record_attempt_at(StatsService::Kv, ms(30), None, now + ms(70_000));
    stats.record_attempt_at(StatsService::Kv, ms(30), None, now + ms(80_000));
    stats.record_error(StatsService::Kv, "UnambiguousTimeout");
    stats.record_error(StatsService::Kv, "RequestCanceled");
    let failed = ConnectionEvent::ConnectFailed(ConnectTimeout);
    stats.record_connection_event(StatsService::Kv, failed);
    stats.record_retry(RetryReason::KvLocked);
    stats.record_retry(RetryReason::NotReady);
    let second = stats.rotate_at(now + ms(120_000), wall + ms(120_000));

    let mut interval = first.clone();
    interval.merge(&second);
    assert_eq!((interval.start, interval.end), (first.start, second.end));
    let kv = interval.service(StatsService::Kv);
    assert_eq!(kv.attempts, 3);
    assert_eq!(kv.server_latency.count(), 1);
    let max = kv.latency.max().unwrap();
    assert_eq!((max.value, max.at), (ms(30), wall + ms(70_000)));
    let errors = vec![("RequestCanceled", 2), ("UnambiguousTimeout", 1)];
    assert_eq!(kv.errors, errors);
    // Sorted by category and reason, not by arrival.
    let connect_failed = vec![(ConnectTimeout, 1), (Other, 1)];
    assert_eq!(kv.connections.connect_failed, connect_failed);
    let retries = vec![(RetryReason::KvLocked, 1), (RetryReason::NotReady, 2)];
    assert_eq!(interval.net.retries, retries);
    assert_eq!(interval.net.in_flight_peak, 2);
}
