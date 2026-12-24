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

/// A moment on both clocks, the wall time an hour ahead so it is after the first window opened.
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
fn retry_reason_slots_match_the_reason_list() {
    for (i, r) in RETRY_REASONS.iter().enumerate() {
        assert_eq!(retry_reason_index(*r), i, "{r}");
    }
}

#[test]
fn connect_failure_slots_match_the_category_list() {
    for (i, c) in CONNECT_FAILURE_CATEGORIES.iter().enumerate() {
        assert_eq!(connect_failure_index(*c), i, "{c}");
    }
}

#[test]
fn service_labels_and_mapping() {
    let labels: Vec<_> = StatsService::ALL.iter().map(|s| s.label()).collect();
    assert_eq!(
        labels,
        [
            "kv",
            "query",
            "search",
            "analytics",
            "views",
            "management",
            "eventing"
        ]
    );
    for (i, s) in StatsService::ALL.iter().enumerate() {
        assert_eq!(s.index(), i);
    }
    assert_eq!(
        StatsService::from_service_type(ServiceType::MEMD),
        Some(StatsService::Kv)
    );
    assert_eq!(
        StatsService::from_service_type(ServiceType::MGMT),
        Some(StatsService::Management)
    );
    assert_eq!(
        StatsService::from_service_type(ServiceType::QUERY),
        Some(StatsService::Query)
    );
}

#[test]
fn attempts_and_latencies_are_snapshotted() {
    let stats = StatsCollector::new(true);
    for i in 1..=100 {
        stats.record_attempt_at(
            StatsService::Kv,
            ms(i),
            Some(Duration::from_micros(i * 10)),
            Instant::now(),
        );
    }
    stats.record_attempt_at(StatsService::Query, ms(12), None, Instant::now());

    let (now, wall) = t0();
    let snap = stats.rotate_at(now, wall);
    assert_eq!(snap.end, wall);

    let kv = snap.service(StatsService::Kv);
    assert_eq!(kv.attempts, 100);
    assert_eq!(kv.latency.count(), 100);
    assert!(within_one_percent(kv.latency.p50().unwrap(), ms(50)));
    assert!(within_one_percent(kv.latency.p99().unwrap(), ms(99)));
    assert_eq!(kv.latency.max().unwrap().value, ms(100));
    assert_eq!(kv.server_latency.count(), 100);
    assert!(within_one_percent(
        kv.server_latency.p50().unwrap(),
        Duration::from_micros(500)
    ));
    assert_eq!(
        kv.server_latency.max().unwrap().value,
        Duration::from_micros(1000)
    );

    let query = snap.service(StatsService::Query);
    assert_eq!(query.attempts, 1);
    // No server duration reported: the reporter shows `-`.
    assert_eq!(query.server_latency.p50(), None);
    assert_eq!(query.server_latency.max(), None);

    let active: Vec<_> = snap.active_services().map(|s| s.service).collect();
    assert_eq!(active, [StatsService::Kv, StatsService::Query]);
}

#[test]
fn rotation_puts_counts_in_the_right_window_and_clears_old_slots() {
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();
    // More rotations than ring slots, so the ring wraps several times.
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

    // An idle window after all that is empty.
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
    // Simulate a writer that read the slot index before the rotation.
    stats.slots[retired].services[StatsService::Kv.index()]
        .histograms
        .record_in_shard(0, 1000, None);
    stats.record_attempt_at(StatsService::Kv, ms(1), None, Instant::now());
    let snap = stats.rotate_at(now, wall + Duration::from_secs(60));
    assert_eq!(snap.service(StatsService::Kv).attempts, 2);
}

#[test]
fn a_late_rotation_still_places_the_max_at_its_time() {
    // Woken 5s after the boundary: the window ends at the boundary, the max is placed by now.
    let stats = StatsCollector::new(true);
    let (now, boundary) = t0();
    stats.record_attempt_at(StatsService::Kv, ms(9), None, now);
    let snap = stats.rotate_ending((now + ms(5000), boundary + ms(5000)), boundary);
    assert_eq!(snap.end, boundary);
    let max = snap.service(StatsService::Kv).latency.max().unwrap();
    assert_eq!(max.at, boundary);
}

#[test]
fn max_keeps_the_time_it_was_first_reached() {
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();
    let base = now;
    stats.record_attempt_at(StatsService::Kv, ms(5), Some(ms(1)), base);
    stats.record_attempt_at(StatsService::Kv, ms(9), Some(ms(2)), base + ms(1000));
    // A tie later does not move the time.
    stats.record_attempt_at(StatsService::Kv, ms(9), Some(ms(2)), base + ms(2000));
    stats.record_attempt_at(StatsService::Kv, ms(3), Some(ms(1)), base + ms(3000));

    let snap = stats.rotate_at(base + ms(10_000), wall);
    let kv = snap.service(StatsService::Kv);
    let max = kv.latency.max().unwrap();
    assert_eq!(max.value, ms(9));
    assert_eq!(max.at, wall - ms(9000));
    let srv_max = kv.server_latency.max().unwrap();
    assert_eq!(srv_max.value, ms(2));
    assert_eq!(srv_max.at, wall - ms(9000));

    // The max is exact, not rounded by the histogram.
    stats.record_attempt_at(
        StatsService::Kv,
        Duration::from_nanos(123_456_789),
        None,
        Instant::now(),
    );
    let snap = stats.rotate();
    assert_eq!(
        snap.service(StatsService::Kv).latency.max().unwrap().value,
        Duration::from_nanos(123_456_789)
    );
}

#[test]
fn a_zero_latency_still_sets_a_max() {
    let stats = StatsCollector::new(true);
    stats.record_attempt_at(StatsService::Kv, Duration::ZERO, None, Instant::now());
    let snap = stats.rotate();
    let kv = snap.service(StatsService::Kv);
    assert_eq!(kv.latency.max().unwrap().value, Duration::ZERO);
    assert_eq!(kv.latency.count(), 1);
}

#[test]
fn gauges_track_peaks_including_across_a_rotation() {
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();

    let a = stats.in_flight();
    let b = stats.in_flight();
    let c = stats.in_flight();
    drop(c);
    let w = stats.retry_wait();
    let snap = stats.rotate_at(now, wall);
    assert_eq!(snap.net.in_flight_peak, 3);
    assert_eq!(snap.net.retry_wait_peak, 1);

    // Two requests and one backoff are still held as the next window opens.
    let snap = stats.rotate_at(now, wall + ms(60_000));
    assert_eq!(snap.net.in_flight_peak, 2);
    assert_eq!(snap.net.retry_wait_peak, 1);

    drop(a);
    drop(b);
    drop(w);
    let snap = stats.rotate_at(now, wall + ms(120_000));
    // Still 2 and 1: they were held when the window opened.
    assert_eq!(snap.net.in_flight_peak, 2);
    assert_eq!(snap.net.retry_wait_peak, 1);

    let snap = stats.rotate_at(now, wall + ms(180_000));
    assert_eq!(snap.net.in_flight_peak, 0);
    assert_eq!(snap.net.retry_wait_peak, 0);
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
    // Bytes still buffered across the boundary count towards the next window's peak.
    let snap = stats.rotate();
    assert_eq!(snap.net.sched_lag_max, Duration::ZERO);
    assert_eq!(snap.net.write_buf_peak, 100);
    drop(a);
    assert_eq!(stats.gauges.write_buf.load(Ordering::Relaxed), 0);
    // It was still held when this window opened.
    assert_eq!(stats.rotate().net.write_buf_peak, 100);
    assert_eq!(stats.rotate().net.write_buf_peak, 0);
}

#[test]
fn connection_events_are_counted_by_category() {
    let stats = StatsCollector::new(true);
    let kv = StatsService::Kv;
    stats.record_connection_event(kv, ConnectionEvent::Connected);
    stats.record_connection_event(
        kv,
        ConnectionEvent::ConnectFailed(ConnectFailureCategory::ConnectionRefused),
    );
    for _ in 0..2 {
        stats.record_connection_event(
            kv,
            ConnectionEvent::ConnectFailed(ConnectFailureCategory::ConnectTimeout),
        );
    }
    stats.record_connection_event(kv, ConnectionEvent::UnexpectedDisconnect);
    stats.record_connection_event(StatsService::Query, ConnectionEvent::Closed);

    let snap = stats.rotate();
    let c = &snap.service(kv).connections;
    assert_eq!(c.connected, 1);
    assert_eq!(
        c.connect_failed,
        vec![
            (ConnectFailureCategory::ConnectTimeout, 2),
            (ConnectFailureCategory::ConnectionRefused, 1)
        ]
    );
    assert_eq!(c.connect_failed_total(), 3);
    assert_eq!(c.unexpected_disconnects, 1);
    assert_eq!(c.closed, 0);

    let q = &snap.service(StatsService::Query);
    assert_eq!(q.connections.closed, 1);
    // Connection activity alone gives a service a line.
    assert!(q.has_activity());
    assert_eq!(q.attempts, 0);
}

#[test]
fn errors_are_counted_by_name() {
    let stats = StatsCollector::new(true);
    stats.record_error(StatsService::Kv, "UnambiguousTimeout");
    stats.record_error(StatsService::Kv, "RequestCanceled");
    stats.record_error(StatsService::Kv, "UnambiguousTimeout");
    let snap = stats.rotate();
    let kv = snap.service(StatsService::Kv);
    assert_eq!(
        kv.errors,
        vec![("UnambiguousTimeout", 2), ("RequestCanceled", 1)]
    );
    assert_eq!(kv.error_count(), 3);
}

#[test]
fn disabled_records_nothing() {
    let stats = StatsCollector::new(false);
    assert!(!stats.is_enabled());
    stats.record_attempt_at(StatsService::Kv, ms(1), Some(ms(1)), Instant::now());
    stats.record_error(StatsService::Kv, "RequestCanceled");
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

    // A guard taken while disabled stays inert after enabling.
    stats.set_enabled(true);
    drop(g);
    drop(w);
    drop(b);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
    assert_eq!(stats.gauges.retry_waiting.load(Ordering::Relaxed), 0);
    assert_eq!(stats.gauges.write_buf.load(Ordering::Relaxed), 0);
}

#[test]
fn a_guard_taken_while_enabled_is_released_after_disabling() {
    let stats = StatsCollector::new(true);
    let g = stats.in_flight();
    stats.set_enabled(false);
    drop(g);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
}

#[test]
fn concurrent_recording_sums_correctly() {
    const THREADS: u64 = 16;
    const PER_THREAD: u64 = 5_000;
    let stats = Arc::new(StatsCollector::new(true));
    let barrier = Arc::new(std::sync::Barrier::new(THREADS as usize));
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let stats = stats.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                {
                    let _g = stats.in_flight();
                    barrier.wait();
                }
                for i in 0..PER_THREAD {
                    let _g = stats.in_flight();
                    stats.record_attempt_at(
                        StatsService::Kv,
                        Duration::from_micros(100 + t),
                        Some(Duration::from_micros(10)),
                        Instant::now(),
                    );
                    stats.record_retry(RetryReason::KvNotMyVbucket);
                    if i % 100 == 0 {
                        stats.record_error(StatsService::Kv, "AmbiguousTimeout");
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }

    let snap = stats.rotate();
    let kv = snap.service(StatsService::Kv);
    let total = THREADS * PER_THREAD;
    assert_eq!(kv.attempts, total);
    assert_eq!(kv.latency.count(), total);
    assert_eq!(kv.server_latency.count(), total);
    assert_eq!(
        kv.errors,
        vec![("AmbiguousTimeout", THREADS * PER_THREAD / 100)]
    );
    assert_eq!(snap.net.retries, vec![(RetryReason::KvNotMyVbucket, total)]);
    assert_eq!(
        kv.latency.max().unwrap().value,
        Duration::from_micros(100 + THREADS - 1)
    );
    // Every thread held a guard at the barrier together.
    assert_eq!(snap.net.in_flight_peak, THREADS);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
}

#[test]
fn concurrent_recording_across_rotations_loses_nothing() {
    const THREADS: u64 = 8;
    const PER_THREAD: u64 = 20_000;
    let stats = Arc::new(StatsCollector::new(true));
    // Every recording thread holds a guard throughout, so every window's in-flight peak is at
    // least the number of threads still running, and never more than THREADS.
    let ready = Arc::new(std::sync::Barrier::new(THREADS as usize + 1));
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let stats = stats.clone();
            let ready = ready.clone();
            std::thread::spawn(move || {
                let _held = stats.in_flight();
                ready.wait();
                for i in 0..PER_THREAD {
                    // One thread records a single, unique max.
                    let latency = if t == 3 && i == PER_THREAD / 2 {
                        ms(900)
                    } else {
                        Duration::from_micros(50 + (i % 100))
                    };
                    stats.record_attempt_at(
                        StatsService::Kv,
                        latency,
                        Some(Duration::from_micros(5)),
                        Instant::now(),
                    );
                    if i % 1000 == 0 {
                        stats.record_error(StatsService::Kv, "RequestCanceled");
                    }
                }
            })
        })
        .collect();
    ready.wait();

    let mut interval: Option<WindowSnapshot> = None;
    let mut add = |snap: WindowSnapshot| match interval.as_mut() {
        Some(i) => i.merge(&snap),
        None => interval = Some(snap),
    };
    let mut windows = 0;
    while !handles.iter().all(|h| h.is_finished()) {
        let snap = stats.rotate();
        assert!(snap.net.in_flight_peak <= THREADS);
        add(snap);
        windows += 1;
    }
    for h in handles {
        h.join().unwrap();
    }
    // Two more rotations pick up anything that raced the last ones.
    for _ in 0..2 {
        add(stats.rotate());
    }
    let interval = interval.unwrap();
    let kv = interval.service(StatsService::Kv);
    assert!(windows > 0);
    assert_eq!(kv.attempts, THREADS * PER_THREAD);
    assert_eq!(kv.latency.count(), THREADS * PER_THREAD);
    assert_eq!(kv.server_latency.count(), THREADS * PER_THREAD);
    assert_eq!(kv.latency.max().unwrap().value, ms(900));
    assert_eq!(
        kv.server_latency.max().unwrap().value,
        Duration::from_micros(5)
    );
    assert_eq!(
        kv.errors,
        vec![("RequestCanceled", THREADS * PER_THREAD / 1000)]
    );
    assert_eq!(interval.net.in_flight_peak, THREADS);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
}

#[test]
fn gauge_peaks_survive_racing_rotations() {
    const HELD: u64 = 3;
    const CHURNERS: usize = 4;
    let stats = Arc::new(StatsCollector::new(true));
    // Held for the whole test: every window, however it races, must see at least HELD.
    let held: Vec<_> = (0..HELD).map(|_| stats.in_flight_owned()).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let churners: Vec<_> = (0..CHURNERS)
        .map(|_| {
            let stats = stats.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let _g = stats.in_flight();
                    let _w = stats.retry_wait();
                }
            })
        })
        .collect();
    for _ in 0..2_000 {
        let snap = stats.rotate();
        assert!(
            snap.net.in_flight_peak >= HELD,
            "{}",
            snap.net.in_flight_peak
        );
        assert!(snap.net.in_flight_peak <= HELD + CHURNERS as u64);
        assert!(snap.net.retry_wait_peak <= CHURNERS as u64);
    }
    stop.store(true, Ordering::Relaxed);
    for c in churners {
        c.join().unwrap();
    }
    drop(held);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
    assert_eq!(stats.gauges.retry_waiting.load(Ordering::Relaxed), 0);
}

#[test]
fn owned_guards_work_from_static_tasks() {
    let stats = Arc::new(StatsCollector::new(true));
    let g = stats.in_flight_owned();
    std::thread::spawn(move || drop(g)).join().unwrap();
    assert_eq!(stats.rotate().net.in_flight_peak, 1);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);

    // Inert when disabled.
    stats.set_enabled(false);
    let g = stats.in_flight_owned();
    stats.set_enabled(true);
    drop(g);
    assert_eq!(stats.gauges.in_flight.load(Ordering::Relaxed), 0);
}

#[test]
fn percentiles_never_exceed_the_exact_max() {
    let stats = StatsCollector::new(true);
    // 1001µs falls in a bucket whose upper bound is above 1001µs.
    for _ in 0..100 {
        stats.record_attempt_at(
            StatsService::Kv,
            Duration::from_micros(1001),
            Some(Duration::from_micros(1001)),
            Instant::now(),
        );
    }
    // Above the histogram's range: saturates there, but the max stays exact.
    stats.record_attempt_at(
        StatsService::Query,
        Duration::from_secs(5000),
        None,
        Instant::now(),
    );
    let snap = stats.rotate();
    for latency in [
        &snap.service(StatsService::Kv).latency,
        &snap.service(StatsService::Kv).server_latency,
        &snap.service(StatsService::Query).latency,
    ] {
        let max = latency.max().unwrap().value;
        assert!(latency.p50().unwrap() <= max);
        assert!(latency.p99().unwrap() <= max);
        assert!(latency.percentile(1.0).unwrap() <= max);
    }
    let kv = &snap.service(StatsService::Kv).latency;
    assert_eq!(kv.p99().unwrap(), Duration::from_micros(1001));
}

#[test]
fn the_default_collector_is_disabled() {
    let stats = StatsCollector::default();
    assert!(!stats.is_enabled());
    stats.record_attempt_at(StatsService::Kv, ms(1), None, Instant::now());
    assert_eq!(stats.rotate().active_services().count(), 0);
}

#[test]
fn sub_windows_merge_into_an_interval() {
    let stats = StatsCollector::new(true);
    let (now, wall) = t0();
    let mut windows = Vec::new();

    stats.record_attempt_at(StatsService::Kv, ms(10), Some(ms(1)), now);
    stats.record_error(StatsService::Kv, "RequestCanceled");
    stats.record_connection_event(
        StatsService::Kv,
        ConnectionEvent::ConnectFailed(ConnectFailureCategory::Other),
    );
    stats.record_retry(RetryReason::NotReady);
    let g = stats.in_flight();
    let g2 = stats.in_flight();
    windows.push(stats.rotate_at(now + ms(60_000), wall + ms(60_000)));
    drop(g2);

    stats.record_attempt_at(StatsService::Kv, ms(30), None, now + ms(70_000));
    stats.record_attempt_at(StatsService::Kv, ms(30), None, now + ms(80_000));
    stats.record_error(StatsService::Kv, "RequestCanceled");
    stats.record_error(StatsService::Kv, "UnambiguousTimeout");
    stats.record_connection_event(
        StatsService::Kv,
        ConnectionEvent::ConnectFailed(ConnectFailureCategory::ConnectTimeout),
    );
    stats.record_retry(RetryReason::KvLocked);
    stats.record_retry(RetryReason::NotReady);
    windows.push(stats.rotate_at(now + ms(120_000), wall + ms(120_000)));
    drop(g);

    let mut interval = windows[0].clone();
    interval.merge(&windows[1]);
    assert_eq!(interval.start, windows[0].start);
    assert_eq!(interval.end, wall + ms(120_000));
    let kv = interval.service(StatsService::Kv);
    assert_eq!(kv.attempts, 3);
    assert_eq!(kv.latency.count(), 3);
    assert!(within_one_percent(kv.latency.p50().unwrap(), ms(30)));
    let max = kv.latency.max().unwrap();
    assert_eq!(max.value, ms(30));
    // First reached at +70s.
    assert_eq!(max.at, wall + ms(70_000));
    assert_eq!(kv.server_latency.count(), 1);
    assert_eq!(
        kv.errors,
        vec![("RequestCanceled", 2), ("UnambiguousTimeout", 1)]
    );
    assert_eq!(
        kv.connections.connect_failed,
        vec![
            (ConnectFailureCategory::ConnectTimeout, 1),
            (ConnectFailureCategory::Other, 1)
        ]
    );
    assert_eq!(
        interval.net.retries,
        vec![(RetryReason::KvLocked, 1), (RetryReason::NotReady, 2)]
    );
    assert_eq!(interval.net.in_flight_peak, 2);
}
