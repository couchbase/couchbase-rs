use super::*;
use crate::connection_outcome::ConnectFailureCategory;
use crate::retry::RetryReason;
use crate::stats::sys::SysSample;
use crate::stats::{ConnectionEvent, RequestTimings, StatsCollector};
use chrono::TimeZone;
use std::time::Instant;

/// 2026-12-15 at `h:m:s` UTC.
fn wall(h: u32, m: u32, s: u32) -> SystemTime {
    Utc.with_ymd_and_hms(2026, 12, 15, h, m, s).unwrap().into()
}

fn us(n: u64) -> Duration {
    Duration::from_micros(n)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A window ending at `end`, holding what `record` puts in. `record` gets the instant that maps
/// to `end`, so `now - d` completes at `end - d` on the wall clock.
fn window(end: SystemTime, record: impl FnOnce(&StatsCollector, Instant)) -> WindowSnapshot {
    let c = StatsCollector::new(true);
    let now = Instant::now();
    record(&c, now);
    c.rotate_at(now, end)
}

fn sys(samples: &[(u64, f64, f64)], rss: u64, limit: Option<u64>) -> SysSummary {
    let mut s = SysSummary::default();
    for (secs, proc, host) in samples {
        s.add(&SysSample {
            elapsed: Duration::from_secs(*secs),
            process_cpu_percent: Some(*proc),
            host_cpu_percent: Some(*host),
            rss_bytes: Some(rss),
            memory_limit_bytes: limit,
        });
    }
    s
}

const GB: u64 = 1024 * 1024 * 1024;

/// The CPU trigger's minimum sampled time for the default 5m interval.
const MIN_CPU: Duration = Duration::from_secs(10);

/// The RFC's first kv line: 98 fast attempts, one at the p99 and the max at 14:03:12.
fn record_kv(c: &StatsCollector, now: Instant) {
    for _ in 0..98 {
        c.record_attempt_at(StatsService::Kv, us(400), Some(us(100)), now);
    }
    c.record_attempt_at(StatsService::Kv, us(2100), Some(us(400)), now);
    c.record_attempt_at(
        StatsService::Kv,
        ms(31),
        Some(ms(6)),
        now - Duration::from_secs(108),
    );
}

/// The RFC's query line, without its closes: the HTTP services don't count them.
fn record_query(c: &StatsCollector, now: Instant) {
    c.record_attempt_at(StatsService::Query, ms(12), None, now);
    c.record_attempt_at(
        StatsService::Query,
        ms(410),
        None,
        now - Duration::from_secs(200),
    );
    for _ in 0..12 {
        c.record_connection_event(StatsService::Query, ConnectionEvent::Connected);
    }
}

fn data(sub_windows: Vec<SubWindow>, partial: bool) -> IntervalData {
    data_with(sub_windows, partial, &BreakdownThresholds::default(), true)
}

fn data_with(
    sub_windows: Vec<SubWindow>,
    partial: bool,
    thresholds: &BreakdownThresholds,
    breakdowns: bool,
) -> IntervalData {
    data_sampled(sub_windows, partial, thresholds, breakdowns, 1)
}

fn data_sampled(
    sub_windows: Vec<SubWindow>,
    partial: bool,
    thresholds: &BreakdownThresholds,
    breakdowns: bool,
    sample_every: u32,
) -> IntervalData {
    let spec = IntervalSpec {
        instance_id: InstanceId::new_random(),
        interval: Duration::from_secs(300),
        sub_window_len: Duration::from_secs(60),
        breakdowns_enabled: breakdowns,
        sample_every,
    };
    IntervalData::new(
        &spec,
        wall(14, 0, 0),
        wall(14, 5, 0),
        partial,
        sub_windows,
        thresholds,
    )
}

fn one_window(window: WindowSnapshot, sys: SysSummary) -> Vec<SubWindow> {
    vec![SubWindow {
        start: wall(14, 0, 0),
        aligned: true,
        window,
        sys,
    }]
}

#[test]
fn quiet_interval_matches_the_rfc_lines() {
    let w = window(wall(14, 5, 0), |c, now| {
        record_kv(c, now);
        record_query(c, now);
        let _held: Vec<_> = (0..1100).map(|_| c.in_flight()).collect();
        c.record_sched_lag(ms(1));
    });
    let s = sys(
        &[(60, 3.0, 10.0), (60, 41.0, 60.0)],
        2_469_606_195,
        Some(3 * GB),
    );
    let d = data(one_window(w, s), false);
    let lines = d.lines();
    let id = d.instance_id;

    assert_eq!(
        lines,
        [
            format!("Periodic stats for instance {id}, 2026-12-15 14:00:00 to 14:05:00 UTC (5m)"),
            "kv    n=100 err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.1 max=6/31@14:03:12 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0".to_string(),
            "query n=2 err=0 ms p50=12 p99=410 max=410@14:01:40 · connect ok=12 fail=0 · disconnect unexpected=0".to_string(),
            "net   inflight max=1.1k(retry_wait=0) · write_buf max=0B · sched_lag max=1ms".to_string(),
            "sys   cpu proc avg=22% max=41% host avg=35% max=60% · rss max=2.3GB/3GB".to_string(),
        ]
    );
    assert!(d.issues.is_empty());
}

#[test]
fn non_zero_categories_match_the_rfc_lines() {
    let thresholds = BreakdownThresholds {
        request_errors: 0,
        unexpected_disconnects: 0,
        ..Default::default()
    };
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, us(400), Some(us(100)), now);
        for (name, n) in [
            ("UnambiguousTimeout", 3),
            ("AmbiguousTimeout", 1),
            ("RequestCanceled", 2),
        ] {
            for _ in 0..n {
                c.record_error(StatsService::Kv, name);
            }
        }
        c.record_connection_event(StatsService::Kv, ConnectionEvent::Connected);
        for category in [
            ConnectFailureCategory::ConnectionRefused,
            ConnectFailureCategory::ConnectTimeout,
            ConnectFailureCategory::ConnectTimeout,
        ] {
            c.record_connection_event(StatsService::Kv, ConnectionEvent::ConnectFailed(category));
        }
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
        for _ in 0..120 {
            c.record_retry(RetryReason::KvNotMyVbucket);
        }
        for _ in 0..35 {
            c.record_retry(RetryReason::SocketClosedWhileInFlight);
        }
        let _in_flight: Vec<_> = (0..4200).map(|_| c.in_flight()).collect();
        let _retry_wait: Vec<_> = (0..40).map(|_| c.retry_wait()).collect();
        c.record_sched_lag(ms(1400));
    });
    let d = data_with(
        one_window(w, SysSummary::default()),
        false,
        &thresholds,
        true,
    );
    let lines = d.lines();

    assert_eq!(
        lines[1],
        "kv    n=1 err=6(UnambiguousTimeout=3 AmbiguousTimeout=1 RequestCanceled=2) srv/app ms p50=0.1/0.4 p99=0.1/0.4 max=0.1/0.4@14:05:00 · connect ok=1 fail=3(ConnectTimeout=2 ConnectionRefused=1) · disconnect unexpected=1 closed=0"
    );
    assert_eq!(
        lines[2],
        "net   retry KV_NOT_MY_VBUCKET=120 SOCKET_CLOSED_WHILE_IN_FLIGHT=35 · inflight max=4.2k(retry_wait=40) · write_buf max=0B · sched_lag max=1.4s"
    );
    // No sys readings on this platform: the line is still there.
    assert_eq!(lines[3], "sys   -");
    assert_eq!(lines.len(), 4);
}

#[test]
fn services_without_activity_are_left_out_but_net_and_sys_stay() {
    let w = window(wall(14, 5, 0), |_, _| {});
    let d = data(one_window(w, SysSummary::default()), false);
    let lines = d.lines();
    assert_eq!(lines.len(), 3, "{lines:#?}");
    assert!(lines[0].starts_with("Periodic stats for instance "));
    assert!(lines[1].starts_with("net   inflight max=0(retry_wait=0)"));
    assert!(lines[2].starts_with("sys   "));
}

#[test]
fn connection_activity_alone_gives_a_line() {
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_connection_event(
            StatsService::Search,
            ConnectionEvent::ConnectFailed(ConnectFailureCategory::TlsFailure),
        );
    });
    let lines = data(one_window(w, SysSummary::default()), false).lines();
    assert_eq!(
        lines[1],
        "search n=0 err=0 ms p50=- p99=- max=- · connect ok=0 fail=1(TlsFailure=1) · disconnect unexpected=0"
    );
    // The label column widens to the longest label.
    assert!(lines[2].starts_with("net    inflight"), "{}", lines[2]);
}

#[test]
fn kv_without_a_server_duration_shows_a_dash() {
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(2), None, now);
    });
    let lines = data(one_window(w, SysSummary::default()), false).lines();
    assert!(
        lines[1].contains("srv/app ms p50=-/2 p99=-/2 max=-/2@14:05:00"),
        "{}",
        lines[1]
    );
}

#[test]
fn breakdown_lines_follow_each_line() {
    let quiet = window(wall(14, 1, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, us(400), Some(us(100)), now);
    });
    let noisy = window(wall(14, 2, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(28), Some(ms(5)), now);
        c.record_error(StatsService::Kv, "RequestCanceled");
        c.record_error(StatsService::Kv, "RequestCanceled");
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
    });
    let subs = vec![
        SubWindow {
            start: wall(14, 0, 0),
            aligned: true,
            window: quiet,
            sys: sys(&[(60, 10.0, 20.0)], GB, Some(3 * GB)),
        },
        SubWindow {
            start: wall(14, 1, 0),
            aligned: true,
            window: noisy,
            sys: sys(&[(60, 30.0, 40.0)], 2 * GB, Some(3 * GB)),
        },
    ];
    let lines = data(subs, false).lines();

    assert_eq!(
        &lines[1..],
        [
            "kv    n=2 err=2(RequestCanceled=2) srv/app ms p50=0.1/0.4 p99=5/28 max=5/28@14:02:00 · connect ok=0 fail=0 · disconnect unexpected=1 closed=0 · issue detected: kv req_errors=2≥1, kv disconnects=1≥1",
            " └ 14:00 kv    n=1 err=0 srv/app ms p50=0.1/0.4 p99=0.1/0.4 max=0.1/0.4 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0",
            " └ 14:01 kv    n=1 err=2(RequestCanceled=2) srv/app ms p50=5/28 p99=5/28 max=5/28 · connect ok=0 fail=0 · disconnect unexpected=1 closed=0",
            "net   inflight max=0(retry_wait=0) · write_buf max=0B · sched_lag max=0ms",
            " └ 14:00 net   inflight max=0(retry_wait=0) · write_buf max=0B · sched_lag max=0ms",
            " └ 14:01 net   inflight max=0(retry_wait=0) · write_buf max=0B · sched_lag max=0ms",
            "sys   cpu proc avg=20% max=30% host avg=30% max=40% · rss max=2GB/3GB",
            " └ 14:00 sys   cpu proc avg=10% max=10% host avg=20% max=20% · rss max=1GB",
            " └ 14:01 sys   cpu proc avg=30% max=30% host avg=40% max=40% · rss max=2GB",
        ]
    );
}

#[test]
fn sub_second_sub_windows_are_labelled_with_seconds() {
    let w = window(wall(14, 0, 2), |c, _| {
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
    });
    let mut d = data(one_window(w, SysSummary::default()), true);
    d.sub_window_len = Duration::from_secs(2);
    let lines = d.lines();
    assert!(lines[0].ends_with("(5m, partial)"), "{}", lines[0]);
    assert!(lines[2].starts_with(" └ 14:00:00 kv "), "{}", lines[2]);
}

#[test]
fn with_sub_windows_off_the_reasons_show_without_a_breakdown() {
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_error(StatsService::Kv, "RequestCanceled");
    });
    let d = data_with(
        one_window(w, SysSummary::default()),
        false,
        &BreakdownThresholds::default(),
        false,
    );
    let lines = d.lines();
    assert_eq!(d.issues.len(), 1);
    assert!(
        lines[1].ends_with(" · issue detected: kv req_errors=1≥1"),
        "{}",
        lines[1]
    );
    // Header, kv, net and sys: no sub-window lines.
    assert_eq!(lines.len(), 4, "{lines:#?}");
}

#[test]
fn issues_go_on_the_net_line_when_no_service_has_one() {
    let w = window(wall(14, 5, 0), |_, _| {});
    let d = data(one_window(w, sys(&[(60, 95.0, 95.0)], GB, None)), false);
    let lines = d.lines();
    assert!(
        lines[1].ends_with(" · issue detected: cpu proc avg=95%≥90%"),
        "{}",
        lines[1]
    );
}

#[test]
fn header_tolerates_the_clock_stepping_back() {
    let w = window(wall(13, 0, 0), |_, _| {});
    let mut d = data(one_window(w, SysSummary::default()), true);
    d.end = wall(13, 59, 0);
    assert!(d.lines()[0].ends_with("14:00:00 to 13:59:00 UTC (0ms, partial)"));
}

fn triggers(w: &WindowSnapshot, cpu: Option<f64>) -> Vec<String> {
    let s = match cpu {
        Some(p) => sys(&[(60, p, p)], GB, None),
        None => SysSummary::default(),
    };
    evaluate_triggers(w, &s, &BreakdownThresholds::default(), MIN_CPU)
        .iter()
        .map(|i| i.to_string())
        .collect()
}

fn errors(names: &[(&'static str, u64)]) -> WindowSnapshot {
    window(wall(14, 5, 0), |c, _| {
        for (name, n) in names {
            for _ in 0..*n {
                c.record_error(StatsService::Query, name);
            }
        }
    })
}

#[test]
fn request_errors_trigger_at_the_threshold_and_exclude_timeouts() {
    assert!(triggers(&errors(&[]), None).is_empty());
    assert_eq!(
        triggers(&errors(&[("ParsingFailure", 1)]), None),
        ["query req_errors=1≥1"]
    );
    // Timeouts count against their own trigger only.
    assert!(triggers(&errors(&[("UnambiguousTimeout", 9)]), None).is_empty());
}

#[test]
fn timeouts_do_not_trigger_a_breakdown() {
    // Rust has no SDK-side timeouts, so no timeouts trigger; they are excluded from req_errors.
    assert!(triggers(
        &errors(&[
            ("UnambiguousTimeout", 50),
            ("AmbiguousTimeout", 40),
            ("ServerTimeout", 10),
        ]),
        None
    )
    .is_empty());
    assert_eq!(
        triggers(
            &errors(&[("UnambiguousTimeout", 5), ("RequestCanceled", 2)]),
            None
        ),
        ["query req_errors=2≥1"]
    );
    // They still count on the line.
    let w = errors(&[("UnambiguousTimeout", 5), ("RequestCanceled", 2)]);
    assert_eq!(w.service(StatsService::Query).error_count(), 7);
}

fn cancellations(service: StatsService, n: u64, sdk_cancelled: u64) -> WindowSnapshot {
    window(wall(14, 5, 0), |c, _| {
        for _ in 0..n {
            c.record_cancellation(service);
        }
        // A RequestCanceled the SDK raised itself, e.g. a request closed in flight.
        for _ in 0..sdk_cancelled {
            c.record_error(service, "RequestCanceled");
        }
    })
}

#[test]
fn cancellations_trigger_at_ten_and_are_not_request_errors() {
    assert!(triggers(&cancellations(StatsService::Kv, 9, 0), None).is_empty());
    assert_eq!(
        triggers(&cancellations(StatsService::Kv, 10, 0), None),
        ["kv req_cancellations=10≥10"]
    );
    // A RequestCanceled the SDK raised is an ordinary error.
    assert_eq!(
        triggers(&cancellations(StatsService::Query, 10, 2), None),
        ["query req_errors=2≥1", "query req_cancellations=10≥10"]
    );
    // Both show on the line as RequestCanceled.
    let w = cancellations(StatsService::Kv, 3, 2);
    let kv = w.service(StatsService::Kv);
    assert_eq!(kv.errors, vec![("RequestCanceled", 5)]);
    assert_eq!(kv.cancellations, 3);
}

#[test]
fn cancellations_merge_across_sub_windows_and_reset_on_rotation() {
    let collector = StatsCollector::new(true);
    collector.record_cancellation(StatsService::Kv);
    let first = collector.rotate();
    collector.record_cancellation(StatsService::Kv);
    collector.record_cancellation(StatsService::Kv);
    let second = collector.rotate();
    assert_eq!(first.service(StatsService::Kv).cancellations, 1);
    assert_eq!(second.service(StatsService::Kv).cancellations, 2);
    let mut total = first.clone();
    total.merge(&second);
    assert_eq!(total.service(StatsService::Kv).cancellations, 3);
    assert_eq!(
        total.service(StatsService::Kv).errors,
        vec![("RequestCanceled", 3)]
    );
}

#[test]
fn disabled_collector_records_no_cancellations() {
    let collector = StatsCollector::new(false);
    collector.record_cancellation(StatsService::Kv);
    let kv = collector.rotate();
    assert_eq!(kv.service(StatsService::Kv).cancellations, 0);
    assert!(kv.service(StatsService::Kv).errors.is_empty());
}

#[test]
fn cpu_trigger_needs_enough_sampled_time() {
    let w = errors(&[]);
    let t = BreakdownThresholds::default();
    let min = cpu_trigger_min_sampled(Duration::from_secs(300));
    assert_eq!(min, Duration::from_secs(10));
    // A short first or final interval at 100% does not trigger.
    assert!(evaluate_triggers(&w, &sys(&[(9, 100.0, 100.0)], GB, None), &t, min).is_empty());
    assert_eq!(
        evaluate_triggers(&w, &sys(&[(10, 95.0, 95.0)], GB, None), &t, min).len(),
        1
    );
    // A 10s interval needs all of it, a shorter (test-only) one only itself.
    assert_eq!(
        cpu_trigger_min_sampled(Duration::from_secs(5)),
        Duration::from_secs(5)
    );
    // The CPU fields stay on the line either way.
    let d = data(one_window(w, sys(&[(1, 100.0, 100.0)], GB, None)), true);
    assert!(d.issues.is_empty());
    assert!(
        d.lines()[2].contains("cpu proc avg=100%"),
        "{}",
        d.lines()[2]
    );
}

#[test]
fn http_lines_leave_out_closes() {
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Query, ms(3), None, now);
        c.record_attempt_at(StatsService::Kv, ms(1), Some(ms(1)), now);
    });
    let lines = data(one_window(w, SysSummary::default()), false).lines();
    // Only KV counts closes.
    assert!(
        lines[1].ends_with("· disconnect unexpected=0 closed=0"),
        "{}",
        lines[1]
    );
    assert!(lines[2].starts_with("query"), "{}", lines[2]);
    assert!(
        lines[2].ends_with("· disconnect unexpected=0"),
        "{}",
        lines[2]
    );
}

#[test]
fn an_unaligned_sub_window_is_labelled_with_seconds() {
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
    });
    let subs = vec![SubWindow {
        start: wall(14, 2, 30),
        aligned: false,
        window: w,
        sys: SysSummary::default(),
    }];
    let lines = data(subs, false).lines();
    assert!(lines[2].starts_with(" └ 14:02:30 kv "), "{}", lines[2]);
}

#[test]
fn unexpected_disconnects_trigger_per_service() {
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_connection_event(StatsService::Kv, ConnectionEvent::Closed);
    });
    assert!(triggers(&w, None).is_empty());
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
        c.record_connection_event(
            StatsService::Analytics,
            ConnectionEvent::UnexpectedDisconnect,
        );
    });
    assert_eq!(
        triggers(&w, None),
        ["kv disconnects=1≥1", "analytics disconnects=1≥1"]
    );
}

#[test]
fn process_cpu_triggers_on_the_mean_at_ninety() {
    let w = errors(&[]);
    assert!(triggers(&w, None).is_empty());
    assert!(triggers(&w, Some(89.9)).is_empty());
    assert_eq!(triggers(&w, Some(90.0)), ["cpu proc avg=90%≥90%"]);

    // A brief spike doesn't: the mean is time-weighted.
    let spike = sys(&[(55, 50.0, 50.0), (5, 100.0, 100.0)], GB, None);
    assert!(evaluate_triggers(&w, &spike, &BreakdownThresholds::default(), MIN_CPU).is_empty());
}

#[test]
fn zero_turns_a_trigger_off() {
    let off = BreakdownThresholds {
        request_errors: 0,
        request_cancellations: 0,
        unexpected_disconnects: 0,
        avg_process_cpu_percent: 0,
        sdk_delay: Duration::ZERO,
    };
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_error(StatsService::Kv, "RequestCanceled");
        for _ in 0..10 {
            c.record_error(StatsService::Kv, "AmbiguousTimeout");
            c.record_cancellation(StatsService::Kv);
        }
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
    });
    assert!(evaluate_triggers(&w, &sys(&[(60, 100.0, 100.0)], GB, None), &off, MIN_CPU).is_empty());
}

/// Records one KV request that ended at `now`, with these phases (in [`Phase::KV`] order) in
/// microseconds.
fn request(c: &StatsCollector, now: Instant, phases: [u64; 9], srv_reported: bool) {
    let total: u64 = phases.iter().sum();
    let t = RequestTimings::started_at(now - us(total));
    for (phase, n) in Phase::KV.iter().zip(phases) {
        match phase {
            Phase::Sdk => {}
            Phase::Srv if srv_reported => t.add_srv(us(n)),
            _ => t.add(*phase, us(n)),
        }
    }
    c.record_request_phases_at(StatsService::Kv, &t, true, now);
}

#[test]
fn req_lines_follow_kv_lines_in_a_breakdown() {
    // Each field is its own max: the slow wake and the slow net come from different requests.
    let first = window(wall(14, 1, 0), |c, now| {
        record_kv(c, now);
        //                   encode sdk conn compress out net  srv retry wake
        request(c, now, [500, 200, 0, 100, 100, 27_000, 200, 0, 200], true);
    });
    let second = window(wall(14, 2, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(62), Some(us(300)), now);
        request(c, now, [800, 400, 0, 200, 100, 61_000, 300, 0, 300], true);
        request(c, now, [100, 100, 0, 0, 100, 100, 100, 0, 2_400_000], true);
    });
    let subs = vec![
        SubWindow {
            start: wall(14, 0, 0),
            aligned: true,
            window: first,
            sys: SysSummary::default(),
        },
        SubWindow {
            start: wall(14, 1, 0),
            aligned: true,
            window: second,
            sys: SysSummary::default(),
        },
    ];
    let lines = data(subs, false).lines();
    assert!(
        lines[1].ends_with("· issue detected: kv sdk_delay wake=2.4s≥1s"),
        "{}",
        lines[1]
    );
    assert_eq!(
        &lines[2..6],
        [
            "      req max ms encode=0.8 sdk=0.4 conn=0 compress=0.2 out=0.1 net=61 srv=0.3 retry=0 wake=2400",
            " └ 14:00 kv    n=100 err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.1 max=6/31 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0",
            " └ 14:00 kv    req max ms encode=0.5 sdk=0.2 conn=0 compress=0.1 out=0.1 net=27 srv=0.2 retry=0 wake=0.2",
            " └ 14:01 kv    n=1 err=0 srv/app ms p50=0.3/62 p99=0.3/62 max=0.3/62 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0",
        ]
    );
    assert_eq!(
        lines[6],
        " └ 14:01 kv    req max ms encode=0.8 sdk=0.4 conn=0 compress=0.2 out=0.1 net=61 srv=0.3 retry=0 wake=2400"
    );
}

/// With sampling the maxima may miss the true max: shown as `samp_max`, with the rate on the
/// first line. Counts include the attempts that weren't timed.
#[test]
fn sampled_intervals_show_the_rate_and_samp_max() {
    let w = window(wall(14, 1, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(62), Some(us(300)), now);
        for _ in 0..99 {
            c.record_unsampled_attempt(StatsService::Kv);
        }
        request(c, now, [100, 100, 0, 0, 100, 100, 100, 0, 2_400_000], true);
    });
    let subs = vec![
        SubWindow {
            start: wall(14, 0, 0),
            aligned: true,
            window: w.clone(),
            sys: SysSummary::default(),
        },
        SubWindow {
            start: wall(14, 1, 0),
            aligned: true,
            window: WindowSnapshot::empty(wall(14, 1, 0), wall(14, 2, 0)),
            sys: SysSummary::default(),
        },
    ];
    let d = data_sampled(subs, false, &BreakdownThresholds::default(), true, 100);
    let lines = d.lines();
    assert!(lines[0].ends_with("(5m) sample=1/100"), "{}", lines[0]);
    assert!(
        lines[1].starts_with("kv    n=100 err=0 srv/app ms p50=0.3/62 p99=0.3/62 samp_max=0.3/62@"),
        "{}",
        lines[1]
    );
    assert!(
        lines[2].starts_with("      req samp_max ms "),
        "{}",
        lines[2]
    );
    assert!(lines[3].contains(" samp_max=0.3/62 · "), "{}", lines[3]);
    assert!(lines[4].contains("kv    req samp_max ms "), "{}", lines[4]);
    let json: serde_json::Value = serde_json::from_str(&d.json()).unwrap();
    assert_eq!(json["sample_every"], 100);

    // Without sampling, neither appears.
    let lines = data(one_window(w, SysSummary::default()), false).lines();
    assert!(lines[0].ends_with("(5m)"), "{}", lines[0]);
    assert!(lines[1].contains(" max=0.3/62@"), "{}", lines[1]);
}

#[test]
fn unsampled_attempts_count_but_are_not_timed() {
    let w = window(wall(14, 5, 0), |c, _| {
        c.set_sample_every(1000);
        c.record_unsampled_attempt(StatsService::Query);
        c.record_unsampled_attempt(StatsService::Query);
    });
    let query = w.service(StatsService::Query);
    assert_eq!(query.attempts, 2);
    assert!(query.latency.max().is_none());
    assert!(w
        .active_services()
        .any(|s| s.service == StatsService::Query));
}

#[test]
fn sample_times_one_in_n_on_each_thread() {
    let c = StatsCollector::new(true);
    assert_eq!(c.sample_every(), 1);
    assert!((0..10).all(|_| c.sample(StatsService::Kv)));
    c.set_sample_every(4);
    assert_eq!((0..40).filter(|_| c.sample(StatsService::Kv)).count(), 10);
    // Each service counts its own requests: a busy service doesn't crowd out a quiet one.
    let mut query_timed = 0;
    for _ in 0..4 {
        for _ in 0..1000 {
            c.sample(StatsService::Kv);
        }
        query_timed += usize::from(c.sample(StatsService::Query));
    }
    assert_eq!(query_timed, 1);
    // 0 is taken as 1.
    c.set_sample_every(0);
    assert_eq!(c.sample_every(), 1);
}

#[test]
fn collectors_with_different_rates_each_time_their_own_share() {
    // Two clusters on one thread: the busier rate mustn't keep resetting the other's count.
    let a = StatsCollector::new(true);
    a.set_sample_every(100);
    let b = StatsCollector::new(true);
    b.set_sample_every(10);
    let mut a_timed = 0;
    let mut b_timed = 0;
    for _ in 0..1000 {
        a_timed += usize::from(a.sample(StatsService::Kv));
        b_timed += usize::from(b.sample(StatsService::Kv));
    }
    assert_eq!((a_timed, b_timed), (10, 100));
}

#[test]
fn a_disabled_collector_counts_no_unsampled_attempts() {
    let c = StatsCollector::new(false);
    c.record_unsampled_attempt(StatsService::Kv);
    assert_eq!(c.rotate().service(StatsService::Kv).attempts, 0);
}

#[test]
fn req_line_shows_a_dash_for_srv_when_none_was_reported() {
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(1), None, now);
        c.record_error(StatsService::Kv, "RequestCanceled");
        request(c, now, [0, 100, 0, 0, 100, 800, 0, 0, 100], false);
    });
    let lines = data(one_window(w, SysSummary::default()), false).lines();
    assert_eq!(
        lines[2],
        "      req max ms encode=0 sdk=0.1 conn=0 compress=0 out=0.1 net=0.8 srv=- retry=0 wake=0.1"
    );
}

#[test]
fn no_req_lines_without_a_breakdown_or_for_a_service_with_no_phases() {
    let w = window(wall(14, 5, 0), |c, now| {
        request(c, now, [0, 100, 0, 0, 100, 800, 0, 0, 100], true);
        c.record_attempt_at(StatsService::Kv, ms(1), None, now);
        c.record_attempt_at(StatsService::Query, ms(1), None, now);
    });
    let quiet = data(one_window(w.clone(), SysSummary::default()), false).lines();
    assert!(quiet.iter().all(|l| !l.contains("req max")), "{quiet:?}");

    let mut noisy = w;
    noisy
        .service_mut(StatsService::Query)
        .errors
        .push(("Timeout", 1));
    let lines = data(one_window(noisy, SysSummary::default()), false).lines();
    let req: Vec<_> = lines.iter().filter(|l| l.contains("req max")).collect();
    // The kv line and its one sub-window; none for query, which recorded no phases.
    assert_eq!(req.len(), 2, "{lines:?}");
    assert!(req.iter().all(|l| !l.contains("query")));
}

#[test]
fn req_lines_need_some_request_in_the_interval() {
    // No req lines where no request completed, in the interval or a sub-window.
    let w = window(wall(14, 1, 0), |c, _| {
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
    });
    let lines = data(one_window(w.clone(), SysSummary::default()), false).lines();
    assert!(lines.iter().all(|l| !l.contains("req max")), "{lines:?}");

    let busy = window(wall(14, 2, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(1), None, now);
        request(c, now, [0, 100, 0, 0, 100, 800, 0, 0, 100], true);
    });
    let subs = vec![
        SubWindow {
            start: wall(14, 0, 0),
            aligned: true,
            window: w,
            sys: SysSummary::default(),
        },
        SubWindow {
            start: wall(14, 1, 0),
            aligned: true,
            window: busy,
            sys: SysSummary::default(),
        },
    ];
    let lines = data(subs, false).lines();
    let req_lines: Vec<_> = lines.iter().filter(|l| l.contains("req max")).collect();
    assert_eq!(req_lines.len(), 2, "{lines:?}");
    assert!(req_lines[0].starts_with("      req max ms "), "{lines:?}");
    assert!(
        req_lines[1].starts_with(" └ 14:01 kv    req max ms "),
        "{lines:?}"
    );
}

#[test]
fn sdk_delay_triggers_at_the_threshold_on_sdk_out_or_wake() {
    let with = |phases: [u64; 9]| {
        window(wall(14, 5, 0), |c, now| {
            c.record_attempt_at(StatsService::Kv, ms(1), None, now);
            request(c, now, phases, true);
        })
    };
    // Just under 1s: nothing.
    assert!(triggers(&with([0, 999_999, 0, 0, 0, 0, 0, 0, 0]), None).is_empty());
    // At 1s, on each of the three phases.
    assert_eq!(
        triggers(&with([0, 1_000_000, 0, 0, 0, 0, 0, 0, 0]), None),
        ["kv sdk_delay sdk=1s≥1s"]
    );
    assert_eq!(
        triggers(&with([0, 0, 0, 0, 1_500_000, 0, 0, 0, 0]), None),
        ["kv sdk_delay out=1.5s≥1s"]
    );
    assert_eq!(
        triggers(&with([0, 0, 0, 0, 0, 0, 0, 0, 2_400_000]), None),
        ["kv sdk_delay wake=2.4s≥1s"]
    );
    // Other phases never trigger it, however long.
    assert!(triggers(
        &with([5_000_000, 0, 5_000_000, 5_000_000, 0, 5_000_000, 5_000_000, 5_000_000, 0]),
        None
    )
    .is_empty());
    // 0 turns it off.
    let off = BreakdownThresholds {
        sdk_delay: Duration::ZERO,
        ..Default::default()
    };
    let w = with([0, 0, 0, 0, 0, 0, 0, 0, 2_400_000]);
    assert!(evaluate_triggers(&w, &SysSummary::default(), &off, MIN_CPU).is_empty());
    assert_eq!(
        w.service(StatsService::Kv).phases.sdk_delay_max(),
        Some((Phase::Wake, ms(2400)))
    );
}

#[test]
fn json_export_shape() {
    let w = window(wall(14, 5, 0), |c, now| {
        record_kv(c, now);
        c.record_error(StatsService::Kv, "RequestCanceled");
        c.record_retry(RetryReason::KvLocked);
        c.record_connection_event(
            StatsService::Kv,
            ConnectionEvent::ConnectFailed(ConnectFailureCategory::ConnectTimeout),
        );
    });
    let d = data(
        one_window(w, sys(&[(60, 10.0, 20.0)], GB, Some(3 * GB))),
        false,
    );
    let report = PeriodicStatsReport::new(d);
    let json: serde_json::Value = serde_json::from_str(report.json()).unwrap();

    assert_eq!(json["instance_id"], report.data().instance_id.to_string());
    assert_eq!(json["start"], "2026-12-15T14:00:00.000Z");
    assert_eq!(json["end"], "2026-12-15T14:05:00.000Z");
    assert_eq!(json["partial"], false);
    assert_eq!(json["issues"], serde_json::json!(["kv req_errors=1≥1"]));

    let kv = &json["services"][0];
    assert_eq!(json["services"].as_array().unwrap().len(), 1);
    assert_eq!(kv["service"], "kv");
    assert_eq!(kv["attempts"], 100);
    assert_eq!(kv["errors"], serde_json::json!({"RequestCanceled": 1}));
    assert_eq!(kv["latency"]["max_us"], 31_000);
    assert_eq!(kv["latency"]["max_at"], "2026-12-15T14:03:12.000Z");
    assert_eq!(kv["server_latency"]["max_us"], 6_000);
    assert_eq!(
        kv["connect_failed"],
        serde_json::json!({"ConnectTimeout": 1})
    );
    assert_eq!(kv["unexpected_disconnects"], 0);
    assert_eq!(kv["closed"], 0);
    // No request phases were recorded: left out, as the req line is.
    assert!(kv.get("request_phases_max_us").is_none());

    assert_eq!(json["net"]["retries"], serde_json::json!({"KV_LOCKED": 1}));
    assert_eq!(json["net"]["in_flight_max"], 0);
    assert_eq!(json["sys"]["process_cpu_avg_percent"], 10.0);
    assert_eq!(json["sys"]["memory_limit_bytes"], 3 * GB);

    let subs = json["sub_windows"].as_array().unwrap();
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0]["start"], "2026-12-15T14:00:00.000Z");
    assert_eq!(subs[0]["services"][0]["service"], "kv");

    // The text is the logged lines.
    assert_eq!(report.text(), report.data().lines().join("\n"));
}

#[test]
fn json_leaves_server_latency_to_kv() {
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Query, ms(3), None, now);
    });
    let report = PeriodicStatsReport::new(data(one_window(w, SysSummary::default()), false));
    let json: serde_json::Value = serde_json::from_str(report.json()).unwrap();
    assert!(json["services"][0].get("server_latency").is_none());
    assert!(json["services"][0].get("request_phases_max_us").is_none());
    // Nor does it count closes: left out, as in the text.
    assert!(json["services"][0].get("closed").is_none());
    assert_eq!(json["services"][0]["unexpected_disconnects"], 0);
    assert!(json["sys"]["rss_max_bytes"].is_null());
}

#[test]
fn number_formats() {
    let counts: Vec<_> = [
        0, 999, 1000, 1049, 1100, 8100, 9960, 10_000, 240_000, 999_700, 1_200_000,
    ]
    .iter()
    .map(|n| count(*n))
    .collect();
    assert_eq!(
        counts,
        ["0", "999", "1k", "1k", "1.1k", "8.1k", "10k", "10k", "240k", "1M", "1.2M"]
    );

    let sizes: Vec<_> = [0, 1023, 48 * 1024, 1_258_291, 2_469_606_195, 3 * GB]
        .iter()
        .map(|n| bytes(*n))
        .collect();
    assert_eq!(sizes, ["0B", "1023B", "48KB", "1.2MB", "2.3GB", "3GB"]);

    let latencies: Vec<_> = [
        us(0),
        us(40),
        us(100),
        us(2000),
        us(9_960),
        ms(95),
        ms(2500),
    ]
    .iter()
    .map(|d| millis(*d))
    .collect();
    assert_eq!(latencies, ["0", "0", "0.1", "2", "10", "95", "2500"]);

    let durations: Vec<_> = [
        us(0),
        ms(1),
        ms(450),
        ms(999),
        ms(1000),
        ms(1400),
        ms(59_970),
        Duration::from_secs(300),
        Duration::from_secs(150),
    ]
    .iter()
    .map(|d| duration(*d))
    .collect();
    assert_eq!(
        durations,
        ["0ms", "1ms", "450ms", "999ms", "1s", "1.4s", "1m", "5m", "2m30s"]
    );
}

#[test]
fn json_has_request_phase_maxes() {
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(1), None, now);
        request(c, now, [10, 20, 30, 40, 50, 60, 0, 80, 90], false);
    });
    let report = PeriodicStatsReport::new(data(one_window(w, SysSummary::default()), false));
    let json: serde_json::Value = serde_json::from_str(report.json()).unwrap();
    assert_eq!(
        json["services"][0]["request_phases_max_us"],
        serde_json::json!({
            "encode": 10, "sdk": 20, "conn": 30, "compress": 40, "out": 50, "net": 60,
            "srv": null, "retry": 80, "wake": 90
        })
    );
}

/// Records one HTTP request against `service` that ended at `now`, with these phases in
/// microseconds: `[encode, sdk, net, retry, stream]`.
fn http_request(c: &StatsCollector, service: StatsService, now: Instant, phases: [u64; 5]) {
    let total: u64 = phases.iter().sum();
    let t = RequestTimings::started_at(now - us(total));
    for (phase, n) in Phase::HTTP_STREAMING.iter().zip(phases) {
        if *phase != Phase::Sdk {
            t.add(*phase, us(n));
        }
    }
    c.record_request_phases_at(service, &t, true, now);
}

#[test]
fn http_services_get_req_lines_with_their_phases() {
    let w = window(wall(14, 1, 0), |c, now| {
        c.record_attempt_at(StatsService::Query, ms(110), None, now);
        c.record_error(StatsService::Query, "ParsingFailure");
        //                                            encode sdk  net     retry stream
        http_request(c, StatsService::Query, now, [100, 300, 12_000, 0, 95_000]);
        c.record_attempt_at(StatsService::Management, ms(40), None, now);
        // Management records no encode or stream: given here, they aren't shown.
        http_request(c, StatsService::Management, now, [5, 200, 40_000, 1_500, 7]);
    });
    let lines = data(one_window(w, SysSummary::default()), false).lines();
    let query = lines.iter().position(|l| l.starts_with("query")).unwrap();
    assert_eq!(
        lines[query + 1].trim_start(),
        "req max ms encode=0.1 sdk=0.3 net=12 retry=0 stream=95",
        "{lines:?}"
    );
    assert!(lines[query + 2].starts_with(" └ 14:00 query"), "{lines:?}");
    assert!(
        lines[query + 3].starts_with(" └ 14:00 query")
            && lines[query + 3].ends_with("req max ms encode=0.1 sdk=0.3 net=12 retry=0 stream=95"),
        "{lines:?}"
    );
    let mgmt = lines
        .iter()
        .position(|l| l.starts_with("management"))
        .unwrap();
    assert_eq!(
        lines[mgmt + 1].trim_start(),
        "req max ms sdk=0.2 net=40 retry=1.5",
        "{lines:?}"
    );
    // No KV activity, so no KV lines at all.
    assert!(lines.iter().all(|l| !l.contains("kv ")), "{lines:?}");
}

/// `breakdownOnSdkDelay` covers HTTP requests' `sdk` too.
#[test]
fn sdk_delay_triggers_on_an_http_requests_sdk_phase() {
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Search, ms(1), None, now);
        http_request(c, StatsService::Search, now, [0, 1_200_000, 100, 0, 100]);
    });
    assert_eq!(triggers(&w, None), ["search sdk_delay sdk=1.2s≥1s"]);
    // A long stream (the application's backpressure) or retry doesn't trigger it.
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Search, ms(1), None, now);
        http_request(
            c,
            StatsService::Search,
            now,
            [0, 0, 100, 5_000_000, 5_000_000],
        );
    });
    assert!(triggers(&w, None).is_empty());
}

#[test]
fn json_has_an_http_services_request_phase_maxes() {
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_attempt_at(StatsService::Analytics, ms(1), None, now);
        http_request(c, StatsService::Analytics, now, [10, 20, 30, 40, 50]);
    });
    let report = PeriodicStatsReport::new(data(one_window(w, SysSummary::default()), false));
    let json: serde_json::Value = serde_json::from_str(report.json()).unwrap();
    assert_eq!(json["services"][0]["service"], "analytics");
    assert_eq!(
        json["services"][0]["request_phases_max_us"],
        serde_json::json!({"encode": 10, "sdk": 20, "net": 30, "retry": 40, "stream": 50})
    );
}
