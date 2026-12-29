use super::*;
use crate::logging::outcome::ConnectFailureCategory;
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

/// A window ending at `end`. `record` gets the instant that maps to `end`, so `now - d`
/// completes at `end - d` on the wall clock.
fn window(end: SystemTime, record: impl FnOnce(&StatsCollector, Instant)) -> WindowSnapshot {
    let c = StatsCollector::new(true);
    let now = Instant::now();
    record(&c, now);
    c.rotate_at(now, end)
}

/// `(seconds, process %, host %)` samples.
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

fn quiet() -> SysSummary {
    SysSummary::default()
}

const GB: u64 = 1024 * 1024 * 1024;
const MIN_CPU: Duration = Duration::from_secs(10);

/// 98 fast attempts, one at the p99 and the max at 14:03:12.
fn record_kv(c: &StatsCollector, now: Instant) {
    for _ in 0..98 {
        c.record_attempt_at(StatsService::Kv, us(400), Some(us(100)), now);
    }
    c.record_attempt_at(StatsService::Kv, us(2100), Some(us(400)), now);
    let at = now - Duration::from_secs(108);
    c.record_attempt_at(StatsService::Kv, ms(31), Some(ms(6)), at);
}

fn sub(start: SystemTime, window: WindowSnapshot, sys: SysSummary) -> SubWindow {
    SubWindow {
        start,
        aligned: true,
        window,
        sys,
    }
}

fn data_with(sub_windows: Vec<SubWindow>, breakdowns: bool, sample_every: u32) -> IntervalData {
    let spec = IntervalSpec {
        instance_id: InstanceId::new_random(),
        interval: Duration::from_secs(300),
        sub_window_len: Duration::from_secs(60),
        breakdowns_enabled: breakdowns,
        sample_every,
    };
    let thresholds = BreakdownThresholds::default();
    IntervalData::new(
        spec,
        wall(14, 0, 0),
        wall(14, 5, 0),
        false,
        sub_windows,
        &thresholds,
    )
}

/// One sub-window covering the interval, breakdowns on.
fn data(window: WindowSnapshot) -> IntervalData {
    data_with(vec![sub(wall(14, 0, 0), window, quiet())], true, 1)
}

fn triggers(w: &WindowSnapshot, sys: &SysSummary) -> Vec<String> {
    evaluate_triggers(w, sys, &BreakdownThresholds::default(), MIN_CPU)
        .iter()
        .map(Issue::to_string)
        .collect()
}

#[test]
fn quiet_interval_lines() {
    let w = window(wall(14, 5, 0), |c, now| {
        record_kv(c, now);
        c.record_attempt_at(StatsService::Query, ms(12), None, now);
        let at = now - Duration::from_secs(200);
        c.record_attempt_at(StatsService::Query, ms(410), None, at);
        for _ in 0..12 {
            c.record_connection_event(StatsService::Query, ConnectionEvent::Connected);
        }
        let _held: Vec<_> = (0..1100).map(|_| c.in_flight()).collect();
        c.record_sched_lag(ms(1));
    });
    let s = sys(
        &[(60, 3.0, 10.0), (60, 41.0, 60.0)],
        2_469_606_195,
        Some(3 * GB),
    );
    let d = data_with(vec![sub(wall(14, 0, 0), w, s)], true, 1);
    let id = d.spec.instance_id;

    assert_eq!(
        d.lines(),
        [
            format!("Periodic stats for instance {id}, 2026-12-15 14:00:00 to 14:05:00 UTC (5m)"),
            "kv    n=100 err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.1 max=6/31@14:03:12 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0".to_string(),
            "query n=2 err=0 ms p50=12 p99=410 max=410@14:01:40 · connect ok=12 fail=0 · disconnect unexpected=0".to_string(),
            "net   inflight max=1.1k(retry_wait=0) · write_buf max=0B · sched_lag max=1ms".to_string(),
            "sys   cpu proc avg=22% max=41% host avg=35% max=60% · rss max=2.3GB/3GB".to_string(),
        ]
    );
}

#[test]
fn only_active_services_get_a_line_and_the_label_column_fits_them() {
    let lines = data(window(wall(14, 5, 0), |_, _| {})).lines();
    assert_eq!(lines.len(), 3, "{lines:#?}");
    assert!(lines[1].starts_with("net   inflight max=0(retry_wait=0)"));
    assert_eq!(lines[2], "sys   -");

    let w = window(wall(14, 5, 0), |c, _| {
        c.record_connection_event(
            StatsService::Search,
            ConnectionEvent::ConnectFailed(ConnectFailureCategory::TlsFailure),
        );
    });
    let lines = data(w).lines();
    assert_eq!(
        lines[1],
        "search n=0 err=0 ms p50=- p99=- max=- · connect ok=0 fail=1(TlsFailure=1) · disconnect unexpected=0"
    );
    assert!(lines[2].starts_with("net    inflight"), "{}", lines[2]);
}

#[test]
fn breakdown_lines_follow_each_line() {
    let first = window(wall(14, 1, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, us(400), Some(us(100)), now);
    });
    let noisy = window(wall(14, 2, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(28), Some(ms(5)), now);
        c.record_error(StatsService::Kv, "RequestCanceled");
        c.record_error(StatsService::Kv, "RequestCanceled");
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
    });
    // Unaligned, after a late wake-up: labelled with seconds.
    let late = SubWindow {
        aligned: false,
        ..sub(
            wall(14, 1, 17),
            noisy,
            sys(&[(60, 30.0, 40.0)], 2 * GB, Some(3 * GB)),
        )
    };
    let subs = vec![
        sub(
            wall(14, 0, 0),
            first,
            sys(&[(60, 10.0, 20.0)], GB, Some(3 * GB)),
        ),
        late,
    ];
    let lines = data_with(subs, true, 1).lines();

    assert_eq!(
        &lines[1..],
        [
            "kv    n=2 err=2(RequestCanceled=2) srv/app ms p50=0.1/0.4 p99=5/28 max=5/28@14:02:00 · connect ok=0 fail=0 · disconnect unexpected=1 closed=0 · issue detected: kv req_errors=2≥1, kv disconnects=1≥1",
            " └ 14:00 kv    n=1 err=0 srv/app ms p50=0.1/0.4 p99=0.1/0.4 max=0.1/0.4 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0",
            " └ 14:01:17 kv    n=1 err=2(RequestCanceled=2) srv/app ms p50=5/28 p99=5/28 max=5/28 · connect ok=0 fail=0 · disconnect unexpected=1 closed=0",
            "net   inflight max=0(retry_wait=0) · write_buf max=0B · sched_lag max=0ms",
            " └ 14:00 net   inflight max=0(retry_wait=0) · write_buf max=0B · sched_lag max=0ms",
            " └ 14:01:17 net   inflight max=0(retry_wait=0) · write_buf max=0B · sched_lag max=0ms",
            "sys   cpu proc avg=20% max=30% host avg=30% max=40% · rss max=2GB/3GB",
            " └ 14:00 sys   cpu proc avg=10% max=10% host avg=20% max=20% · rss max=1GB",
            " └ 14:01:17 sys   cpu proc avg=30% max=30% host avg=40% max=40% · rss max=2GB",
        ]
    );
}

#[test]
fn with_sub_windows_off_the_issue_shows_without_a_breakdown() {
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_error(StatsService::Kv, "RequestCanceled");
    });
    let lines = data_with(vec![sub(wall(14, 0, 0), w, quiet())], false, 1).lines();
    assert!(
        lines[1].ends_with(" · issue detected: kv req_errors=1≥1"),
        "{}",
        lines[1]
    );
    assert_eq!(lines.len(), 4, "{lines:#?}");
}

#[test]
fn header_tolerates_the_clock_stepping_back() {
    let mut d = data(window(wall(13, 0, 0), |_, _| {}));
    d.end = wall(13, 59, 0);
    d.partial = true;
    assert!(d.lines()[0].ends_with("14:00:00 to 13:59:00 UTC (0ms, partial)"));
}

fn query_errors(names: &[(&'static str, u64)], cancellations: u64) -> WindowSnapshot {
    window(wall(14, 5, 0), |c, _| {
        for (name, n) in names {
            for _ in 0..*n {
                c.record_error(StatsService::Query, name);
            }
        }
        for _ in 0..cancellations {
            c.record_cancellation(StatsService::Query);
        }
    })
}

#[test]
fn request_errors_and_cancellations_trigger_at_their_thresholds() {
    let t = |names: &[(&'static str, u64)], cancellations| {
        triggers(&query_errors(names, cancellations), &quiet())
    };
    assert!(t(&[], 0).is_empty());
    assert_eq!(t(&[("ParsingFailure", 1)], 0), ["query req_errors=1≥1"]);
    // Timeouts are not request errors, and trigger nothing.
    let timeouts = [
        ("UnambiguousTimeout", 50),
        ("AmbiguousTimeout", 40),
        ("ServerTimeout", 10),
    ];
    assert!(t(&timeouts, 0).is_empty());
    assert!(t(&[], 9).is_empty());
    assert_eq!(t(&[], 10), ["query req_cancellations=10≥10"]);
    // A RequestCanceled the SDK raised itself is an ordinary error.
    assert_eq!(
        t(&[("UnambiguousTimeout", 5), ("RequestCanceled", 2)], 10),
        ["query req_errors=2≥1", "query req_cancellations=10≥10"]
    );
}

#[test]
fn cancellations_merge_across_sub_windows() {
    let collector = StatsCollector::new(true);
    collector.record_cancellation(StatsService::Kv);
    let mut total = collector.rotate();
    collector.record_cancellation(StatsService::Kv);
    collector.record_cancellation(StatsService::Kv);
    let second = collector.rotate();
    assert_eq!(second.service(StatsService::Kv).cancellations, 2);
    total.merge(&second);
    let kv = total.service(StatsService::Kv);
    assert_eq!(kv.cancellations, 3);
    assert_eq!(kv.errors, [("RequestCanceled", 3)]);
}

#[test]
fn unexpected_disconnects_trigger_per_service() {
    let w = window(wall(14, 5, 0), |c, _| {
        c.record_connection_event(StatsService::Kv, ConnectionEvent::Closed);
    });
    assert!(triggers(&w, &quiet()).is_empty());
    let w = window(wall(14, 5, 0), |c, _| {
        for service in [StatsService::Kv, StatsService::Analytics] {
            c.record_connection_event(service, ConnectionEvent::UnexpectedDisconnect);
        }
    });
    assert_eq!(
        triggers(&w, &quiet()),
        ["kv disconnects=1≥1", "analytics disconnects=1≥1"]
    );
}

#[test]
fn process_cpu_triggers_on_a_long_enough_time_weighted_mean() {
    let w = query_errors(&[], 0);
    let cpu = |samples: &[(u64, f64, f64)]| triggers(&w, &sys(samples, GB, None));
    assert!(cpu(&[(60, 89.9, 0.0)]).is_empty());
    assert_eq!(cpu(&[(60, 90.0, 0.0)]), ["cpu proc avg=90%≥90%"]);
    // A brief spike doesn't.
    assert!(cpu(&[(55, 50.0, 0.0), (5, 100.0, 0.0)]).is_empty());
    // Nor does a short first or final interval.
    assert!(cpu(&[(9, 100.0, 0.0)]).is_empty());
    assert_eq!(cpu(&[(10, 95.0, 0.0)]).len(), 1);
    assert_eq!(
        cpu_trigger_min_sampled(Duration::from_secs(300)),
        Duration::from_secs(10)
    );
    assert_eq!(
        cpu_trigger_min_sampled(Duration::from_secs(5)),
        Duration::from_secs(5)
    );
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
    let w = window(wall(14, 5, 0), |c, now| {
        c.record_error(StatsService::Kv, "RequestCanceled");
        for _ in 0..10 {
            c.record_cancellation(StatsService::Kv);
        }
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
        request(c, now, [0, 0, 0, 0, 0, 0, 0, 0, 2_400_000]);
    });
    let busy = sys(&[(60, 100.0, 100.0)], GB, None);
    assert!(evaluate_triggers(&w, &busy, &off, MIN_CPU).is_empty());
}

/// One KV request ending at `now`, with these phases in [`Phase::KV`] order, in microseconds.
fn request(c: &StatsCollector, now: Instant, phases: [u64; 9]) {
    let t = RequestTimings::started_at(now - us(phases.iter().sum()));
    for (phase, n) in Phase::KV.iter().zip(phases) {
        match phase {
            Phase::Sdk => {}
            Phase::Srv => t.add_srv(us(n)),
            _ => t.add(*phase, us(n)),
        }
    }
    c.record_request_phases_at(StatsService::Kv, &t, true, now);
}

/// One HTTP request, with phases `[encode, sdk, net, retry, stream]` in microseconds.
fn http_request(c: &StatsCollector, service: StatsService, now: Instant, phases: [u64; 5]) {
    let t = RequestTimings::started_at(now - us(phases.iter().sum()));
    for (phase, n) in Phase::HTTP_STREAMING.iter().zip(phases) {
        if *phase != Phase::Sdk {
            t.add(*phase, us(n));
        }
    }
    c.record_request_phases_at(service, &t, true, now);
}

#[test]
fn req_lines_follow_kv_lines_in_a_breakdown() {
    // Each field is its own max: the slow wake and the slow net come from different requests.
    let first = window(wall(14, 1, 0), |c, now| {
        record_kv(c, now);
        //              encode sdk conn compress out net  srv retry wake
        request(c, now, [500, 200, 0, 100, 100, 27_000, 200, 0, 200]);
    });
    let second = window(wall(14, 2, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(62), Some(us(300)), now);
        request(c, now, [800, 400, 0, 200, 100, 61_000, 300, 0, 300]);
        request(c, now, [100, 100, 0, 0, 100, 100, 100, 0, 2_400_000]);
    });
    let subs = vec![
        sub(wall(14, 0, 0), first, quiet()),
        sub(wall(14, 1, 0), second, quiet()),
    ];
    let lines = data_with(subs, true, 1).lines();
    assert!(
        lines[1].ends_with("· issue detected: kv sdk_delay wake=2.4s≥1s"),
        "{}",
        lines[1]
    );
    assert_eq!(
        &lines[2..7],
        [
            "      req max ms encode=0.8 sdk=0.4 conn=0 compress=0.2 out=0.1 net=61 srv=0.3 retry=0 wake=2400",
            " └ 14:00 kv    n=100 err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.1 max=6/31 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0",
            " └ 14:00 kv    req max ms encode=0.5 sdk=0.2 conn=0 compress=0.1 out=0.1 net=27 srv=0.2 retry=0 wake=0.2",
            " └ 14:01 kv    n=1 err=0 srv/app ms p50=0.3/62 p99=0.3/62 max=0.3/62 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0",
            " └ 14:01 kv    req max ms encode=0.8 sdk=0.4 conn=0 compress=0.2 out=0.1 net=61 srv=0.3 retry=0 wake=2400",
        ]
    );
}

#[test]
fn req_lines_need_a_breakdown_and_recorded_phases() {
    let idle = window(wall(14, 1, 0), |c, _| {
        c.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
    });
    let busy = window(wall(14, 2, 0), |c, now| {
        request(c, now, [0, 100, 0, 0, 100, 800, 0, 0, 100]);
        c.record_attempt_at(StatsService::Kv, ms(1), None, now);
        c.record_attempt_at(StatsService::Query, ms(1), None, now);
    });
    let req_lines = |d: IntervalData| -> Vec<String> {
        d.lines()
            .into_iter()
            .filter(|l| l.contains("req max"))
            .collect()
    };
    assert!(req_lines(data(idle.clone())).is_empty());
    assert!(req_lines(data(busy.clone())).is_empty());

    // Query recorded no phases; the idle sub-window completed no request.
    let subs = vec![
        sub(wall(14, 0, 0), idle, quiet()),
        sub(wall(14, 1, 0), busy, quiet()),
    ];
    let lines = req_lines(data_with(subs, true, 1));
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].starts_with("      req max ms "), "{lines:?}");
    assert!(
        lines[1].starts_with(" └ 14:01 kv    req max ms "),
        "{lines:?}"
    );
}

#[test]
fn http_services_get_req_lines_with_their_phases() {
    let w = window(wall(14, 1, 0), |c, now| {
        c.record_attempt_at(StatsService::Query, ms(110), None, now);
        c.record_error(StatsService::Query, "ParsingFailure");
        //                                          encode sdk  net     retry stream
        http_request(c, StatsService::Query, now, [100, 300, 12_000, 0, 95_000]);
        c.record_attempt_at(StatsService::Management, ms(40), None, now);
        // Management records no encode or stream: given here, they aren't shown.
        http_request(c, StatsService::Management, now, [5, 200, 40_000, 1_500, 7]);
    });
    let lines = data(w).lines();
    let req = "req max ms encode=0.1 sdk=0.3 net=12 retry=0 stream=95";
    assert_eq!(lines[2].trim_start(), req, "{lines:#?}");
    assert_eq!(lines[4], format!(" └ 14:00 query      {req}"), "{lines:#?}");
    assert!(lines[5].starts_with("management"), "{lines:#?}");
    assert_eq!(
        lines[6].trim_start(),
        "req max ms sdk=0.2 net=40 retry=1.5",
        "{lines:#?}"
    );
}

#[test]
fn sdk_delay_triggers_at_the_threshold_on_sdk_out_or_wake() {
    let kv = |phases: [u64; 9]| {
        let w = window(wall(14, 5, 0), |c, now| {
            c.record_attempt_at(StatsService::Kv, ms(1), None, now);
            request(c, now, phases);
        });
        triggers(&w, &quiet())
    };
    assert!(kv([0, 999_999, 0, 0, 0, 0, 0, 0, 0]).is_empty());
    assert_eq!(
        kv([0, 1_000_000, 0, 0, 0, 0, 0, 0, 0]),
        ["kv sdk_delay sdk=1s≥1s"]
    );
    assert_eq!(
        kv([0, 0, 0, 0, 1_500_000, 0, 0, 0, 0]),
        ["kv sdk_delay out=1.5s≥1s"]
    );
    assert_eq!(
        kv([0, 0, 0, 0, 0, 0, 0, 0, 2_400_000]),
        ["kv sdk_delay wake=2.4s≥1s"]
    );
    let slow = 5_000_000;
    assert!(kv([slow, 0, slow, slow, 0, slow, slow, slow, 0]).is_empty());

    let search = |phases: [u64; 5]| {
        let w = window(wall(14, 5, 0), |c, now| {
            c.record_attempt_at(StatsService::Search, ms(1), None, now);
            http_request(c, StatsService::Search, now, phases);
        });
        triggers(&w, &quiet())
    };
    assert_eq!(
        search([0, 1_200_000, 100, 0, 100]),
        ["search sdk_delay sdk=1.2s≥1s"]
    );
    // A long stream (the application's backpressure) or retry doesn't.
    assert!(search([0, 0, 100, slow, slow]).is_empty());
}

#[test]
fn sampled_intervals_show_the_rate_and_samp_max() {
    let w = window(wall(14, 1, 0), |c, now| {
        c.record_attempt_at(StatsService::Kv, ms(62), Some(us(300)), now);
        for _ in 0..99 {
            c.record_unsampled_attempt(StatsService::Kv);
        }
        request(c, now, [100, 100, 0, 0, 100, 100, 100, 0, 2_400_000]);
    });
    let empty = WindowSnapshot::empty(wall(14, 1, 0), wall(14, 2, 0));
    let subs = vec![
        sub(wall(14, 0, 0), w.clone(), quiet()),
        sub(wall(14, 1, 0), empty, quiet()),
    ];
    let d = data_with(subs, true, 100);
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

    let lines = data(w).lines();
    assert!(lines[0].ends_with("(5m)"), "{}", lines[0]);
    assert!(lines[1].contains(" max=0.3/62@"), "{}", lines[1]);
}

#[test]
fn sampling_times_one_in_n_per_service_and_counts_the_rest() {
    let c = StatsCollector::new(true);
    assert!((0..10).all(|_| c.sample(StatsService::Kv)));
    c.set_sample_every(4);
    assert_eq!((0..40).filter(|_| c.sample(StatsService::Kv)).count(), 10);
    // A busy service doesn't crowd out a quiet one.
    let mut query_timed = 0;
    for _ in 0..4 {
        for _ in 0..1000 {
            c.sample(StatsService::Kv);
        }
        query_timed += usize::from(c.sample(StatsService::Query));
    }
    assert_eq!(query_timed, 1);
    c.set_sample_every(0);
    assert_eq!(c.sample_every(), 1);

    c.record_unsampled_attempt(StatsService::Query);
    let w = c.rotate();
    let query = w.service(StatsService::Query);
    assert_eq!(query.attempts, 1);
    assert!(query.latency.max().is_none());
    assert!(w
        .active_services()
        .any(|s| s.service == StatsService::Query));
}

#[test]
fn collectors_with_different_rates_each_time_their_own_share() {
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
    let s = sys(&[(60, 10.0, 20.0)], GB, Some(3 * GB));
    let report = PeriodicStatsReport::new(data_with(vec![sub(wall(14, 0, 0), w, s)], true, 1));
    let json: serde_json::Value = serde_json::from_str(report.json()).unwrap();

    let id = report.data().spec.instance_id;
    assert_eq!(json["instance_id"], id.to_string());
    assert_eq!(json["start"], "2026-12-15T14:00:00.000Z");
    assert_eq!(json["end"], "2026-12-15T14:05:00.000Z");
    assert_eq!(json["partial"], false);
    assert_eq!(json["issues"], serde_json::json!(["kv req_errors=1≥1"]));

    assert_eq!(json["services"].as_array().unwrap().len(), 1);
    let kv = &json["services"][0];
    assert_eq!(kv["service"], "kv");
    assert_eq!(kv["attempts"], 100);
    assert_eq!(kv["errors"], serde_json::json!({"RequestCanceled": 1}));
    assert_eq!(kv["latency"]["max_us"], 31_000);
    assert_eq!(kv["latency"]["max_at"], "2026-12-15T14:03:12.000Z");
    assert_eq!(kv["server_latency"]["max_us"], 6_000);
    let failed = serde_json::json!({"ConnectTimeout": 1});
    assert_eq!(kv["connect_failed"], failed);
    assert_eq!(kv["unexpected_disconnects"], 0);
    assert_eq!(kv["closed"], 0);
    // Left out with no request phases, as the req line is.
    assert!(kv.get("request_phases_max_us").is_none());

    assert_eq!(json["net"]["retries"], serde_json::json!({"KV_LOCKED": 1}));
    assert_eq!(json["net"]["in_flight_max"], 0);
    assert_eq!(json["sys"]["process_cpu_avg_percent"], 10.0);
    assert_eq!(json["sys"]["memory_limit_bytes"], 3 * GB);

    let subs = json["sub_windows"].as_array().unwrap();
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0]["start"], "2026-12-15T14:00:00.000Z");
    assert_eq!(subs[0]["services"][0]["service"], "kv");

    assert_eq!(report.text(), report.data().lines().join("\n"));
}

#[test]
fn number_formats_round_at_their_boundaries() {
    let counts: Vec<_> = [999, 1000, 9960, 999_700, 1_200_000]
        .iter()
        .map(|n| count(*n))
        .collect();
    assert_eq!(counts, ["999", "1k", "10k", "1M", "1.2M"]);

    let sizes: Vec<_> = [1023, 48 * 1024, 1_258_291, 3 * GB]
        .iter()
        .map(|n| bytes(*n))
        .collect();
    assert_eq!(sizes, ["1023B", "48KB", "1.2MB", "3GB"]);

    let latencies: Vec<_> = [us(40), us(100), us(9_960), ms(2500)]
        .iter()
        .map(|d| millis(*d))
        .collect();
    assert_eq!(latencies, ["0", "0.1", "10", "2500"]);

    let durations: Vec<_> = [ms(999), ms(1000), ms(59_970), Duration::from_secs(150)]
        .iter()
        .map(|d| duration(*d))
        .collect();
    assert_eq!(durations, ["999ms", "1s", "1m", "2m30s"]);
}
