use super::*;
use crate::stats::{ConnectionEvent, StatsService};
use crate::test_support::{at_level, capture_logs};
use chrono::{TimeZone, Utc};

/// 2026-12-15 at `h:m:s` UTC.
fn wall(h: u32, m: u32, s: u32) -> SystemTime {
    Utc.with_ymd_and_hms(2026, 12, 15, h, m, s).unwrap().into()
}

/// A wall clock that moves with tokio's (paused) clock from `start`, and can jump forward on
/// its own (a suspend, or the wall clock stepping).
struct TestClock {
    start: SystemTime,
    at: tokio::time::Instant,
    jumped: Mutex<Duration>,
}

impl TestClock {
    fn starting_at(start: SystemTime) -> Arc<Self> {
        Arc::new(Self {
            start,
            at: tokio::time::Instant::now(),
            jumped: Mutex::new(Duration::ZERO),
        })
    }

    fn jump(&self, by: Duration) {
        *self.jumped.lock().unwrap() += by;
    }
}

impl WallClock for TestClock {
    fn now(&self) -> SystemTime {
        self.start + self.at.elapsed() + *self.jumped.lock().unwrap()
    }
}

/// What a report was made of, as the callback saw it.
#[derive(Clone, Debug, PartialEq)]
struct Seen {
    start: SystemTime,
    end: SystemTime,
    partial: bool,
    sub_window_starts: Vec<SystemTime>,
    attempts: u64,
}

type Reports = Arc<Mutex<Vec<Seen>>>;

fn recording_callback() -> (PeriodicStatsCallback, Reports) {
    let reports = Reports::default();
    let sink = reports.clone();
    let callback: PeriodicStatsCallback = Arc::new(move |report: &PeriodicStatsReport| {
        let d = report.data();
        sink.lock().unwrap().push(Seen {
            start: d.start,
            end: d.end,
            partial: d.partial,
            sub_window_starts: d.sub_windows.iter().map(|s| s.start).collect(),
            attempts: d.total.service(StatsService::Kv).attempts,
        });
    });
    (callback, reports)
}

fn config(mode: PeriodicStatsMode, callback: Option<PeriodicStatsCallback>) -> PeriodicStatsConfig {
    PeriodicStatsConfig {
        mode,
        callback,
        ..PeriodicStatsConfig::new(InstanceId::new_random())
    }
}

fn start(
    config: PeriodicStatsConfig,
    stats: &Arc<StatsCollector>,
    at: SystemTime,
) -> PeriodicStatsHandle {
    PeriodicStatsHandle::start_with_clock(config, stats, TestClock::starting_at(at)).unwrap()
}

fn paused_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}

/// Lets tokio's paused clock run `d` forward, firing every timer due on the way.
async fn run_for(d: Duration) {
    tokio::time::sleep(d).await;
}

#[test]
fn boundaries_are_aligned_to_the_wall_clock() {
    let s = Schedule::new(Duration::from_secs(300), 5);
    assert_eq!(
        s.next_after(wall(14, 2, 30), None),
        Boundary {
            at: wall(14, 3, 0),
            ends_interval: false
        }
    );
    assert_eq!(
        s.next_after(wall(14, 4, 59), None),
        Boundary {
            at: wall(14, 5, 0),
            ends_interval: true
        }
    );
    // Exactly on a boundary: the next one.
    assert_eq!(s.next_after(wall(14, 5, 0), None).at, wall(14, 6, 0));
    // Woken with the wall clock a little behind the boundary just handled: not that one again.
    assert_eq!(
        s.next_after(
            wall(14, 5, 0) - Duration::from_millis(3),
            Some(wall(14, 5, 0))
        )
        .at,
        wall(14, 6, 0)
    );
    // The clock stepped back an hour: follow it.
    assert_eq!(
        s.next_after(wall(13, 5, 30), Some(wall(14, 5, 0))).at,
        wall(13, 6, 0)
    );
}

#[test]
fn sub_windows_off_means_one_boundary_per_interval() {
    for n in [0, 1] {
        let s = Schedule::new(Duration::from_secs(60), n);
        assert_eq!(
            s.next_after(wall(14, 0, 1), None),
            Boundary {
                at: wall(14, 1, 0),
                ends_interval: true
            }
        );
    }
}

#[test]
fn uneven_sub_windows_still_end_on_the_interval() {
    // 10s in 3: 3.333..s each.
    let s = Schedule::new(Duration::from_secs(10), 3);
    let mut t = wall(14, 0, 0);
    let mut ends = Vec::new();
    for _ in 0..6 {
        let b = s.next_after(t, Some(t));
        ends.push(b.ends_interval);
        t = b.at;
    }
    assert_eq!(t, wall(14, 0, 20));
    assert_eq!(ends, [false, false, true, false, false, true]);
}

#[test]
fn first_interval_is_partial_then_full_with_every_sub_window_rotated() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 2, 30),
        );

        stats.record_attempt_at(
            StatsService::Kv,
            Duration::from_micros(300),
            None,
            Instant::now(),
        );
        run_for(Duration::from_secs(150) + Duration::from_millis(10)).await;
        {
            let seen = reports.lock().unwrap();
            assert_eq!(seen.len(), 1);
            assert_eq!(
                seen[0],
                Seen {
                    start: wall(14, 2, 30),
                    end: wall(14, 5, 0),
                    partial: true,
                    sub_window_starts: vec![wall(14, 2, 30), wall(14, 3, 0), wall(14, 4, 0)],
                    attempts: 1,
                }
            );
        }

        stats.record_attempt_at(
            StatsService::Kv,
            Duration::from_micros(300),
            None,
            Instant::now(),
        );
        stats.record_attempt_at(
            StatsService::Kv,
            Duration::from_micros(300),
            None,
            Instant::now(),
        );
        run_for(Duration::from_secs(300)).await;
        {
            let seen = reports.lock().unwrap();
            assert_eq!(seen.len(), 2);
            assert_eq!(
                seen[1],
                Seen {
                    start: wall(14, 5, 0),
                    end: wall(14, 10, 0),
                    partial: false,
                    sub_window_starts: (5..10).map(|m| wall(14, m, 0)).collect(),
                    attempts: 2,
                }
            );
        }
        drop(handle);
    });
}

#[test]
fn log_mode_logs_every_line_at_info_and_calls_the_callback() {
    let ((), lines) = capture_logs(|| {
        let rt = paused_runtime();
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let (callback, reports) = recording_callback();
            let _handle = start(
                config(PeriodicStatsMode::Log, Some(callback)),
                &stats,
                wall(14, 4, 30),
            );
            stats.record_attempt_at(
                StatsService::Kv,
                Duration::from_micros(300),
                None,
                Instant::now(),
            );
            run_for(Duration::from_secs(31)).await;
            assert_eq!(reports.lock().unwrap().len(), 1);
        });
    });
    let info = at_level(&lines, "INFO");
    // The interval, then the final one (with no kv activity) when the handle drops.
    assert_eq!(info.len(), 4 + 3, "{lines:#?}");
    assert!(
        info[0].contains("Periodic stats for instance "),
        "{}",
        info[0]
    );
    assert!(
        info[0].ends_with("2026-12-15 14:04:30 to 14:05:00 UTC (30s, partial)"),
        "{}",
        info[0]
    );
    assert!(info[1].contains("kv    n=1 err=0"), "{}", info[1]);
    assert!(info[2].contains("net   inflight"), "{}", info[2]);
    assert!(info[3].contains("sys   "), "{}", info[3]);
}

#[test]
fn log_mode_without_a_callback_only_logs() {
    let ((), lines) = capture_logs(|| {
        let rt = paused_runtime();
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let _handle = start(
                config(PeriodicStatsMode::Log, None),
                &stats,
                wall(14, 4, 30),
            );
            run_for(Duration::from_secs(31)).await;
        });
    });
    // Header, net and sys, for the interval and the final one.
    assert_eq!(at_level(&lines, "INFO").len(), 3 + 3, "{lines:#?}");
}

#[test]
fn collect_only_mode_calls_the_callback_without_logging() {
    let ((), lines) = capture_logs(|| {
        let rt = paused_runtime();
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let (callback, reports) = recording_callback();
            let handle = start(
                config(PeriodicStatsMode::CollectOnly, Some(callback)),
                &stats,
                wall(14, 4, 30),
            );
            run_for(Duration::from_secs(31)).await;
            drop(handle);
            assert_eq!(reports.lock().unwrap().len(), 2);
        });
    });
    assert!(lines.is_empty(), "{lines:#?}");
}

#[test]
fn disabled_mode_starts_nothing() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(false));
        let (callback, reports) = recording_callback();
        assert!(PeriodicStatsHandle::start_with_clock(
            config(PeriodicStatsMode::Disabled, Some(callback)),
            &stats,
            TestClock::starting_at(wall(14, 4, 30)),
        )
        .is_none());
        run_for(Duration::from_secs(600)).await;
        assert!(reports.lock().unwrap().is_empty());
        // Nothing holds the collector but this test.
        assert_eq!(Arc::weak_count(&stats), 0);
    });
}

#[test]
fn connections_open_at_shutdown_count_as_closed_in_the_final_interval() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let closed = Arc::new(Mutex::new(Vec::new()));
        let sink = closed.clone();
        let callback: PeriodicStatsCallback = Arc::new(move |report: &PeriodicStatsReport| {
            let kv = &report.data().total.service(StatsService::Kv).connections;
            sink.lock()
                .unwrap()
                .push((kv.connected, kv.closed, kv.unexpected_disconnects));
        });
        let handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 2, 30),
        );
        for _ in 0..4 {
            stats.record_connection_event(StatsService::Kv, ConnectionEvent::Connected);
        }
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::Closed);
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
        // HTTP closes aren't all counted, so HTTP connections aren't closed at shutdown.
        stats.record_connection_event(StatsService::Query, ConnectionEvent::Connected);

        drop(handle);
        // The two still open are closed by the shutdown, after the final interval: counted in it.
        assert_eq!(*closed.lock().unwrap(), [(4, 3, 1)]);
        let snap = stats.rotate();
        assert_eq!(snap.service(StatsService::Query).connections.closed, 0);

        // Their own events, when they then close, are not counted again.
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::Closed);
        assert_eq!(
            stats.rotate().service(StatsService::Kv).connections.closed,
            0
        );
    });
}

#[test]
fn dropping_the_handle_delivers_the_final_partial_interval_synchronously() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 2, 30),
        );
        run_for(Duration::from_secs(100)).await;
        stats.record_attempt_at(
            StatsService::Kv,
            Duration::from_micros(300),
            None,
            Instant::now(),
        );
        assert!(reports.lock().unwrap().is_empty());

        drop(handle);
        // Delivered before drop returned, with no await in between.
        let seen = reports.lock().unwrap().clone();
        assert_eq!(
            seen,
            [Seen {
                start: wall(14, 2, 30),
                end: wall(14, 4, 10),
                partial: true,
                sub_window_starts: vec![wall(14, 2, 30), wall(14, 3, 0), wall(14, 4, 0)],
                attempts: 1,
            }]
        );

        // And the task is gone: nothing more arrives.
        run_for(Duration::from_secs(600)).await;
        assert_eq!(reports.lock().unwrap().len(), 1);
    });
}

#[test]
fn the_final_interval_is_logged_on_drop() {
    let ((), lines) = capture_logs(|| {
        let rt = paused_runtime();
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let handle = start(
                config(PeriodicStatsMode::Log, None),
                &stats,
                wall(14, 2, 30),
            );
            run_for(Duration::from_secs(10)).await;
            drop(handle);
        });
    });
    let info = at_level(&lines, "INFO");
    assert_eq!(info.len(), 3, "{lines:#?}");
    assert!(
        info[0].ends_with("14:02:30 to 14:02:40 UTC (10s, partial)"),
        "{}",
        info[0]
    );
}

#[test]
fn the_reporter_stops_once_the_collector_is_gone() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 2, 30),
        );
        run_for(Duration::from_secs(1)).await;
        drop(stats);
        run_for(Duration::from_secs(2)).await;
        assert!(handle.task.is_finished());

        // No sub-window was completed, so there is nothing to flush.
        drop(handle);
        assert!(reports.lock().unwrap().is_empty());
    });
}

#[test]
fn sched_lag_is_recorded_on_the_one_second_tick() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, _reports) = recording_callback();
        let _handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 2, 30),
        );
        // Let the reporter take its first ticks.
        run_for(Duration::from_millis(1500)).await;
        // Then starve the runtime: the next tick runs late.
        tokio::time::advance(Duration::from_millis(1700)).await;
        run_for(Duration::from_millis(10)).await;
        let lag = stats.rotate().net.sched_lag_max;
        assert!(lag >= Duration::from_millis(1000), "lag {lag:?}");
    });
}

#[test]
fn a_panicking_callback_is_reported_and_the_reporter_carries_on() {
    let ((), lines) = capture_logs(|| {
        let rt = paused_runtime();
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let calls = Arc::new(Mutex::new(0));
            let counter = calls.clone();
            let callback: PeriodicStatsCallback = Arc::new(move |_: &PeriodicStatsReport| {
                *counter.lock().unwrap() += 1;
                panic!("callback failed");
            });
            let _handle = start(
                config(PeriodicStatsMode::CollectOnly, Some(callback)),
                &stats,
                wall(14, 4, 30),
            );
            run_for(Duration::from_secs(31 + 300)).await;
            assert_eq!(*calls.lock().unwrap(), 2);
        });
    });
    let warns = at_level(&lines, "WARN");
    // Two intervals, and the final one on drop.
    assert_eq!(warns.len(), 3, "{lines:#?}");
    // Tagged as user data, which another test may be redacting meanwhile.
    assert!(warns[0].contains("The periodic stats callback panicked: "));
    assert!(warns[0].contains("callback failed"));
}

#[test]
fn sub_window_breakdown_follows_the_reporters_sub_windows() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let texts = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = texts.clone();
        let callback: PeriodicStatsCallback = Arc::new(move |r: &PeriodicStatsReport| {
            sink.lock().unwrap().push(r.text().to_string());
        });
        let _handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 5, 0),
        );
        run_for(Duration::from_secs(150)).await;
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
        run_for(Duration::from_secs(151)).await;

        let texts = texts.lock().unwrap();
        assert_eq!(texts.len(), 1);
        let lines: Vec<_> = texts[0].lines().collect();
        assert!(
            lines[0].ends_with("14:05:00 to 14:10:00 UTC (5m)"),
            "{}",
            lines[0]
        );
        assert!(
            lines[1].ends_with("issue detected: kv disconnects=1≥1"),
            "{}",
            lines[1]
        );
        let kv_subs: Vec<_> = lines
            .iter()
            .filter(|l| l.starts_with(" └ ") && l.contains(" kv "))
            .collect();
        assert_eq!(kv_subs.len(), 5, "{lines:#?}");
        assert!(kv_subs[0].starts_with(" └ 14:05 kv    n=0"));
        assert!(kv_subs[2].contains("unexpected=1"), "{}", kv_subs[2]);
    });
}

#[test]
fn a_late_wake_up_closes_the_window_at_now_and_ends_the_interval() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let clock = TestClock::starting_at(wall(14, 1, 30));
        let handle = PeriodicStatsHandle::start_with_clock(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            clock.clone(),
        )
        .unwrap();
        run_for(Duration::from_secs(1)).await;
        // Suspended for an hour: the monotonic sleep to 14:02 fires at 15:02 on the wall clock.
        clock.jump(Duration::from_secs(3600));
        run_for(Duration::from_secs(29) + Duration::from_millis(10)).await;
        {
            let seen = reports.lock().unwrap();
            assert_eq!(seen.len(), 1, "{seen:#?}");
            assert_eq!(seen[0].start, wall(14, 1, 30));
            assert_eq!(seen[0].end, wall(15, 2, 0));
            assert!(seen[0].partial);
            assert_eq!(seen[0].sub_window_starts, [wall(14, 1, 30)]);
        }

        // Then back on schedule, from where it woke.
        run_for(Duration::from_secs(180)).await;
        {
            let seen = reports.lock().unwrap();
            assert_eq!(seen.len(), 2, "{seen:#?}");
            assert_eq!(seen[1].start, wall(15, 2, 0));
            assert_eq!(seen[1].end, wall(15, 5, 0));
            assert!(seen[1].partial);
            assert_eq!(
                seen[1].sub_window_starts,
                [wall(15, 2, 0), wall(15, 3, 0), wall(15, 4, 0)]
            );
        }
        drop(handle);
    });
}

#[test]
fn a_late_wake_up_within_the_interval_only_closes_the_window_at_now() {
    let rt = paused_runtime();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let clock = TestClock::starting_at(wall(14, 0, 30));
        let handle = PeriodicStatsHandle::start_with_clock(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            clock.clone(),
        )
        .unwrap();
        run_for(Duration::from_secs(1)).await;
        // The 14:01 boundary fires at 14:03 on the wall clock.
        clock.jump(Duration::from_secs(120));
        run_for(Duration::from_secs(120)).await;
        assert!(reports.lock().unwrap().is_empty());
        drop(handle);
        let seen = reports.lock().unwrap();
        assert_eq!(
            seen[0].sub_window_starts,
            [wall(14, 0, 30), wall(14, 3, 0), wall(14, 4, 0)]
        );
    });
}

#[test]
fn dropping_the_handle_after_the_runtime_is_gone_still_flushes() {
    let stats = Arc::new(StatsCollector::new(true));
    let (callback, reports) = recording_callback();
    let rt = paused_runtime();
    let handle = rt.block_on(async {
        let handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 2, 30),
        );
        run_for(Duration::from_secs(40)).await;
        handle
    });
    drop(rt);
    drop(handle);
    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].partial);
}

/// Runs `f` on its own thread, failing if it doesn't finish (a deadlock).
fn without_deadlock(f: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        f();
        let _ = done.send(());
    });
    finished
        .recv_timeout(Duration::from_secs(20))
        .expect("deadlocked, or panicked");
}

#[test]
fn reports_from_two_instances_at_the_same_boundary_do_not_interleave() {
    without_deadlock(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            // Just before a boundary, in real time.
            let at = wall(14, 4, 59) + Duration::from_millis(900);
            let handles: Vec<_> = ["a", "b"]
                .into_iter()
                .map(|name| {
                    let sink = events.clone();
                    let callback: PeriodicStatsCallback =
                        Arc::new(move |_: &PeriodicStatsReport| {
                            sink.lock().unwrap().push(format!("{name} start"));
                            std::thread::sleep(Duration::from_millis(50));
                            sink.lock().unwrap().push(format!("{name} end"));
                        });
                    start(
                        config(PeriodicStatsMode::CollectOnly, Some(callback)),
                        &stats,
                        at,
                    )
                })
                .collect();
            while events.lock().unwrap().len() < 4 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            drop(handles);
        });
        let events = events.lock().unwrap();
        // Two interval reports and two final ones, each delivered whole.
        assert_eq!(events.len(), 8, "{events:#?}");
        for pair in events.chunks(2) {
            let name = &pair[0][..1];
            assert_eq!(pair, [format!("{name} start"), format!("{name} end")]);
        }
    });
}

#[test]
fn a_callback_that_drops_another_instance_does_not_deadlock() {
    without_deadlock(|| {
        let rt = paused_runtime();
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let (b_callback, b_reports) = recording_callback();
            let b = Arc::new(Mutex::new(Some(start(
                config(PeriodicStatsMode::Log, Some(b_callback)),
                &stats,
                wall(14, 2, 30),
            ))));
            let to_drop = b.clone();
            let a_callback: PeriodicStatsCallback = Arc::new(move |_: &PeriodicStatsReport| {
                // Taken out first, so this callback holds no lock while it drops.
                let handle = to_drop.lock().unwrap().take();
                drop(handle);
            });
            let a = start(
                config(PeriodicStatsMode::Log, Some(a_callback)),
                &stats,
                wall(14, 2, 30),
            );
            run_for(Duration::from_secs(10)).await;
            drop(a);
            // B's final interval was delivered, nested inside A's.
            assert_eq!(b_reports.lock().unwrap().len(), 1);
        });
    });
}

#[test]
fn a_callback_that_drops_its_own_instance_gets_the_final_report_next() {
    without_deadlock(|| {
        let rt = paused_runtime();
        rt.block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let own: Arc<Mutex<Option<PeriodicStatsHandle>>> = Arc::default();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let (to_drop, sink) = (own.clone(), seen.clone());
            let callback: PeriodicStatsCallback = Arc::new(move |r: &PeriodicStatsReport| {
                sink.lock().unwrap().push(r.data().end);
                let handle = to_drop.lock().unwrap().take();
                drop(handle);
            });
            *own.lock().unwrap() = Some(start(
                config(PeriodicStatsMode::Log, Some(callback)),
                &stats,
                wall(14, 4, 30),
            ));
            run_for(Duration::from_secs(60)).await;
            // The interval ending at 14:05, then the final one, straight after (same instant).
            assert_eq!(*seen.lock().unwrap(), [wall(14, 5, 0), wall(14, 5, 0)]);
        });
    });
}

#[test]
fn the_reporters_own_work_is_not_sched_lag() {
    // Real time: the callback blocks the only runtime thread past the next 1s tick.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let callback: PeriodicStatsCallback = Arc::new(|_: &PeriodicStatsReport| {
            std::thread::sleep(Duration::from_millis(1200));
        });
        // The boundary is 200ms away; the tick after it is due at 1s, while the callback runs.
        let _handle = start(
            config(PeriodicStatsMode::CollectOnly, Some(callback)),
            &stats,
            wall(14, 4, 59) + Duration::from_millis(800),
        );
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let lag = stats.rotate().net.sched_lag_max;
        assert!(lag < Duration::from_millis(150), "lag {lag:?}");
    });
}
