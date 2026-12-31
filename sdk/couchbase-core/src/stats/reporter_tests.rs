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

fn config(mode: PeriodicStatsMode, callback: PeriodicStatsCallback) -> PeriodicStatsConfig {
    PeriodicStatsConfig {
        mode,
        callback: Some(callback),
        ..PeriodicStatsConfig::new(InstanceId::new_random())
    }
}

fn start_with(
    callback: PeriodicStatsCallback,
    stats: &Arc<StatsCollector>,
    clock: Arc<TestClock>,
) -> PeriodicStatsHandle {
    let config = config(PeriodicStatsMode::CollectOnly, callback);
    PeriodicStatsHandle::start_with_clock(config, stats, clock).unwrap()
}

/// Starts in CollectOnly mode.
fn start(
    callback: PeriodicStatsCallback,
    stats: &Arc<StatsCollector>,
    at: SystemTime,
) -> PeriodicStatsHandle {
    start_with(callback, stats, TestClock::starting_at(at))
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

fn attempt(stats: &StatsCollector) {
    stats.record_attempt_at(
        StatsService::Kv,
        Duration::from_micros(300),
        None,
        Instant::now(),
    );
}

#[test]
fn boundaries_are_aligned_to_the_wall_clock() {
    let s = Schedule::new(Duration::from_secs(300), 5);
    let boundary = |at, ends_interval| Boundary { at, ends_interval };
    assert_eq!(
        s.next_after(wall(14, 2, 30), None),
        boundary(wall(14, 3, 0), false)
    );
    assert_eq!(
        s.next_after(wall(14, 4, 59), None),
        boundary(wall(14, 5, 0), true)
    );
    // Exactly on a boundary: the next one.
    assert_eq!(s.next_after(wall(14, 5, 0), None).at, wall(14, 6, 0));
    // Woken with the wall clock a little behind the boundary just handled: not that one again.
    let behind = wall(14, 5, 0) - Duration::from_millis(3);
    assert_eq!(
        s.next_after(behind, Some(wall(14, 5, 0))).at,
        wall(14, 6, 0)
    );
    // The clock stepped back an hour: follow it.
    assert_eq!(
        s.next_after(wall(13, 5, 30), Some(wall(14, 5, 0))).at,
        wall(13, 6, 0)
    );

    for sub_windows in [0, 1] {
        let s = Schedule::new(Duration::from_secs(60), sub_windows);
        assert_eq!(
            s.next_after(wall(14, 0, 1), None),
            boundary(wall(14, 1, 0), true)
        );
    }

    // Uneven sub-windows (10s in 3) still end on the interval.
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
fn intervals_are_aligned_and_dropping_delivers_the_final_one_synchronously() {
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let handle = start(callback, &stats, wall(14, 2, 30));

        attempt(&stats);
        run_for(Duration::from_millis(150_010)).await;
        assert_eq!(
            *reports.lock().unwrap(),
            [Seen {
                start: wall(14, 2, 30),
                end: wall(14, 5, 0),
                partial: true,
                sub_window_starts: vec![wall(14, 2, 30), wall(14, 3, 0), wall(14, 4, 0)],
                attempts: 1,
            }]
        );

        attempt(&stats);
        attempt(&stats);
        run_for(Duration::from_secs(300)).await;
        assert_eq!(
            reports.lock().unwrap()[1],
            Seen {
                start: wall(14, 5, 0),
                end: wall(14, 10, 0),
                partial: false,
                sub_window_starts: (5..10).map(|m| wall(14, m, 0)).collect(),
                attempts: 2,
            }
        );

        run_for(Duration::from_millis(99_990)).await;
        attempt(&stats);
        drop(handle);
        assert_eq!(
            reports.lock().unwrap()[2],
            Seen {
                start: wall(14, 10, 0),
                end: wall(14, 11, 40),
                partial: true,
                sub_window_starts: vec![wall(14, 10, 0), wall(14, 11, 0)],
                attempts: 1,
            }
        );
        // And the task is gone.
        run_for(Duration::from_secs(600)).await;
        assert_eq!(reports.lock().unwrap().len(), 3);
    });
}

#[test]
fn log_mode_logs_every_line_at_info_and_collect_only_does_not() {
    for mode in [PeriodicStatsMode::Log, PeriodicStatsMode::CollectOnly] {
        let ((), lines) = capture_logs(|| {
            paused_runtime().block_on(async {
                let stats = Arc::new(StatsCollector::new(true));
                let (callback, reports) = recording_callback();
                let clock = TestClock::starting_at(wall(14, 4, 30));
                let handle =
                    PeriodicStatsHandle::start_with_clock(config(mode, callback), &stats, clock);
                attempt(&stats);
                run_for(Duration::from_secs(31)).await;
                drop(handle);
                assert_eq!(reports.lock().unwrap().len(), 2);
            });
        });
        let info = at_level(&lines, "INFO");
        if mode == PeriodicStatsMode::CollectOnly {
            assert!(lines.is_empty(), "{lines:#?}");
            continue;
        }
        // Header, kv, net and sys, then the final interval's header, net and sys.
        assert_eq!(info.len(), 4 + 3, "{lines:#?}");
        assert!(
            info[0].ends_with("2026-12-15 14:04:30 to 14:05:00 UTC (30s, partial)"),
            "{}",
            info[0]
        );
        assert!(info[1].contains("kv    n=1 err=0"), "{}", info[1]);
    }
}

#[test]
fn disabled_mode_starts_nothing() {
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(false));
        let (callback, reports) = recording_callback();
        let config = config(PeriodicStatsMode::Disabled, callback);
        let clock = TestClock::starting_at(wall(14, 4, 30));
        assert!(PeriodicStatsHandle::start_with_clock(config, &stats, clock).is_none());
        run_for(Duration::from_secs(600)).await;
        assert!(reports.lock().unwrap().is_empty());
        assert_eq!(Arc::weak_count(&stats), 0);
    });
}

#[test]
fn connections_open_at_shutdown_count_as_closed_in_the_final_interval() {
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let closed = Arc::new(Mutex::new(Vec::new()));
        let sink = closed.clone();
        let callback: PeriodicStatsCallback = Arc::new(move |report: &PeriodicStatsReport| {
            let kv = &report.data().total.service(StatsService::Kv).connections;
            sink.lock()
                .unwrap()
                .push((kv.connected, kv.closed, kv.unexpected_disconnects));
        });
        let handle = start(callback, &stats, wall(14, 2, 30));
        for _ in 0..4 {
            stats.record_connection_event(StatsService::Kv, ConnectionEvent::Connected);
        }
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::Closed);
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
        // HTTP closes aren't all counted, so HTTP connections aren't closed at shutdown.
        stats.record_connection_event(StatsService::Query, ConnectionEvent::Connected);

        drop(handle);
        assert_eq!(*closed.lock().unwrap(), [(4, 3, 1)]);
        let snap = stats.rotate();
        assert_eq!(snap.service(StatsService::Query).connections.closed, 0);

        // Their own events, when they then close, are not counted again.
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::Closed);
        let kv = stats.rotate();
        assert_eq!(kv.service(StatsService::Kv).connections.closed, 0);
    });
}

#[test]
fn dropping_the_handle_after_the_runtime_is_gone_still_flushes() {
    let stats = Arc::new(StatsCollector::new(true));
    let (callback, reports) = recording_callback();
    let rt = paused_runtime();
    let handle = rt.block_on(async {
        let handle = start(callback, &stats, wall(14, 2, 30));
        run_for(Duration::from_secs(40)).await;
        handle
    });
    drop(rt);
    drop(handle);
    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].partial);
}

#[test]
fn the_reporter_stops_once_the_collector_is_gone() {
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let handle = start(callback, &stats, wall(14, 2, 30));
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
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, _reports) = recording_callback();
        let _handle = start(callback, &stats, wall(14, 2, 30));
        run_for(Duration::from_millis(1500)).await;
        // Starve the runtime: the next tick runs late.
        tokio::time::advance(Duration::from_millis(1700)).await;
        run_for(Duration::from_millis(10)).await;
        let lag = stats.rotate().net.sched_lag_max;
        assert!(lag >= Duration::from_millis(1000), "lag {lag:?}");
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
            callback,
            &stats,
            wall(14, 4, 59) + Duration::from_millis(800),
        );
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let lag = stats.rotate().net.sched_lag_max;
        assert!(lag < Duration::from_millis(150), "lag {lag:?}");
    });
}

#[test]
fn a_panicking_callback_is_reported_and_the_reporter_carries_on() {
    let ((), lines) = capture_logs(|| {
        paused_runtime().block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let calls = Arc::new(Mutex::new(0));
            let counter = calls.clone();
            let callback: PeriodicStatsCallback = Arc::new(move |_: &PeriodicStatsReport| {
                *counter.lock().unwrap() += 1;
                panic!("callback failed");
            });
            let _handle = start(callback, &stats, wall(14, 4, 30));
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
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let texts = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = texts.clone();
        let callback: PeriodicStatsCallback = Arc::new(move |r: &PeriodicStatsReport| {
            sink.lock().unwrap().push(r.text().to_string());
        });
        let _handle = start(callback, &stats, wall(14, 5, 0));
        run_for(Duration::from_secs(150)).await;
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::UnexpectedDisconnect);
        run_for(Duration::from_secs(151)).await;

        let texts = texts.lock().unwrap();
        assert_eq!(texts.len(), 1);
        let lines: Vec<_> = texts[0].lines().collect();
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
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let clock = TestClock::starting_at(wall(14, 1, 30));
        let _handle = start_with(callback, &stats, clock.clone());
        run_for(Duration::from_secs(1)).await;
        // Suspended for an hour: the monotonic sleep to 14:02 fires at 15:02 on the wall clock.
        clock.jump(Duration::from_secs(3600));
        run_for(Duration::from_millis(29_010)).await;
        let seen = |i: usize| {
            let s = reports.lock().unwrap()[i].clone();
            (s.start, s.end, s.partial, s.sub_window_starts)
        };
        assert_eq!(
            seen(0),
            (wall(14, 1, 30), wall(15, 2, 0), true, vec![wall(14, 1, 30)])
        );

        // Then back on schedule, from where it woke.
        run_for(Duration::from_secs(180)).await;
        assert_eq!(
            seen(1),
            (
                wall(15, 2, 0),
                wall(15, 5, 0),
                true,
                vec![wall(15, 2, 0), wall(15, 3, 0), wall(15, 4, 0)]
            )
        );
    });
}

#[test]
fn a_late_wake_up_within_the_interval_only_closes_the_window_at_now() {
    paused_runtime().block_on(async {
        let stats = Arc::new(StatsCollector::new(true));
        let (callback, reports) = recording_callback();
        let clock = TestClock::starting_at(wall(14, 0, 30));
        let handle = start_with(callback, &stats, clock.clone());
        run_for(Duration::from_secs(1)).await;
        // The 14:01 boundary fires at 14:03 on the wall clock.
        clock.jump(Duration::from_secs(120));
        run_for(Duration::from_secs(120)).await;
        assert!(reports.lock().unwrap().is_empty());
        drop(handle);
        assert_eq!(
            reports.lock().unwrap()[0].sub_window_starts,
            [wall(14, 0, 30), wall(14, 3, 0), wall(14, 4, 0)]
        );
    });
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
                    start(callback, &stats, at)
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
        paused_runtime().block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let at = TestClock::starting_at(wall(14, 2, 30));
            let (b_callback, b_reports) = recording_callback();
            let b = config(PeriodicStatsMode::Log, b_callback);
            let b = PeriodicStatsHandle::start_with_clock(b, &stats, at.clone());
            let to_drop = Arc::new(Mutex::new(b));
            let a_callback: PeriodicStatsCallback = Arc::new(move |_: &PeriodicStatsReport| {
                // Taken out first, so this callback holds no lock while it drops.
                let handle = to_drop.lock().unwrap().take();
                drop(handle);
            });
            let a = config(PeriodicStatsMode::Log, a_callback);
            let a = PeriodicStatsHandle::start_with_clock(a, &stats, at);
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
        paused_runtime().block_on(async {
            let stats = Arc::new(StatsCollector::new(true));
            let own: Arc<Mutex<Option<PeriodicStatsHandle>>> = Arc::default();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let (to_drop, sink) = (own.clone(), seen.clone());
            let callback: PeriodicStatsCallback = Arc::new(move |r: &PeriodicStatsReport| {
                sink.lock().unwrap().push(r.data().end);
                let handle = to_drop.lock().unwrap().take();
                drop(handle);
            });
            let config = config(PeriodicStatsMode::Log, callback);
            let clock = TestClock::starting_at(wall(14, 4, 30));
            *own.lock().unwrap() = PeriodicStatsHandle::start_with_clock(config, &stats, clock);
            run_for(Duration::from_secs(60)).await;
            // The interval ending at 14:05, then the final one, straight after.
            assert_eq!(*seen.lock().unwrap(), [wall(14, 5, 0), wall(14, 5, 0)]);
        });
    });
}
