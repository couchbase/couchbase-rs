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

//! Benchmarks of the periodic stats instrumentation on the KV and HTTP hot paths. The KV one runs
//! get/upsert against the in-process fake memcached over loopback, with stats on and off.
//!
//! ```text
//! cargo test --release -p couchbase-core --lib kv_hot_path -- --ignored --nocapture
//! ```
//!
//! `cpu us/op` (client and fake server together) is the better measure: loopback throughput is
//! bound by wake-ups, so small CPU costs barely move it.
//!
//! Env overrides: `KV_BENCH_REPS` (7), `KV_BENCH_OPS` (ops per rep, 20000), `KV_BENCH_WORKERS`
//! (4), and `KV_BENCH_LOG`, a `tracing` filter to install a subscriber writing to a sink.

use crate::errmapcomponent::ErrMapComponent;
use crate::kv_orchestration::orchestrate_endpoint_kv_client;
use crate::kvclient::tests::{options, FakeMemcached};
use crate::kvclient::StdKvClient;
use crate::kvclient_babysitter::{KvTarget, StdKvClientBabysitter};
use crate::kvclient_ops::KvClientOps;
use crate::kvclientpool::StdKvClientPool;
use crate::kvendpointclientmanager::{
    KvEndpointClientManager, KvEndpointClientManagerOptions, StdKvEndpointClientManager,
};
use crate::memdx::client::Client;
use crate::memdx::request::{GetRequest, SetRequest};
use crate::retry::{orchestrate_retries_timed, RetryManager, RetryRequest, RetryStrategy};
use crate::retrybesteffort::BestEffortRetryStrategy;
use crate::stats::phases::PhaseRecorder;
use crate::stats::{time_phase, Phase, RequestTimings, StatsCollector, StatsService};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

type Manager = StdKvEndpointClientManager<
    StdKvClientPool<StdKvClientBabysitter<StdKvClient<Client>>, StdKvClient<Client>>,
    StdKvClient<Client>,
>;

struct Bench {
    manager: Arc<Manager>,
    retry: Arc<RetryManager>,
    strategy: Arc<dyn RetryStrategy>,
    stats: Arc<StatsCollector>,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Get,
    Upsert,
}

const VALUE: &[u8] = br#"{"name":"bench","value":12345}"#;

impl Bench {
    async fn new(port: u16) -> Self {
        let stats = Arc::new(StatsCollector::new(true));
        let (tx, _rx) = mpsc::channel(1);
        let client_opts = options(port, tx);
        let mut endpoints = HashMap::new();
        endpoints.insert(
            "endpoint".to_string(),
            KvTarget {
                address: client_opts.address.address.clone(),
                canonical_address: client_opts.address.canonical_address.clone(),
                tls_config: None,
            },
        );
        let manager = Arc::new(
            Manager::new(KvEndpointClientManagerOptions {
                id: "bench".to_string(),
                on_close_handler: Arc::new(|_| {}),
                on_demand_connect: false,
                num_pool_connections: 1,
                connect_throttle_period: Duration::from_millis(10),
                disable_decompression: false,
                bootstrap_options: client_opts.bootstrap_options,
                unsolicited_packet_tx: None,
                orphan_handler: None,
                tracing: Default::default(),
                stats: stats.clone(),
                sdk_shutdown: Default::default(),
                endpoints,
                authenticator: client_opts.authenticator,
                selected_bucket: None,
            })
            .await
            .unwrap(),
        );
        let retry = Arc::new(RetryManager::new(
            Arc::new(ErrMapComponent::new()),
            stats.clone(),
        ));
        Self {
            manager,
            retry,
            strategy: Arc::new(BestEffortRetryStrategy::default()),
            stats,
        }
    }

    /// One operation as the couchbase crate and crud component run it, minus routing.
    async fn op(&self, op: Op) {
        let timings = self.stats.is_enabled().then(RequestTimings::new);
        let timings = timings.as_ref();
        let value = match op {
            Op::Get => VALUE,
            Op::Upsert => time_phase(timings, Phase::Encode, || std::hint::black_box(VALUE)),
        };
        let phases = PhaseRecorder::new(&self.stats, StatsService::Kv, timings);
        let result = orchestrate_retries_timed(
            self.retry.clone(),
            self.strategy.clone(),
            RetryRequest::new("bench", true),
            timings,
            async || {
                orchestrate_endpoint_kv_client(
                    self.manager.clone(),
                    "endpoint",
                    timings,
                    async |client| match op {
                        Op::Get => client
                            .get(GetRequest::new(0, b"key", 0), timings)
                            .await
                            .map(|_| ())
                            .map_err(crate::error::Error::new_contextual_memdx_error),
                        Op::Upsert => client
                            .set(SetRequest::new(0, b"key", 0, 0, value, 1), timings)
                            .await
                            .map(|_| ())
                            .map_err(crate::error::Error::new_contextual_memdx_error),
                    },
                )
                .await
            },
        )
        .await;
        phases.complete();
        result.unwrap();
    }

    /// Runs `per_task` operations in each of `concurrency` tasks; returns the wall time.
    async fn run(self: &Arc<Self>, op: Op, concurrency: usize, per_task: usize) -> Duration {
        let start = Instant::now();
        let mut tasks = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let bench = self.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..per_task {
                    bench.op(op).await;
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        start.elapsed()
    }
}

fn env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Process CPU time (user + system), where the platform provides it.
fn cpu_time() -> Option<Duration> {
    crate::stats::sys::process_cpu_time()
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn kv_hot_path_bench() {
    let reps = env("KV_BENCH_REPS", 7);
    let ops = env("KV_BENCH_OPS", 20_000);
    let workers = env("KV_BENCH_WORKERS", 4);
    let log_filter = std::env::var("KV_BENCH_LOG").ok();
    if let Some(filter) = &log_filter {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
            .with_writer(std::io::sink)
            .with_ansi(false)
            .init();
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let server = FakeMemcached::start().await;
        let bench = Arc::new(Bench::new(server.port).await);
        // Wait for the pool's connection.
        for _ in 0..500 {
            if bench.manager.get_endpoint_client("endpoint").await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        println!(
            "kv_hot_path_bench: {reps} reps (median), {workers} workers, release={}, log={}",
            !cfg!(debug_assertions),
            log_filter.as_deref().unwrap_or("off (no subscriber)")
        );
        println!("op      conc  stats  ops/s       mean us/op  cpu us/op");
        for op in [Op::Get, Op::Upsert] {
            for concurrency in [1usize, 32] {
                let per_task = (ops / concurrency).max(1);
                let total = (per_task * concurrency) as f64;
                // Warm up both modes.
                for enabled in [false, true] {
                    bench.stats.set_enabled(enabled);
                    bench.run(op, concurrency, per_task / 4 + 1).await;
                }
                let mut rates = [Vec::new(), Vec::new()];
                let mut latencies = [Vec::new(), Vec::new()];
                let mut cpus = [Vec::new(), Vec::new()];
                for _ in 0..reps {
                    // Interleaved, so drift affects both modes alike.
                    for enabled in [false, true] {
                        bench.stats.set_enabled(enabled);
                        let cpu_before = cpu_time();
                        let elapsed = bench.run(op, concurrency, per_task).await;
                        if let (Some(before), Some(after)) = (cpu_before, cpu_time()) {
                            // Client and fake server together, per operation.
                            cpus[enabled as usize]
                                .push((after - before).as_secs_f64() * 1e6 / total);
                        }
                        let secs = elapsed.as_secs_f64();
                        rates[enabled as usize].push(total / secs);
                        // Each task runs its operations one after another.
                        latencies[enabled as usize].push(secs * 1e6 / per_task as f64);
                    }
                    // Keep the collector's windows small, as the reporter would.
                    bench.stats.rotate();
                }
                for enabled in [false, true] {
                    println!(
                        "{:<7} {:<5} {:<6} {:<11.0} {:<11.2} {}",
                        format!("{op:?}"),
                        concurrency,
                        if enabled { "on" } else { "off" },
                        median(rates[enabled as usize].clone()),
                        median(latencies[enabled as usize].clone()),
                        if cpus[enabled as usize].is_empty() {
                            "-".to_string()
                        } else {
                            format!("{:.2}", median(cpus[enabled as usize].clone()))
                        },
                    );
                }
            }
        }
    });
}

/// The request-phase bookkeeping of one timed KV request, without I/O.
#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn request_timings_micro_bench() {
    let n = env("KV_BENCH_MICRO_OPS", 2_000_000);
    let stats = StatsCollector::new(true);

    // The clock reads a timed request adds: encode (2), dispatch (2), read loop (1), record (1).
    let one = |timings: &RequestTimings| {
        time_phase(Some(timings), Phase::Encode, || std::hint::black_box(1));
        let started = Instant::now();
        let written = Instant::now();
        let read = Instant::now();
        timings.add(Phase::Out, written - started);
        timings.add(Phase::Net, read - written);
        timings.add_srv(Duration::from_micros(1));
        timings.add(Phase::Compress, Duration::ZERO);
        timings.add(Phase::Wake, read.elapsed());
    };

    let bench = |label: &str, f: &dyn Fn()| {
        for _ in 0..n / 10 {
            f();
        }
        let start = Instant::now();
        for _ in 0..n {
            f();
        }
        let ns = start.elapsed().as_nanos() as f64 / n as f64;
        println!("{label:<44} {ns:>7.1} ns/request");
    };

    println!("request_timings_micro_bench: {n} requests");
    bench("clock read (Instant::now), for scale", &|| {
        std::hint::black_box(Instant::now());
    });
    let start = Instant::now();
    bench("timings on the stack, phases, record", &|| {
        let timings = RequestTimings::started_at(start);
        one(&timings);
        stats.record_request_phases(StatsService::Kv, &timings, true);
    });
    stats.set_enabled(false);
    bench("stats off: record call only", &|| {
        let timings = RequestTimings::started_at(start);
        stats.record_request_phases(StatsService::Kv, std::hint::black_box(&timings), true);
    });
}

/// The periodic stats bookkeeping of one HTTP request (scope, encode, one attempt), without I/O.
#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn http_request_phases_micro_bench() {
    use crate::httpx::client::HttpAttempt;
    use crate::stats::request_scope;

    let n = env("HTTP_BENCH_MICRO_OPS", 1_000_000);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    async fn one(stats: &Arc<StatsCollector>) {
        request_scope::http_scope(stats, async {
            request_scope::http_service(StatsService::Query);
            let body = request_scope::time_encode(StatsService::Query, || std::hint::black_box(1));
            let mut attempt = HttpAttempt::start(stats, StatsService::Query, Instant::now());
            attempt = attempt.responded();
            std::hint::black_box(body);
            drop(attempt);
        })
        .await;
    }

    println!("http_request_phases_micro_bench: {n} requests");
    for (label, enabled, every) in [
        ("stats off", false, 1),
        ("stats on, timed (phases recorded)", true, 1),
        ("stats on, unsampled", true, u32::MAX),
    ] {
        let stats = Arc::new(StatsCollector::new(enabled));
        stats.set_sample_every(every);
        let ns = rt.block_on(async {
            for _ in 0..n / 10 {
                one(&stats).await;
            }
            let start = Instant::now();
            for _ in 0..n {
                one(&stats).await;
            }
            start.elapsed().as_nanos() as f64 / n as f64
        });
        println!("{label:<44} {ns:>7.1} ns/request");
    }
}
