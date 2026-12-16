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
use crate::error;
use crate::kvendpointclientmanager::KvEndpointClientManager;
use crate::retry::RetryReason;
use crate::stats::{wait_timed, Phase, RequestTimings};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

pub(crate) type KvClientManagerClientType<M> = <M as KvEndpointClientManager>::Client;

pub(crate) async fn orchestrate_kv_client<Resp, M, Fut>(
    manager: Arc<M>,
    operation: impl FnMut(Arc<KvClientManagerClientType<M>>) -> Fut,
) -> error::Result<Resp>
where
    M: KvEndpointClientManager,
    Fut: Future<Output = error::Result<Resp>> + Send,
{
    orchestrate_any_kv_client(manager, true, operation).await
}

/// As [`orchestrate_kv_client`], for housekeeping (e.g. collection ID fetches), whose dispatch
/// retries are not counted in the stats.
pub(crate) async fn orchestrate_housekeeping_kv_client<Resp, M, Fut>(
    manager: Arc<M>,
    operation: impl FnMut(Arc<KvClientManagerClientType<M>>) -> Fut,
) -> error::Result<Resp>
where
    M: KvEndpointClientManager,
    Fut: Future<Output = error::Result<Resp>> + Send,
{
    orchestrate_any_kv_client(manager, false, operation).await
}

async fn orchestrate_any_kv_client<Resp, M, Fut>(
    manager: Arc<M>,
    count_retries: bool,
    mut operation: impl FnMut(Arc<KvClientManagerClientType<M>>) -> Fut,
) -> error::Result<Resp>
where
    M: KvEndpointClientManager,
    Fut: Future<Output = error::Result<Resp>> + Send,
{
    loop {
        let client = manager.get_client().await?;

        let res = operation(client.clone()).await;
        return match res {
            Ok(r) => Ok(r),
            Err(e) => {
                if let Some(memdx_err) = e.is_memdx_error() {
                    if memdx_err.is_dispatch_error() {
                        // this was a dispatch error, so we can just try with
                        // a different client instead...
                        // Never reaches the retry manager, so it is counted here.
                        if count_retries {
                            manager
                                .stats()
                                .record_retry(RetryReason::SocketNotAvailable);
                        }
                        continue;
                    }
                }

                Err(e)
            }
        };
    }
}

/// Runs `operation` on a client for `endpoint`, on another if it fails to dispatch. The wait
/// for a client is the request's `conn` phase.
pub(crate) async fn orchestrate_endpoint_kv_client<Resp, M, Fut>(
    manager: Arc<M>,
    endpoint: &str,
    timings: Option<&RequestTimings>,
    mut operation: impl FnMut(Arc<KvClientManagerClientType<M>>) -> Fut,
) -> error::Result<Resp>
where
    M: KvEndpointClientManager,
    Fut: Future<Output = error::Result<Resp>> + Send,
{
    loop {
        // The clock is read only when a client has to be waited for.
        let client =
            wait_timed(timings, Phase::Conn, manager.get_endpoint_client(endpoint)).await?;

        let res = operation(client.clone()).await;
        return match res {
            Ok(r) => Ok(r),
            Err(e) => {
                if let Some(memdx_err) = e.is_memdx_error() {
                    if memdx_err.is_dispatch_error() {
                        // this was a dispatch error, so we can just try with
                        // a different client instead...
                        // Never reaches the retry manager, so it is counted here.
                        manager
                            .stats()
                            .record_retry(RetryReason::SocketNotAvailable);
                        continue;
                    }
                }

                Err(e)
            }
        };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::connection_outcome::ConnectFailureCategory;
    use crate::error::{Error, MemdxError};
    use crate::kvclient::tests::{options, FakeMemcached};
    use crate::kvclient::StdKvClient;
    use crate::kvclient_babysitter::{KvTarget, StdKvClientBabysitter};
    use crate::kvclientpool::StdKvClientPool;
    use crate::kvendpointclientmanager::{
        KvEndpointClientManagerOptions, StdKvEndpointClientManager,
    };
    use crate::memdx;
    use crate::memdx::client::Client;
    use crate::memdx::opcode::OpCode;
    use crate::stats::{StatsCollector, StatsService};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    pub(crate) type Manager = StdKvEndpointClientManager<
        StdKvClientPool<StdKvClientBabysitter<StdKvClient<Client>>, StdKvClient<Client>>,
        StdKvClient<Client>,
    >;

    /// A manager with one endpoint, `endpoint`, on `port`.
    pub(crate) async fn manager(port: u16, stats: &Arc<StatsCollector>) -> Arc<Manager> {
        let (tx, _rx) = mpsc::channel(1);
        let target = options(port, tx).address;
        Arc::new(new_manager(HashMap::from([("endpoint".to_string(), target)]), stats).await)
    }

    pub(crate) async fn new_manager(
        endpoints: HashMap<String, KvTarget>,
        stats: &Arc<StatsCollector>,
    ) -> Manager {
        let (tx, _rx) = mpsc::channel(1);
        let client_opts = options(1, tx);
        Manager::new(KvEndpointClientManagerOptions {
            id: "test".to_string(),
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
        .unwrap()
    }

    fn dispatch_error() -> error::Error {
        Error::new_contextual_memdx_error(MemdxError::new(memdx::error::Error::new_dispatch_error(
            1,
            OpCode::Get,
            Box::new(memdx::error::Error::new_message_error("connection gone")),
        )))
    }

    #[tokio::test]
    async fn dispatch_error_loops_count_as_retries() {
        let server = FakeMemcached::start().await;
        let stats = Arc::new(StatsCollector::new(true));
        let manager = manager(server.port, &stats).await;

        // Fails with a dispatch error twice, then succeeds.
        let calls = AtomicUsize::new(0);
        let op = |_client| {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if call < 2 {
                    Err(dispatch_error())
                } else {
                    Ok(())
                }
            }
        };
        orchestrate_kv_client(manager.clone(), op).await.unwrap();
        calls.store(1, Ordering::SeqCst);
        orchestrate_endpoint_kv_client(manager.clone(), "endpoint", None, op)
            .await
            .unwrap();
        // Housekeeping's dispatch retries are not counted.
        calls.store(1, Ordering::SeqCst);
        orchestrate_housekeeping_kv_client(manager.clone(), op)
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let snap = stats.rotate();
        assert_eq!(
            snap.net.retries,
            vec![(crate::retry::RetryReason::SocketNotAvailable, 3)]
        );
        // The connection the manager opened was counted by its babysitter.
        assert_eq!(snap.service(StatsService::Kv).connections.connected, 1);
    }

    #[tokio::test]
    async fn waiting_for_a_connection_is_the_conn_phase() {
        use crate::stats::{Phase, RequestTimings};

        // Nothing listens yet, so the manager's connection keeps failing until it does.
        let port = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().port()
        };
        let stats = Arc::new(StatsCollector::new(true));
        let manager = manager(port, &stats).await;

        let wait = Duration::from_millis(100);
        let timings = RequestTimings::new();
        let op = orchestrate_endpoint_kv_client(
            manager.clone(),
            "endpoint",
            Some(&timings),
            |_| async { Ok::<_, error::Error>(()) },
        );
        let listen = async {
            tokio::time::sleep(wait).await;
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
                .await
                .unwrap();
            FakeMemcached::start_on(listener)
        };
        let (result, _server) = tokio::join!(op, listen);
        result.unwrap();
        assert!(timings.get(Phase::Conn) >= wait, "{timings:?}");

        // Once connected, a client is ready at once: no time, and no clock read.
        let ready = RequestTimings::new();
        orchestrate_endpoint_kv_client(manager.clone(), "endpoint", Some(&ready), |_| async {
            Ok::<_, error::Error>(())
        })
        .await
        .unwrap();
        assert_eq!(ready.get(Phase::Conn), Duration::ZERO);
    }

    #[tokio::test]
    async fn a_refused_connection_counts_as_a_connect_failure() {
        // Bind then drop, so nothing listens on the port.
        let port = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().port()
        };
        let stats = Arc::new(StatsCollector::new(true));
        let _manager = manager(port, &stats).await;

        let mut refused = 0;
        for _ in 0..200 {
            let connections = stats.rotate().service(StatsService::Kv).connections.clone();
            assert_eq!(connections.connected, 0);
            refused += connections
                .connect_failed
                .iter()
                .filter(|(c, _)| *c == ConnectFailureCategory::ConnectionRefused)
                .map(|(_, n)| n)
                .sum::<u64>();
            if refused > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(refused > 0);
    }
}
