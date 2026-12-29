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
use crate::authenticator::Authenticator;
use crate::error;
use crate::kvclient::{KvClient, KvClientBootstrapOptions, UnsolicitedPacketSender};
use crate::kvclient_babysitter::{KvClientBabysitter, KvTarget};
use crate::kvclient_ops::KvClientOps;
use crate::kvclientpool::{KvClientPool, KvClientPoolOptions};
use crate::log_redaction::{not_sensitive, system_data_list, user_data};
use crate::logging::kv::OpenReason;
use crate::logging::outcome::CloseReason;
use crate::memdx::dispatcher::OrphanResponseHandler;
use crate::memdx::request::PingRequest;
use crate::memdx::response::PingResponse;
use crate::results::diagnostics::EndpointDiagnostics;
use crate::tracingcomponent::TracingComponent;
use arc_swap::ArcSwap;
use futures::future::join_all;
use futures::AsyncWriteExt;
use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, trace};
use uuid::Uuid;

pub(crate) trait KvEndpointClientManager: Sized + Send + Sync {
    type Client: KvClient + KvClientOps + Send + Sync;

    async fn new(opts: KvEndpointClientManagerOptions) -> error::Result<Self>;

    fn get_client(&self) -> impl Future<Output = error::Result<Arc<Self::Client>>> + Send;
    fn get_endpoint_client(
        &self,
        endpoint: &str,
    ) -> impl Future<Output = error::Result<Arc<Self::Client>>> + Send;
    fn update_endpoints(
        &self,
        endpoints: HashMap<String, KvTarget>,
        add_only: bool,
        rev: Option<(i64, i64)>,
    ) -> impl Future<Output = error::Result<()>> + Send;
    fn update_auth(&self, authenticator: Authenticator) -> impl Future<Output = ()> + Send;
    fn ping_all_clients(
        &self,
        req: PingRequest,
    ) -> impl Future<Output = HashMap<String, Vec<error::Result<PingResponse>>>> + Send;
    fn endpoint_diagnostics(&self) -> impl Future<Output = Vec<EndpointDiagnostics>> + Send;
    fn get_client_per_endpoint(
        &self,
    ) -> impl Future<Output = error::Result<Vec<Arc<Self::Client>>>> + Send;
    // async fn update_selected_bucket(&self, bucket_name: String);
}

pub(crate) type KvEndpointClientManagerCloseHandler = Arc<dyn Fn(String) + Send + Sync>;

pub(crate) struct KvEndpointClientManagerOptions {
    pub id: String,
    pub on_close_handler: KvEndpointClientManagerCloseHandler,

    pub on_demand_connect: bool,
    pub num_pool_connections: usize,
    pub connect_throttle_period: Duration,
    pub disable_decompression: bool,
    pub bootstrap_options: KvClientBootstrapOptions,
    pub unsolicited_packet_tx: Option<UnsolicitedPacketSender>,
    pub orphan_handler: Option<OrphanResponseHandler>,
    pub tracing: Arc<TracingComponent>,
    pub sdk_shutdown: CancellationToken,

    pub endpoints: HashMap<String, KvTarget>,
    pub authenticator: Authenticator,
    pub selected_bucket: Option<String>,
}

struct KvEndpointClientManagerFastState<P, K>
where
    P: KvClientPool<Client = K>,
    K: KvClient,
{
    client_pools: HashMap<String, Arc<P>>,
}

struct KvEndpointClientManagerSlowState<P, K>
where
    P: KvClientPool<Client = K>,
    K: KvClient,
{
    auth: Authenticator,
    selected_bucket: Option<String>,
    client_pools: HashMap<String, Arc<P>>,
}

pub(crate) struct StdKvEndpointClientManager<P, K>
where
    P: KvClientPool<Client = K>,
    K: KvClient,
{
    id: String,

    on_close_handler: KvEndpointClientManagerCloseHandler,

    on_demand_connect: bool,
    num_pool_connections: usize,
    connect_throttle_period: Duration,
    disable_decompression: bool,
    bootstrap_options: KvClientBootstrapOptions,
    unsolicited_packet_tx: Option<UnsolicitedPacketSender>,
    orphan_handler: Option<OrphanResponseHandler>,
    tracing: Arc<TracingComponent>,
    sdk_shutdown: CancellationToken,

    slow_state: Arc<Mutex<KvEndpointClientManagerSlowState<P, K>>>,
    fast_state: ArcSwap<KvEndpointClientManagerFastState<P, K>>,
}

impl<P, K> KvEndpointClientManager for StdKvEndpointClientManager<P, K>
where
    P: KvClientPool<Client = K>,
    K: KvClient + KvClientOps,
{
    type Client = K;

    async fn new(opts: KvEndpointClientManagerOptions) -> error::Result<Self> {
        let slow_state = KvEndpointClientManagerSlowState {
            auth: opts.authenticator,
            selected_bucket: opts.selected_bucket,
            client_pools: HashMap::new(),
        };

        let fast_state = KvEndpointClientManagerFastState {
            client_pools: HashMap::new(),
        };

        let mgr = StdKvEndpointClientManager {
            id: opts.id,
            on_close_handler: opts.on_close_handler,
            on_demand_connect: opts.on_demand_connect,
            num_pool_connections: opts.num_pool_connections,
            connect_throttle_period: opts.connect_throttle_period,
            disable_decompression: opts.disable_decompression,
            bootstrap_options: opts.bootstrap_options,
            unsolicited_packet_tx: opts.unsolicited_packet_tx,
            orphan_handler: opts.orphan_handler,
            tracing: opts.tracing,
            sdk_shutdown: opts.sdk_shutdown,

            slow_state: Arc::new(Mutex::new(slow_state)),
            fast_state: ArcSwap::from_pointee(fast_state),
        };

        mgr.update_endpoints(opts.endpoints, false, None).await?;

        Ok(mgr)
    }

    async fn get_client(&self) -> error::Result<Arc<K>> {
        let state = self.fast_state.load();

        // Just pick one at random for now
        if let Some(pool) = state.client_pools.values().next() {
            return pool.get_client().await;
        }

        // No KV endpoint at all: surfaced to users as ServiceNotAvailable(KV).
        Err(error::ErrorKind::NoEndpointsAvailable.into())
    }

    async fn get_endpoint_client(&self, endpoint: &str) -> error::Result<Arc<K>> {
        let state = self.fast_state.load();

        let pool = match state.client_pools.get(endpoint) {
            Some(p) => p,
            None => {
                // The routed node has no KV connection pool (yet, or any more), e.g. the request
                // was routed just before a rebalance removed the node. Other nodes may have one,
                // so this is not NoEndpointsAvailable.
                return Err(error::ErrorKind::EndpointNotKnown {
                    endpoint: endpoint.to_string(),
                }
                .into());
            }
        };

        pool.get_client().await
    }

    async fn update_endpoints(
        &self,
        endpoints: HashMap<String, KvTarget>,
        add_only: bool,
        rev: Option<(i64, i64)>,
    ) -> error::Result<()> {
        debug!(
            "Kvclientmanager {} updating endpoints to [{}]",
            not_sensitive(&self.id),
            system_data_list(endpoints.keys()).quoted()
        );

        let mut slow_state = self.slow_state.lock().await;

        let mut old_pools = HashMap::with_capacity(slow_state.client_pools.len());
        for (pool_name, pool) in slow_state.client_pools.drain() {
            old_pools.insert(pool_name, pool);
        }

        let mut new_pools = HashMap::new();

        let open_reason = match rev {
            Some((rev_epoch, rev_id)) => OpenReason::NodeAdded { rev_epoch, rev_id },
            None => OpenReason::Bootstrap,
        };

        for (endpoint, target) in endpoints.into_iter() {
            let old_pool = old_pools.remove(&endpoint);
            let pool = if let Some(old_pool) = old_pool {
                old_pool.update_target(target).await;

                old_pool
            } else {
                let pool_id = Uuid::new_v4().to_string();
                debug!(
                    "Kvclientmanager {} creating pool {}",
                    not_sensitive(&self.id),
                    &pool_id
                );
                let pool = P::new(KvClientPoolOptions {
                    id: pool_id,
                    on_demand_connect: self.on_demand_connect,
                    num_connections: self.num_pool_connections,
                    connect_throttle_period: self.connect_throttle_period,
                    disable_decompression: self.disable_decompression,
                    bootstrap_options: self.bootstrap_options.clone(),
                    endpoint_id: endpoint.clone(),
                    target,
                    auth: slow_state.auth.clone(),
                    selected_bucket: slow_state.selected_bucket.clone(),
                    unsolicited_packet_tx: self.unsolicited_packet_tx.clone(),
                    orphan_handler: self.orphan_handler.clone(),
                    tracing: self.tracing.clone(),
                    open_reason,
                    sdk_shutdown: self.sdk_shutdown.clone(),
                })
                .await;

                Arc::new(pool)
            };

            new_pools.insert(endpoint, pool);
        }

        if add_only {
            // in add-only mode, we keep any existing pools that aren't in the new set
            // this is useful for making sure all routers still work until we've updated
            // the routers separately...
            for (endpoint, pool) in old_pools.into_iter() {
                new_pools.insert(endpoint, pool);
            }
        } else {
            let reason = match rev {
                Some((rev_epoch, rev_id)) => CloseReason::NodeRemoved { rev_epoch, rev_id },
                None => CloseReason::Shutdown,
            };
            for pool in old_pools.into_values() {
                let id = pool.id();
                if let Err(e) = pool.close(reason.clone()).await {
                    debug!(
                        "Failed to close pool {}: {}",
                        not_sensitive(&id),
                        user_data(&e)
                    );
                };
            }
        }

        slow_state.client_pools = new_pools;

        let mut client_pools = HashMap::with_capacity(slow_state.client_pools.len());
        for (endpoint, pool) in slow_state.client_pools.iter() {
            client_pools.insert(endpoint.clone(), pool.clone());
        }

        self.fast_state
            .store(Arc::new(KvEndpointClientManagerFastState { client_pools }));

        Ok(())
    }

    async fn update_auth(&self, authenticator: Authenticator) {
        let mut state = self.slow_state.lock().await;

        state.auth = authenticator.clone();

        for pool in state.client_pools.values() {
            pool.update_auth(authenticator.clone()).await;
        }
    }

    async fn ping_all_clients(
        &self,
        req: PingRequest<'_>,
    ) -> HashMap<String, Vec<error::Result<PingResponse>>> {
        let state = self.fast_state.load();

        let mut handles = vec![];
        for (endpoint, pool) in state.client_pools.iter() {
            let req = req.clone();

            let handle = async move {
                let pool_id = pool.id();
                trace!("Pinging pool {pool_id}");
                (endpoint, pool.ping_all_clients(req).await)
            };

            handles.push(handle);
        }

        let resp = join_all(handles).await;
        let mut results = HashMap::new();
        for (endpoint, resp) in resp {
            results.insert(endpoint.clone(), resp);
        }

        results
    }

    async fn endpoint_diagnostics(&self) -> Vec<EndpointDiagnostics> {
        let state = self.fast_state.load();

        let mut diags = Vec::with_capacity(state.client_pools.len());
        for pool in state.client_pools.values() {
            diags.extend(pool.endpoint_diagnostics().await);
        }

        diags
    }

    async fn get_client_per_endpoint(&self) -> error::Result<Vec<Arc<Self::Client>>> {
        let state = self.fast_state.load();

        let mut clients = Vec::with_capacity(state.client_pools.len());
        for pool in state.client_pools.values() {
            let client = pool.get_client().await?;
            clients.push(client);
        }

        Ok(clients)
    }
}

impl<P, K> Drop for StdKvEndpointClientManager<P, K>
where
    P: KvClientPool<Client = K>,
    K: KvClient,
{
    fn drop(&mut self) {
        debug!(
            "Dropping StdKvEndpointClientManager {}",
            not_sensitive(&self.id)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kvclient::tests::options;
    use crate::kvclient::StdKvClient;
    use crate::kvclient_babysitter::StdKvClientBabysitter;
    use crate::kvclientpool::StdKvClientPool;
    use crate::memdx::client::Client;
    use tokio::sync::mpsc;

    type Manager = StdKvEndpointClientManager<
        StdKvClientPool<StdKvClientBabysitter<StdKvClient<Client>>, StdKvClient<Client>>,
        StdKvClient<Client>,
    >;

    async fn new_manager(endpoints: HashMap<String, KvTarget>) -> Manager {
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
            sdk_shutdown: Default::default(),
            endpoints,
            authenticator: client_opts.authenticator,
            selected_bucket: None,
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn no_kv_endpoint_is_no_endpoints_available() {
        let manager = new_manager(HashMap::new()).await;

        let err = manager.get_client().await.err().unwrap();
        assert!(matches!(err.kind(), error::ErrorKind::NoEndpointsAvailable));
    }

    #[tokio::test]
    async fn a_node_without_a_pool_is_endpoint_not_known() {
        let manager = new_manager(HashMap::new()).await;

        let err = manager
            .get_endpoint_client("not-in-config")
            .await
            .err()
            .unwrap();
        assert!(matches!(
            err.kind(),
            error::ErrorKind::EndpointNotKnown { endpoint } if endpoint == "not-in-config"
        ));
    }
}
