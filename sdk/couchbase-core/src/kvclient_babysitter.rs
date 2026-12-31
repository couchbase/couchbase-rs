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
use crate::address::Address;
use crate::authenticator::Authenticator;
use crate::connection_state::ConnectionState;
use crate::error::{Error, ErrorKind};
use crate::kvclient::{
    KvClient, KvClientBootstrapOptions, KvClientOptions, OnKvClientCloseHandler,
    UnsolicitedPacketSender,
};
use crate::kvclient_ops::{KvClientOps, ReconfigureAuthenticatorRequest};
use crate::log_redaction::{not_sensitive, user_data};
use crate::logging::credential_identity::CredentialIdentity;
use crate::logging::kv::{
    ConnectFailed, Connected, ConnectionLogContext, KvEndpoint, NextStep, OpenReason,
};
use crate::logging::outcome::CloseReason;
use crate::memdx::dispatcher::OrphanResponseHandler;
use crate::memdx::op_auth_saslauto::Credentials;
use crate::memdx::op_bootstrap::BootstrapOptions;
use crate::memdx::packet::ResponsePacket;
use crate::orphan_reporter::OrphanContext;
use crate::results::diagnostics::EndpointDiagnostics;
use crate::service_type::ServiceType;
use crate::stats::StatsCollector;
use crate::tls_config::TlsConfig;
use crate::tracingcomponent::TracingComponent;
use crate::{authenticator, error, kvclient};
use arc_swap::ArcSwap;
use chrono::Utc;
use futures_core::future::BoxFuture;
use std::error::Error as stdError;
use std::future::Future;
use std::mem::take;
use std::ops::{Add, Sub};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::select;
use tokio::sync::mpsc::{Sender, UnboundedReceiver, UnboundedSender};
use tokio::sync::{mpsc, oneshot, watch, MutexGuard};
use tokio::time::{sleep, Instant};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub(crate) struct KvTarget {
    pub address: Address,
    pub canonical_address: Address,
    pub tls_config: Option<TlsConfig>,
}

pub(crate) type KvClientStateChangeHandler<K> = UnboundedSender<(String, Option<Arc<K>>)>;

pub(crate) trait KvClientBabysitter {
    type Client: KvClient + KvClientOps + Send + Sync;

    fn new(opts: KvClientBabysitterOptions<Self::Client>) -> Self;
    fn id(&self) -> &str;
    fn get_client(&self) -> impl Future<Output = error::Result<Arc<Self::Client>>> + Send;
    fn endpoint_diagnostics(&self) -> EndpointDiagnostics;
    fn update_auth(&self, authenticator: Authenticator) -> impl Future<Output = ()> + Send;
    fn update_target(&self, target: KvTarget) -> impl Future<Output = ()> + Send;
    // async fn update_selected_bucket(&self, bucket_name: String);
    fn close(&self, reason: CloseReason) -> impl Future<Output = error::Result<()>> + Send;
}

#[derive(Clone)]
pub(crate) struct KvClientBabysitterClientConfig {
    pub target: KvTarget,
    pub auth: Authenticator,
    pub selected_bucket: Option<String>,
}

pub(crate) struct KvClientBabysitterOptions<K: KvClient> {
    pub id: String,

    pub on_demand_connect: bool,
    pub connect_throttle_period: Duration,
    pub disable_decompression: bool,
    pub bootstrap_opts: KvClientBootstrapOptions,
    pub endpoint_id: String,

    pub state_change_handler: KvClientStateChangeHandler<K>,

    pub unsolicited_packet_tx: Option<UnsolicitedPacketSender>,
    pub orphan_handler: Option<OrphanResponseHandler>,

    pub target: KvTarget,
    pub auth: Authenticator,
    pub selected_bucket: Option<String>,
    pub tracing: Arc<TracingComponent>,
    pub stats: Arc<StatsCollector>,
    pub open_reason: OpenReason,
    pub sdk_shutdown: CancellationToken,
}

#[derive(Debug, Clone)]
struct ConnectionError {
    pub connect_error: Error,
    pub connect_error_time: Instant,
}

struct StdKvClientBabysitterState<K: KvClient> {
    // current_config: Option<KvClientBabysitterClientConfig>,
    desired_config: KvClientBabysitterClientConfig,
    connect_err: Option<ConnectionError>,
    client: Option<Arc<K>>,
    current_state: ConnectionState,
    is_building: bool,
    open_reason: OpenReason,
    close_reason: Option<CloseReason>,
}

struct StdKvClientBabysitterClientState<K: KvClient> {
    client: Option<Arc<K>>,
}

#[derive(Clone)]
struct StaticKvClientOptions {
    pub bootstrap_options: KvClientBootstrapOptions,

    pub disable_decompression: bool,
    pub unsolicited_packet_tx: Option<UnsolicitedPacketSender>,
    pub orphan_handler: Option<OrphanResponseHandler>,
    pub stats: Arc<StatsCollector>,
    pub sdk_shutdown: CancellationToken,
}

struct ClientThreadOptions<K: KvClient> {
    id: String,
    endpoint_id: String,
    on_demand_connect: bool,

    connect_throttle_period: Duration,

    static_kv_client_options: StaticKvClientOptions,

    // on_client_close_tx: watch::Sender<String>,
    state_change_handler: KvClientStateChangeHandler<K>,
    on_client_connected_tx: watch::Sender<Option<Arc<K>>>,

    fast_client: Arc<ArcSwap<StdKvClientBabysitterClientState<K>>>,
    slow_state: Arc<Mutex<StdKvClientBabysitterState<K>>>,
    shutdown_token: CancellationToken,
    tracing: Arc<TracingComponent>,
}

pub(crate) struct StdKvClientBabysitter<K: KvClient> {
    id: String,
    endpoint_id: String,
    on_demand_connect: bool,

    connect_throttle_period: Duration,

    state_change_handler: KvClientStateChangeHandler<K>,

    kv_client_options: StaticKvClientOptions,

    fast_client: Arc<ArcSwap<StdKvClientBabysitterClientState<K>>>,
    slow_state: Arc<Mutex<StdKvClientBabysitterState<K>>>,
    on_client_connected_tx: watch::Sender<Option<Arc<K>>>,

    shutdown_token: CancellationToken,
    tracing: Arc<TracingComponent>,
}

impl<K: KvClient + 'static> StdKvClientBabysitter<K> {
    fn maybe_begin_client(client_opts: Arc<ClientThreadOptions<K>>) -> bool {
        {
            let mut state = client_opts.slow_state.lock().unwrap();
            if state.is_building {
                return false;
            }

            state.is_building = true;
        }

        Self::begin_client_build(client_opts);
        true
    }

    async fn maybe_throttle_on_error(
        babysitter_id: &str,
        throttle_period: Duration,
        connection_error: Option<ConnectionError>,
        shutdown_token: &CancellationToken,
    ) -> error::Result<()> {
        if let Some(e) = connection_error {
            let elapsed = e.connect_error_time.elapsed();
            if elapsed < throttle_period {
                let to_sleep = throttle_period.sub(elapsed);
                debug!(
                    "Client babysitter {} throttling new connection attempt for {:?}",
                    &babysitter_id, to_sleep
                );
                return select! {
                    _ = shutdown_token.cancelled() => {
                        debug!("Client babysitter {babysitter_id} shutdown notified during throttle sleep");
                        Err(ErrorKind::Shutdown.into())
                    }
                    _ = sleep(to_sleep) => Ok(()),
                };
            }
        }

        Ok(())
    }

    async fn create_client_with_shutdown(
        babysitter_id: &str,
        opts: KvClientOptions,
        shutdown_token: &CancellationToken,
    ) -> error::Result<K> {
        select! {
            _ = shutdown_token.cancelled() => {
                debug!("Client babysitter {babysitter_id} shutdown notified during client creation");
                Err(ErrorKind::Shutdown.into())
            }
            c = K::new(opts) => c,
        }
    }

    fn begin_client_build(client_opts: Arc<ClientThreadOptions<K>>) {
        let state = client_opts.slow_state.clone();

        let (desired_config, open_reason) = {
            let guard = state.lock().unwrap();

            (guard.desired_config.clone(), guard.open_reason)
        };

        let opts = KvClientOptions {
            address: desired_config.target.clone(),
            authenticator: desired_config.auth.clone(),
            selected_bucket: desired_config.selected_bucket.clone(),
            bootstrap_options: client_opts
                .static_kv_client_options
                .bootstrap_options
                .clone(),
            endpoint_id: client_opts.endpoint_id.clone(),
            unsolicited_packet_tx: client_opts
                .static_kv_client_options
                .unsolicited_packet_tx
                .clone(),
            orphan_handler: client_opts.static_kv_client_options.orphan_handler.clone(),
            on_close_tx: None,
            disable_decompression: client_opts.static_kv_client_options.disable_decompression,
            tracing: client_opts.tracing.clone(),
            stats: client_opts.static_kv_client_options.stats.clone(),
            log_context: ConnectionLogContext {
                node_departed: Some(client_opts.shutdown_token.clone()),
                reconnects: !client_opts.on_demand_connect,
                sdk_shutdown: Some(client_opts.static_kv_client_options.sdk_shutdown.clone()),
                abandoned: Default::default(),
            },
        };

        tokio::spawn(async move {
            let mut attempt: u32 = 0;
            loop {
                let connect_err = {
                    let mut guard = state.lock().unwrap();
                    guard.connect_err.clone()
                };
                if Self::maybe_throttle_on_error(
                    &client_opts.id,
                    client_opts.connect_throttle_period,
                    connect_err,
                    &client_opts.shutdown_token,
                )
                .await
                .is_err()
                {
                    debug!(
                        "Client babysitter {} shutdown during connection throttling",
                        not_sensitive(&client_opts.id)
                    );
                    return;
                };

                attempt += 1;
                debug!(
                    "Client babysitter {} creating kvclient, attempt {}",
                    not_sensitive(&client_opts.id),
                    not_sensitive(&attempt)
                );
                let (on_close_tx, mut on_close_rx) = mpsc::channel(1);

                let opts = {
                    let mut guard = state.lock().unwrap();
                    guard.current_state = ConnectionState::Connecting;

                    let mut opts = opts.clone();
                    opts.authenticator = guard.desired_config.auth.clone();
                    opts.address = guard.desired_config.target.clone();
                    opts.selected_bucket = guard.desired_config.selected_bucket.clone();
                    opts.on_close_tx = Some(on_close_tx);
                    opts.log_context.abandoned = Default::default();

                    opts
                };
                let abandoned = opts.log_context.abandoned.clone();
                let target = opts.address.address.clone();
                let tls = opts.address.tls_config.is_some();
                let bucket = opts.selected_bucket.clone();
                let endpoint = KvEndpoint {
                    remote: &target,
                    tls,
                    bucket: bucket.as_deref(),
                };
                let attempt_start = Instant::now();

                match Self::create_client_with_shutdown(
                    &client_opts.id,
                    opts,
                    &client_opts.shutdown_token,
                )
                .await
                {
                    Ok(client) => {
                        let client = Arc::new(client);
                        let client_id = client.id().to_string();
                        // Checked under the lock `close` takes, so a client that connected while
                        // closing is closed with its reason rather than parked until dropped.
                        let closing = {
                            let mut guard = state.lock().unwrap();
                            guard.is_building = false;
                            let closing = guard.close_reason.clone().or_else(|| {
                                client_opts
                                    .shutdown_token
                                    .is_cancelled()
                                    .then_some(CloseReason::Shutdown)
                            });
                            if closing.is_none() {
                                // Before `close` can see the client, so this precedes its line.
                                Connected {
                                    endpoint,
                                    local: client.local_addr(),
                                    connection_id: client.connection_id(),
                                    attempt,
                                    info: client.connect_info(),
                                    reason: Some(open_reason),
                                }
                                .log_and_count(&client_opts.static_kv_client_options.stats);
                                debug!(
                                    "Client babysitter {} changing client {} connection state to Connected",
                                    not_sensitive(&client_opts.id),
                                    not_sensitive(&client.connection_id())
                                );
                                guard.current_state = ConnectionState::Connected;
                                guard.client = Some(client.clone());
                                client_opts.fast_client.store(Arc::new(
                                    StdKvClientBabysitterClientState {
                                        client: Some(client.clone()),
                                    },
                                ));
                            }
                            closing
                        };
                        if let Some(reason) = closing {
                            abandoned.store(true, Ordering::SeqCst);
                            if let Err(e) = client.close(reason).await {
                                debug!(
                                    "Client babysitter {} failed to close client connected during shutdown: {}",
                                    not_sensitive(&client_opts.id),
                                    user_data(&e)
                                );
                            }
                            return;
                        }

                        match client_opts
                            .on_client_connected_tx
                            .send(Some(client.clone()))
                        {
                            Ok(_) => {}
                            Err(_e) => {
                                // This only happens if there are no receivers, which is only possible
                                // when called from new and is fine.
                            }
                        }

                        if let Err(e) = client_opts
                            .state_change_handler
                            .send((client_opts.id.clone(), Some(client)))
                        {
                            // A channel error renders as a fixed message, never its payload.
                            debug!(
                                "Client babysitter {} failed to notify of new client {}",
                                not_sensitive(&client_opts.id),
                                not_sensitive(&e)
                            );
                        }

                        // Spawn the close-watcher only after a successful connection.
                        // This prevents failed bootstrap attempts from prematurely
                        // consuming the close signal and killing the watcher.
                        let on_close_opts = client_opts.clone();
                        tokio::spawn(async move {
                            select! {
                                _ = on_close_opts.shutdown_token.cancelled() => {
                                    debug!(
                                        "Client babysitter {} shutdown during on_close wait",
                                        not_sensitive(&on_close_opts.id)
                                    );
                                    return;
                                }
                                closed = on_close_rx.recv() => {
                                    match closed {
                                        Some(closed) => debug!(
                                            "Client babysitter {} detected client {} closed after {:?} with {} in flight ({}): {}",
                                            not_sensitive(&on_close_opts.id),
                                            not_sensitive(&client_id),
                                            not_sensitive(&closed.uptime),
                                            closed.in_flight,
                                            not_sensitive(&if closed.reason.is_unexpected() { "unexpected" } else { "closed" }),
                                            user_data(&closed.reason)
                                        ),
                                        None => debug!(
                                            "Client babysitter {} detected client {} closed",
                                            not_sensitive(&on_close_opts.id),
                                            not_sensitive(&client_id)
                                        ),
                                    }
                                }
                            };

                            {
                                let mut guard = on_close_opts.slow_state.lock().unwrap();
                                guard.is_building = false;
                                if let Some(cli) = &guard.client {
                                    if cli.id() != client_id {
                                        return;
                                    }
                                } else {
                                    return;
                                }

                                guard.client = None;
                                guard.open_reason = OpenReason::Reconnect;
                                on_close_opts.fast_client.store(Arc::new(
                                    StdKvClientBabysitterClientState { client: None },
                                ));
                            }

                            if let Err(e) = on_close_opts
                                .state_change_handler
                                .send((on_close_opts.id.clone(), None))
                            {
                                // A channel error renders as a fixed message, never its payload.
                                debug!(
                                    "Client babysitter {} failed to notify of closed client {}: {}",
                                    not_sensitive(&on_close_opts.id),
                                    &client_id,
                                    not_sensitive(&e)
                                );
                            }

                            if !on_close_opts.on_demand_connect {
                                Self::maybe_begin_client(on_close_opts.clone());
                            }
                        });

                        return;
                    }
                    Err(e) => {
                        client_opts
                            .fast_client
                            .store(Arc::new(StdKvClientBabysitterClientState { client: None }));
                        if *e.kind() == ErrorKind::Shutdown {
                            return;
                        }

                        // A failure racing a close: only a node removal is still reported. An
                        // attempt abandoned for any other close is neither connected nor failed.
                        let closing = state.lock().unwrap().close_reason.clone();
                        let next = match closing {
                            Some(CloseReason::NodeRemoved { .. }) => NextStep::NodeLeftTopology,
                            Some(_) => return,
                            None if client_opts.shutdown_token.is_cancelled() => return,
                            None => NextStep::RetryIn(client_opts.connect_throttle_period),
                        };
                        ConnectFailed::from_error(endpoint, attempt, &e, attempt_start.elapsed())
                            .with_reason(open_reason)
                            .with_next(next)
                            .log_and_count(&client_opts.static_kv_client_options.stats);

                        let mut guard = state.lock().unwrap();

                        guard.current_state = ConnectionState::Disconnected;
                        guard.connect_err = Some(ConnectionError {
                            connect_error: e,
                            connect_error_time: Instant::now(),
                        });
                    }
                }
            }
        });
    }

    async fn get_client_for_reauth(
        fast_client: Arc<ArcSwap<StdKvClientBabysitterClientState<K>>>,
        slow_state: Arc<Mutex<StdKvClientBabysitterState<K>>>,
        on_client_connected_tx: watch::Sender<Option<Arc<K>>>,
        shutdown_token: CancellationToken,
    ) -> error::Result<Arc<K>> {
        let state = fast_client.load();
        if let Some(client) = &state.client {
            return Ok(client.clone());
        }

        {
            let guard = slow_state.lock().unwrap();
            if let Some(client) = &guard.client {
                return Ok(client.clone());
            }
        }

        let mut rx = on_client_connected_tx.subscribe();

        loop {
            let changed = select! {
                () = shutdown_token.cancelled() => {
                    return Err(Error::new_message_error("client babysitter shutdown"))
                },
                (res) = rx.changed() => res
            };

            match changed {
                Ok(_) => {
                    if let Some(client) = rx.borrow_and_update().clone() {
                        return Ok(client);
                    }
                }
                Err(e) => {}
            }
        }
    }
}

impl<K: KvClient + KvClientOps + 'static> KvClientBabysitter for StdKvClientBabysitter<K> {
    type Client = K;

    fn new(opts: KvClientBabysitterOptions<K>) -> StdKvClientBabysitter<K> {
        let (on_client_connected_tx, _) = watch::channel(None);
        let babysitter = StdKvClientBabysitter {
            id: opts.id.clone(),
            endpoint_id: opts.endpoint_id.clone(),
            on_demand_connect: opts.on_demand_connect,
            connect_throttle_period: opts.connect_throttle_period,
            state_change_handler: opts.state_change_handler,
            on_client_connected_tx,
            kv_client_options: StaticKvClientOptions {
                bootstrap_options: opts.bootstrap_opts,
                unsolicited_packet_tx: opts.unsolicited_packet_tx,
                orphan_handler: opts.orphan_handler,
                disable_decompression: opts.disable_decompression,
                stats: opts.stats,
                sdk_shutdown: opts.sdk_shutdown,
            },
            fast_client: Arc::new(ArcSwap::from_pointee(StdKvClientBabysitterClientState {
                client: None,
            })),
            slow_state: Arc::new(Mutex::new(StdKvClientBabysitterState {
                // current_config: None,
                desired_config: KvClientBabysitterClientConfig {
                    target: opts.target,
                    auth: opts.auth,
                    selected_bucket: opts.selected_bucket,
                },
                connect_err: None,
                client: None,
                current_state: ConnectionState::Disconnected,
                is_building: false,
                open_reason: opts.open_reason,
                close_reason: None,
            })),
            shutdown_token: CancellationToken::new(),
            tracing: opts.tracing.clone(),
        };

        if !opts.on_demand_connect {
            debug!(
                "Client babysitter {} starting to build new client",
                not_sensitive(&opts.id)
            );

            Self::maybe_begin_client(Arc::new(ClientThreadOptions {
                id: babysitter.id.clone(),
                endpoint_id: opts.endpoint_id,
                on_demand_connect: opts.on_demand_connect,
                connect_throttle_period: babysitter.connect_throttle_period,
                static_kv_client_options: babysitter.kv_client_options.clone(),
                state_change_handler: babysitter.state_change_handler.clone(),
                on_client_connected_tx: babysitter.on_client_connected_tx.clone(),
                fast_client: babysitter.fast_client.clone(),
                slow_state: babysitter.slow_state.clone(),
                shutdown_token: babysitter.shutdown_token.clone(),
                tracing: babysitter.tracing.clone(),
            }));
        }

        babysitter
    }

    fn id(&self) -> &str {
        &self.id
    }

    async fn get_client(&self) -> error::Result<Arc<K>> {
        let state = self.fast_client.load();
        if let Some(client) = &state.client {
            return Ok(client.clone());
        }

        {
            let guard = self.slow_state.lock().unwrap();
            if let Some(client) = &guard.client {
                return Ok(client.clone());
            }
        }

        // We subscribe before possibly creating the new client just to be sure that we're
        // listening for updates.
        let mut rx = self.on_client_connected_tx.subscribe();

        let is_building = Self::maybe_begin_client(Arc::new(ClientThreadOptions {
            id: self.id.clone(),
            endpoint_id: self.endpoint_id.clone(),
            on_demand_connect: self.on_demand_connect,
            connect_throttle_period: self.connect_throttle_period,
            static_kv_client_options: self.kv_client_options.clone(),
            state_change_handler: self.state_change_handler.clone(),
            on_client_connected_tx: self.on_client_connected_tx.clone(),
            fast_client: self.fast_client.clone(),
            slow_state: self.slow_state.clone(),
            shutdown_token: self.shutdown_token.clone(),
            tracing: self.tracing.clone(),
        }));

        if is_building {
            debug!(
                "Client babysitter {} starting to rebuild client",
                not_sensitive(&self.id)
            );
        } else {
            debug!(
                "Client babysitter {} already building client",
                not_sensitive(&self.id)
            );
        }

        loop {
            let changed = select! {
                () = self.shutdown_token.cancelled() => {
                    return Err(Error::new_message_error("client babysitter shutdown"))
                },
                (res) = rx.changed() => res
            };

            match changed {
                Ok(_) => {
                    if let Some(client) = rx.borrow_and_update().clone() {
                        return Ok(client);
                    }
                }
                Err(e) => {
                    // A channel error renders as a fixed message, never its payload.
                    debug!(
                        "Client babysitter {} failed to wait for client to become available: {}",
                        not_sensitive(&self.id),
                        not_sensitive(&e)
                    );

                    return Err(Error::new_message_error(format!(
                        "client babysitter failed to wait for client to become available {e}"
                    )));
                }
            }
        }
    }

    fn endpoint_diagnostics(&self) -> EndpointDiagnostics {
        let state = self.slow_state.lock().unwrap();

        let connection_state = state.current_state;

        let (local_address, last_activity) = match &state.client {
            Some(cli) => (
                Some(cli.local_addr().to_string()),
                Some(
                    Utc::now()
                        .sub(cli.last_activity().to_utc())
                        .num_microseconds()
                        .unwrap_or_default(),
                ),
            ),
            None => (None, None),
        };

        EndpointDiagnostics {
            service_type: ServiceType::MEMD,
            id: self.id.to_string(),
            local_address,
            remote_address: state.desired_config.target.address.to_string(),
            last_activity,
            namespace: state.desired_config.selected_bucket.clone(),
            state: connection_state,
        }
    }

    async fn update_auth(&self, authenticator: Authenticator) {
        {
            let mut guard = self.slow_state.lock().unwrap();
            guard.desired_config.auth = authenticator.clone();
        }

        if let Authenticator::JwtAuthenticator(jwt) = authenticator {
            // We will attempt to reauth the existing client, if we're bootstrapping already
            // then we don't know at what point that's already at so we'll always reauth that
            // new client.
            let fast_client = self.fast_client.clone();
            let slow_state_clone = self.slow_state.clone();
            let mut tx = self.on_client_connected_tx.clone();
            let shutdown = self.shutdown_token.clone();

            tokio::spawn(async move {
                if let Ok(client) = StdKvClientBabysitter::get_client_for_reauth(
                    fast_client,
                    slow_state_clone,
                    tx.clone(),
                    shutdown,
                )
                .await
                {
                    reauthenticate(client.as_ref(), jwt.token).await;
                }
            });
        }
    }

    async fn update_target(&self, target: KvTarget) {
        let mut guard = self.slow_state.lock().unwrap();
        guard.desired_config.target = target;
    }

    async fn close(&self, reason: CloseReason) -> error::Result<()> {
        debug!("Closing babysitter {}", not_sensitive(&self.id));

        let client = {
            let mut guard = self.slow_state.lock().unwrap();
            guard.close_reason.get_or_insert_with(|| reason.clone());
            // Cancelled under the lock, so a client build finishing now sees the reason.
            self.shutdown_token.cancel();

            self.fast_client
                .store(Arc::new(StdKvClientBabysitterClientState { client: None }));

            take(&mut guard.client)
        };

        if let Some(client) = client {
            client.close(reason).await?;
        }

        self.state_change_handler.send((self.id.clone(), None));

        Ok(())
    }
}

pub(crate) async fn reauthenticate<K: KvClient + KvClientOps>(client: &K, token: String) {
    let identity = CredentialIdentity::jwt(&token);
    match client
        .reconfigure_authenticator(ReconfigureAuthenticatorRequest {
            credentials: Credentials::JwtToken(token),
        })
        .await
    {
        Ok(()) => debug!(
            "Reauthenticated KV connection {}",
            not_sensitive(&client.connection_id())
        ),
        Err(e) => {
            if let Err(e) = client.close(kvclient::reauth_failed(identity, e)).await {
                warn!(
                    "Error during close after failed reauth in babysitter {}",
                    user_data(&e)
                );
            }
        }
    }
}

impl<K: KvClient> Drop for StdKvClientBabysitter<K> {
    fn drop(&mut self) {
        self.shutdown_token.cancel();
        debug!("Dropping StdKvClientBabysitter {}", not_sensitive(&self.id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address::Address;
    use crate::kvclient::StdKvClient;
    use crate::memdx::client::Client;
    use crate::stats::StatsService;
    use crate::test_support::capture_logs;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    /// Connects once, with the babysitter already closing for `close_reason`. Returns the log
    /// lines, and the connected and closed counts.
    fn connect_while_closing(close_reason: Option<CloseReason>) -> (Vec<String>, (u64, u64)) {
        let stats = Arc::new(StatsCollector::new(true));
        let snapshot_stats = stats.clone();
        let ((), lines) = capture_logs(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let address = Address {
                        host: "127.0.0.1".to_string(),
                        port: listener.local_addr().unwrap().port(),
                    };
                    let (state_change_handler, _state_changes) = mpsc::unbounded_channel();
                    let babysitter = StdKvClientBabysitter::<StdKvClient<Client>>::new(
                        KvClientBabysitterOptions {
                            id: "test".to_string(),
                            on_demand_connect: true,
                            connect_throttle_period: Duration::from_millis(10),
                            disable_decompression: false,
                            bootstrap_opts: KvClientBootstrapOptions {
                                user_agent: String::new(),
                                instance_id: crate::client_ids::InstanceId::new_random(),
                                disable_error_map: true,
                                disable_mutation_tokens: true,
                                disable_server_durations: true,
                                on_err_map_fetched: None,
                                tcp_keep_alive_time: Duration::from_secs(60),
                                auth_mechanisms: vec![],
                                connect_timeout: Duration::from_secs(5),
                            },
                            endpoint_id: "test".to_string(),
                            state_change_handler,
                            unsolicited_packet_tx: None,
                            orphan_handler: None,
                            target: KvTarget {
                                address: address.clone(),
                                canonical_address: address,
                                tls_config: None,
                            },
                            auth: Authenticator::CertificateAuthenticator(
                                crate::authenticator::CertificateAuthenticator {},
                            ),
                            selected_bucket: None,
                            tracing: Default::default(),
                            open_reason: OpenReason::Bootstrap,
                            sdk_shutdown: CancellationToken::new(),
                            stats: stats.clone(),
                        },
                    );
                    let closing = close_reason.is_some();
                    babysitter.slow_state.lock().unwrap().close_reason = close_reason;

                    if !closing {
                        babysitter.get_client().await.unwrap();
                        babysitter.close(CloseReason::Shutdown).await.unwrap();
                    }
                    let (mut socket, _) = select! {
                        accepted = listener.accept() => accepted.unwrap(),
                        _ = babysitter.get_client(), if closing => panic!("got a client"),
                    };
                    let mut buf = [0u8; 1];
                    assert_eq!(socket.read(&mut buf).await.unwrap(), 0);
                    // Ends the client's read loop, then lets its close watcher log.
                    drop(socket);
                    sleep(Duration::from_millis(100)).await;
                });
        });
        let snapshot = snapshot_stats.rotate();
        let connections = &snapshot.service(StatsService::Kv).connections;
        let lines = lines
            .into_iter()
            .filter(|l| l.contains("onnected to KV") || l.contains("KV connection to"))
            .collect();
        (lines, (connections.connected, connections.closed))
    }

    #[test]
    fn a_connection_made_while_closing_is_neither_connected_nor_closed() {
        let (lines, counts) = connect_while_closing(None);
        assert_eq!(counts, (1, 1));
        assert_eq!(lines.len(), 2, "{lines:#?}");
        assert!(lines[0].contains("Connected to KV"), "{lines:#?}");
        assert!(lines[1].contains("Closed KV connection"), "{lines:#?}");

        let (lines, counts) = connect_while_closing(Some(CloseReason::Shutdown));
        assert_eq!(counts, (0, 0));
        assert!(lines.is_empty(), "{lines:#?}");
    }
}
