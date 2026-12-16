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
use crate::auth_mechanism::AuthMechanism;
use crate::authenticator::{Authenticator, UserPassPair};
use crate::client_ids::{hello_connection_id, hello_key, new_connection_id, InstanceId};
use crate::connection_outcome::{
    CloseReason, ConnectFailureCategory, ConnectProgress, ConnectStage, KvAuthAttempt,
    KvClientClosed, KvConnectFailure, KvConnectInfo, StageTimings,
};
use crate::credential_identity::CredentialIdentity;
use crate::error::Error;
use crate::error::ErrorKind::Memdx;
use crate::error::{MemdxError, Result};
use crate::kv_connection_log::{ConnectionLogContext, Disconnected, KvEndpoint};
use crate::kvclient_babysitter::KvTarget;
use crate::log_redaction::{not_sensitive, system_data};
use crate::memdx::connection::{ConnectOptions, ConnectionType, TcpConnection, TlsConnection};
use crate::memdx::dispatcher::{
    Dispatcher, DispatcherOptions, OrphanResponseHandler, ReadLoopCloseReason, ReadLoopClosed,
    UnsolicitedPacketHandler,
};
use crate::memdx::hello_feature::HelloFeature;
use crate::memdx::op_auth_saslauto::{Credentials, SASLAuthAutoOptions};
use crate::memdx::op_bootstrap::BootstrapOptions;
use crate::memdx::packet::ResponsePacket;
use crate::memdx::request::{GetErrorMapRequest, HelloRequest, SelectBucketRequest};
use crate::service_type::ServiceType;
use crate::stats::StatsCollector;
use crate::tls_config::TlsConfig;
use crate::tracingcomponent::TracingComponent;
use crate::util::hostname_from_addr_str;
use crate::{error, memdx};
use arc_swap::ArcSwap;
use chrono::{DateTime, FixedOffset, Local, NaiveDateTime, Utc};
use futures::future::BoxFuture;
use std::future::Future;
use std::net::SocketAddr;
use std::ops::{Add, Deref};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicPtr, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::select;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

#[derive(Clone)]
pub(crate) struct KvClientBootstrapOptions {
    /// Empty skips HELLO.
    pub user_agent: String,
    pub instance_id: InstanceId,

    pub disable_error_map: bool,
    pub disable_mutation_tokens: bool,
    pub disable_server_durations: bool,

    pub on_err_map_fetched: Option<OnErrMapFetchedHandler>,
    pub tcp_keep_alive_time: Duration,
    pub auth_mechanisms: Vec<AuthMechanism>,
    pub connect_timeout: Duration,
    /// For a caller that times the attempt out itself.
    pub progress: Option<Arc<ConnectProgress>>,
}

impl PartialEq for KvClientBootstrapOptions {
    fn eq(&self, other: &Self) -> bool {
        self.user_agent == other.user_agent
            && self.instance_id == other.instance_id
            && self.disable_error_map == other.disable_error_map
            && self.disable_server_durations == other.disable_server_durations
            && self.disable_mutation_tokens == other.disable_mutation_tokens
    }
}

#[derive(Clone)]
pub(crate) struct KvClientOptions {
    pub address: KvTarget,
    pub authenticator: Authenticator,
    pub selected_bucket: Option<String>,

    pub bootstrap_options: KvClientBootstrapOptions,
    pub endpoint_id: String,

    pub unsolicited_packet_tx: Option<UnsolicitedPacketSender>,
    pub orphan_handler: Option<OrphanResponseHandler>,
    pub on_close_tx: Option<OnKvClientCloseHandler>,
    pub disable_decompression: bool,
    pub tracing: Arc<TracingComponent>,
    pub stats: Arc<StatsCollector>,
    pub log_context: ConnectionLogContext,
}

pub(crate) type OnKvClientCloseHandler = mpsc::Sender<KvClientClosed>;

pub(crate) type OnErrMapFetchedHandler = Arc<dyn Fn(&[u8]) + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct UnsolicitedPacket {
    pub packet: ResponsePacket,
    pub endpoint_id: String,
}

pub(crate) type UnsolicitedPacketSender = mpsc::UnboundedSender<UnsolicitedPacket>;

pub(crate) trait KvClient: Sized + PartialEq + Send + Sync {
    fn new(opts: KvClientOptions) -> impl Future<Output = Result<Self>> + Send;
    fn select_bucket(&self, bucket_name: String) -> impl Future<Output = Result<()>> + Send;
    fn has_feature(&self, feature: HelloFeature) -> bool;
    fn remote_hostname(&self) -> &str;
    fn remote_addr(&self) -> SocketAddr;
    fn local_addr(&self) -> SocketAddr;
    fn canonical_addr(&self) -> &Address;
    fn last_activity(&self) -> DateTime<FixedOffset>;
    /// The first reason given is the one reported, even if the server then closes it first.
    fn close(&self, reason: CloseReason) -> impl Future<Output = Result<()>> + Send;
    fn connect_info(&self) -> &KvConnectInfo;
    /// This connection's own ID, unique per connection.
    fn id(&self) -> &str;
    /// `<instance id>/<connection id>`, as sent in HELLO and logged by the server.
    fn connection_id(&self) -> &str;
}

// TODO: connect timeout
pub(crate) struct StdKvClient<D: Dispatcher> {
    remote_addr: SocketAddr,
    local_addr: SocketAddr,
    remote_hostname: String,
    endpoint_id: String,
    canonical_addr: Address,

    // Pre-formatted address strings cached at construction to avoid
    // per-operation allocations in tracing dispatch spans.
    pub(crate) remote_ip_str: String,
    pub(crate) remote_port_str: String,
    pub(crate) canonical_port_str: String,

    cli: D,
    closed: Arc<AtomicBool>,
    on_close_tx: Option<OnKvClientCloseHandler>,
    client_close_handle: tokio::task::JoinHandle<()>,

    supported_features: Vec<HelloFeature>,

    pub(crate) selected_bucket: std::sync::Mutex<Option<String>>,

    pub(crate) last_activity_timestamp_micros: AtomicI64,

    pub(crate) id: String,
    pub(crate) connection_id: String,
    connect_info: KvConnectInfo,
    /// Why the SDK decided to close the connection, set before closing it.
    pub(crate) close_reason: Arc<std::sync::OnceLock<CloseReason>>,
    /// Held while a reauthentication is in flight, until a failed one has recorded its close
    /// reason. The close watcher takes it first, so a server that rejects a reauthentication and
    /// then closes the connection is reported as the failed reauthentication.
    pub(crate) reauth_lock: Arc<tokio::sync::Mutex<()>>,

    pub(crate) tracing: Arc<TracingComponent>,
    pub(crate) stats: Arc<StatsCollector>,
}

impl<D> StdKvClient<D>
where
    D: Dispatcher,
{
    pub fn client(&self) -> &D {
        &self.cli
    }
}

impl<D> KvClient for StdKvClient<D>
where
    D: Dispatcher,
{
    async fn new(opts: KvClientOptions) -> Result<StdKvClient<D>> {
        let mut requested_features = vec![
            HelloFeature::DataType,
            HelloFeature::Xattr,
            HelloFeature::Xerror,
            HelloFeature::Snappy,
            HelloFeature::SnappyEverywhere,
            HelloFeature::Json,
            HelloFeature::UnorderedExec,
            HelloFeature::SyncReplication,
            HelloFeature::ReplaceBodyWithXattr,
            HelloFeature::SelectBucket,
            HelloFeature::CreateAsDeleted,
            HelloFeature::AltRequests,
            HelloFeature::Collections,
            HelloFeature::ClusterMapKnownVersion,
            HelloFeature::DedupeNotMyVbucketClustermap,
            HelloFeature::ClusterMapChangeNotificationBrief,
            HelloFeature::Duplex,
            HelloFeature::PreserveExpiry,
        ];

        if !opts.bootstrap_options.disable_mutation_tokens {
            requested_features.push(HelloFeature::SeqNo)
        }

        if !opts.bootstrap_options.disable_server_durations {
            requested_features.push(HelloFeature::Durations);
        }

        let id = new_connection_id();
        let connection_id = hello_connection_id(opts.bootstrap_options.instance_id, &id);

        let boostrap_hello = if !opts.bootstrap_options.user_agent.is_empty() {
            Some(HelloRequest {
                key: hello_key(&opts.bootstrap_options.user_agent, &connection_id),
                requested_features,
            })
        } else {
            None
        };

        let bootstrap_get_error_map = if !opts.bootstrap_options.disable_error_map {
            Some(GetErrorMapRequest { version: 2 })
        } else {
            None
        };

        let address = opts.address.address;

        let credentials = match &opts.authenticator {
            Authenticator::PasswordAuthenticator(a) => {
                let creds = a.get_credentials(&ServiceType::MEMD, address.to_string())?;
                Some(Credentials::UserPass {
                    username: creds.username,
                    password: creds.password,
                })
            }
            Authenticator::CertificateAuthenticator(_a) => None,
            Authenticator::JwtAuthenticator(a) => {
                Some(Credentials::JwtToken(a.get_token().to_string()))
            }
        };

        let bootstrap_auth = if let Some(credentials) = credentials {
            let enabled_mechs: Vec<memdx::auth_mechanism::AuthMechanism> =
                if !opts.bootstrap_options.auth_mechanisms.is_empty() {
                    opts.bootstrap_options
                        .auth_mechanisms
                        .iter()
                        .cloned()
                        .map(memdx::auth_mechanism::AuthMechanism::from)
                        .collect()
                } else {
                    match opts.authenticator {
                        Authenticator::PasswordAuthenticator(a) => {
                            a.get_auth_mechanisms(opts.address.tls_config.is_some())
                        }
                        Authenticator::JwtAuthenticator(a) => a.get_auth_mechanisms(),
                        _ => vec![],
                    }
                    .into_iter()
                    .map(memdx::auth_mechanism::AuthMechanism::from)
                    .collect()
                };

            Some(SASLAuthAutoOptions {
                credentials,
                enabled_mechs,
            })
        } else {
            None
        };
        let auth_identity = bootstrap_auth
            .as_ref()
            .map(|auth| CredentialIdentity::of_credentials(&auth.credentials));

        let bootstrap_select_bucket =
            opts.selected_bucket
                .as_ref()
                .map(|bucket_name| SelectBucketRequest {
                    bucket_name: bucket_name.clone(),
                });

        let should_bootstrap = boostrap_hello.is_some()
            || bootstrap_auth.is_some()
            || bootstrap_get_error_map.is_some();

        let closed = Arc::new(AtomicBool::new(false));
        let closed_clone = closed.clone();
        let read_id = id.clone();

        debug!(
            "Kvclient {} connecting to {}",
            not_sensitive(&connection_id),
            system_data(&address)
        );

        let (on_read_close_tx, mut on_read_close_rx) = oneshot::channel::<ReadLoopClosed>();

        let unsolicited_packet_tx = opts.unsolicited_packet_tx.clone();
        let endpoint_id = opts.endpoint_id.clone();
        let unsolicited_client_id = connection_id.clone();
        let memdx_client_opts = DispatcherOptions {
            on_read_close_tx,
            orphan_handler: opts.orphan_handler,
            unsolicited_packet_handler: Arc::new(move |p| {
                let unsolicited_packet_tx = unsolicited_packet_tx.clone();
                let endpoint_id = endpoint_id.clone();
                let unsolicited_client_id = unsolicited_client_id.clone();
                Box::pin(async move {
                    if let Some(sender) = unsolicited_packet_tx {
                        if let Err(e) = sender.send(UnsolicitedPacket {
                            packet: p,
                            endpoint_id,
                        }) {
                            // A channel error renders as a fixed message, never its payload.
                            warn!(
                                "Failed to send unsolicited packet {} on {}",
                                not_sensitive(&e),
                                &unsolicited_client_id
                            );
                        };
                    }
                })
            }),
            disable_decompression: opts.disable_decompression,
            id: connection_id.clone(),
            stats: opts.stats.clone(),
        };

        let attempt_start = Instant::now();
        let mut timings = StageTimings::default();
        // A failure before TCP connected has no local address or connection ID to report.
        let connect_failed = |stage: ConnectStage,
                              timings: StageTimings,
                              e: memdx::error::Error,
                              local_addr: Option<SocketAddr>| {
            let failure = KvConnectFailure {
                stage,
                category: ConnectFailureCategory::classify(stage, &e, None),
                timings,
                elapsed: attempt_start.elapsed(),
                local_addr,
                connection_id: local_addr.map(|_| connection_id.clone()),
                read_loop_error: None,
                auth: None,
            };
            Error::new_contextual_memdx_error(
                MemdxError::new(e)
                    .with_dispatched_to(address.to_string())
                    .with_connect_failure(failure),
            )
        };

        let connect_opts = ConnectOptions {
            deadline: attempt_start.add(opts.bootstrap_options.connect_timeout),
            tcp_keep_alive_time: opts.bootstrap_options.tcp_keep_alive_time,
        };
        let progress = opts.bootstrap_options.progress.clone();
        let enter = |stage| {
            if let Some(p) = &progress {
                p.enter(stage);
            }
        };
        enter(ConnectStage::Tcp);
        let tcp = TcpConnection::connect(address.clone(), &connect_opts)
            .await
            .map_err(|e| connect_failed(ConnectStage::Tcp, timings, e, None))?;
        timings.set(ConnectStage::Tcp, attempt_start.elapsed());

        let log_tls = opts.address.tls_config.is_some();
        let conn = if let Some(tls) = opts.address.tls_config {
            enter(ConnectStage::Tls);
            let tls_start = Instant::now();
            let tcp_local_addr = *tcp.local_addr();
            let conn = TlsConnection::upgrade(tcp, address.clone(), tls, connect_opts.deadline)
                .await
                .map_err(|e| connect_failed(ConnectStage::Tls, timings, e, Some(tcp_local_addr)))?;
            timings.set(ConnectStage::Tls, tls_start.elapsed());
            ConnectionType::Tls(conn)
        } else {
            ConnectionType::Tcp(tcp)
        };
        let tls_info = conn.tls_info().cloned();

        let remote_addr = *conn.peer_addr();
        let local_addr = *conn.local_addr();
        let remote_hostname = hostname_from_addr_str(address.host.as_str());

        let mut cli = D::new(conn, memdx_client_opts);

        let close_reason: Arc<std::sync::OnceLock<CloseReason>> = Arc::default();
        let read_close_reason = close_reason.clone();
        let reauth_lock: Arc<tokio::sync::Mutex<()>> = Arc::default();
        let watcher_reauth_lock = reauth_lock.clone();
        let connected_at: Arc<std::sync::OnceLock<Instant>> = Arc::default();
        let read_connected_at = connected_at.clone();

        let on_close = opts.on_close_tx.clone();
        let log_context = opts.log_context;
        let log_remote = address.clone();
        let log_bucket = opts.selected_bucket.clone();
        let log_connection_id = connection_id.clone();
        let close_stats = opts.stats.clone();
        let close_handle = tokio::spawn(async move {
            let read_loop_closed = on_read_close_rx.await;

            closed_clone.store(true, Ordering::SeqCst);
            drop(watcher_reauth_lock.lock().await);

            // Once the SDK has decided to close the connection (a recorded reason, or shutdown),
            // however it then ends counts as that close. Shutdown outranks an unexpected recorded
            // reason, as the connection is not going to be replaced; a planned one stays.
            let shutting_down = log_context.sdk_shutting_down();
            let recorded = read_close_reason
                .get()
                .filter(|reason| !(shutting_down && reason.is_unexpected()));
            let (reason, in_flight) = match (recorded, read_loop_closed) {
                (Some(reason), closed) => (
                    reason.clone(),
                    closed.map(|c| c.in_flight).unwrap_or_default(),
                ),
                (None, Ok(closed)) if shutting_down => (CloseReason::Shutdown, closed.in_flight),
                (None, Ok(closed)) => (
                    CloseReason::from_read_loop(&closed.reason),
                    closed.in_flight,
                ),
                (None, Err(_)) => (CloseReason::Shutdown, 0),
            };
            let closed_event = KvClientClosed {
                reason,
                in_flight,
                uptime: read_connected_at.get().map(|at| at.elapsed()),
            };

            // One that never became ready is a connect failure, logged by whoever made the attempt.
            if let Some(uptime) = closed_event.uptime {
                Disconnected {
                    endpoint: KvEndpoint {
                        remote: &log_remote,
                        tls: log_tls,
                        bucket: log_bucket.as_deref(),
                    },
                    local: local_addr,
                    connection_id: &log_connection_id,
                    uptime,
                    in_flight: closed_event.in_flight,
                    reason: &closed_event.reason,
                    next: log_context.next_after_disconnect(),
                }
                .log_and_count(&close_stats);
            }

            if let Some(on_close) = on_close {
                // If we get here via the drop chain then this will probably be closed so don't
                // send on it.
                if !on_close.is_closed() {
                    if let Err(e) = on_close.send(closed_event).await {
                        // A channel error renders as a fixed message, never its payload.
                        debug!(
                            "Failed to send on_close for kvclient {}: {}",
                            &read_id,
                            not_sensitive(&e)
                        );
                    }
                }
            }
        });

        let canonical_addr = opts.address.canonical_address;
        let remote_ip_str = remote_addr.ip().to_string();
        let remote_port_str = remote_addr.port().to_string();
        let canonical_port_str = canonical_addr.port.to_string();

        let mut kv_cli = StdKvClient {
            remote_addr,
            local_addr,
            remote_hostname,
            endpoint_id: opts.endpoint_id,
            canonical_addr,
            remote_ip_str,
            remote_port_str,
            canonical_port_str,
            cli,
            closed,
            on_close_tx: opts.on_close_tx,
            supported_features: vec![],
            selected_bucket: std::sync::Mutex::new(None),
            id,
            connection_id,
            connect_info: KvConnectInfo {
                timings,
                elapsed: Duration::ZERO,
                tls: tls_info,
            },
            close_reason,
            reauth_lock,
            last_activity_timestamp_micros: AtomicI64::new(Utc::now().timestamp_micros()),
            client_close_handle: close_handle,
            tracing: opts.tracing,
            stats: opts.stats,
        };

        let bootstrapped = if should_bootstrap {
            if let Some(b) = &bootstrap_select_bucket {
                let mut guard = kv_cli.selected_bucket.lock().unwrap();
                *guard = Some(b.bucket_name.clone());
            };

            let res = kv_cli
                .bootstrap(BootstrapOptions {
                    hello: boostrap_hello,
                    get_error_map: bootstrap_get_error_map,
                    auth: bootstrap_auth,
                    select_bucket: bootstrap_select_bucket,
                    // One deadline for the whole attempt, so a timeout reports the stage reached.
                    deadline: connect_opts.deadline,
                    get_cluster_config: None,
                    progress: progress.clone(),
                })
                .await;
            match res {
                Ok(res) => Some(res),
                Err(e) => {
                    // What closed the connection under the request says more than the request's
                    // error, e.g. a TLS 1.3 alert rejecting the client certificate.
                    let read_loop_error = match kv_cli.cli.read_loop_close_reason() {
                        Some(ReadLoopCloseReason::Error(read_err)) => Some(read_err),
                        _ => None,
                    };
                    kv_cli
                        .close(CloseReason::Shutdown)
                        .await
                        .unwrap_or_default();

                    let failure = KvConnectFailure {
                        stage: e.stage,
                        category: ConnectFailureCategory::classify(
                            e.stage,
                            &e.error,
                            read_loop_error.as_deref(),
                        ),
                        timings: StageTimings {
                            tcp: timings.tcp,
                            tls: timings.tls,
                            ..e.timings
                        },
                        elapsed: attempt_start.elapsed(),
                        local_addr: Some(kv_cli.local_addr),
                        connection_id: Some(kv_cli.connection_id.clone()),
                        read_loop_error,
                        auth: match (e.stage, auth_identity, e.sasl) {
                            (ConnectStage::Auth, Some(identity), sasl) => {
                                let sasl = sasl.map(|s| *s).unwrap_or_default();
                                Some(KvAuthAttempt {
                                    identity,
                                    mechanism: sasl.mechanism,
                                    server_mechanisms: sasl.server_mechanisms,
                                    reauth: false,
                                })
                            }
                            _ => None,
                        },
                    };
                    return Err(Error::new_contextual_memdx_error(
                        MemdxError::new(e.error)
                            .with_dispatched_to(kv_cli.remote_addr.to_string())
                            .with_dispatched_to_hostname(kv_cli.remote_hostname.clone())
                            .with_dispatched_from(kv_cli.local_addr.to_string())
                            .with_connect_failure(failure),
                    ));
                }
            }
        } else {
            None
        };

        // Ready from here: a close from now on is a disconnect, not a connect failure.
        let now = Instant::now();
        kv_cli.connect_info.elapsed = now.duration_since(attempt_start);
        connected_at.get_or_init(|| now);

        if let Some(res) = bootstrapped {
            kv_cli.connect_info.timings = StageTimings {
                tcp: timings.tcp,
                tls: timings.tls,
                ..res.timings
            };

            if let Some(hello) = res.hello {
                debug!(
                    "Enabled hello features: {:?}",
                    not_sensitive(&hello.enabled_features)
                );
                kv_cli.supported_features = hello.enabled_features;
            }

            if let Some(handler) = opts.bootstrap_options.on_err_map_fetched {
                if let Some(err_map) = res.error_map {
                    handler(&err_map.error_map);
                }
            }
        }

        Ok(kv_cli)
    }

    async fn select_bucket(&self, bucket_name: String) -> Result<()> {
        debug!(
            "Selecting bucket on KvClient {}",
            not_sensitive(&self.connection_id)
        );

        {
            let mut guard = self.selected_bucket.lock().unwrap();
            let selected_bucket = guard.as_ref();
            if selected_bucket.is_some() {
                return Err(Error::new_invalid_argument_error(
                    "cannot select bucket when a bucket is already selected",
                    Some("bucket_name".to_string()),
                ));
            }

            *guard = Some(bucket_name.clone());
        }

        match self
            .select_bucket(SelectBucketRequest {
                bucket_name: bucket_name.clone(),
            })
            .await
        {
            Ok(_r) => Ok(()),
            Err(e) => {
                let mut guard = self.selected_bucket.lock().unwrap();
                *guard = None;
                Err(Error::new(Memdx(e)))
            }
        }
    }

    fn has_feature(&self, feature: HelloFeature) -> bool {
        self.supported_features.contains(&feature)
    }

    fn remote_hostname(&self) -> &str {
        &self.remote_hostname
    }

    fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    fn canonical_addr(&self) -> &Address {
        &self.canonical_addr
    }

    fn last_activity(&self) -> DateTime<FixedOffset> {
        let last_activity = self.last_activity_timestamp_micros.load(SeqCst);

        DateTime::from_timestamp_micros(last_activity)
            .unwrap_or_default()
            .fixed_offset()
    }

    async fn close(&self, reason: CloseReason) -> Result<()> {
        // Recorded first, so a server close racing with ours still counts as this close.
        self.record_close_reason(reason);

        if self
            .closed
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            != Ok(false)
        {
            return Ok(());
        }

        debug!("Kvclient {} closing", not_sensitive(&self.connection_id));

        self.cli
            .close()
            .await
            .map_err(|e| Error::new_contextual_memdx_error(MemdxError::new(e)))?;

        Ok(())
    }

    fn id(&self) -> &str {
        &self.id
    }

    fn connection_id(&self) -> &str {
        &self.connection_id
    }

    fn connect_info(&self) -> &KvConnectInfo {
        &self.connect_info
    }
}

impl<D> PartialEq for StdKvClient<D>
where
    D: Dispatcher,
{
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<D> Drop for StdKvClient<D>
where
    D: Dispatcher,
{
    fn drop(&mut self) {
        // This basically just prevents the client read close handler from attempting to
        // signal upstream that we've closed.
        self.closed.store(true, Ordering::SeqCst);
        debug!("Dropping kvclient {}", not_sensitive(&self.connection_id));
    }
}

impl<D> StdKvClient<D>
where
    D: Dispatcher,
{
    /// Records why the SDK is closing the connection, unless the server or network already
    /// ended it (the read loop records that before failing the requests in flight, which is what
    /// usually prompts a close). A rejected reauthentication still wins, as the server may close
    /// the connection right after rejecting it.
    pub(crate) fn record_close_reason(&self, reason: CloseReason) {
        let already_ended = matches!(
            self.cli.read_loop_close_reason(),
            Some(r) if !matches!(r, ReadLoopCloseReason::Local)
        );
        if !already_ended || matches!(reason, CloseReason::ReauthFailed { .. }) {
            self.close_reason.get_or_init(|| reason);
        }
    }
}

/// The reason to close a connection whose JWT reauthentication failed: an authentication
/// failure only when the server rejected the credentials.
pub(crate) fn reauth_failed(identity: CredentialIdentity, error: Error) -> CloseReason {
    let rejected = error.is_memdx_error().is_some_and(|e| {
        ConnectFailureCategory::classify(ConnectStage::Auth, e, None)
            == ConnectFailureCategory::AuthenticationFailure
    });
    if !rejected {
        return CloseReason::ReauthAborted(error);
    }
    CloseReason::ReauthFailed {
        attempt: Box::new(KvAuthAttempt {
            identity,
            mechanism: Some(memdx::auth_mechanism::AuthMechanism::OAuthBearer),
            server_mechanisms: None,
            reauth: true,
        }),
        error,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::authenticator::CertificateAuthenticator;
    use crate::connection_outcome::{ConnectFailureCategory, ConnectStage};
    use crate::memdx::client::Client;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    // No HELLO, error map or credentials, so the client is ready as soon as TCP connects.
    pub(crate) fn options(port: u16, on_close_tx: OnKvClientCloseHandler) -> KvClientOptions {
        let address = Address {
            host: "127.0.0.1".to_string(),
            port,
        };
        KvClientOptions {
            address: KvTarget {
                address: address.clone(),
                canonical_address: address,
                tls_config: None,
            },
            authenticator: Authenticator::CertificateAuthenticator(CertificateAuthenticator {}),
            selected_bucket: None,
            bootstrap_options: KvClientBootstrapOptions {
                user_agent: String::new(),
                instance_id: InstanceId::new_random(),
                disable_error_map: true,
                disable_mutation_tokens: true,
                disable_server_durations: true,
                on_err_map_fetched: None,
                tcp_keep_alive_time: Duration::from_secs(60),
                auth_mechanisms: vec![],
                connect_timeout: Duration::from_secs(5),
                progress: None,
            },
            endpoint_id: "test".to_string(),
            unsolicited_packet_tx: None,
            orphan_handler: None,
            on_close_tx: Some(on_close_tx),
            disable_decompression: false,
            tracing: Default::default(),
            stats: Default::default(),
            log_context: Default::default(),
        }
    }

    #[tokio::test]
    async fn planned_close_reports_its_reason() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            // Hold the connection open until the client closes its side, as the server does.
            let mut buf = [0u8; 64];
            while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
        });

        let (tx, mut rx) = mpsc::channel(1);
        let client = StdKvClient::<Client>::new(options(port, tx)).await.unwrap();
        assert!(client.connect_info().timings.tcp.is_some());
        assert!(client.connection_id().ends_with(client.id()));

        client
            .close(CloseReason::NodeRemoved {
                rev_epoch: 1,
                rev_id: 7,
            })
            .await
            .unwrap();

        let closed = rx.recv().await.unwrap();
        assert!(
            matches!(closed.reason, CloseReason::NodeRemoved { rev_id: 7, .. }),
            "{:?}",
            closed.reason
        );
        assert!(closed.uptime.is_some());
        server.abort();
    }

    #[tokio::test]
    async fn server_close_is_not_replaced_by_a_later_sdk_close() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            drop(socket);
        });

        let (tx, mut rx) = mpsc::channel(1);
        let client = StdKvClient::<Client>::new(options(port, tx)).await.unwrap();

        // Wait until the read loop has seen the server close.
        for _ in 0..500 {
            if client.cli.read_loop_close_reason().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(client.cli.read_loop_close_reason().is_some());

        // E.g. the config without the node arriving just after the server closed.
        let _ = client
            .close(CloseReason::NodeRemoved {
                rev_epoch: 1,
                rev_id: 7,
            })
            .await;
        // The close watcher may already have sent its event by now, so check what the close
        // recorded too: nothing, as the server's ending stands.
        assert!(client.close_reason.get().is_none());

        let closed = rx.recv().await.unwrap();
        assert!(
            matches!(closed.reason, CloseReason::ServerClosed),
            "{:?}",
            closed.reason
        );
        assert!(closed.reason.is_unexpected());
    }

    /// SDK-RFC 87: "during shutdown the server may close the connection before the SDK's own
    /// close completes". Once the SDK has decided to shut down, that is still a close.
    #[tokio::test]
    async fn a_server_close_after_the_sdk_decided_to_shut_down_is_a_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (close_tx, close_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = close_rx.await;
            drop(socket);
        });

        let sdk_shutdown = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(1);
        let mut opts = options(port, tx);
        opts.log_context.sdk_shutdown = Some(sdk_shutdown.clone());
        let client = StdKvClient::<Client>::new(opts).await.unwrap();

        // The SDK shuts down, and the server closes the connection before the client is closed.
        sdk_shutdown.cancel();
        close_tx.send(()).unwrap();

        let closed = rx.recv().await.unwrap();
        assert!(
            matches!(closed.reason, CloseReason::Shutdown),
            "{:?}",
            closed.reason
        );
        assert!(!closed.reason.is_unexpected());
        drop(client);
    }

    #[tokio::test]
    async fn shutdown_outranks_an_unexpected_recorded_reason() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // Closes once the client has, as memcached does.
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
        });

        let sdk_shutdown = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(1);
        let mut opts = options(port, tx);
        opts.log_context.sdk_shutdown = Some(sdk_shutdown.clone());
        let client = StdKvClient::<Client>::new(opts).await.unwrap();

        sdk_shutdown.cancel();
        client.close(CloseReason::AuthStale).await.unwrap();

        let closed = rx.recv().await.unwrap();
        assert!(
            matches!(closed.reason, CloseReason::Shutdown),
            "{:?}",
            closed.reason
        );
    }

    // The close watcher runs on a spawned task, so the runtime lives inside the capture.
    fn capture_on_current_thread<F: std::future::Future>(f: F) -> (F::Output, Vec<String>) {
        crate::test_support::capture_logs(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(f)
        })
    }

    #[test]
    fn ended_connections_are_logged_once_with_their_reason() {
        use crate::log_redaction::tests::ScopedLogRedaction;
        use crate::test_support::at_level;
        let _r = ScopedLogRedaction::new(false);

        let (port, lines) = capture_on_current_thread(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                // The first connection is held open, the second closed by the server.
                let (mut held, _) = listener.accept().await.unwrap();
                let (dropped, _) = listener.accept().await.unwrap();
                drop(dropped);
                let mut buf = [0u8; 64];
                while matches!(held.read(&mut buf).await, Ok(n) if n > 0) {}
            });

            let (tx, mut rx) = mpsc::channel(1);
            let planned = StdKvClient::<Client>::new(options(port, tx)).await.unwrap();

            let (tx, mut server_closed_rx) = mpsc::channel(1);
            let server_closed = StdKvClient::<Client>::new(options(port, tx)).await.unwrap();
            server_closed_rx.recv().await.unwrap();

            planned
                .close(CloseReason::NodeRemoved {
                    rev_epoch: 1,
                    rev_id: 7,
                })
                .await
                .unwrap();
            rx.recv().await.unwrap();
            drop(server_closed);
            server.abort();
            port
        });

        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:#?}");
        assert!(
            warn_lines[0].starts_with(&format!("WARN KV connection to 127.0.0.1:{port}, local ")),
            "{warn_lines:?}"
        );
        assert!(
            warn_lines[0].contains(", disconnected unexpectedly after "),
            "{warn_lines:?}"
        );
        assert!(
            warn_lines[0].ends_with(": closed by server"),
            "{warn_lines:?}"
        );

        let closed: Vec<_> = at_level(&lines, "INFO")
            .into_iter()
            .filter(|l| l.contains("KV connection"))
            .collect();
        assert_eq!(closed.len(), 1, "{lines:#?}");
        assert!(
            closed[0].starts_with(&format!(
                "INFO Closed KV connection to 127.0.0.1:{port}, local "
            )),
            "{closed:?}"
        );
        assert!(
            closed[0].ends_with(": node removed in revision 1.7"),
            "{closed:?}"
        );
    }

    #[test]
    fn a_connection_that_never_became_ready_logs_no_disconnect() {
        use crate::test_support::at_level;

        let (result, lines) = capture_on_current_thread(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                // Close as soon as HELLO arrives, so the bootstrap fails at stage hello.
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 64];
                let _ = socket.read(&mut buf).await;
            });

            let (tx, mut rx) = mpsc::channel(1);
            let mut opts = options(port, tx);
            opts.bootstrap_options.user_agent = "test".to_string();
            let result = StdKvClient::<Client>::new(opts).await.map(|_| ());
            // The close task still reports the ending, with no uptime.
            let closed = rx.recv().await.unwrap();
            assert!(closed.uptime.is_none());
            server.abort();
            result
        });

        let failure = result.expect_err("the server closed during HELLO");
        assert_eq!(
            failure.kv_connect_failure().map(|f| f.stage),
            Some(ConnectStage::Hello)
        );
        let ended: Vec<_> = lines
            .iter()
            .filter(|l| l.contains("KV connection"))
            .collect();
        assert!(ended.is_empty(), "{lines:#?}");
        assert!(at_level(&lines, "WARN").is_empty(), "{lines:#?}");
    }

    const PASSWORD: &str = "S3cr3t-P4ssw0rd";

    fn local_kv() -> Address {
        Address {
            host: "127.0.0.1".to_string(),
            port: 11210,
        }
    }
    const SERVER_REF: &str = "3b1f8e2a-6c4d-4b7e-9a51-2f0c7d8e6a14";

    /// A server that offers only PLAIN and rejects every SASL_AUTH with AUTH_ERROR and an error
    /// context, as memcached does. Returns how many SASL_AUTH requests it saw.
    async fn rejecting_server(listener: TcpListener) -> usize {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut auths = 0;
        loop {
            let mut header = [0u8; 24];
            if socket.read_exact(&mut header).await.is_err() {
                return auths;
            }
            let op_code = header[1];
            let body_len = u32::from_be_bytes(header[8..12].try_into().unwrap()) as usize;
            let mut body = vec![0u8; body_len];
            socket.read_exact(&mut body).await.unwrap();

            let (status, value): (u16, Vec<u8>) = match op_code {
                0x20 => (0x00, b"PLAIN".to_vec()),
                0x21 => {
                    auths += 1;
                    (
                        0x20,
                        format!(
                            r#"{{"error":{{"context":"Authentication failed","ref":"{SERVER_REF}"}}}}"#
                        )
                        .into_bytes(),
                    )
                }
                _ => return auths,
            };
            write_response(&mut socket, &header, status, &value).await;
        }
    }

    async fn write_response(
        socket: &mut tokio::net::TcpStream,
        header: &[u8; 24],
        status: u16,
        value: &[u8],
    ) {
        use tokio::io::AsyncWriteExt;
        let mut response = vec![0x81, header[1], 0, 0, 0, 0];
        response.extend_from_slice(&status.to_be_bytes());
        response.extend_from_slice(&(value.len() as u32).to_be_bytes());
        response.extend_from_slice(&header[12..16]);
        response.extend_from_slice(&[0u8; 8]);
        response.extend_from_slice(value);
        socket.write_all(&response).await.unwrap();
    }

    // Authentication rejected by the server: the failure carries what was tried, the line says
    // it, and nothing logged at any level holds the password.
    fn rejected_auth(mechanisms: Vec<AuthMechanism>) -> (Error, usize, Vec<String>) {
        use crate::authenticator::PasswordAuthenticator;

        let ((error, auths), lines) = capture_on_current_thread(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(rejecting_server(listener));

            let (tx, _rx) = mpsc::channel(1);
            let mut opts = options(port, tx);
            opts.authenticator = Authenticator::PasswordAuthenticator(PasswordAuthenticator {
                username: "app-user".to_string(),
                password: PASSWORD.to_string(),
            });
            opts.bootstrap_options.auth_mechanisms = mechanisms;
            let error = match StdKvClient::<Client>::new(opts).await {
                Ok(_) => panic!("the server rejects every authentication"),
                Err(e) => e,
            };
            (error, server.await.unwrap())
        });
        (error, auths, lines)
    }

    #[test]
    fn rejected_authentication_reports_identity_mechanism_and_response() {
        use crate::kv_connection_log::ConnectFailed;
        use crate::log_redaction::tests::ScopedLogRedaction;
        let redaction = ScopedLogRedaction::new(false);

        let (error, auths, lines) = rejected_auth(vec![AuthMechanism::Plain]);
        assert_eq!(auths, 1);
        let failure = error.kv_connect_failure().expect("a connect failure");
        assert_eq!(failure.stage, ConnectStage::Auth);
        assert_eq!(
            failure.category,
            ConnectFailureCategory::AuthenticationFailure
        );
        let auth = failure.auth.as_ref().expect("the auth attempt");
        assert_eq!(
            auth.identity,
            CredentialIdentity::User("app-user".to_string())
        );
        assert_eq!(
            auth.mechanism,
            Some(memdx::auth_mechanism::AuthMechanism::Plain)
        );
        assert!(!auth.reauth);

        let address = local_kv();
        let endpoint = KvEndpoint {
            remote: &address,
            tls: false,
            bucket: None,
        };
        for redact in [false, true] {
            redaction.set(redact);
            let line = ConnectFailed::from_error(endpoint, 1, &error, Duration::ZERO).to_string();
            let user = if redact {
                "<ud>app-user</ud>"
            } else {
                "app-user"
            };
            let context = if redact {
                "<ud>Authentication failed</ud>"
            } else {
                "Authentication failed"
            };
            assert!(
                line.contains(&format!(
                    ", at stage auth: AuthenticationFailure (initial authentication for user \
                     [{user}] using PLAIN: AUTH_ERROR (0x20), server ref {SERVER_REF}, context \
                     [{context}])"
                )),
                "{line}"
            );
            assert!(!line.contains(PASSWORD), "{line}");
            assert!(!format!("{error:?} {error}").contains(PASSWORD));
        }
        assert!(!lines.is_empty());
        for line in &lines {
            assert!(!line.contains(PASSWORD), "{line}");
        }
    }

    #[test]
    fn rejected_authentication_names_the_mechanism_it_fell_back_to() {
        // SCRAM-SHA512 is tried first; the server does not offer it, so PLAIN is tried next.
        let (error, auths, _) =
            rejected_auth(vec![AuthMechanism::ScramSha512, AuthMechanism::Plain]);
        assert_eq!(auths, 2);
        let auth = error
            .kv_connect_failure()
            .and_then(|f| f.auth.as_ref())
            .expect("the auth attempt");
        assert_eq!(
            auth.mechanism,
            Some(memdx::auth_mechanism::AuthMechanism::Plain)
        );
        assert_eq!(
            auth.server_mechanisms,
            Some(vec![memdx::auth_mechanism::AuthMechanism::Plain])
        );
    }

    #[test]
    fn no_supported_mechanism_lists_what_the_server_offers() {
        use crate::kv_connection_log::ConnectFailed;
        use crate::log_redaction::tests::ScopedLogRedaction;
        let _r = ScopedLogRedaction::new(false);

        let (error, auths, _) = rejected_auth(vec![AuthMechanism::ScramSha512]);
        assert_eq!(auths, 1);
        let auth = error
            .kv_connect_failure()
            .and_then(|f| f.auth.as_ref())
            .expect("the auth attempt");
        assert_eq!(
            auth.mechanism,
            Some(memdx::auth_mechanism::AuthMechanism::ScramSha512)
        );
        let address = local_kv();
        let endpoint = KvEndpoint {
            remote: &address,
            tls: false,
            bucket: None,
        };
        let line = ConnectFailed::from_error(endpoint, 1, &error, Duration::ZERO).to_string();
        assert!(
            line.contains(
                "(initial authentication for user [app-user] using SCRAM-SHA512, server \
                 offers [PLAIN]: no supported mechanisms found; server replied AUTH_ERROR \
                 (0x20), server ref"
            ),
            "{line}"
        );
    }

    /// A server that accepts PLAIN, then on the OAUTHBEARER reauthentication either rejects it
    /// and closes the connection straight after (racing the SDK's handling of the rejection), or,
    /// with `reject` false, closes the connection without answering.
    async fn reauth_server(listener: TcpListener, reject: bool) {
        let (mut socket, _) = listener.accept().await.unwrap();
        loop {
            let mut header = [0u8; 24];
            if socket.read_exact(&mut header).await.is_err() {
                return;
            }
            let op_code = header[1];
            let key_len = u16::from_be_bytes([header[2], header[3]]) as usize;
            let extras_len = header[4] as usize;
            let body_len = u32::from_be_bytes(header[8..12].try_into().unwrap()) as usize;
            let mut body = vec![0u8; body_len];
            socket.read_exact(&mut body).await.unwrap();
            let key = &body[extras_len..extras_len + key_len];

            let (status, value, then_close): (u16, Vec<u8>, bool) = match (op_code, key) {
                (0x20, _) => (0x00, b"PLAIN OAUTHBEARER".to_vec(), false),
                (0x21, b"PLAIN") => (0x00, vec![], false),
                (0x21, _) if !reject => return,
                (0x21, _) => (
                    0x20,
                    format!(r#"{{"error":{{"ref":"{SERVER_REF}"}}}}"#).into_bytes(),
                    true,
                ),
                _ => return,
            };
            write_response(&mut socket, &header, status, &value).await;
            if then_close {
                return;
            }
        }
    }

    #[test]
    fn rejected_reauthentication_is_one_warn_with_the_auth_facts() {
        use crate::authenticator::PasswordAuthenticator;
        use crate::credential_identity::tests::jwt;
        use crate::log_redaction::tests::ScopedLogRedaction;
        use crate::test_support::at_level;
        let _r = ScopedLogRedaction::new(false);

        const ROUNDS: usize = 5;
        let token = jwt(r#"{"sub":"svc-account","exp":1796292000}"#);
        let run_token = token.clone();
        let ((), lines) = capture_on_current_thread(async move {
            for _ in 0..ROUNDS {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = listener.local_addr().unwrap().port();
                let server = tokio::spawn(reauth_server(listener, true));

                let (tx, mut rx) = mpsc::channel(1);
                let mut opts = options(port, tx);
                opts.authenticator = Authenticator::PasswordAuthenticator(PasswordAuthenticator {
                    username: "app-user".to_string(),
                    password: PASSWORD.to_string(),
                });
                opts.bootstrap_options.auth_mechanisms = vec![AuthMechanism::Plain];
                let client = StdKvClient::<Client>::new(opts).await.unwrap();

                // What the babysitter runs when the application sets a new JWT.
                crate::kvclient_babysitter::reauthenticate(&client, run_token.clone()).await;
                let closed = rx.recv().await.unwrap();
                assert!(
                    matches!(closed.reason, CloseReason::ReauthFailed { .. }),
                    "{:?}",
                    closed.reason
                );
                server.await.unwrap();
            }
        });

        // One line per connection, the disconnect, and nothing else above INFO.
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), ROUNDS, "{lines:#?}");
        assert!(at_level(&lines, "ERROR").is_empty(), "{lines:#?}");
        for line in warn_lines {
            assert!(
                line.contains(", disconnected unexpectedly after "),
                "{line}"
            );
            assert!(
                line.contains(&format!(
                    ": reauthentication failed for JWT for subject [svc-account] (expires \
                     2026-12-03T10:00:00Z) using OAUTHBEARER: AUTH_ERROR (0x20), server ref \
                     {SERVER_REF}"
                )),
                "{line}"
            );
        }
        let output = lines.join("\n");
        assert!(!output.contains(PASSWORD), "{output}");
        for part in token.split('.') {
            assert!(!output.contains(part), "token part {part} in {output}");
        }
    }

    #[tokio::test]
    async fn a_connection_ending_during_reauthentication_is_reported_as_itself() {
        use crate::authenticator::PasswordAuthenticator;
        use crate::credential_identity::tests::jwt;
        let token = jwt(r#"{"sub":"svc-account","exp":1796292000}"#);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(reauth_server(listener, false));

        let (tx, mut rx) = mpsc::channel(1);
        let mut opts = options(port, tx);
        opts.authenticator = Authenticator::PasswordAuthenticator(PasswordAuthenticator {
            username: "app-user".to_string(),
            password: PASSWORD.to_string(),
        });
        opts.bootstrap_options.auth_mechanisms = vec![AuthMechanism::Plain];
        let client = StdKvClient::<Client>::new(opts).await.unwrap();

        crate::kvclient_babysitter::reauthenticate(&client, token).await;
        let closed = rx.recv().await.unwrap();
        assert!(
            !matches!(
                closed.reason,
                CloseReason::ReauthAborted(_) | CloseReason::ReauthFailed { .. }
            ),
            "{:?}",
            closed.reason
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn refused_connection_fails_at_tcp() {
        // Bind then drop, so nothing listens on the port.
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().port()
        };

        let (tx, _rx) = mpsc::channel(1);
        let err = match StdKvClient::<Client>::new(options(port, tx)).await {
            Ok(_) => panic!("nothing is listening"),
            Err(e) => e,
        };
        let failure = err
            .kv_connect_failure()
            .expect("carries the connect failure");
        assert_eq!(failure.stage, ConnectStage::Tcp);
        assert_eq!(failure.category, ConnectFailureCategory::ConnectionRefused);
        assert!(failure.local_addr.is_none());
        assert!(failure.connection_id.is_none());
        assert!(failure.timings.tcp.is_none());
    }

    /// The server duration frame the fake memcached puts on GET and GET_META responses.
    const SERVER_DURATION_FRAME: [u8; 3] = [0x02, 0x00, 0x64];

    pub(crate) fn fake_server_duration() -> Duration {
        memdx::extframe::decode_server_duration_ext_frame(&SERVER_DURATION_FRAME[1..]).unwrap()
    }

    /// The value a GET for `snappy` returns uncompressed: large, so decompressing it takes a
    /// measurable time.
    pub(crate) const SNAPPY_VALUE_LEN: usize = 4 * 1024 * 1024;

    fn snappy_value() -> Vec<u8> {
        let raw: Vec<u8> = (0..SNAPPY_VALUE_LEN).map(|i| (i % 251) as u8).collect();
        snap::raw::Encoder::new().compress_vec(&raw).unwrap()
    }

    /// A memcached that answers HELLO (no features), GET, GET_REPLICA, SET, GET_META,
    /// GET_CLUSTER_CONFIG and GET_COLLECTION_ID. GET and GET_META responses carry a server
    /// duration frame. GET `snappy` returns a compressed value, GET `missing` KEY_ENOENT, and GET
    /// `hold` notifies `hold_received` and waits on `hold_release` before answering.
    pub(crate) struct FakeMemcached {
        pub port: u16,
        pub hold_received: Arc<tokio::sync::Notify>,
        pub hold_release: Arc<tokio::sync::Notify>,
        task: tokio::task::JoinHandle<()>,
    }

    impl FakeMemcached {
        pub(crate) async fn start() -> Self {
            Self::start_on(TcpListener::bind("127.0.0.1:0").await.unwrap())
        }

        pub(crate) fn start_on(listener: TcpListener) -> Self {
            let port = listener.local_addr().unwrap().port();
            let hold_received = Arc::new(tokio::sync::Notify::new());
            let hold_release = Arc::new(tokio::sync::Notify::new());
            let (received, release) = (hold_received.clone(), hold_release.clone());
            let task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    tokio::spawn(Self::serve(socket, received.clone(), release.clone()));
                }
            });
            Self {
                port,
                hold_received,
                hold_release,
                task,
            }
        }

        async fn serve(
            mut socket: tokio::net::TcpStream,
            received: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
        ) {
            use tokio::io::AsyncWriteExt;
            loop {
                let mut header = [0u8; 24];
                if socket.read_exact(&mut header).await.is_err() {
                    return;
                }
                let op_code = header[1];
                let key_len = u16::from_be_bytes([header[2], header[3]]) as usize;
                let extras_len = header[4] as usize;
                let body_len = u32::from_be_bytes(header[8..12].try_into().unwrap()) as usize;
                let mut body = vec![0u8; body_len];
                if socket.read_exact(&mut body).await.is_err() {
                    return;
                }
                let key = &body[extras_len..extras_len + key_len];
                let frame = SERVER_DURATION_FRAME.to_vec();

                let (status, framing, extras, value): (u16, Vec<u8>, Vec<u8>, Vec<u8>) =
                    match op_code {
                        // HELLO
                        0x1f => (0x00, vec![], vec![], vec![]),
                        // GET
                        0x00 => {
                            if key == b"hold" {
                                received.notify_one();
                                release.notified().await;
                            }
                            if key == b"missing" {
                                (0x01, frame, vec![], vec![])
                            } else if key == b"snappy" {
                                (0x00, frame, vec![0; 4], snappy_value())
                            } else {
                                (0x00, frame, vec![0; 4], b"v".to_vec())
                            }
                        }
                        // GET_REPLICA: as a plain GET.
                        0x83 => (0x00, frame, vec![0; 4], b"v".to_vec()),
                        // SET: CAS only (no mutation tokens).
                        0x01 => (0x00, vec![], vec![], vec![]),
                        // GET_META: deleted, flags, expiry, seqno, datatype.
                        0xa0 => (0x00, frame, vec![0; 21], vec![]),
                        // GET_CLUSTER_CONFIG
                        0xb5 => (0x00, vec![], vec![], b"{}".to_vec()),
                        // GET_COLLECTION_ID: manifest uid, collection ID.
                        0xbb => (
                            0x00,
                            vec![],
                            [0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 8].to_vec(),
                            vec![],
                        ),
                        _ => return,
                    };

                let mut response = if framing.is_empty() {
                    vec![0x81, op_code, 0, 0]
                } else {
                    vec![0x18, op_code, framing.len() as u8, 0]
                };
                // A snappy-compressed value says so in its datatype.
                let datatype = if op_code == 0x00 && key == b"snappy" {
                    0x02
                } else {
                    0
                };
                response.extend_from_slice(&[extras.len() as u8, datatype]);
                response.extend_from_slice(&status.to_be_bytes());
                let total = (framing.len() + extras.len() + value.len()) as u32;
                response.extend_from_slice(&total.to_be_bytes());
                response.extend_from_slice(&header[12..16]);
                response.extend_from_slice(&1u64.to_be_bytes());
                response.extend_from_slice(&framing);
                response.extend_from_slice(&extras);
                response.extend_from_slice(&value);
                if socket.write_all(&response).await.is_err() {
                    return;
                }
            }
        }
    }

    impl Drop for FakeMemcached {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    /// A client of the fake memcached, bootstrapped with HELLO, recording into `stats`.
    async fn stats_client(
        server: &FakeMemcached,
        stats: &Arc<StatsCollector>,
    ) -> (StdKvClient<Client>, mpsc::Receiver<KvClientClosed>) {
        let (tx, rx) = mpsc::channel(1);
        let mut opts = options(server.port, tx);
        opts.bootstrap_options.user_agent = "test".to_string();
        opts.stats = stats.clone();
        (StdKvClient::<Client>::new(opts).await.unwrap(), rx)
    }

    mod stats {
        use super::*;
        use crate::kvclient_ops::KvClientOps;
        use crate::memdx::request::{
            GetClusterConfigRequest, GetCollectionIdRequest, GetMetaRequest, GetRequest,
        };
        use crate::stats::StatsService;

        #[tokio::test]
        async fn a_kv_operation_is_one_attempt_with_its_server_duration() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;
            stats.rotate();

            let resp = client
                .get(GetRequest::new(0, b"key", 0), None)
                .await
                .unwrap();
            assert_eq!(resp.server_duration, Some(fake_server_duration()));

            let kv = stats.rotate().service(StatsService::Kv).clone();
            assert_eq!(kv.attempts, 1);
            assert_eq!(kv.latency.count(), 1);
            assert_eq!(kv.server_latency.count(), 1);
            assert_eq!(
                kv.server_latency.max().map(|m| m.value),
                Some(fake_server_duration())
            );
        }

        #[tokio::test]
        async fn an_error_response_is_an_attempt_with_its_server_duration() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;
            stats.rotate();

            let err = client
                .get(GetRequest::new(0, b"missing", 0), None)
                .await
                .unwrap_err();
            assert!(err.is_server_error_kind(memdx::error::ServerErrorKind::KeyNotFound));

            let kv = stats.rotate().service(StatsService::Kv).clone();
            assert_eq!(kv.attempts, 1);
            assert_eq!(
                kv.server_latency.max().map(|m| m.value),
                Some(fake_server_duration())
            );
            // Errors are counted at the operation level (3.3), not here.
            assert!(kv.errors.is_empty());
        }

        #[tokio::test]
        async fn get_meta_is_counted() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;
            stats.rotate();

            client
                .get_meta(GetMetaRequest::new(0, b"key", 0), None)
                .await
                .unwrap();

            let kv = stats.rotate().service(StatsService::Kv).clone();
            assert_eq!(kv.attempts, 1);
            assert_eq!(kv.server_latency.count(), 1);
        }

        #[tokio::test]
        async fn bootstrap_and_housekeeping_record_nothing() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            // HELLO is sent as the client bootstraps.
            let (client, _rx) = stats_client(&server, &stats).await;

            client
                .get_cluster_config(GetClusterConfigRequest::new())
                .await
                .unwrap();
            client
                .get_collection_id(GetCollectionIdRequest::new("_default", "_default"))
                .await
                .unwrap();

            let snap = stats.rotate();
            let kv = snap.service(StatsService::Kv);
            assert_eq!(kv.attempts, 0);
            assert_eq!(kv.latency.count(), 0);
            assert_eq!(snap.net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn in_flight_rises_during_an_operation_and_returns_to_zero() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;
            stats.rotate();

            let op = client.get(GetRequest::new(0, b"hold", 0), None);
            let during = async {
                server.hold_received.notified().await;
                let snap = stats.rotate();
                server.hold_release.notify_one();
                snap
            };
            let (result, during) = tokio::join!(op, during);
            result.unwrap();
            assert_eq!(during.net.in_flight_peak, 1);

            // The window that was open when it completed saw it held across the boundary.
            assert_eq!(stats.rotate().net.in_flight_peak, 1);
            // The next starts from the gauge's value, now zero.
            assert_eq!(stats.rotate().net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn a_dropped_operation_is_one_attempt_with_its_latency_so_far() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;
            stats.rotate();

            let timeout = Duration::from_millis(50);
            let started = std::time::Instant::now();
            let result =
                tokio::time::timeout(timeout, client.get(GetRequest::new(0, b"hold", 0), None))
                    .await;
            let elapsed = started.elapsed();
            assert!(result.is_err(), "the server holds the response");
            server.hold_release.notify_one();

            let snap = stats.rotate();
            let kv = snap.service(StatsService::Kv);
            assert_eq!(kv.attempts, 1);
            // No response, so no server duration.
            assert_eq!(kv.server_latency.count(), 0);
            let latency = kv.latency.max().unwrap().value;
            // The attempt starts a little after the timeout does, so its latency can be a hair
            // under the timeout; it is never more than the time the caller waited.
            assert!(latency >= timeout / 2 && latency <= elapsed, "{latency:?}");
        }

        #[tokio::test]
        async fn an_operation_that_was_never_sent_is_not_an_attempt() {
            use crate::memdx::request::ReplaceRequest;

            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, mut rx) = stats_client(&server, &stats).await;
            stats.rotate();

            // Fails to encode.
            let err = client
                .replace(
                    ReplaceRequest::new(0, b"key", 0, 0, b"v", 0)
                        .expiry(10)
                        .preserve_expiry(true),
                    None,
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err.kind(), memdx::error::ErrorKind::InvalidArgument { .. }),
                "{err:?}"
            );

            // Fails to dispatch, on a closed connection.
            client.close(CloseReason::Shutdown).await.unwrap();
            rx.recv().await.unwrap();
            let err = client
                .get(GetRequest::new(0, b"key", 0), None)
                .await
                .unwrap_err();
            assert!(err.is_dispatch_error(), "{err:?}");

            let snap = stats.rotate();
            assert_eq!(snap.service(StatsService::Kv).attempts, 0);
        }

        #[tokio::test]
        async fn disabled_records_nothing() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(false));
            let (client, mut rx) = stats_client(&server, &stats).await;

            client
                .get(GetRequest::new(0, b"key", 0), None)
                .await
                .unwrap();
            let _ = client.get(GetRequest::new(0, b"missing", 0), None).await;
            client.close(CloseReason::Shutdown).await.unwrap();
            rx.recv().await.unwrap();

            stats.set_enabled(true);
            let snap = stats.rotate();
            let kv = snap.service(StatsService::Kv);
            assert_eq!(kv.attempts, 0);
            assert!(!kv.connections.has_activity());
            assert_eq!(snap.net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn a_timed_operation_adds_its_wire_phases() {
            use crate::stats::{Phase, RequestTimings};

            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;
            stats.rotate();

            let timings = RequestTimings::new();
            let held = Duration::from_millis(50);
            let op = client.get(GetRequest::new(0, b"hold", 0), Some(&timings));
            let server_side = async {
                server.hold_received.notified().await;
                tokio::time::sleep(held).await;
                server.hold_release.notify_one();
            };
            let (result, ()) = tokio::join!(op, server_side);
            result.unwrap();

            // The server held the response: that is network time to the SDK, less what the
            // server reported.
            assert!(timings.srv_reported());
            assert_eq!(timings.get(Phase::Srv), fake_server_duration());
            assert!(
                timings.get(Phase::Net) >= held - fake_server_duration(),
                "{timings:?}"
            );
            assert!(timings.get(Phase::Out) > Duration::ZERO, "{timings:?}");
            assert!(timings.get(Phase::Out) < held, "{timings:?}");
            // An uncompressed response is handed over as it is read.
            assert_eq!(timings.get(Phase::Compress), Duration::ZERO);
            assert!(timings.get(Phase::Wake) < held, "{timings:?}");
            // Phases the client doesn't own are left alone.
            assert_eq!(timings.get(Phase::Conn), Duration::ZERO);
            assert_eq!(timings.get(Phase::Retry), Duration::ZERO);
            assert_eq!(timings.get(Phase::Encode), Duration::ZERO);

            // The request's bytes were buffered for writing until written: at least its header
            // and key.
            let snap = stats.rotate();
            assert!(snap.net.write_buf_peak >= 24 + 4, "{:?}", snap.net);
            // Released once written: nothing carries into the next window.
            assert_eq!(stats.rotate().net.write_buf_peak, 0);
            // Recording the phases is left to whoever ends the request.
            assert!(snap.service(StatsService::Kv).phases.is_empty());
        }

        #[tokio::test]
        async fn decompressing_a_response_is_timed_as_compress() {
            use crate::stats::{Phase, RequestTimings};

            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;

            let timings = RequestTimings::new();
            let resp = client
                .get(GetRequest::new(0, b"snappy", 0), Some(&timings))
                .await
                .unwrap();
            assert_eq!(resp.value.len(), SNAPPY_VALUE_LEN);
            assert!(timings.get(Phase::Compress) > Duration::ZERO, "{timings:?}");
        }

        #[tokio::test]
        async fn an_attempt_inside_a_request_is_in_flight_as_the_request() {
            use crate::stats::request_scope;
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _closed_rx) = stats_client(&server, &stats).await;
            stats.rotate();

            client
                .get(GetRequest::new(0, b"key", 0), None)
                .await
                .unwrap();
            assert_eq!(stats.rotate().net.in_flight_peak, 1);

            request_scope::scope(&stats, async {
                client
                    .get(GetRequest::new(0, b"key", 0), None)
                    .await
                    .unwrap();
            })
            .await;
            let snap = stats.rotate();
            assert_eq!(snap.net.in_flight_peak, 1);
            assert_eq!(snap.service(StatsService::Kv).attempts, 1);
        }

        #[tokio::test]
        async fn a_response_nobody_waits_for_leaves_the_connection_up() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, mut closed_rx) = stats_client(&server, &stats).await;
            stats.rotate();

            // The caller keeps waiting (so its entry isn't cancelled) while its response finds
            // nobody to hand it to, then gives up.
            let held = tokio::time::timeout(
                Duration::from_millis(200),
                client.get(GetRequest::new(0, b"hold", 0), None),
            );
            let abandon = async {
                server.hold_received.notified().await;
                let senders = client.cli.abandon_pending_responses();
                server.hold_release.notify_one();
                senders
            };
            let (result, _senders) = tokio::join!(held, abandon);
            assert!(result.is_err(), "nobody answered the abandoned caller");

            // Its response arrives first on the connection, which still serves the next request.
            tokio::time::timeout(
                Duration::from_secs(5),
                client.get(GetRequest::new(0, b"key", 0), None),
            )
            .await
            .expect("the connection still answers")
            .unwrap();
            assert!(closed_rx.try_recv().is_err(), "the connection closed");
            let snap = stats.rotate();
            assert_eq!(
                snap.service(StatsService::Kv)
                    .connections
                    .unexpected_disconnects,
                0
            );
        }

        #[tokio::test]
        async fn a_dropped_timed_operation_adds_out_and_net_so_far() {
            use crate::stats::{Phase, RequestTimings};

            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;

            let timings = RequestTimings::new();
            let timeout = Duration::from_millis(50);
            let result = tokio::time::timeout(
                timeout,
                client.get(GetRequest::new(0, b"hold", 0), Some(&timings)),
            )
            .await;
            assert!(result.is_err(), "the server holds the response");
            server.hold_release.notify_one();

            assert!(timings.get(Phase::Out) > Duration::ZERO, "{timings:?}");
            assert!(timings.get(Phase::Net) >= timeout / 2, "{timings:?}");
            assert!(!timings.srv_reported());
            assert_eq!(timings.get(Phase::Wake), Duration::ZERO);
        }

        #[tokio::test]
        async fn an_unsampled_request_counts_its_attempt_but_times_nothing() {
            use crate::stats::{Phase, RequestTimings};

            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, _rx) = stats_client(&server, &stats).await;
            stats.rotate();

            // The request's sampling decision holds for its attempt, whatever the collector's
            // own rate.
            let timings = RequestTimings::unsampled_at(std::time::Instant::now());
            client
                .get(GetRequest::new(0, b"snappy", 0), Some(&timings))
                .await
                .unwrap();
            for phase in Phase::ALL {
                assert_eq!(timings.get(phase), Duration::ZERO, "{phase:?}");
            }
            assert!(!timings.srv_reported());
            stats.record_request_phases(StatsService::Kv, &timings, true);

            let snap = stats.rotate();
            let kv = snap.service(StatsService::Kv);
            assert_eq!(kv.attempts, 1);
            assert_eq!(kv.latency.count(), 0);
            assert!(kv.phases.is_empty());
        }

        #[tokio::test]
        async fn disabled_adds_no_phases() {
            use crate::stats::{Phase, RequestTimings};

            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(false));
            let (client, _rx) = stats_client(&server, &stats).await;

            let timings = RequestTimings::new();
            client
                .get(GetRequest::new(0, b"snappy", 0), Some(&timings))
                .await
                .unwrap();
            for phase in Phase::ALL {
                assert_eq!(timings.get(phase), Duration::ZERO, "{phase:?}");
            }
            assert!(!timings.srv_reported());
            stats.set_enabled(true);
            assert_eq!(stats.rotate().net.write_buf_peak, 0);
        }

        #[tokio::test]
        async fn a_planned_close_counts_as_closed() {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (client, mut rx) = stats_client(&server, &stats).await;

            client
                .close(CloseReason::NodeRemoved {
                    rev_epoch: 1,
                    rev_id: 7,
                })
                .await
                .unwrap();
            rx.recv().await.unwrap();

            let connections = stats.rotate().service(StatsService::Kv).connections.clone();
            assert_eq!(connections.closed, 1);
            assert_eq!(connections.unexpected_disconnects, 0);
        }

        #[tokio::test]
        async fn a_server_close_counts_as_an_unexpected_disconnect() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                drop(socket);
            });
            let stats = Arc::new(StatsCollector::new(true));
            let (tx, mut rx) = mpsc::channel(1);
            let mut opts = options(port, tx);
            opts.stats = stats.clone();
            let _client = StdKvClient::<Client>::new(opts).await.unwrap();
            rx.recv().await.unwrap();

            let connections = stats.rotate().service(StatsService::Kv).connections.clone();
            assert_eq!(connections.unexpected_disconnects, 1);
            assert_eq!(connections.closed, 0);
        }
    }
}
