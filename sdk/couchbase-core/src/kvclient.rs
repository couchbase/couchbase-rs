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
use crate::error::Error;
use crate::error::ErrorKind::Memdx;
use crate::error::{MemdxError, Result};
use crate::kvclient_babysitter::KvTarget;
use crate::log_redaction::{not_sensitive, system_data};
use crate::logging::credential_identity::CredentialIdentity;
use crate::logging::kv::{ConnectionLogContext, Disconnected, KvEndpoint};
use crate::logging::outcome::{
    CloseReason, ConnectFailureCategory, ConnectStage, KvAuthAttempt, KvClientClosed,
    KvConnectFailure, KvConnectInfo, StageTimings,
};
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
use tokio::time::{timeout, Instant};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

#[derive(Clone)]
pub(crate) struct KvClientBootstrapOptions {
    pub user_agent: String,
    pub instance_id: InstanceId,

    pub disable_error_map: bool,
    pub disable_mutation_tokens: bool,
    pub disable_server_durations: bool,

    pub on_err_map_fetched: Option<OnErrMapFetchedHandler>,
    pub tcp_keep_alive_time: Duration,
    pub auth_mechanisms: Vec<AuthMechanism>,
    pub connect_timeout: Duration,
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

/// Shorter than the grace the first-config fetch gives an attempt past its deadline.
const FAILED_ATTEMPT_CLEANUP_TIMEOUT: Duration = Duration::from_millis(250);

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
    fn close(&self, reason: CloseReason) -> impl Future<Output = Result<()>> + Send;
    fn connect_info(&self) -> &KvConnectInfo;
    fn id(&self) -> &str;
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
    pub(crate) close_reason: Arc<std::sync::OnceLock<CloseReason>>,
    /// Held by a reauthentication until a failure is recorded, so the close watcher reports a
    /// server close straight after a rejected reauthentication as that rejection.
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
        let tcp = TcpConnection::connect(address.clone(), &connect_opts)
            .await
            .map_err(|e| connect_failed(ConnectStage::Tcp, timings, e, None))?;
        timings.set(ConnectStage::Tcp, attempt_start.elapsed());

        let log_tls = opts.address.tls_config.is_some();
        let conn = if let Some(tls) = opts.address.tls_config {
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
            let read_loop_closed = on_read_close_rx.await.ok();

            closed_clone.store(true, Ordering::SeqCst);
            drop(watcher_reauth_lock.lock().await);

            let shutting_down = log_context.sdk_shutting_down();
            let in_flight = read_loop_closed.as_ref().map_or(0, |c| c.in_flight);
            let reason = match read_close_reason.get() {
                Some(reason) if !(shutting_down && reason.is_unexpected()) => reason.clone(),
                _ if shutting_down => CloseReason::Shutdown,
                _ => read_loop_closed.map_or(CloseReason::Shutdown, |c| {
                    CloseReason::from_read_loop(&c.reason)
                }),
            };
            let closed_event = KvClientClosed {
                reason,
                in_flight,
                uptime: read_connected_at.get().map(|at| at.elapsed()),
            };

            let logged_uptime = closed_event
                .uptime
                .filter(|_| !log_context.abandoned.load(Ordering::SeqCst));
            if let Some(uptime) = logged_uptime {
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
                    // One deadline for the whole attempt.
                    deadline: connect_opts.deadline,
                    get_cluster_config: None,
                })
                .await;
            match res {
                Ok(res) => Some(res),
                Err(e) => {
                    // Before the cleanup below.
                    let elapsed = attempt_start.elapsed();
                    let read_loop_error = match kv_cli.cli.read_loop_close_reason() {
                        Some(ReadLoopCloseReason::Error(read_err)) => Some(read_err),
                        _ => None,
                    };
                    // Bounded, as it can wait on the socket, and a caller's own timeout firing
                    // first would lose this failure. Dropping the client closes the rest.
                    let _ = timeout(
                        FAILED_ATTEMPT_CLEANUP_TIMEOUT,
                        kv_cli.close(CloseReason::Shutdown),
                    )
                    .await;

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
                        elapsed,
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
    /// A server or network close already recorded by the read loop wins, except over a rejected
    /// reauthentication, which the server may follow with a close.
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
    use crate::logging::outcome::{ConnectFailureCategory, ConnectStage};
    use crate::memdx::client::Client;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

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

        for _ in 0..500 {
            if client.cli.read_loop_close_reason().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(client.cli.read_loop_close_reason().is_some());

        let _ = client
            .close(CloseReason::NodeRemoved {
                rev_epoch: 1,
                rev_id: 7,
            })
            .await;
        // The close watcher may already have sent its event, so check the recorded reason too.
        assert!(client.close_reason.get().is_none());

        let closed = rx.recv().await.unwrap();
        assert!(
            matches!(closed.reason, CloseReason::ServerClosed),
            "{:?}",
            closed.reason
        );
        assert!(closed.reason.is_unexpected());
    }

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
    fn a_connection_that_never_became_ready_logs_no_disconnect() {
        use crate::test_support::at_level;

        let (result, lines) = capture_on_current_thread(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 64];
                let _ = socket.read(&mut buf).await;
            });

            let (tx, mut rx) = mpsc::channel(1);
            let mut opts = options(port, tx);
            opts.bootstrap_options.user_agent = "test".to_string();
            let result = StdKvClient::<Client>::new(opts).await.map(|_| ());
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

    const SERVER_REF: &str = "3b1f8e2a-6c4d-4b7e-9a51-2f0c7d8e6a14";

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

    /// Accepts PLAIN, then either rejects the OAUTHBEARER reauthentication and closes straight
    /// after, or with `reject` false closes without answering.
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
        use crate::log_redaction::tests::ScopedLogRedaction;
        use crate::logging::credential_identity::tests::jwt;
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
        use crate::logging::credential_identity::tests::jwt;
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

    async fn rejecting_server(listener: TcpListener) -> usize {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut auths = 0;
        loop {
            let mut header = [0u8; 24];
            if socket.read_exact(&mut header).await.is_err() {
                return auths;
            }
            let body_len = u32::from_be_bytes(header[8..12].try_into().unwrap()) as usize;
            let mut body = vec![0u8; body_len];
            socket.read_exact(&mut body).await.unwrap();
            let (status, value): (u16, &[u8]) = match header[1] {
                0x20 => (0x00, b"PLAIN"),
                0x21 => {
                    auths += 1;
                    (0x20, b"")
                }
                _ => return auths,
            };
            write_response(&mut socket, &header, status, value).await;
        }
    }

    #[tokio::test]
    async fn rejected_authentication_reports_the_mechanisms_tried_and_offered() {
        use crate::authenticator::PasswordAuthenticator;
        use crate::memdx::auth_mechanism::AuthMechanism as Mech;

        for (mechanisms, expected_auths, expected_mechanism) in [
            (
                vec![AuthMechanism::ScramSha512, AuthMechanism::Plain],
                2,
                Mech::Plain,
            ),
            (vec![AuthMechanism::ScramSha512], 1, Mech::ScramSha512),
        ] {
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
            assert_eq!(server.await.unwrap(), expected_auths);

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
            assert_eq!(auth.mechanism, Some(expected_mechanism));
            assert_eq!(auth.server_mechanisms, Some(vec![Mech::Plain]));
            assert!(!format!("{error:?} {error}").contains(PASSWORD));
        }
    }

    #[tokio::test]
    async fn an_attempt_stalled_listing_mechanisms_times_out_with_its_facts() {
        use crate::authenticator::PasswordAuthenticator;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            while socket.read(&mut buf).await.is_ok_and(|n| n > 0) {}
        });

        let (tx, _rx) = mpsc::channel(1);
        let mut opts = options(port, tx);
        opts.authenticator = Authenticator::PasswordAuthenticator(PasswordAuthenticator {
            username: "app-user".to_string(),
            password: PASSWORD.to_string(),
        });
        opts.bootstrap_options.connect_timeout = Duration::from_millis(200);
        let result = timeout(Duration::from_secs(5), StdKvClient::<Client>::new(opts))
            .await
            .expect("the attempt should keep to its own deadline");
        let error = match result {
            Ok(_) => panic!("the server never answers"),
            Err(e) => e,
        };

        let failure = error.kv_connect_failure().expect("a connect failure");
        assert_eq!(failure.stage, ConnectStage::Auth);
        assert_eq!(failure.category, ConnectFailureCategory::ConnectTimeout);
        assert!(failure.local_addr.is_some());
        assert!(failure.connection_id.is_some());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn refused_connection_fails_at_tcp() {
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

    const SERVER_DURATION_FRAME: [u8; 3] = [0x02, 0x00, 0x64];

    pub(crate) fn fake_server_duration() -> Duration {
        memdx::extframe::decode_server_duration_ext_frame(&SERVER_DURATION_FRAME[1..]).unwrap()
    }

    const SNAPPY_VALUE_LEN: usize = 256 * 1024;

    fn snappy_value() -> Vec<u8> {
        let raw: Vec<u8> = (0..SNAPPY_VALUE_LEN).map(|i| (i % 251) as u8).collect();
        snap::raw::Encoder::new().compress_vec(&raw).unwrap()
    }

    /// GET and GET_META responses carry a server duration frame. GET `snappy` returns a
    /// compressed value, `missing` KEY_ENOENT, and `hold` notifies `hold_received` and waits on
    /// `hold_release` before answering.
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

    mod stats {
        use super::*;
        use crate::kvclient_ops::KvClientOps;
        use crate::memdx::request::{
            GetClusterConfigRequest, GetCollectionIdRequest, GetMetaRequest, GetRequest,
            ReplaceRequest,
        };
        use crate::stats::{request_scope, Phase, RequestTimings, StatsService};

        async fn connect() -> (
            FakeMemcached,
            Arc<StatsCollector>,
            StdKvClient<Client>,
            mpsc::Receiver<KvClientClosed>,
        ) {
            let server = FakeMemcached::start().await;
            let stats = Arc::new(StatsCollector::new(true));
            let (tx, rx) = mpsc::channel(1);
            let mut opts = options(server.port, tx);
            opts.bootstrap_options.user_agent = "test".to_string();
            opts.stats = stats.clone();
            let client = StdKvClient::<Client>::new(opts).await.unwrap();
            (server, stats, client, rx)
        }

        fn get(key: &[u8]) -> GetRequest<'_> {
            GetRequest::new(0, key, 0)
        }

        #[tokio::test]
        async fn a_kv_operation_is_one_attempt_with_its_server_duration() {
            let (_server, stats, client, _rx) = connect().await;
            let resp = client.get(get(b"key"), None).await.unwrap();
            assert_eq!(resp.server_duration, Some(fake_server_duration()));
            client
                .get_meta(GetMetaRequest::new(0, b"key", 0), None)
                .await
                .unwrap();
            let err = client.get(get(b"missing"), None).await.unwrap_err();
            assert!(err.is_server_error_kind(memdx::error::ServerErrorKind::KeyNotFound));

            let kv = stats.rotate().service(StatsService::Kv).clone();
            assert_eq!(kv.attempts, 3);
            assert_eq!(kv.latency.count(), 3);
            assert_eq!(kv.server_latency.count(), 3);
            let srv_max = kv.server_latency.max().map(|m| m.value);
            assert_eq!(srv_max, Some(fake_server_duration()));
            // Errors are counted per operation, not per attempt.
            assert!(kv.errors.is_empty());
        }

        #[tokio::test]
        async fn bootstrap_and_housekeeping_record_nothing() {
            // HELLO is sent as the client bootstraps.
            let (_server, stats, client, _rx) = connect().await;
            client
                .get_cluster_config(GetClusterConfigRequest::new())
                .await
                .unwrap();
            client
                .get_collection_id(GetCollectionIdRequest::new("_default", "_default"))
                .await
                .unwrap();

            let snap = stats.rotate();
            assert_eq!(snap.service(StatsService::Kv).attempts, 0);
            assert_eq!(snap.net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn a_dropped_operation_is_one_attempt_with_its_latency_so_far() {
            let (server, stats, client, _rx) = connect().await;
            let timings = RequestTimings::new();
            let timeout = Duration::from_millis(50);
            let started = std::time::Instant::now();
            let result =
                tokio::time::timeout(timeout, client.get(get(b"hold"), Some(&timings))).await;
            let elapsed = started.elapsed();
            assert!(result.is_err(), "the server holds the response");
            server.hold_release.notify_one();

            let snap = stats.rotate();
            let kv = snap.service(StatsService::Kv);
            assert_eq!(kv.attempts, 1);
            assert_eq!(kv.server_latency.count(), 0);
            let latency = kv.latency.max().unwrap().value;
            // The attempt starts a little after the timeout does.
            assert!(latency >= timeout / 2 && latency <= elapsed, "{latency:?}");

            assert!(timings.get(Phase::Out) > Duration::ZERO, "{timings:?}");
            assert!(timings.get(Phase::Net) >= timeout / 2, "{timings:?}");
            assert!(!timings.srv_reported());
            assert_eq!(timings.get(Phase::Wake), Duration::ZERO);
        }

        #[tokio::test]
        async fn an_operation_that_was_never_sent_is_not_an_attempt() {
            let (_server, stats, client, mut rx) = connect().await;
            let invalid = ReplaceRequest::new(0, b"key", 0, 0, b"v", 0)
                .expiry(10)
                .preserve_expiry(true);
            let err = client.replace(invalid, None).await.unwrap_err();
            let fails_to_encode =
                matches!(err.kind(), memdx::error::ErrorKind::InvalidArgument { .. });
            assert!(fails_to_encode, "{err:?}");

            client.close(CloseReason::Shutdown).await.unwrap();
            rx.recv().await.unwrap();
            let err = client.get(get(b"key"), None).await.unwrap_err();
            assert!(err.is_dispatch_error(), "{err:?}");

            let kv = stats.rotate().service(StatsService::Kv).clone();
            assert_eq!(kv.attempts, 0);
            assert_eq!(kv.connections.closed, 1);
            assert_eq!(kv.connections.unexpected_disconnects, 0);
        }

        #[tokio::test]
        async fn a_timed_operation_adds_its_wire_phases() {
            let (server, stats, client, _rx) = connect().await;
            let timings = RequestTimings::new();
            let held = Duration::from_millis(50);
            let op = client.get(get(b"hold"), Some(&timings));
            let server_side = async {
                server.hold_received.notified().await;
                tokio::time::sleep(held).await;
                server.hold_release.notify_one();
            };
            let (result, ()) = tokio::join!(op, server_side);
            result.unwrap();

            // The server held the response: that is network time to the SDK, less what the
            // server reported.
            assert_eq!(timings.get(Phase::Srv), fake_server_duration());
            let net = timings.get(Phase::Net);
            assert!(net >= held - fake_server_duration(), "{timings:?}");
            let out = timings.get(Phase::Out);
            assert!(out > Duration::ZERO && out < held, "{timings:?}");
            assert!(timings.get(Phase::Wake) < held, "{timings:?}");
            for phase in [Phase::Compress, Phase::Conn, Phase::Retry, Phase::Encode] {
                assert_eq!(timings.get(phase), Duration::ZERO, "{phase:?}");
            }

            let snap = stats.rotate();
            assert!(snap.net.write_buf_peak >= 24 + 4, "{:?}", snap.net);
            assert_eq!(stats.rotate().net.write_buf_peak, 0);
            // Recording the phases is left to whoever ends the request.
            assert!(snap.service(StatsService::Kv).phases.is_empty());

            let timings = RequestTimings::new();
            let resp = client.get(get(b"snappy"), Some(&timings)).await.unwrap();
            assert_eq!(resp.value.len(), SNAPPY_VALUE_LEN);
            assert!(timings.get(Phase::Compress) > Duration::ZERO, "{timings:?}");
        }

        #[tokio::test]
        async fn an_attempt_inside_a_request_is_in_flight_as_the_request() {
            let (_server, stats, client, _rx) = connect().await;
            client.get(get(b"key"), None).await.unwrap();
            assert_eq!(stats.rotate().net.in_flight_peak, 1);

            request_scope::scope(&stats, async {
                client.get(get(b"key"), None).await.unwrap();
            })
            .await;
            let snap = stats.rotate();
            assert_eq!(snap.net.in_flight_peak, 1);
            assert_eq!(snap.service(StatsService::Kv).attempts, 1);
        }

        #[tokio::test]
        async fn an_unsampled_request_counts_its_attempt_but_times_nothing() {
            let (_server, stats, client, _rx) = connect().await;
            let timings = RequestTimings::unsampled_at(std::time::Instant::now());
            client.get(get(b"snappy"), Some(&timings)).await.unwrap();
            for phase in Phase::ALL {
                assert_eq!(timings.get(phase), Duration::ZERO, "{phase:?}");
            }
            assert!(!timings.srv_reported());
            stats.record_request_phases(StatsService::Kv, &timings, true);

            let kv = stats.rotate().service(StatsService::Kv).clone();
            assert_eq!(kv.attempts, 1);
            assert_eq!(kv.latency.count(), 0);
            assert!(kv.phases.is_empty());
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
