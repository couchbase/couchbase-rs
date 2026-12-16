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

//! Options for configuring a connection to a Couchbase cluster.
//!
//! The primary type is [`ClusterOptions`], which holds authentication credentials, TLS settings,
//! compression, timeouts, and other connection-level configuration. Pass it to
//! [`Cluster::connect`](crate::cluster::Cluster::connect) to establish a connection.

use crate::authenticator::Authenticator;
use crate::capella_ca::CAPELLA_CERT;
use crate::error;
use couchbase_core::log_redaction::user_data;
use std::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

#[cfg(feature = "native-tls")]
use tokio_native_tls::native_tls::Identity;

#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
use {
    couchbase_core::insecure_certverfier::InsecureCertVerifier,
    tokio_rustls::rustls::client::Resumption,
    tokio_rustls::rustls::crypto::aws_lc_rs::default_provider,
    tokio_rustls::rustls::pki_types::pem::{PemObject, SectionKind},
    tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer},
    tokio_rustls::rustls::RootCertStore,
};

#[cfg(all(feature = "rustls-tls", not(feature = "native-tls")))]
use webpki_roots::TLS_SERVER_ROOTS;

/// Configuration options for connecting to a Couchbase cluster.
///
/// Pass a `ClusterOptions` instance to [`Cluster::connect`](crate::cluster::Cluster::connect).
/// The only required field is the [`authenticator`](ClusterOptions::authenticator).
///
/// # Example
///
/// ```rust
/// use couchbase::authenticator::PasswordAuthenticator;
/// use couchbase::options::cluster_options::{ClusterOptions, CompressionMode};
/// use std::time::Duration;
///
/// let opts = ClusterOptions::new(
///     PasswordAuthenticator::new("user", "pass").into(),
/// )
/// .compression_mode(CompressionMode::Enabled { min_size: 32, min_ratio: 0.83 })
/// .tcp_keep_alive_time(Duration::from_secs(30));
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct ClusterOptions {
    /// The authenticator to use when connecting to the cluster.
    pub authenticator: Authenticator,
    /// Compression mode for KV operations.
    pub compression_mode: Option<CompressionMode>,
    /// TLS configuration. Set this when using `couchbases://` connections.
    pub tls_options: Option<TlsOptions>,
    /// How long a connection is idle before the first TCP keep-alive probe. Defaults to 60
    /// seconds.
    pub tcp_keep_alive_time: Option<Duration>,
    /// Configuration for the cluster map poller.
    pub poller_options: PollerOptions,
    /// Configuration for the HTTP client used by query, search, and management services.
    pub http_options: HttpOptions,
    /// Configuration for the key-value (memcached) connections.
    pub kv_options: KvOptions,
    /// DNS configuration. **Volatile: This feature is subject to change at any time**.
    #[cfg(feature = "dns-srv")]
    pub dns_options: Option<DnsOptions>,
    /// Configuration for the orphan response reporter.
    pub orphan_reporter_options: OrphanReporterOptions,
    /// The default retry strategy for all operations. Individual operations can override
    /// this with their own per-operation retry strategy option.
    pub default_retry_strategy: Option<Arc<dyn crate::retry::RetryStrategy>>,
    /// Whether to wrap sensitive values in log output in redaction tags. See
    /// [`ClusterOptions::log_redaction`].
    pub log_redaction: Option<bool>,
    /// How many `Cluster` objects can be open in the process at once before the SDK logs a
    /// warning. See [`ClusterOptions::max_allowed_instances`].
    pub max_allowed_instances: Option<usize>,
    /// Configuration for periodic stats. See [`ClusterOptions::periodic_stats_options`].
    pub periodic_stats_options: PeriodicStatsOptions,
}

impl Debug for ClusterOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterOptions")
            .field("authenticator", &self.authenticator)
            .field("compression_mode", &self.compression_mode)
            .field("has_tls_options", &self.tls_options.is_some())
            .field("tcp_keep_alive_time", &self.tcp_keep_alive_time)
            .field("poller_options", &self.poller_options)
            .field("http_options", &self.http_options)
            .field("kv_options", &self.kv_options)
            .field("orphan_reporter_options", &self.orphan_reporter_options)
            .field("log_redaction", &self.log_redaction)
            .field("max_allowed_instances", &self.max_allowed_instances)
            .field("periodic_stats_options", &self.periodic_stats_options)
            .finish()
    }
}

impl ClusterOptions {
    /// Creates a new `ClusterOptions` with the given authenticator and default settings.
    pub fn new(authenticator: Authenticator) -> Self {
        Self {
            authenticator,
            compression_mode: None,
            tls_options: None,
            tcp_keep_alive_time: None,
            poller_options: PollerOptions::new(),
            http_options: HttpOptions::new(),
            kv_options: KvOptions::new(),
            #[cfg(feature = "dns-srv")]
            dns_options: None,
            orphan_reporter_options: OrphanReporterOptions::new(),
            default_retry_strategy: None,
            log_redaction: None,
            max_allowed_instances: None,
            periodic_stats_options: PeriodicStatsOptions::new(),
        }
    }

    /// Sets the compression mode for KV operations.
    pub fn compression_mode(mut self, compression_mode: CompressionMode) -> Self {
        self.compression_mode = Some(compression_mode);
        self
    }

    /// Sets the TLS configuration.
    pub fn tls_options(mut self, tls_options: TlsOptions) -> Self {
        self.tls_options = Some(tls_options);
        self
    }

    /// Sets how long a connection is idle before the first TCP keep-alive probe. Must be at
    /// least 1 second.
    pub fn tcp_keep_alive_time(mut self, val: Duration) -> Self {
        self.tcp_keep_alive_time = Some(val);
        self
    }

    /// Sets the cluster map poller configuration.
    pub fn poller_options(mut self, poller_options: PollerOptions) -> Self {
        self.poller_options = poller_options;
        self
    }

    /// Sets the HTTP client configuration.
    pub fn http_options(mut self, http_options: HttpOptions) -> Self {
        self.http_options = http_options;
        self
    }

    /// Sets the key-value connection configuration.
    pub fn kv_options(mut self, kv_options: KvOptions) -> Self {
        self.kv_options = kv_options;
        self
    }

    /// Sets the DNS configuration. **Volatile: This feature is subject to change at any time**.
    #[cfg(feature = "dns-srv")]
    pub fn dns_options(mut self, dns_options: DnsOptions) -> Self {
        self.dns_options = Some(dns_options);
        self
    }

    /// Sets the orphan response reporter configuration.
    pub fn orphan_reporter_options(
        mut self,
        orphan_reporter_options: OrphanReporterOptions,
    ) -> Self {
        self.orphan_reporter_options = orphan_reporter_options;
        self
    }

    /// Sets the default retry strategy for all operations.
    ///
    /// Individual operations can override this with their own per-operation retry strategy.
    pub fn default_retry_strategy(
        mut self,
        retry_strategy: Arc<dyn crate::retry::RetryStrategy>,
    ) -> Self {
        self.default_retry_strategy = Some(retry_strategy);
        self
    }

    /// Sets whether log redaction is enabled. Disabled by default.
    ///
    /// When enabled, the SDK wraps sensitive values in its log output in tags, so that an
    /// external tool such as `cblogredaction` can strip or hash them after the fact. The SDK never
    /// removes or obscures anything itself, so a log written with redaction enabled still contains
    /// identifying information until those tags are processed.
    ///
    /// | Tag | Category | Examples |
    /// |-----|----------|----------|
    /// | `<ud>...</ud>` | user data | document keys, usernames, query statements, error messages |
    /// | `<md>...</md>` | metadata | bucket, scope, collection and index names |
    /// | `<sd>...</sd>` | system data | hostnames, IP addresses, ports |
    ///
    /// Redaction is process-wide: once any cluster enables it, it stays enabled for every cluster
    /// in the process, and connecting a cluster without it never turns it off.
    ///
    /// # Spans and metrics
    ///
    /// Redaction applies to log messages, not to the SDK's telemetry: the fields of its tracing
    /// spans, and its metric events. Those carry bucket, scope and collection names, server
    /// addresses and query statements, and are left as they are because tracing and metrics
    /// backends such as OpenTelemetry need the real values.
    ///
    /// Every span the SDK creates is under the `couchbase::tracing` target, and every metric event
    /// under `couchbase::metrics`, both at `TRACE` level, so they only exist when a subscriber
    /// enables those targets. If a filter shared by every layer enables them, for instance to feed
    /// OpenTelemetry or the `LoggingMeter`, a `tracing_subscriber` fmt layer prints the fields of
    /// the current span in front of each line and the metric events as lines of their own,
    /// untagged. Give the fmt layer a filter of its own that turns both targets off; it then
    /// leaves them out, while other layers keep them:
    ///
    /// ```rust,no_run
    /// use tracing_subscriber::layer::SubscriberExt;
    /// use tracing_subscriber::util::SubscriberInitExt;
    /// use tracing_subscriber::{fmt, EnvFilter, Layer};
    /// # let otel_layer = tracing_subscriber::layer::Identity::new();
    ///
    /// tracing_subscriber::registry()
    ///     // Layers that need the spans and metrics, such as OpenTelemetry, keep seeing them.
    ///     .with(otel_layer)
    ///     // The log output filters them out for itself.
    ///     .with(fmt::layer().with_filter(EnvFilter::new(
    ///         "info,couchbase::tracing=off,couchbase::metrics=off",
    ///     )))
    ///     .init();
    /// ```
    pub fn log_redaction(mut self, enabled: bool) -> Self {
        self.log_redaction = Some(enabled);
        self
    }

    /// Sets how many `Cluster` objects can be open in the process at once before the SDK logs a
    /// warning, since opening many clusters, or not dropping them, commonly leaks connections
    /// and memory.
    ///
    /// Clones of a `Cluster` share its connections and count once. A `Cluster` counts from a
    /// successful [`Cluster::connect`](crate::cluster::Cluster::connect) until its last clone is
    /// dropped. Raise the limit if the application connects to several clusters on purpose; the
    /// count is process-wide, so set the same limit on every `Cluster`.
    pub fn max_allowed_instances(mut self, max_allowed_instances: usize) -> Self {
        self.max_allowed_instances = Some(max_allowed_instances);
        self
    }

    /// Sets the periodic stats configuration. See [`PeriodicStatsOptions`].
    pub fn periodic_stats_options(mut self, periodic_stats_options: PeriodicStatsOptions) -> Self {
        self.periodic_stats_options = periodic_stats_options;
        self
    }
}

/// Controls whether the SDK compresses KV request/response bodies.
///
/// When enabled, values above `min_size` bytes are compressed using Snappy if the
/// compressed size is at most `min_ratio` of the original size.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum CompressionMode {
    /// Enable Snappy compression for KV bodies.
    ///
    /// * `min_size` — minimum body size in bytes before compression is attempted.
    /// * `min_ratio` — maximum compressed-to-original ratio (e.g. `0.83`).
    Enabled {
        /// Minimum body size in bytes before compression is attempted.
        min_size: usize,
        /// Maximum compressed-to-original size ratio. Values that do not compress
        /// below this ratio are sent uncompressed.
        min_ratio: f64,
    },
    /// Disable compression entirely.
    Disabled,
}

impl From<CompressionMode> for couchbase_core::options::agent::CompressionMode {
    fn from(mode: CompressionMode) -> Self {
        match mode {
            CompressionMode::Enabled {
                min_size,
                min_ratio,
            } => couchbase_core::options::agent::CompressionMode::Enabled {
                min_size,
                min_ratio,
            },
            CompressionMode::Disabled => couchbase_core::options::agent::CompressionMode::Disabled,
        }
    }
}

impl Display for CompressionMode {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            CompressionMode::Enabled {
                min_size,
                min_ratio,
            } => {
                write!(f, "{{ min_size: {min_size}, min_ratio: {min_ratio} }}")
            }
            CompressionMode::Disabled => write!(f, "disabled"),
        }
    }
}

/// Configuration for the cluster map configuration poller.
///
/// The SDK periodically polls the server for an updated cluster map so it can
/// route operations to the correct nodes.
#[derive(Default, Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct PollerOptions {
    /// How often to poll for a new cluster map configuration.
    pub config_poll_interval: Option<Duration>,
}

impl PollerOptions {
    /// Creates a new `PollerOptions` with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the interval between cluster map configuration polls.
    pub fn config_poll_interval(mut self, interval: Duration) -> Self {
        self.config_poll_interval = Some(interval);
        self
    }
}

impl From<PollerOptions> for couchbase_core::options::agent::ConfigPollerConfig {
    fn from(opts: PollerOptions) -> Self {
        let mut core_opts = couchbase_core::options::agent::ConfigPollerConfig::default();
        if let Some(interval) = opts.config_poll_interval {
            core_opts = core_opts.poll_interval(interval);
        }

        core_opts
    }
}

impl Display for PollerOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "{{ config_poll_interval: {:?} }}",
            self.config_poll_interval
        )
    }
}

/// Configuration for the HTTP client used by query, search, analytics, and management services.
#[derive(Default, Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct HttpOptions {
    /// Maximum number of idle HTTP connections to keep open per host.
    pub max_idle_connections_per_host: Option<usize>,
    /// How long an idle HTTP connection may remain open before being closed.
    pub idle_connection_timeout: Option<Duration>,
}

impl HttpOptions {
    /// Creates a new `HttpOptions` with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the maximum number of idle connections to keep open per host.
    pub fn max_idle_connections_per_host(mut self, max: usize) -> Self {
        self.max_idle_connections_per_host = Some(max);
        self
    }

    /// Sets how long an idle connection may remain open before being closed.
    pub fn idle_connection_timeout(mut self, timeout: Duration) -> Self {
        self.idle_connection_timeout = Some(timeout);
        self
    }
}

impl From<HttpOptions> for couchbase_core::options::agent::HttpConfig {
    fn from(opts: HttpOptions) -> Self {
        let mut core_opts = couchbase_core::options::agent::HttpConfig::default();
        if let Some(max) = opts.max_idle_connections_per_host {
            core_opts = core_opts.max_idle_connections_per_host(max);
        }

        if let Some(timeout) = opts.idle_connection_timeout {
            core_opts = core_opts.idle_connection_timeout(timeout);
        }

        core_opts
    }
}

impl Display for HttpOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "{{ max_idle_connections_per_host: {:?}, idle_connection_timeout: {:?} }}",
            self.max_idle_connections_per_host, self.idle_connection_timeout
        )
    }
}

/// Configuration for key-value (memcached protocol) connections.
#[derive(Default, Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct KvOptions {
    /// Whether to request mutation tokens from the server. Mutation tokens are required
    /// for [`MutationState`](crate::mutation_state::MutationState)-based query consistency.
    pub enable_mutation_tokens: Option<bool>,
    /// Whether to request server-side operation duration metrics.
    pub enable_server_durations: Option<bool>,
    /// The number of KV connections to open per node.
    pub num_connections: Option<usize>,
    /// Timeout for establishing a single KV connection. It also bounds the TCP connect and TLS
    /// handshake of HTTP service connections (query, search, analytics, management).
    pub connect_timeout: Option<Duration>,
    /// Throttle timeout applied when many connections are being opened concurrently.
    pub connect_throttle_timeout: Option<Duration>,
}

impl KvOptions {
    /// Creates a new `KvOptions` with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enables or disables mutation tokens.
    ///
    /// Mutation tokens are required for
    /// [`MutationState`](crate::mutation_state::MutationState)-based query consistency.
    pub fn enable_mutation_tokens(mut self, enable: bool) -> Self {
        self.enable_mutation_tokens = Some(enable);
        self
    }

    /// Enables or disables server-side operation duration metrics.
    pub fn enable_server_durations(mut self, enable: bool) -> Self {
        self.enable_server_durations = Some(enable);
        self
    }

    /// Sets the number of KV connections to open per node.
    pub fn num_connections(mut self, num: usize) -> Self {
        self.num_connections = Some(num);
        self
    }

    /// Sets the timeout for establishing a single KV connection. It also bounds the TCP connect
    /// and TLS handshake of HTTP service connections.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Sets the throttle timeout for concurrent connection establishment.
    pub fn connect_throttle_timeout(mut self, timeout: Duration) -> Self {
        self.connect_throttle_timeout = Some(timeout);
        self
    }
}

impl From<KvOptions> for couchbase_core::options::agent::KvConfig {
    fn from(opts: KvOptions) -> Self {
        let mut core_opts =
            couchbase_core::options::agent::KvConfig::default().enable_error_map(true);
        if let Some(enable) = opts.enable_mutation_tokens {
            core_opts = core_opts.enable_mutation_tokens(enable);
        }

        if let Some(enable) = opts.enable_server_durations {
            core_opts = core_opts.enable_server_durations(enable);
        }

        if let Some(num) = opts.num_connections {
            core_opts = core_opts.num_connections(num);
        }

        if let Some(timeout) = opts.connect_timeout {
            core_opts = core_opts.connect_timeout(timeout);
        }

        if let Some(timeout) = opts.connect_throttle_timeout {
            core_opts = core_opts.connect_throttle_timeout(timeout);
        }

        core_opts
    }
}

impl Display for KvOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "{{ enable_mutation_tokens: {:?}, enable_server_durations: {:?}, num_connections: {:?}, connect_timeout: {:?}, connect_throttle_timeout: {:?} }}",
            self.enable_mutation_tokens,
            self.enable_server_durations,
            self.num_connections,
            self.connect_timeout,
            self.connect_throttle_timeout
        )
    }
}

/// TLS configuration for secure connections.
///
/// By default the SDK trusts the system root CAs plus the Couchbase Capella root CA.
/// Use [`add_ca_certificate`](TlsOptions::add_ca_certificate) to add custom CAs
/// (e.g. for self-signed certificates).
///
/// # Safety
///
/// Setting [`danger_accept_invalid_certs`](TlsOptions::danger_accept_invalid_certs) to
/// `true` disables all certificate verification. **Do not use in production.**
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct TlsOptions {
    /// If `true`, skip server certificate verification entirely.
    ///
    /// # Warning
    ///
    /// This is **insecure** and should only be used for development or testing.
    pub danger_accept_invalid_certs: Option<bool>,

    /// Custom CA certificates to trust. When set, only these CAs are trusted
    /// (overrides the default Capella CA and bundled roots).
    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    pub ca_certificates: Option<Vec<CertificateDer<'static>>>,

    /// Custom CA certificates to trust. When set, only these CAs (plus the system
    /// roots) are trusted. Overrides the default Capella CA.
    #[cfg(feature = "native-tls")]
    pub ca_certificates: Option<Vec<tokio_native_tls::native_tls::Certificate>>,

    /// If `true`, skip hostname verification. Only available with the `native-tls` feature.
    ///
    /// # Warning
    ///
    /// This is **insecure** and should only be used for development or testing.
    #[cfg(feature = "native-tls")]
    pub danger_accept_invalid_hostnames: Option<bool>,
}

impl TlsOptions {
    /// Creates a new `TlsOptions` with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Disables server certificate verification when set to `true`.
    ///
    /// # Warning
    ///
    /// This is **insecure** and should only be used for development or testing.
    pub fn danger_accept_invalid_certs(mut self, danger: bool) -> Self {
        self.danger_accept_invalid_certs = Some(danger);
        self
    }

    /// Adds a single CA certificate to the trust store.
    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    pub fn add_ca_certificate(mut self, cert: CertificateDer<'static>) -> Self {
        self.ca_certificates.get_or_insert_with(Vec::new).push(cert);
        self
    }

    /// Adds multiple CA certificates to the trust store.
    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    pub fn add_ca_certificates<T: IntoIterator<Item = CertificateDer<'static>>>(
        mut self,
        certs: T,
    ) -> Self {
        self.ca_certificates
            .get_or_insert_with(Vec::new)
            .extend(certs);
        self
    }

    /// Adds a single CA certificate to the trust store.
    #[cfg(feature = "native-tls")]
    pub fn add_ca_certificate(mut self, cert: tokio_native_tls::native_tls::Certificate) -> Self {
        self.ca_certificates.get_or_insert_with(Vec::new).push(cert);
        self
    }

    /// Adds multiple CA certificates to the trust store.
    #[cfg(feature = "native-tls")]
    pub fn add_ca_certificates<
        T: IntoIterator<Item = tokio_native_tls::native_tls::Certificate>,
    >(
        mut self,
        certs: T,
    ) -> Self {
        self.ca_certificates
            .get_or_insert_with(Vec::new)
            .extend(certs);
        self
    }

    /// Disables hostname verification when set to `true`. Only available with the
    /// `native-tls` feature.
    ///
    /// # Warning
    ///
    /// This is **insecure** and should only be used for development or testing.
    #[cfg(feature = "native-tls")]
    pub fn danger_accept_invalid_hostnames(mut self, danger: bool) -> Self {
        self.danger_accept_invalid_hostnames = Some(danger);
        self
    }

    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    pub(crate) fn try_into_tls_config(
        self,
        auth: &Authenticator,
    ) -> Result<Arc<tokio_rustls::rustls::ClientConfig>, error::Error> {
        let store = match self.ca_certificates {
            Some(certs) if certs.is_empty() => {
                return Err(error::Error::invalid_argument(
                    "ca_certificates",
                    "ca_certificates list was provided but is empty",
                ));
            }
            Some(certs) => {
                let mut store = RootCertStore::empty();
                for cert in certs {
                    store.add(cert).map_err(|e| {
                        error::Error::other_failure(format!("failed to add cert: {e}"))
                    })?;
                }
                store
            }
            None => {
                #[cfg(feature = "rustls-tls")]
                let mut store = RootCertStore {
                    roots: TLS_SERVER_ROOTS.to_vec(),
                };
                #[cfg(not(feature = "rustls-tls"))]
                let mut store = RootCertStore::empty();

                debug!("Adding Capella root CA to trust store");
                let certs =
                    CertificateDer::from_pem_slice(CAPELLA_CERT.as_bytes()).map_err(|e| {
                        error::Error::other_failure(format!("failed to parse capella cert: {e}"))
                    })?;

                store.add(certs).map_err(|e| {
                    error::Error::other_failure(format!(
                        "failed to add capella cert to root store: {e}"
                    ))
                })?;
                store
            }
        };

        let mut builder =
            tokio_rustls::rustls::ClientConfig::builder_with_provider(Arc::new(default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|e| {
                    error::Error::other_failure(format!(
                        "failed to set safe default protocol versions: {e}"
                    ))
                })?;

        let builder = if let Some(true) = self.danger_accept_invalid_certs {
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(InsecureCertVerifier {}))
        } else {
            builder.with_root_certificates(store)
        };

        let mut config = match auth {
            Authenticator::CertificateAuthenticator(a) => {
                let clone = a.clone();
                builder
                    .with_client_auth_cert(clone.cert_chain, clone.private_key)
                    .map_err(|e| {
                        // rustls's error never contains the key itself, but its text isn't ours.
                        warn!(
                            "Failed to load the client certificate, so no connection can be \
                             made with it: {}",
                            user_data(&e)
                        );
                        error::Error::other_failure(format!(
                            "failed to setup client auth cert: {e}"
                        ))
                    })?
            }
            _ => builder.with_no_client_auth(),
        };

        // The config is shared across services so session tickets can leak cross-service.
        config.resumption = Resumption::disabled();

        Ok(Arc::new(config))
    }

    #[cfg(feature = "native-tls")]
    pub(crate) fn try_into_tls_config(
        self,
        auth: &Authenticator,
    ) -> Result<tokio_native_tls::native_tls::TlsConnector, error::Error> {
        let mut builder = tokio_native_tls::native_tls::TlsConnector::builder();
        if let Some(true) = self.danger_accept_invalid_certs {
            builder.danger_accept_invalid_certs(true);
        }
        if let Some(true) = self.danger_accept_invalid_hostnames {
            builder.danger_accept_invalid_hostnames(true);
        }

        match self.ca_certificates {
            Some(certs) if certs.is_empty() => {
                return Err(error::Error::invalid_argument(
                    "ca_certificates",
                    "ca_certificates list was provided but is empty",
                ));
            }
            Some(certs) => {
                for cert in certs {
                    builder.add_root_certificate(cert);
                }
            }
            None => {
                debug!("Adding Capella root CA to trust store");
                let capella_ca =
                    tokio_native_tls::native_tls::Certificate::from_pem(CAPELLA_CERT.as_ref())
                        .map_err(|e| {
                            error::Error::other_failure(format!("failed to add capella cert: {e}"))
                        })?;
                builder.add_root_certificate(capella_ca);
            }
        }

        let client_certificate = match auth {
            Authenticator::CertificateAuthenticator(a) => {
                builder.identity(a.identity.clone());
                true
            }
            Authenticator::PasswordAuthenticator(_) | Authenticator::JwtAuthenticator(_) => false,
        };

        builder.build().map_err(|e| {
            // The error may not be about the certificate, never contains the key, and comes from
            // the platform's TLS library.
            if client_certificate {
                warn!(
                    "Failed to set up TLS, with a client certificate configured, so no \
                     connection can be made: {}",
                    user_data(&e)
                );
            }
            error::Error::other_failure(format!("failed to build client config: {e}"))
        })
    }
}

#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
impl Display for TlsOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "rustls-tls")
    }
}

#[cfg(feature = "native-tls")]
impl Display for TlsOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "native-tls")
    }
}

/// Custom DNS resolver configuration.  **Volatile: This feature is subject to change at any time**.
#[cfg(feature = "dns-srv")]
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct DnsOptions {
    /// The DNS server address to use for SRV and A/AAAA lookups.
    pub namespace: SocketAddr,
    /// Timeout for DNS resolution.
    pub timeout: Option<Duration>,
}

#[cfg(feature = "dns-srv")]
impl DnsOptions {
    /// Creates a new `DnsOptions` with the given DNS server address.
    pub fn new(namespace: SocketAddr) -> Self {
        Self {
            namespace,
            timeout: None,
        }
    }

    /// Sets the DNS resolution timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}
#[cfg(feature = "dns-srv")]
impl From<DnsOptions> for couchbase_connstr::DnsConfig {
    fn from(opts: DnsOptions) -> Self {
        couchbase_connstr::DnsConfig {
            namespace: opts.namespace,
            timeout: opts.timeout,
        }
    }
}

/// Configuration for the orphan response reporter.
///
/// The orphan reporter periodically logs operations whose responses arrived after the
/// client-side already dropped the request future.
#[derive(Default, Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct OrphanReporterOptions {
    /// Whether the orphan reporter is enabled.
    pub enabled: Option<bool>,
    /// How often the reporter emits a summary of orphaned responses.
    pub reporter_interval: Option<Duration>,
    /// Maximum number of orphaned responses to keep per reporting interval.
    pub sample_size: Option<usize>,
}

impl OrphanReporterOptions {
    /// Creates a new `OrphanReporterOptions` with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enables or disables the orphan reporter.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }

    /// Sets how often the reporter emits a summary of orphaned responses.
    pub fn reporter_interval(mut self, reporter_interval: Duration) -> Self {
        self.reporter_interval = Some(reporter_interval);
        self
    }

    /// Sets the maximum number of orphaned responses to keep per reporting interval.
    pub fn sample_size(mut self, sample_size: usize) -> Self {
        self.sample_size = Some(sample_size);
        self
    }
}

impl Display for OrphanReporterOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "{{ enabled: {:?}, reporter_interval: {:?}, sample_size: {:?} }}",
            self.enabled, self.reporter_interval, self.sample_size
        )
    }
}

impl From<OrphanReporterOptions>
    for couchbase_core::options::orphan_reporter::OrphanReporterConfig
{
    fn from(opts: OrphanReporterOptions) -> Self {
        let mut core_opts =
            couchbase_core::options::orphan_reporter::OrphanReporterConfig::default();

        if let Some(reporter_interval) = opts.reporter_interval {
            core_opts = core_opts.reporter_interval(reporter_interval);
        }

        if let Some(sample_size) = opts.sample_size {
            core_opts = core_opts.sample_size(sample_size);
        }

        core_opts
    }
}

/// One interval's periodic stats, as delivered to a [`PeriodicStatsOptions::callback`]: the
/// text exactly as logged, and a JSON export.
///
/// **Unstable**: both formats may change in any release. Store them as an opaque blob for
/// debugging; do not parse them.
// A wrapper rather than a re-export, so core changes never change this crate's public API. The
// core report is a shared handle, so wrapping a clone of it copies nothing.
pub struct PeriodicStatsReport(couchbase_core::stats::PeriodicStatsReport);

impl PeriodicStatsReport {
    /// The human-readable stats, exactly as logged (one line per log event), joined by `\n`.
    ///
    /// **Unstable**: the format may change in any release.
    pub fn text(&self) -> &str {
        self.0.text()
    }

    /// The stats as a JSON object.
    ///
    /// **Unstable**: the schema may change in any release.
    pub fn json(&self) -> &str {
        self.0.json()
    }
}

impl Debug for PeriodicStatsReport {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("PeriodicStatsReport")
            .field("text", &self.text())
            .finish()
    }
}

/// Receives each interval's [`PeriodicStatsReport`]. See [`PeriodicStatsOptions::callback`].
pub type PeriodicStatsCallback = Arc<dyn Fn(&PeriodicStatsReport) + Send + Sync>;

/// What the SDK does with periodic stats. See [`PeriodicStatsOptions`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum PeriodicStatsMode {
    /// Collect stats, log each interval's report at INFO, and deliver it to the
    /// [callback](PeriodicStatsOptions::callback), if one is set.
    #[default]
    Log,
    /// Collect stats and deliver each interval's report to the
    /// [callback](PeriodicStatsOptions::callback), but do not log it.
    CollectOnly,
    /// Do not collect stats. Nothing is logged and the callback is never called.
    Disabled,
}

impl From<PeriodicStatsMode> for couchbase_core::stats::PeriodicStatsMode {
    fn from(mode: PeriodicStatsMode) -> Self {
        match mode {
            PeriodicStatsMode::Log => couchbase_core::stats::PeriodicStatsMode::Log,
            PeriodicStatsMode::CollectOnly => couchbase_core::stats::PeriodicStatsMode::CollectOnly,
            PeriodicStatsMode::Disabled => couchbase_core::stats::PeriodicStatsMode::Disabled,
        }
    }
}

pub(crate) fn periodic_stats_mode_name(
    mode: couchbase_core::stats::PeriodicStatsMode,
) -> &'static str {
    match mode {
        couchbase_core::stats::PeriodicStatsMode::Log => "log",
        couchbase_core::stats::PeriodicStatsMode::CollectOnly => "collect_only",
        couchbase_core::stats::PeriodicStatsMode::Disabled => "disabled",
    }
}

impl Display for PeriodicStatsMode {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(periodic_stats_mode_name((*self).into()))
    }
}

/// Configuration for periodic stats.
///
/// The SDK collects operation, connection, network and process stats, and periodically
/// reports a summary of them, logged at INFO under the `couchbase::stats` target (see
/// [`PeriodicStatsMode`]). When something looks wrong in an interval (an operation failed, a
/// connection dropped unexpectedly, the process was busy), the summary also breaks the
/// interval down into sub-windows, so the problem can be placed in time. This is independent
/// of tracing and metrics.
///
/// Fields left unset take SDK-chosen defaults, which may change between releases.
///
/// # Breakdown thresholds
///
/// The `breakdown_on_*` settings trigger the sub-window breakdown. Each is met when the
/// interval's value is at least the threshold; 0 turns it off. A met threshold is named on the
/// report's first line; the breakdown itself needs `sub_windows` of 2 or more.
///
/// # Example
///
/// ```rust
/// use couchbase::authenticator::PasswordAuthenticator;
/// use couchbase::options::cluster_options::{
///     ClusterOptions, PeriodicStatsMode, PeriodicStatsOptions, PeriodicStatsReport,
/// };
/// use std::time::Duration;
///
/// let stats = PeriodicStatsOptions::new()
///     .mode(PeriodicStatsMode::CollectOnly)
///     .interval(Duration::from_secs(60))
///     .sub_windows(6)
///     .breakdown_on_request_errors(10)
///     .callback(|report: &PeriodicStatsReport| {
///         // Keep this quick: hand the report off rather than doing I/O here.
///         let _blob = report.json().to_string();
///     });
///
/// let opts = ClusterOptions::new(PasswordAuthenticator::new("user", "pass").into())
///     .periodic_stats_options(stats);
/// ```
#[derive(Default, Clone)]
#[non_exhaustive]
pub struct PeriodicStatsOptions {
    /// What to do with the stats.
    pub mode: Option<PeriodicStatsMode>,
    /// How often a report is produced. Must be at least 10 seconds.
    pub interval: Option<Duration>,
    /// The number of sub-windows per interval, for the breakdown.
    pub sub_windows: Option<u32>,
    /// Time 1 request in this many. 1 times every request.
    pub sample_every: Option<u32>,
    /// Failed requests on one service that trigger a breakdown.
    pub breakdown_on_request_errors: Option<u64>,
    /// Requests on one service that the application stopped waiting for, which trigger a
    /// breakdown.
    pub breakdown_on_request_cancellations: Option<u64>,
    /// Unexpected disconnects on one service that trigger a breakdown.
    pub breakdown_on_unexpected_disconnects: Option<u64>,
    /// The mean process CPU, as a percentage of all available cores, that triggers a
    /// breakdown.
    pub breakdown_on_avg_process_cpu_percent: Option<u32>,
    /// The time a request spends delayed inside the SDK that triggers a breakdown.
    pub breakdown_on_sdk_delay: Option<Duration>,
    /// Receives each interval's report. See [`PeriodicStatsOptions::callback`].
    pub callback: Option<PeriodicStatsCallback>,
}

impl Debug for PeriodicStatsOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("PeriodicStatsOptions")
            .field("mode", &self.mode)
            .field("interval", &self.interval)
            .field("sub_windows", &self.sub_windows)
            .field("sample_every", &self.sample_every)
            .field(
                "breakdown_on_request_errors",
                &self.breakdown_on_request_errors,
            )
            .field(
                "breakdown_on_request_cancellations",
                &self.breakdown_on_request_cancellations,
            )
            .field(
                "breakdown_on_unexpected_disconnects",
                &self.breakdown_on_unexpected_disconnects,
            )
            .field(
                "breakdown_on_avg_process_cpu_percent",
                &self.breakdown_on_avg_process_cpu_percent,
            )
            .field("breakdown_on_sdk_delay", &self.breakdown_on_sdk_delay)
            .field("callback", &self.callback.as_ref().map(|_| "<callback>"))
            .finish()
    }
}

impl PeriodicStatsOptions {
    /// The shortest interval allowed.
    pub const MIN_INTERVAL: Duration = Duration::from_secs(10);
    /// The longest interval allowed.
    pub const MAX_INTERVAL: Duration = Duration::from_secs(365 * 24 * 60 * 60);
    /// The shortest sub-window allowed (`interval / sub_windows`).
    pub const MIN_SUB_WINDOW: Duration = Duration::from_secs(1);
    /// The most sub-windows allowed per interval.
    pub const MAX_SUB_WINDOWS: u32 = 60;

    /// Creates a new `PeriodicStatsOptions` with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets what the SDK does with periodic stats.
    pub fn mode(mut self, mode: PeriodicStatsMode) -> Self {
        self.mode = Some(mode);
        self
    }

    /// Sets how often a report is produced.
    ///
    /// Intervals are aligned to the wall clock (a 5 minute interval ends at :00, :05, and so
    /// on), so the first interval is partial, as is the last, reported when the last `Cluster`
    /// handle is dropped.
    ///
    /// Connecting fails with an invalid argument error if this is under
    /// [`MIN_INTERVAL`](Self::MIN_INTERVAL) or over [`MAX_INTERVAL`](Self::MAX_INTERVAL).
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = Some(interval);
        self
    }

    /// Sets the number of sub-windows per interval, for the breakdown. Each sub-window is
    /// `interval / sub_windows` long. 0 or 1 turns the breakdown off.
    ///
    /// Connecting fails with an invalid argument error if this is over
    /// [`MAX_SUB_WINDOWS`](Self::MAX_SUB_WINDOWS), or makes a sub-window shorter than
    /// [`MIN_SUB_WINDOW`](Self::MIN_SUB_WINDOW).
    pub fn sub_windows(mut self, sub_windows: u32) -> Self {
        self.sub_windows = Some(sub_windows);
        self
    }

    /// Sets how many requests to time: 1 in this many. 1 times every request; raise it to
    /// reduce the small per-request cost of timing on a busy application.
    ///
    /// Counts (attempts, errors, cancellations, connections, retries) stay exact. Latencies,
    /// server durations and request phases come from timed requests only, so the reports show
    /// their maxima as `samp_max`, and the SDK delay trigger can miss an untimed slow request.
    ///
    /// Connecting fails with an invalid argument error if this is 0.
    pub fn sample_every(mut self, every: u32) -> Self {
        self.sample_every = Some(every);
        self
    }

    /// Sets how many failed requests on one service in an interval trigger a breakdown. 0 turns
    /// this trigger off.
    ///
    /// A failed operation counts as one failed request; attempts that fail and are retried
    /// show on the `net` line's `retry` field instead. Expected errors, such as a document not
    /// being found or a CAS mismatch, and timeouts the server reports are not counted.
    /// Requests the application stops waiting for count towards
    /// [`breakdown_on_request_cancellations`](Self::breakdown_on_request_cancellations).
    pub fn breakdown_on_request_errors(mut self, threshold: u64) -> Self {
        self.breakdown_on_request_errors = Some(threshold);
        self
    }

    /// Sets how many requests on one service in an interval that the application stopped
    /// waiting for trigger a breakdown. 0 turns this trigger off.
    ///
    /// A request is cancelled when its operation's future is dropped before it completes, for
    /// instance by `tokio::time::timeout` or by aborting its task. These show on the stats line
    /// as `RequestCanceled`, but don't count towards
    /// [`breakdown_on_request_errors`](Self::breakdown_on_request_errors). A `RequestCanceled`
    /// error the SDK returns itself, such as when a connection closes with the request in
    /// flight, is an ordinary error.
    pub fn breakdown_on_request_cancellations(mut self, threshold: u64) -> Self {
        self.breakdown_on_request_cancellations = Some(threshold);
        self
    }

    /// Sets how many unexpected disconnects on one service in an interval trigger a breakdown.
    /// 0 turns this trigger off.
    ///
    /// A disconnect is unexpected when the SDK did not close the connection itself, and the
    /// connection was not idle.
    pub fn breakdown_on_unexpected_disconnects(mut self, threshold: u64) -> Self {
        self.breakdown_on_unexpected_disconnects = Some(threshold);
        self
    }

    /// Sets the mean process CPU over an interval, as a percentage of all available cores,
    /// that triggers a breakdown. 0 turns this trigger off.
    ///
    /// The mean rather than the peak, so brief spikes do not trigger it. Connecting fails with
    /// an invalid argument error if this is over 100.
    pub fn breakdown_on_avg_process_cpu_percent(mut self, threshold: u32) -> Self {
        self.breakdown_on_avg_process_cpu_percent = Some(threshold);
        self
    }

    /// Sets the longest time a request may spend delayed inside the SDK before it triggers a
    /// breakdown. Zero turns this trigger off.
    ///
    /// Such delays point to the SDK being slow, starved or blocked, for instance by
    /// application code running on the async runtime's threads. It is checked against the
    /// longest `sdk`, `out` or `wake` phase of any request in the interval: time in SDK code,
    /// and, for KV, waiting to be written and waiting for the runtime to resume the operation
    /// once its response has arrived.
    ///
    /// A runtime whose worker threads are all blocked stalls connection reads too, which shows
    /// as network time instead; the `net` line's `sched_lag` field is the signal for that.
    pub fn breakdown_on_sdk_delay(mut self, threshold: Duration) -> Self {
        self.breakdown_on_sdk_delay = Some(threshold);
        self
    }

    /// Sets a callback that receives each interval's [`PeriodicStatsReport`], in the
    /// [`Log`](PeriodicStatsMode::Log) and [`CollectOnly`](PeriodicStatsMode::CollectOnly)
    /// modes, whether or not anything was logged.
    ///
    /// # Where it runs
    ///
    /// - On a thread of the async runtime the `Cluster` was connected on, and for the final,
    ///   partial interval on the thread that drops the last `Cluster` handle.
    /// - Reports from every `Cluster` in the process are delivered one at a time, under a
    ///   process-wide lock, so a slow callback holds up a runtime thread and every other
    ///   `Cluster`'s report. Keep it quick: copy the report out or send it down a channel.
    /// - Dropping the last handle to a `Cluster` delivers its final report on the dropping
    ///   thread, including from inside a callback. So don't drop the last handle while holding
    ///   a lock that a callback also takes, or it will deadlock.
    /// - A panic in the callback is caught and logged at WARN; reporting carries on.
    pub fn callback(
        mut self,
        callback: impl Fn(&PeriodicStatsReport) + Send + Sync + 'static,
    ) -> Self {
        self.callback = Some(Arc::new(callback));
        self
    }
}

impl PeriodicStatsOptions {
    pub(crate) fn validate(&self) -> error::Result<()> {
        self.clone()
            .into_config(couchbase_core::client_ids::InstanceId::new_random())
            .map(|_| ())
    }

    /// Validates the options and resolves them, defaults filled in, into the reporter's config.
    pub(crate) fn into_config(
        self,
        instance_id: couchbase_core::client_ids::InstanceId,
    ) -> error::Result<couchbase_core::stats::PeriodicStatsConfig> {
        let mut config = couchbase_core::stats::PeriodicStatsConfig::new(instance_id);
        if let Some(mode) = self.mode {
            config.mode = mode.into();
        }
        if let Some(interval) = self.interval {
            config.interval = interval;
        }
        if let Some(sub_windows) = self.sub_windows {
            config.sub_windows = sub_windows;
        }
        if let Some(every) = self.sample_every {
            config.sample_every = every;
        }
        if let Some(threshold) = self.breakdown_on_request_errors {
            config.thresholds.request_errors = threshold;
        }
        if let Some(threshold) = self.breakdown_on_request_cancellations {
            config.thresholds.request_cancellations = threshold;
        }
        if let Some(threshold) = self.breakdown_on_unexpected_disconnects {
            config.thresholds.unexpected_disconnects = threshold;
        }
        if let Some(threshold) = self.breakdown_on_avg_process_cpu_percent {
            config.thresholds.avg_process_cpu_percent = threshold;
        }
        if let Some(threshold) = self.breakdown_on_sdk_delay {
            config.thresholds.sdk_delay = threshold;
        }
        config.callback = self.callback.map(|callback| {
            Arc::new(move |report: &couchbase_core::stats::PeriodicStatsReport| {
                callback(&PeriodicStatsReport(report.clone()))
            }) as _
        });

        let invalid = |field: &str, msg: String| {
            Err(error::Error::invalid_argument(
                format!("periodic_stats_options.{field}"),
                msg,
            ))
        };
        let (interval, sub_windows) = (config.interval, config.sub_windows);
        if interval < Self::MIN_INTERVAL {
            return invalid(
                "interval",
                format!(
                    "the periodic stats interval must be at least {:?}, but is {interval:?}",
                    Self::MIN_INTERVAL
                ),
            );
        }
        if interval > Self::MAX_INTERVAL {
            return invalid(
                "interval",
                format!(
                    "the periodic stats interval must be at most {:?}, but is {interval:?}",
                    Self::MAX_INTERVAL
                ),
            );
        }
        if config.sample_every == 0 {
            return invalid(
                "sample_every",
                "the periodic stats must time at least 1 request in every sample_every, which \
                 must be at least 1, but is 0"
                    .to_string(),
            );
        }
        if sub_windows > Self::MAX_SUB_WINDOWS {
            return invalid(
                "sub_windows",
                format!(
                    "there can be at most {} periodic stats sub-windows, but there are {sub_windows}",
                    Self::MAX_SUB_WINDOWS
                ),
            );
        }
        if sub_windows > 1 && interval / sub_windows < Self::MIN_SUB_WINDOW {
            return invalid(
                "sub_windows",
                format!(
                    "{sub_windows} periodic stats sub-windows of a {interval:?} interval are each shorter than {:?}",
                    Self::MIN_SUB_WINDOW
                ),
            );
        }
        let cpu = config.thresholds.avg_process_cpu_percent;
        if cpu > 100 {
            return invalid(
                "breakdown_on_avg_process_cpu_percent",
                format!(
                    "the CPU threshold is a percentage of all cores, at most 100, but is {cpu}"
                ),
            );
        }
        Ok(config)
    }
}

impl Display for PeriodicStatsOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "{{ mode: {:?}, interval: {:?}, sub_windows: {:?}, sample_every: {:?}, breakdown_on_request_errors: {:?}, breakdown_on_request_cancellations: {:?}, breakdown_on_unexpected_disconnects: {:?}, breakdown_on_avg_process_cpu_percent: {:?}, breakdown_on_sdk_delay: {:?}, callback: {} }}",
            self.mode,
            self.interval,
            self.sub_windows,
            self.sample_every,
            self.breakdown_on_request_errors,
            self.breakdown_on_request_cancellations,
            self.breakdown_on_unexpected_disconnects,
            self.breakdown_on_avg_process_cpu_percent,
            self.breakdown_on_sdk_delay,
            self.callback.is_some(),
        )
    }
}

impl Display for ClusterOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "{{ authenticator: {}, compression_mode: {:?}, tls_options: {}, tcp_keep_alive_time: {:?}, poller_options: {}, http_options: {}, kv_options: {}, orphan_reporter_options: {}, log_redaction: {:?}, periodic_stats_options: {} }}",
            self.authenticator,
            self.compression_mode,
            if let Some(tls) = &self.tls_options {tls.to_string()} else {"none".to_string()},
            self.tcp_keep_alive_time,
            self.poller_options,
            self.http_options,
            self.kv_options,
            self.orphan_reporter_options,
            self.log_redaction,
            self.periodic_stats_options
        )
    }
}

#[cfg(all(test, feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
mod tests {
    use super::*;
    use crate::authenticator::PasswordAuthenticator;

    fn test_auth() -> Authenticator {
        PasswordAuthenticator::new("user", "pass").into()
    }

    #[test]
    fn tls_config_builds_with_default_roots() {
        TlsOptions::new()
            .try_into_tls_config(&test_auth())
            .expect("default TLS config should build");
    }

    #[test]
    fn tls_config_builds_with_custom_ca_cert() {
        let cert = CertificateDer::from_pem_slice(CAPELLA_CERT.as_bytes()).unwrap();
        TlsOptions::new()
            .add_ca_certificate(cert)
            .try_into_tls_config(&test_auth())
            .expect("custom CA TLS config should build");
    }

    #[test]
    fn tls_config_rejects_empty_ca_list() {
        let mut opts = TlsOptions::new();
        opts.ca_certificates = Some(Vec::new());
        assert!(opts.try_into_tls_config(&test_auth()).is_err());
    }

    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    #[test]
    fn client_certificate_setup_failure_warns() {
        use crate::authenticator::CertificateAuthenticator;
        use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

        // Not a key, so rustls cannot load it.
        let key_bytes = b"NOT-A-PRIVATE-KEY-S3CR3T".to_vec();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes));
        let auth: Authenticator = CertificateAuthenticator::new(vec![], key).into();

        let (result, lines) = crate::test_support::capture_logs(|| {
            TlsOptions::new()
                .danger_accept_invalid_certs(true)
                .try_into_tls_config(&auth)
        });
        let error = result.expect_err("the key cannot be loaded");
        assert!(error.to_string().contains("client auth cert"), "{error}");

        let warn_lines = crate::test_support::at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert!(
            warn_lines[0].starts_with(
                "WARN Failed to load the client certificate, so no connection can be made \
                 with it: "
            ),
            "{warn_lines:?}"
        );
        let output = lines.join("\n");
        assert!(!output.contains("S3CR3T"), "{output}");
    }

    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    #[test]
    fn no_client_certificate_warning_without_a_certificate() {
        let (result, lines) = crate::test_support::capture_logs(|| {
            TlsOptions::new()
                .danger_accept_invalid_certs(true)
                .try_into_tls_config(&test_auth())
        });
        assert!(result.is_ok());
        assert!(
            crate::test_support::at_level(&lines, "WARN").is_empty(),
            "{lines:?}"
        );
    }
}

#[cfg(test)]
mod periodic_stats_tests {
    use super::*;
    use crate::authenticator::PasswordAuthenticator;
    use couchbase_core::client_ids::InstanceId;
    use couchbase_core::stats::PeriodicStatsMode as CoreMode;

    fn resolve(
        opts: PeriodicStatsOptions,
    ) -> error::Result<couchbase_core::stats::PeriodicStatsConfig> {
        opts.into_config(InstanceId::new_random())
    }

    fn invalid_arg(opts: PeriodicStatsOptions) -> String {
        let err = resolve(opts).expect_err("options are invalid");
        match err.kind() {
            error::ErrorKind::InvalidArgument(e) => {
                format!("{}: {}", e.arg().unwrap_or_default(), e.msg())
            }
            other => panic!("expected InvalidArgument, got {other:?}"),
        }
    }

    #[test]
    fn defaults_match_the_rfc() {
        let opts = PeriodicStatsOptions::new();
        assert!(opts.mode.is_none() && opts.interval.is_none() && opts.callback.is_none());
        assert_eq!(PeriodicStatsMode::default(), PeriodicStatsMode::Log);

        let config = resolve(opts).unwrap();
        assert_eq!(config.mode, CoreMode::Log);
        assert_eq!(config.interval, Duration::from_secs(300));
        assert_eq!(config.sub_windows, 5);
        assert_eq!(config.thresholds.request_errors, 1);
        assert_eq!(config.sample_every, 1);
        assert_eq!(config.thresholds.request_cancellations, 10);
        assert_eq!(config.thresholds.unexpected_disconnects, 1);
        assert_eq!(config.thresholds.avg_process_cpu_percent, 90);
        assert_eq!(config.thresholds.sdk_delay, Duration::from_secs(1));
        assert!(config.callback.is_none());

        let cluster = ClusterOptions::new(PasswordAuthenticator::new("u", "p").into());
        assert!(cluster.periodic_stats_options.mode.is_none());
    }

    #[test]
    fn each_setter_sets_its_field_and_maps_to_the_config() {
        let opts = PeriodicStatsOptions::new()
            .mode(PeriodicStatsMode::CollectOnly)
            .interval(Duration::from_secs(60))
            .sub_windows(6)
            .sample_every(100)
            .breakdown_on_request_errors(7)
            .breakdown_on_request_cancellations(9)
            .breakdown_on_unexpected_disconnects(8)
            .breakdown_on_avg_process_cpu_percent(50)
            .breakdown_on_sdk_delay(Duration::from_millis(250))
            .callback(|_| {});
        let user_callback = opts.callback.clone().unwrap();
        assert_eq!(opts.mode, Some(PeriodicStatsMode::CollectOnly));
        assert_eq!(opts.interval, Some(Duration::from_secs(60)));
        assert_eq!(opts.sub_windows, Some(6));
        assert_eq!(opts.breakdown_on_request_errors, Some(7));
        assert_eq!(opts.sample_every, Some(100));
        assert_eq!(opts.breakdown_on_request_cancellations, Some(9));
        assert_eq!(opts.breakdown_on_unexpected_disconnects, Some(8));
        assert_eq!(opts.breakdown_on_avg_process_cpu_percent, Some(50));
        assert_eq!(
            opts.breakdown_on_sdk_delay,
            Some(Duration::from_millis(250))
        );
        assert!(opts.callback.is_some());

        let cluster = ClusterOptions::new(PasswordAuthenticator::new("u", "p").into())
            .periodic_stats_options(opts.clone());
        assert_eq!(cluster.periodic_stats_options.sub_windows, Some(6));

        let before = Arc::strong_count(&user_callback);
        let config = resolve(opts).unwrap();
        assert_eq!(config.mode, CoreMode::CollectOnly);
        assert_eq!(config.interval, Duration::from_secs(60));
        assert_eq!(config.sub_windows, 6);
        assert_eq!(config.thresholds.request_errors, 7);
        assert_eq!(config.sample_every, 100);
        assert_eq!(config.thresholds.request_cancellations, 9);
        assert_eq!(config.thresholds.unexpected_disconnects, 8);
        assert_eq!(config.thresholds.avg_process_cpu_percent, 50);
        assert_eq!(config.thresholds.sdk_delay, Duration::from_millis(250));
        // The config's callback holds the user's Arc, moved in from the options.
        assert!(config.callback.is_some());
        assert_eq!(Arc::strong_count(&user_callback), before);
        drop(config);
        assert_eq!(Arc::strong_count(&user_callback), before - 1);
    }

    #[test]
    fn modes_map_to_the_core_modes() {
        assert_eq!(CoreMode::from(PeriodicStatsMode::Log), CoreMode::Log);
        assert_eq!(
            CoreMode::from(PeriodicStatsMode::CollectOnly),
            CoreMode::CollectOnly
        );
        assert_eq!(
            CoreMode::from(PeriodicStatsMode::Disabled),
            CoreMode::Disabled
        );
        assert_eq!(PeriodicStatsMode::CollectOnly.to_string(), "collect_only");
    }

    #[test]
    fn zero_thresholds_are_valid_and_mean_off() {
        let config = resolve(
            PeriodicStatsOptions::new()
                .breakdown_on_request_errors(0)
                .breakdown_on_unexpected_disconnects(0)
                .breakdown_on_avg_process_cpu_percent(0)
                .breakdown_on_sdk_delay(Duration::ZERO),
        )
        .unwrap();
        assert_eq!(config.thresholds.request_errors, 0);
        assert_eq!(config.thresholds.avg_process_cpu_percent, 0);
        assert_eq!(config.thresholds.sdk_delay, Duration::ZERO);
    }

    #[test]
    fn an_interval_under_ten_seconds_is_rejected() {
        let msg = invalid_arg(PeriodicStatsOptions::new().interval(Duration::from_millis(9999)));
        assert!(msg.contains("periodic_stats_options.interval"), "{msg}");
        assert!(msg.contains("at least 10s"), "{msg}");
        invalid_arg(PeriodicStatsOptions::new().interval(Duration::ZERO));

        let config =
            resolve(PeriodicStatsOptions::new().interval(Duration::from_secs(10))).unwrap();
        assert_eq!(config.interval, Duration::from_secs(10));
    }

    #[test]
    fn an_interval_over_a_year_is_rejected() {
        invalid_arg(PeriodicStatsOptions::new().interval(Duration::MAX));
        invalid_arg(
            PeriodicStatsOptions::new()
                .interval(PeriodicStatsOptions::MAX_INTERVAL + Duration::from_secs(1)),
        );
        resolve(PeriodicStatsOptions::new().interval(PeriodicStatsOptions::MAX_INTERVAL)).unwrap();
    }

    #[test]
    fn sub_windows_shorter_than_a_second_are_rejected() {
        let msg = invalid_arg(
            PeriodicStatsOptions::new()
                .interval(Duration::from_secs(10))
                .sub_windows(11),
        );
        assert!(msg.contains("periodic_stats_options.sub_windows"), "{msg}");
        // 30 sub-windows of 20s are each 666ms.
        invalid_arg(
            PeriodicStatsOptions::new()
                .interval(Duration::from_secs(20))
                .sub_windows(30),
        );

        resolve(
            PeriodicStatsOptions::new()
                .interval(Duration::from_secs(10))
                .sub_windows(10),
        )
        .unwrap();
        resolve(
            PeriodicStatsOptions::new()
                .interval(Duration::from_secs(20))
                .sub_windows(20),
        )
        .unwrap();
        // 0 and 1 turn the breakdown off, whatever the interval.
        resolve(PeriodicStatsOptions::new().sub_windows(0)).unwrap();
        resolve(PeriodicStatsOptions::new().sub_windows(1)).unwrap();
    }

    #[test]
    fn more_than_60_sub_windows_are_rejected() {
        resolve(PeriodicStatsOptions::new().sub_windows(60)).unwrap();
        let msg = invalid_arg(PeriodicStatsOptions::new().sub_windows(61));
        assert!(msg.contains("periodic_stats_options.sub_windows"), "{msg}");
        assert!(msg.contains("at most 60"), "{msg}");
        // Even when each sub-window would be long enough.
        invalid_arg(
            PeriodicStatsOptions::new()
                .interval(Duration::from_secs(24 * 60 * 60))
                .sub_windows(86_400),
        );
        invalid_arg(PeriodicStatsOptions::new().sub_windows(u32::MAX));
    }

    #[test]
    fn validate_matches_into_config() {
        assert!(PeriodicStatsOptions::new().validate().is_ok());
        assert!(PeriodicStatsOptions::new()
            .interval(Duration::from_secs(1))
            .validate()
            .is_err());
        assert!(PeriodicStatsOptions::new()
            .sub_windows(61)
            .validate()
            .is_err());
    }

    #[test]
    fn a_cpu_threshold_over_100_is_rejected() {
        let msg =
            invalid_arg(PeriodicStatsOptions::new().breakdown_on_avg_process_cpu_percent(101));
        assert!(
            msg.contains("periodic_stats_options.breakdown_on_avg_process_cpu_percent"),
            "{msg}"
        );
        resolve(PeriodicStatsOptions::new().breakdown_on_avg_process_cpu_percent(100)).unwrap();
    }

    #[test]
    fn a_sample_every_of_zero_is_rejected() {
        let msg = invalid_arg(PeriodicStatsOptions::new().sample_every(0));
        assert!(msg.contains("periodic_stats_options.sample_every"), "{msg}");
        resolve(PeriodicStatsOptions::new().sample_every(1)).unwrap();
    }

    #[test]
    fn invalid_options_are_rejected_even_when_disabled() {
        invalid_arg(
            PeriodicStatsOptions::new()
                .mode(PeriodicStatsMode::Disabled)
                .interval(Duration::from_secs(1)),
        );
    }

    #[test]
    fn debug_and_display_show_only_whether_a_callback_is_set() {
        let opts = PeriodicStatsOptions::new()
            .interval(Duration::from_secs(60))
            .callback(|_| {});
        let debug = format!("{opts:?}");
        assert!(debug.contains(r#"callback: Some("<callback>")"#), "{debug}");
        assert!(debug.contains("interval: Some(60s)"), "{debug}");
        assert!(!debug.contains("0x"), "{debug}");
        let display = opts.to_string();
        assert!(display.contains("callback: true"), "{display}");

        let cluster = ClusterOptions::new(PasswordAuthenticator::new("u", "hunter2").into())
            .periodic_stats_options(opts);
        let debug = format!("{cluster:?}");
        assert!(
            debug.contains("periodic_stats_options: PeriodicStatsOptions {"),
            "{debug}"
        );
        assert!(debug.contains(r#"Some("<callback>")"#), "{debug}");
        assert!(!debug.contains("hunter2"), "{debug}");
        let display = cluster.to_string();
        assert!(
            display.contains("periodic_stats_options: { mode: None"),
            "{display}"
        );

        let debug = format!("{:?}", PeriodicStatsOptions::new());
        assert!(debug.contains("callback: None"), "{debug}");
    }
}
