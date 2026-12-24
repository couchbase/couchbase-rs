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

//! The settings a `Cluster` runs with, defaults resolved and connection-string overrides
//! applied, for the startup log line. Fields are copied by hand so that no credential is held:
//! the authenticator contributes only its kind.

use crate::authenticator::Authenticator;
use crate::options::cluster_options::{periodic_stats_mode_name, TlsOptions};
use crate::retry::RetryStrategy;
use couchbase_core::log_redaction::system_data;
use couchbase_core::options::agent::{CompressionMode, ConfigPollerConfig, HttpConfig, KvConfig};
use couchbase_core::options::ondemand_agentmanager::OnDemandAgentManagerOptions;
use couchbase_core::options::orphan_reporter::OrphanReporterConfig;
use couchbase_core::stats::{BreakdownThresholds, PeriodicStatsConfig, PeriodicStatsMode};
use serde_json::{json, Map, Value};
use std::fmt::{Display, Formatter};
use std::time::Duration;

/// The TLS settings, read from [`TlsOptions`] before they become the opaque TLS config.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TlsSnapshot {
    pub trust_source: &'static str,
    pub ca_certificates: usize,
    pub danger_accept_invalid_certs: bool,
    /// Only native-tls can skip hostname verification on its own.
    pub danger_accept_invalid_hostnames: Option<bool>,
}

impl TlsSnapshot {
    pub(crate) fn new(opts: &TlsOptions) -> Self {
        #[cfg(any(feature = "rustls-tls-no-roots", feature = "native-tls"))]
        let ca_certificates = opts.ca_certificates.as_ref().map_or(0, Vec::len);
        #[cfg(not(any(feature = "rustls-tls-no-roots", feature = "native-tls")))]
        let ca_certificates = 0;

        // Mirrors try_into_tls_config: custom CAs replace the defaults.
        let trust_source = if cfg!(feature = "native-tls") {
            if ca_certificates > 0 {
                "platform_and_custom"
            } else {
                "platform_and_capella_ca"
            }
        } else if ca_certificates > 0 {
            "custom"
        } else if cfg!(feature = "rustls-tls") {
            "bundled_roots_and_capella_ca"
        } else {
            "capella_ca"
        };

        #[cfg(feature = "native-tls")]
        let danger_accept_invalid_hostnames =
            Some(opts.danger_accept_invalid_hostnames == Some(true));
        #[cfg(not(feature = "native-tls"))]
        let danger_accept_invalid_hostnames = None;

        Self {
            trust_source,
            ca_certificates,
            danger_accept_invalid_certs: opts.danger_accept_invalid_certs == Some(true),
            danger_accept_invalid_hostnames,
        }
    }
}

/// Renders as compact JSON, applying redaction tags as it renders, so render it when logging.
#[derive(Clone, Debug)]
pub(crate) struct EffectiveConfig {
    tls_enabled: bool,
    tls: Option<TlsSnapshot>,
    authenticator: &'static str,
    client_certificate: bool,
    auth_mechanisms: Vec<String>,
    network: Option<String>,
    kv: KvConfig,
    http: HttpConfig,
    poller: ConfigPollerConfig,
    compression: CompressionMode,
    disable_decompression: bool,
    tcp_keep_alive_time: Option<Duration>,
    /// `(reporter interval, sample size)`, when enabled.
    orphan_reporter: Option<(Duration, usize)>,
    dns: Option<DnsSnapshot>,
    retry_strategy: String,
    log_redaction: bool,
    max_allowed_instances: usize,
    periodic_stats: PeriodicStatsSnapshot,
}

#[derive(Clone, Debug)]
struct PeriodicStatsSnapshot {
    mode: PeriodicStatsMode,
    interval: Duration,
    sub_windows: u32,
    sample_every: u32,
    thresholds: BreakdownThresholds,
    callback: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum DnsSnapshot {
    System,
    Server {
        nameserver: std::net::SocketAddr,
        timeout: Option<Duration>,
    },
}

impl EffectiveConfig {
    /// `core_opts` must already have the connection-string overrides merged in.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        core_opts: &OnDemandAgentManagerOptions,
        tls: Option<TlsSnapshot>,
        authenticator: &Authenticator,
        orphan_reporter: Option<OrphanReporterConfig>,
        dns: Option<DnsSnapshot>,
        retry_strategy: &dyn RetryStrategy,
        max_allowed_instances: usize,
        periodic_stats: &PeriodicStatsConfig,
    ) -> Self {
        let tls_enabled = core_opts.tls_config.is_some();
        Self {
            tls_enabled,
            tls: if tls_enabled { tls } else { None },
            authenticator: match authenticator {
                Authenticator::PasswordAuthenticator(_) => "password",
                Authenticator::CertificateAuthenticator(_) => "certificate",
                Authenticator::JwtAuthenticator(_) => "jwt",
            },
            client_certificate: matches!(authenticator, Authenticator::CertificateAuthenticator(_)),
            auth_mechanisms: core_opts
                .auth_mechanisms
                .iter()
                .map(|m| format!("{m:?}"))
                .collect(),
            network: core_opts.network.clone(),
            kv: core_opts.kv_config.clone(),
            http: core_opts.http_config.clone(),
            poller: core_opts.config_poller_config.clone(),
            compression: core_opts.compression_config.mode.clone(),
            disable_decompression: core_opts.compression_config.disable_decompression,
            tcp_keep_alive_time: core_opts.tcp_keep_alive_time,
            orphan_reporter: orphan_reporter.map(|o| (o.reporter_interval, o.sample_size)),
            dns,
            retry_strategy: type_name_from_debug(retry_strategy),
            log_redaction: core_opts.log_redaction,
            max_allowed_instances,
            periodic_stats: PeriodicStatsSnapshot {
                mode: periodic_stats.mode,
                interval: periodic_stats.interval,
                sub_windows: periodic_stats.sub_windows,
                sample_every: periodic_stats.sample_every,
                thresholds: periodic_stats.thresholds.clone(),
                callback: periodic_stats.callback.is_some(),
            },
        }
    }

    pub(crate) fn tls(&self) -> Option<&TlsSnapshot> {
        self.tls.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn sample() -> Self {
        use crate::authenticator::PasswordAuthenticator;
        use couchbase_core::options::agent::SeedConfig;

        let authenticator =
            Authenticator::PasswordAuthenticator(PasswordAuthenticator::new("app-user", "hunter2"));
        let core_opts =
            OnDemandAgentManagerOptions::new(SeedConfig::new(), authenticator.clone().into());
        Self::new(
            &core_opts,
            None,
            &authenticator,
            None,
            None,
            &couchbase_core::retrybesteffort::BestEffortRetryStrategy::default(),
            crate::open_clusters::DEFAULT_MAX_ALLOWED_INSTANCES,
            &PeriodicStatsConfig::new(core_opts.instance_id),
        )
    }

    fn to_json(&self) -> Value {
        let mut security = Map::new();
        security.insert("tls_enabled".into(), json!(self.tls_enabled));
        if let Some(tls) = &self.tls {
            security.insert("trust_source".into(), json!(tls.trust_source));
            security.insert("ca_certificates".into(), json!(tls.ca_certificates));
            security.insert(
                "danger_accept_invalid_certs".into(),
                json!(tls.danger_accept_invalid_certs),
            );
            if let Some(v) = tls.danger_accept_invalid_hostnames {
                security.insert("danger_accept_invalid_hostnames".into(), json!(v));
            }
        }
        security.insert("authenticator".into(), json!(self.authenticator));
        security.insert("client_certificate".into(), json!(self.client_certificate));
        security.insert(
            "auth_mechanisms".into(),
            if self.auth_mechanisms.is_empty() {
                json!("default")
            } else {
                json!(self.auth_mechanisms)
            },
        );

        let compression = match &self.compression {
            CompressionMode::Enabled {
                min_size,
                min_ratio,
            } => json!({
                "enabled": true,
                "min_size": min_size,
                "min_ratio": min_ratio,
                "disable_decompression": self.disable_decompression,
            }),
            CompressionMode::Disabled => json!({
                "enabled": false,
                "disable_decompression": self.disable_decompression,
            }),
            // A mode added later: its name, without settings this code doesn't know.
            other => json!({
                "mode": type_name_from_debug(other),
                "disable_decompression": self.disable_decompression,
            }),
        };

        let orphan_reporter = match &self.orphan_reporter {
            Some((reporter_interval, sample_size)) => json!({
                "enabled": true,
                "reporter_interval_ms": ms(*reporter_interval),
                "sample_size": sample_size,
            }),
            None => json!({ "enabled": false }),
        };

        let dns = match &self.dns {
            None => Value::Null,
            Some(DnsSnapshot::System) => json!({ "resolver": "system" }),
            Some(DnsSnapshot::Server {
                nameserver,
                timeout,
            }) => json!({
                "resolver": system_data(nameserver).to_string(),
                "timeout_ms": timeout.map(ms),
            }),
        };

        let stats = &self.periodic_stats;
        let periodic_stats = json!({
            "mode": periodic_stats_mode_name(stats.mode),
            "interval_ms": ms(stats.interval),
            "sub_windows": stats.sub_windows,
            "sample_every": stats.sample_every,
            "breakdown_on_request_errors": stats.thresholds.request_errors,
            "breakdown_on_request_cancellations": stats.thresholds.request_cancellations,
            "breakdown_on_unexpected_disconnects": stats.thresholds.unexpected_disconnects,
            "breakdown_on_avg_process_cpu_percent": stats.thresholds.avg_process_cpu_percent,
            // Fractional, so a sub-millisecond threshold doesn't read as 0 (off).
            "breakdown_on_sdk_delay_ms": stats.thresholds.sdk_delay.as_secs_f64() * 1000.0,
            "callback": stats.callback,
        });

        let mut root = Map::new();
        root.insert("security".into(), Value::Object(security));
        root.insert(
            "network".into(),
            json!(match &self.network {
                Some(n) if !n.is_empty() && n != "auto" => system_data(n).to_string(),
                _ => "auto".to_string(),
            }),
        );
        root.insert(
            "kv".into(),
            json!({
                "connect_timeout_ms": ms(self.kv.connect_timeout),
                "connect_throttle_timeout_ms": ms(self.kv.connect_throttle_timeout),
                "num_connections": self.kv.num_connections,
                "enable_mutation_tokens": self.kv.enable_mutation_tokens,
                "enable_server_durations": self.kv.enable_server_durations,
                "enable_error_map": self.kv.enable_error_map,
                "on_demand_connect": self.kv.on_demand_connect,
            }),
        );
        root.insert(
            "http".into(),
            json!({
                "idle_connection_timeout_ms": ms(self.http.idle_connection_timeout),
                "max_idle_connections_per_host": self.http.max_idle_connections_per_host,
            }),
        );
        root.insert(
            "poller".into(),
            json!({
                "config_poll_interval_ms": ms(self.poller.poll_interval),
                "fetch_timeout_ms": ms(self.poller.fetch_timeout),
            }),
        );
        root.insert("compression".into(), compression);
        root.insert(
            "tcp_keep_alive_time_ms".into(),
            json!(self.tcp_keep_alive_time.map(ms)),
        );
        root.insert("orphan_reporter".into(), orphan_reporter);
        if !dns.is_null() {
            root.insert("dns".into(), dns);
        }
        root.insert("retry_strategy".into(), json!(self.retry_strategy));
        root.insert("log_redaction".into(), json!(self.log_redaction));
        root.insert(
            "max_allowed_instances".into(),
            json!(self.max_allowed_instances),
        );
        root.insert("periodic_stats".into(), periodic_stats);
        Value::Object(root)
    }
}

impl Display for EffectiveConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.to_json())
    }
}

fn ms(d: Duration) -> u128 {
    d.as_millis()
}

/// The leading identifier of a derived `Debug`, so a custom strategy's fields never reach the
/// log.
fn type_name_from_debug(value: &dyn std::fmt::Debug) -> String {
    let rendered = format!("{value:?}");
    let name: String = rendered
        .chars()
        .take_while(|c| c.is_alphanumeric() || *c == '_')
        .collect();
    if name.is_empty() {
        "custom".to_string()
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    #[allow(dead_code)]
    struct MyStrategy {
        secret_field: String,
    }

    #[test]
    fn type_name_keeps_only_the_identifier() {
        let s = MyStrategy {
            secret_field: "hunter2".to_string(),
        };
        assert_eq!(type_name_from_debug(&s), "MyStrategy");
        assert_eq!(type_name_from_debug(&"quoted"), "custom");
    }

    #[test]
    fn tls_snapshot_defaults() {
        let snap = TlsSnapshot::new(&TlsOptions::new());
        assert_eq!(snap.ca_certificates, 0);
        assert!(!snap.danger_accept_invalid_certs);
        #[cfg(feature = "native-tls")]
        assert_eq!(snap.trust_source, "platform_and_capella_ca");
        #[cfg(all(feature = "rustls-tls", not(feature = "native-tls")))]
        assert_eq!(snap.trust_source, "bundled_roots_and_capella_ca");

        let snap = TlsSnapshot::new(&TlsOptions::new().danger_accept_invalid_certs(true));
        assert!(snap.danger_accept_invalid_certs);
    }
}
