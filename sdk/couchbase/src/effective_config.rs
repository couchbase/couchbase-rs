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
use crate::options::cluster_options::{periodic_stats_mode_name, TlsOptions};
use crate::retry::RetryStrategy;
use couchbase_core::log_redaction::system_data;
use couchbase_core::options::agent::CompressionMode;
use couchbase_core::options::ondemand_agentmanager::OnDemandAgentManagerOptions;
use couchbase_core::options::orphan_reporter::OrphanReporterConfig;
use couchbase_core::stats::PeriodicStatsConfig;
use serde_json::json;
use std::time::Duration;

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

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum DnsSnapshot {
    System,
    Server {
        nameserver: std::net::SocketAddr,
        timeout: Option<Duration>,
    },
}

/// Renders redaction tags, so call it once redaction is set.
#[allow(clippy::too_many_arguments)]
pub(crate) fn effective_config(
    core_opts: &OnDemandAgentManagerOptions,
    tls: Option<&TlsSnapshot>,
    authenticator: &Authenticator,
    orphan_reporter: Option<&OrphanReporterConfig>,
    dns: Option<&DnsSnapshot>,
    retry_strategy: &dyn RetryStrategy,
    max_allowed_instances: usize,
    periodic_stats: &PeriodicStatsConfig,
) -> String {
    let kv = &core_opts.kv_config;
    let thresholds = &periodic_stats.thresholds;
    let compression = &core_opts.compression_config;
    let (compression_enabled, min_size, min_ratio) = match &compression.mode {
        CompressionMode::Enabled {
            min_size,
            min_ratio,
        } => (Some(true), Some(*min_size), Some(*min_ratio)),
        CompressionMode::Disabled => (Some(false), None, None),
        _ => (None, None, None),
    };
    let dns = dns.map(|dns| match dns {
        DnsSnapshot::System => json!({ "resolver": "system" }),
        DnsSnapshot::Server {
            nameserver,
            timeout,
        } => json!({
            "resolver": system_data(nameserver).to_string(),
            "timeout_ms": timeout.map(ms),
        }),
    });
    let network = match &core_opts.network {
        Some(n) if !n.is_empty() && n != "auto" => system_data(n).to_string(),
        _ => "auto".to_string(),
    };
    let auth_mechanisms: Vec<_> = core_opts
        .auth_mechanisms
        .iter()
        .map(|m| format!("{m:?}"))
        .collect();

    json!({
        "security": {
            "tls_enabled": core_opts.tls_config.is_some(),
            "trust_source": tls.map(|t| t.trust_source),
            "ca_certificates": tls.map(|t| t.ca_certificates),
            "danger_accept_invalid_certs": tls.map(|t| t.danger_accept_invalid_certs),
            "danger_accept_invalid_hostnames": tls.and_then(|t| t.danger_accept_invalid_hostnames),
            "authenticator": match authenticator {
                Authenticator::PasswordAuthenticator(_) => "password",
                Authenticator::CertificateAuthenticator(_) => "certificate",
                Authenticator::JwtAuthenticator(_) => "jwt",
            },
            "auth_mechanisms": if auth_mechanisms.is_empty() {
                json!("default")
            } else {
                json!(auth_mechanisms)
            },
        },
        "network": network,
        "kv": {
            "connect_timeout_ms": ms(kv.connect_timeout),
            "connect_throttle_timeout_ms": ms(kv.connect_throttle_timeout),
            "num_connections": kv.num_connections,
            "enable_mutation_tokens": kv.enable_mutation_tokens,
            "enable_server_durations": kv.enable_server_durations,
            "enable_error_map": kv.enable_error_map,
            "on_demand_connect": kv.on_demand_connect,
        },
        "http": {
            "idle_connection_timeout_ms": ms(core_opts.http_config.idle_connection_timeout),
            "max_idle_connections_per_host": core_opts.http_config.max_idle_connections_per_host,
        },
        "poller": {
            "config_poll_interval_ms": ms(core_opts.config_poller_config.poll_interval),
            "fetch_timeout_ms": ms(core_opts.config_poller_config.fetch_timeout),
        },
        "compression": {
            "enabled": compression_enabled,
            "min_size": min_size,
            "min_ratio": min_ratio,
            "disable_decompression": compression.disable_decompression,
        },
        "tcp_keep_alive_time_ms": core_opts.tcp_keep_alive_time.map(ms),
        "orphan_reporter": {
            "enabled": orphan_reporter.is_some(),
            "reporter_interval_ms": orphan_reporter.map(|o| ms(o.reporter_interval)),
            "sample_size": orphan_reporter.map(|o| o.sample_size),
        },
        "dns": dns,
        "retry_strategy": type_name_from_debug(retry_strategy),
        "log_redaction": core_opts.log_redaction,
        "max_allowed_instances": max_allowed_instances,
        "periodic_stats": {
            "mode": periodic_stats_mode_name(periodic_stats.mode),
            "interval_ms": ms(periodic_stats.interval),
            "sub_windows": periodic_stats.sub_windows,
            "sample_every": periodic_stats.sample_every,
            "breakdown_on_request_errors": thresholds.request_errors,
            "breakdown_on_request_cancellations": thresholds.request_cancellations,
            "breakdown_on_unexpected_disconnects": thresholds.unexpected_disconnects,
            "breakdown_on_avg_process_cpu_percent": thresholds.avg_process_cpu_percent,
            // Fractional, so a sub-millisecond threshold doesn't read as 0 (off).
            "breakdown_on_sdk_delay_ms": thresholds.sdk_delay.as_secs_f64() * 1000.0,
            "callback": periodic_stats.callback.is_some(),
        },
    })
    .to_string()
}

fn ms(d: Duration) -> u128 {
    d.as_millis()
}

/// Only the leading identifier, so a custom strategy's fields never reach the log.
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
