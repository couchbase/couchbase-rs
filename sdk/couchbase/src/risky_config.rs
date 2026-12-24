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

//! Warnings for risky security settings, logged as a `Cluster` is created.

use crate::effective_config::TlsSnapshot;
use couchbase_core::log_redaction::{not_sensitive, system_data};
use tracing::warn;

const CAPELLA_DOMAIN_SUFFIX: &str = ".cloud.couchbase.com";

/// Read after connection-string overrides are merged.
pub(crate) struct SecuritySettings<'a> {
    /// `None` when TLS is off.
    pub tls: Option<&'a TlsSnapshot>,
    /// Whether the scheme was `couchbases://`. TLS can still be off, through `enable_tls=false`.
    pub tls_scheme: bool,
    /// As written in the connection string, before any DNS SRV lookup.
    pub hosts: &'a [String],
}

pub(crate) fn warn_risky_config(settings: &SecuritySettings<'_>) {
    if let Some(tls) = settings.tls {
        if tls.danger_accept_invalid_certs {
            // The rustls verifier skips the hostname check too.
            #[cfg(not(feature = "native-tls"))]
            warn!(
                "Server certificate verification is disabled \
                 (TlsOptions::danger_accept_invalid_certs), so hostnames are not verified either, \
                 and the SDK cannot detect a man-in-the-middle. Use this for testing only."
            );
            #[cfg(feature = "native-tls")]
            warn!(
                "Server certificate verification is disabled \
                 (TlsOptions::danger_accept_invalid_certs), so the SDK cannot detect a \
                 man-in-the-middle. Use this for testing only."
            );
        }
        if tls.danger_accept_invalid_hostnames == Some(true) {
            warn!(
                "Hostname verification is disabled (TlsOptions::danger_accept_invalid_hostnames), \
                 so the SDK cannot detect a man-in-the-middle presenting a certificate issued for \
                 another host. Use this for testing only."
            );
        }
    }

    if settings.tls.is_none() {
        if let Some(host) = settings.hosts.iter().find(|h| is_capella_host(h)) {
            let fix = if settings.tls_scheme {
                "Remove enable_tls=false from the connection string."
            } else {
                "Use couchbases:// to enable TLS."
            };
            warn!(
                "The connection string uses a Capella hostname ({}), but TLS is not enabled. \
                 Capella requires TLS, so connecting will fail. {}",
                system_data(host),
                not_sensitive(fix),
            );
        }
    }
}

pub(crate) fn is_capella_host(host: &str) -> bool {
    host.trim_end_matches('.')
        .to_ascii_lowercase()
        .ends_with(CAPELLA_DOMAIN_SUFFIX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::cluster_options::TlsOptions;
    use crate::test_support::{at_level, capture_logs};

    fn warnings(tls: Option<TlsOptions>, tls_scheme: bool, hosts: &[&str]) -> Vec<String> {
        let snapshot = tls.as_ref().map(TlsSnapshot::new);
        let hosts: Vec<String> = hosts.iter().map(|h| h.to_string()).collect();
        let (_, lines) = capture_logs(|| {
            warn_risky_config(&SecuritySettings {
                tls: snapshot.as_ref(),
                tls_scheme,
                hosts: &hosts,
            })
        });
        assert_eq!(
            at_level(&lines, "WARN").len(),
            lines.len(),
            "only WARN lines: {lines:?}"
        );
        lines
    }

    #[test]
    fn default_tls_is_quiet() {
        assert!(warnings(Some(TlsOptions::new()), true, &["cb.example.com"]).is_empty());
        assert!(warnings(None, false, &["10.0.0.1"]).is_empty());
    }

    #[test]
    fn accepting_invalid_certs_warns() {
        let lines = warnings(
            Some(TlsOptions::new().danger_accept_invalid_certs(true)),
            true,
            &["cb.example.com"],
        );
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = &lines[0];
        assert!(
            line.contains("Server certificate verification is disabled"),
            "{line}"
        );
        assert!(
            line.contains("TlsOptions::danger_accept_invalid_certs"),
            "{line}"
        );
        assert!(line.contains("man-in-the-middle"), "{line}");
        #[cfg(not(feature = "native-tls"))]
        assert!(line.contains("hostnames are not verified either"), "{line}");
    }

    #[test]
    fn invalid_certs_set_to_false_is_quiet() {
        let tls = TlsOptions::new().danger_accept_invalid_certs(false);
        assert!(warnings(Some(tls), true, &["cb.example.com"]).is_empty());
    }

    #[cfg(feature = "native-tls")]
    #[test]
    fn accepting_invalid_hostnames_warns() {
        let lines = warnings(
            Some(TlsOptions::new().danger_accept_invalid_hostnames(true)),
            true,
            &["cb.example.com"],
        );
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].contains("TlsOptions::danger_accept_invalid_hostnames"),
            "{}",
            lines[0]
        );
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn capella_without_tls_warns() {
        couchbase_core::log_redaction::set_log_redaction(false);
        let lines = warnings(None, false, &["cb.abc123.cloud.couchbase.com"]);
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = &lines[0];
        assert!(line.contains("Capella hostname"), "{line}");
        assert!(line.contains("(cb.abc123.cloud.couchbase.com)"), "{line}");
        assert!(line.contains("TLS is not enabled"), "{line}");
        assert!(line.contains("Use couchbases://"), "{line}");
    }

    #[test]
    fn capella_with_tls_turned_off_names_enable_tls() {
        let lines = warnings(None, true, &["cb.abc123.cloud.couchbase.com"]);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("enable_tls=false"), "{}", lines[0]);
    }

    #[test]
    fn capella_with_tls_is_quiet() {
        let lines = warnings(
            Some(TlsOptions::new()),
            true,
            &["cb.abc123.cloud.couchbase.com"],
        );
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn capella_hosts_are_matched_on_the_domain() {
        assert!(is_capella_host("cb.abc123.cloud.couchbase.com"));
        assert!(is_capella_host("CB.ABC123.Cloud.Couchbase.COM."));
        assert!(!is_capella_host("cloud.couchbase.com"));
        assert!(!is_capella_host("cb.cloud.couchbase.com.example.org"));
        assert!(!is_capella_host("mycloud.couchbase.com"));
        assert!(!is_capella_host("10.0.0.1"));
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn capella_host_is_system_data() {
        couchbase_core::log_redaction::set_log_redaction(true);
        let lines = warnings(None, false, &["cb.abc123.cloud.couchbase.com"]);
        couchbase_core::log_redaction::set_log_redaction(false);
        assert!(
            lines[0].contains("(<sd>cb.abc123.cloud.couchbase.com</sd>)"),
            "{}",
            lines[0]
        );
    }
}
