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

use crate::risky_config::is_capella_host;
use couchbase_connstr::{
    host_is_srv_record_name, Address, SrvLookupOutcome, SrvResolution, SrvSkipReason,
};
use couchbase_core::log_redaction::{not_sensitive, system_data, system_data_list};
use std::time::Duration;
use tracing::{info, warn};

struct Lookup<'a> {
    host: &'a str,
    record_name: &'a str,
    outcome: SrvLookupOutcome,
    detail: Option<String>,
    duration: Duration,
    targets: &'a [Address],
}

pub(crate) fn log_srv_resolution(srv: &SrvResolution) {
    match srv {
        SrvResolution::Attempted(lookup) => log_lookup(&Lookup {
            host: &lookup.host,
            record_name: &lookup.record_name,
            outcome: lookup.outcome,
            detail: lookup.reason.clone().or_else(|| {
                lookup
                    .error
                    .as_ref()
                    .map(|e| system_data(&strip_error_prefixes(&e.to_string())).to_string())
            }),
            duration: lookup.duration,
            targets: &lookup.targets,
        }),
        SrvResolution::Skipped(reason) => log_skipped(reason),
        _ => {}
    }
}

fn evidence(host: &str) -> Option<&'static str> {
    if is_capella_host(host) {
        Some(
            "This is a Capella hostname, which requires DNS SRV, so bootstrap will likely fail.  \
             Check DNS resolution from this machine.",
        )
    } else if host_is_srv_record_name(host) {
        Some(
            "The hostname is itself a DNS SRV record name, so DNS SRV was intended, and \
             bootstrap will likely fail.  Check that the record exists, and DNS resolution from \
             this machine.",
        )
    } else {
        None
    }
}

fn strip_error_prefixes(text: &str) -> String {
    const PREFIXES: [&str; 4] = ["Resolve error: ", "IO error: ", "io error: ", "DNS error: "];
    let mut text = text;
    while let Some(rest) = PREFIXES.iter().find_map(|p| text.strip_prefix(p)) {
        text = rest;
    }
    text.to_string()
}

fn target(address: &Address) -> String {
    let host = address.host.strip_suffix('.').unwrap_or(&address.host);
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{}", address.port)
    } else {
        format!("{host}:{}", address.port)
    }
}

fn log_lookup(lookup: &Lookup<'_>) {
    let duration = format!("{}ms", lookup.duration.as_millis());
    if lookup.outcome == SrvLookupOutcome::Found {
        let count = lookup.targets.len();
        info!(
            "DNS SRV lookup for {} ({}) found {} record{} in {}: {}",
            system_data(lookup.host),
            system_data(lookup.record_name),
            not_sensitive(&count),
            not_sensitive(if count == 1 { "" } else { "s" }),
            not_sensitive(&duration),
            system_data_list(lookup.targets.iter().map(target)),
        );
        return;
    }

    if let Some(evidence) = evidence(lookup.host) {
        let outcome = match &lookup.detail {
            Some(detail) => format!("{} ({detail})", lookup.outcome),
            None => lookup.outcome.to_string(),
        };
        warn!(
            "DNS SRV lookup for {} ({}): {} after {}, so treating it as a regular hostname.  {}",
            system_data(lookup.host),
            system_data(lookup.record_name),
            not_sensitive(&outcome),
            not_sensitive(&duration),
            not_sensitive(evidence),
        );
    } else {
        let outcome = match &lookup.detail {
            Some(detail) => format!("{}: {detail}", lookup.outcome),
            None => lookup.outcome.to_string(),
        };
        // Worded as normal operation, so without "failed" or "error".
        let why = match lookup.outcome {
            SrvLookupOutcome::Timeout => "did not complete in time",
            SrvLookupOutcome::Error => "could not be completed",
            _ => "returned no records",
        };
        info!(
            "Treating {} as a regular hostname, as its DNS SRV lookup {} ({}, {}, {})",
            system_data(lookup.host),
            not_sensitive(why),
            system_data(lookup.record_name),
            not_sensitive(&outcome),
            not_sensitive(&duration),
        );
    }
}

fn log_skipped(reason: &SrvSkipReason) {
    let why = match reason {
        SrvSkipReason::SchemeMismatch { scheme, host } => {
            let other = if scheme == "couchbase" {
                "couchbases"
            } else {
                "couchbase"
            };
            warn!(
                "No DNS SRV lookup for {}, as it is a DNS SRV record name for {}:// but the \
                 connection string uses {}://, so treating it as a regular hostname, and \
                 bootstrap will likely fail.  Use {}:// with this record name, or {}:// with the \
                 _{}._tcp. record name.",
                system_data(host),
                not_sensitive(other),
                not_sensitive(scheme),
                not_sensitive(other),
                not_sensitive(scheme),
                not_sensitive(scheme),
            );
            return;
        }
        SrvSkipReason::Disabled => "the dns-srv feature is off".to_string(),
        SrvSkipReason::NoScheme => {
            "the connection string has no couchbase:// or couchbases:// scheme".to_string()
        }
        SrvSkipReason::Scheme(scheme) => format!("the connection string uses {scheme}://"),
        SrvSkipReason::NoHosts => "the connection string has no hosts".to_string(),
        SrvSkipReason::MultipleHosts(count) => format!("the connection string has {count} hosts"),
        SrvSkipReason::PortGiven => "the connection string gives a port".to_string(),
        SrvSkipReason::IpAddress => "the connection string gives an IP address".to_string(),
        _ => "the connection string does not qualify".to_string(),
    };
    info!("No DNS SRV lookup, as {}", not_sensitive(&why));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{at_level, capture_logs};
    use couchbase_core::log_redaction::set_log_redaction;

    fn lines_for(
        host: &str,
        record_name: &str,
        outcome: SrvLookupOutcome,
        detail: Option<&str>,
        targets: &[Address],
    ) -> Vec<String> {
        let lookup = Lookup {
            host,
            record_name,
            outcome,
            detail: detail.map(str::to_string),
            duration: Duration::from_millis(12),
            targets,
        };
        capture_logs(|| log_lookup(&lookup)).1
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn found_is_info_with_the_targets() {
        set_log_redaction(false);
        let targets = [
            Address {
                host: "node1.example.com.".into(),
                port: 11207,
            },
            Address {
                host: "node2.example.com.".into(),
                port: 11207,
            },
        ];
        for host in ["cb.example.com", "cb.abc123.cloud.couchbase.com"] {
            let record = format!("_couchbases._tcp.{host}");
            let lines = lines_for(host, &record, SrvLookupOutcome::Found, None, &targets);
            assert_eq!(
                lines,
                vec![format!(
                    "INFO DNS SRV lookup for {host} ({record}) found 2 records in 12ms: \
                     node1.example.com:11207, node2.example.com:11207"
                )]
            );
        }
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn without_evidence_a_miss_is_info_and_reads_as_normal() {
        set_log_redaction(false);
        let record = "_couchbase._tcp.db.example.com";
        for (outcome, detail, why, shown) in [
            (
                SrvLookupOutcome::NoRecord,
                Some("NXDOMAIN"),
                "returned no records",
                "NO_RECORD: NXDOMAIN",
            ),
            (
                SrvLookupOutcome::Timeout,
                None,
                "did not complete in time",
                "TIMEOUT",
            ),
            (
                SrvLookupOutcome::Error,
                Some("SERVFAIL"),
                "could not be completed",
                "ERROR: SERVFAIL",
            ),
        ] {
            let lines = lines_for("db.example.com", record, outcome, detail, &[]);
            assert_eq!(
                lines,
                vec![format!(
                    "INFO Treating db.example.com as a regular hostname, as its DNS SRV lookup \
                     {why} ({record}, {shown}, 12ms)"
                )]
            );
        }
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn with_evidence_a_miss_is_warn_with_the_evidence() {
        set_log_redaction(false);
        let host = "cb.abc123.cloud.couchbase.com";
        let record = "_couchbases._tcp.cb.abc123.cloud.couchbase.com";
        let lines = lines_for(host, record, SrvLookupOutcome::Timeout, None, &[]);
        assert_eq!(
            lines,
            vec![format!(
                "WARN DNS SRV lookup for {host} ({record}): TIMEOUT after 12ms, so treating it \
                 as a regular hostname.  This is a Capella hostname, which requires DNS SRV, so \
                 bootstrap will likely fail.  Check DNS resolution from this machine."
            )]
        );

        let host = "_couchbases._tcp.cb.example.com";
        let lines = lines_for(host, host, SrvLookupOutcome::Error, Some("SERVFAIL"), &[]);
        assert_eq!(at_level(&lines, "WARN").len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with(&format!(
                "WARN DNS SRV lookup for {host} ({host}): ERROR (SERVFAIL) after 12ms"
            )),
            "{}",
            lines[0]
        );
        assert!(
            lines[0].contains("The hostname is itself a DNS SRV record name"),
            "{}",
            lines[0]
        );
    }

    /// The nameserver is a closed port on localhost, so no real DNS is involved.
    #[cfg(feature = "dns-srv")]
    #[test]
    #[serial_test::serial(log_redaction)]
    fn a_lookup_from_connstr_is_logged_with_its_error_as_system_data() {
        set_log_redaction(true);
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let namespace = socket.local_addr().unwrap();
        drop(socket);
        let dns_config = couchbase_connstr::DnsConfig {
            namespace,
            timeout: Some(Duration::from_millis(100)),
        };
        let spec = couchbase_connstr::parse("couchbase://user:hunter2@db.example.com").unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let resolution = runtime
            .block_on(couchbase_connstr::resolve_detailed(spec, dns_config))
            .unwrap();
        let (_, lines) = capture_logs(|| log_srv_resolution(&resolution.srv));
        set_log_redaction(false);
        assert_eq!(lines.len(), 1, "{lines:?}");
        // Whether a closed port is a timeout or an error depends on the platform.
        assert!(
            ["did not complete in time", "could not be completed"]
                .iter()
                .any(|why| lines[0].starts_with(&format!(
                    "INFO Treating <sd>db.example.com</sd> as a regular hostname, as its DNS SRV \
                     lookup {why} (<sd>_couchbase._tcp.db.example.com</sd>, "
                ))),
            "{}",
            lines[0]
        );
        assert_eq!(lines[0].matches("<sd>").count(), 3, "{}", lines[0]);
        assert!(!lines[0].contains("error"), "{}", lines[0]);
        assert!(!lines[0].contains("hunter2"), "{}", lines[0]);
        assert!(!lines[0].contains("user"), "{}", lines[0]);
    }

    #[test]
    fn a_record_name_for_the_other_scheme_is_warn() {
        for (scheme, host) in [
            ("couchbase", "_couchbases._tcp.cb.example.com"),
            ("couchbases", "_couchbase._tcp.cb.example.com"),
        ] {
            let spec = couchbase_connstr::parse(format!("{scheme}://{host}")).unwrap();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            #[cfg(feature = "dns-srv")]
            let resolution = runtime
                .block_on(couchbase_connstr::resolve_detailed(spec, None))
                .unwrap();
            #[cfg(not(feature = "dns-srv"))]
            let resolution = runtime
                .block_on(couchbase_connstr::resolve_detailed(spec))
                .unwrap();
            let (_, lines) = capture_logs(|| log_srv_resolution(&resolution.srv));
            let warn = at_level(&lines, "WARN");
            assert_eq!(warn.len(), 1, "{lines:?}");
            assert!(
                warn[0].contains(&format!("the connection string uses {scheme}://")),
                "{}",
                warn[0]
            );
        }
    }

    #[test]
    fn skipped_lines_are_info() {
        for reason in [
            SrvSkipReason::MultipleHosts(3),
            SrvSkipReason::PortGiven,
            SrvSkipReason::Disabled,
        ] {
            let (_, lines) =
                capture_logs(|| log_srv_resolution(&SrvResolution::Skipped(reason.clone())));
            assert_eq!(lines.len(), 1, "{reason:?}");
            assert!(
                lines[0].starts_with("INFO No DNS SRV lookup, as "),
                "{lines:?}"
            );
        }
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn hosts_records_and_targets_are_system_data() {
        set_log_redaction(true);
        let error = lines_for(
            "cb.example.com",
            "_couchbases._tcp.cb.example.com",
            SrvLookupOutcome::Error,
            None,
            &[],
        );
        let found = lines_for(
            "cb.example.com",
            "_couchbases._tcp.cb.example.com",
            SrvLookupOutcome::Found,
            None,
            &[Address {
                host: "node1.example.com".into(),
                port: 11207,
            }],
        );
        set_log_redaction(false);

        for tagged in [
            "<sd>cb.example.com</sd>",
            "<sd>_couchbases._tcp.cb.example.com</sd>",
        ] {
            assert!(error[0].contains(tagged), "{}", error[0]);
        }
        assert!(
            found[0].contains("<sd>node1.example.com:11207</sd>"),
            "{}",
            found[0]
        );
    }
}
