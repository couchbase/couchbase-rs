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

//! The DNS SRV lookup line. couchbase-connstr does the lookup and reports what happened. The
//! connection string is resolved once, at connect, so there is no re-resolution line.

use crate::risky_config::is_capella_host;
use couchbase_connstr::{
    host_is_srv_record_name, Address, SrvLookup, SrvLookupOutcome, SrvResolution, SrvSkipReason,
};
use couchbase_core::log_redaction::{not_sensitive, system_data, system_data_list};
use std::fmt::{self, Display, Formatter};
use std::time::Duration;
use tracing::{info, warn};

/// Why DNS SRV was evidently intended for a host. A `couchbases://` scheme is not evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SrvEvidence {
    CapellaHost,
    /// The host is itself a record name, e.g. `_couchbases._tcp.cb.example.com`.
    RecordName,
}

impl SrvEvidence {
    fn explanation(self) -> &'static str {
        match self {
            SrvEvidence::CapellaHost => {
                "This is a Capella hostname, which requires DNS SRV, so bootstrap will likely \
                 fail.  Check DNS resolution from this machine."
            }
            SrvEvidence::RecordName => {
                "The hostname is itself a DNS SRV record name, so DNS SRV was intended, and \
                 bootstrap will likely fail.  Check that the record exists, and DNS resolution \
                 from this machine."
            }
        }
    }
}

fn srv_evidence(host: &str) -> Option<SrvEvidence> {
    if is_capella_host(host) {
        Some(SrvEvidence::CapellaHost)
    } else if host_is_srv_record_name(host) {
        Some(SrvEvidence::RecordName)
    } else {
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Detail {
    /// A short reason from a fixed vocabulary: `NXDOMAIN`, `SERVFAIL`, `no SRV records`, ...
    Reason(String),
    /// The resolver's error, which may name hosts and nameservers.
    Error(String),
}

impl Display for Detail {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Detail::Reason(reason) => f.write_str(reason),
            Detail::Error(error) => write!(f, "{}", system_data(error)),
        }
    }
}

/// Strips the resolver's wrapper labels ("Resolve error: ", "io error: ", ...).
fn strip_error_prefixes(text: &str) -> String {
    const PREFIXES: [&str; 4] = ["Resolve error: ", "IO error: ", "io error: ", "DNS error: "];
    let mut text = text;
    while let Some(rest) = PREFIXES.iter().find_map(|p| text.strip_prefix(p)) {
        text = rest;
    }
    text.to_string()
}

/// `node1.example.com:11207`, without the DNS name's trailing dot.
struct LoggedTarget<'a>(&'a Address);

impl Display for LoggedTarget<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let host = self.0.host.strip_suffix('.').unwrap_or(&self.0.host);
        if host.contains(':') && !host.starts_with('[') {
            write!(f, "[{host}]:{}", self.0.port)
        } else {
            write!(f, "{host}:{}", self.0.port)
        }
    }
}

#[derive(Debug, Clone)]
struct LookupView<'a> {
    host: &'a str,
    record_name: &'a str,
    outcome: SrvLookupOutcome,
    detail: Option<Detail>,
    duration: Duration,
    targets: &'a [Address],
}

impl<'a> From<&'a SrvLookup> for LookupView<'a> {
    fn from(lookup: &'a SrvLookup) -> Self {
        let detail = match (&lookup.reason, &lookup.error) {
            (Some(reason), _) => Some(Detail::Reason(reason.clone())),
            (None, Some(error)) => Some(Detail::Error(strip_error_prefixes(&error.to_string()))),
            (None, None) => None,
        };
        Self {
            host: &lookup.host,
            record_name: &lookup.record_name,
            outcome: lookup.outcome,
            detail,
            duration: lookup.duration,
            targets: &lookup.targets,
        }
    }
}

/// `NO_RECORD: NXDOMAIN`, or `TIMEOUT` when there is no detail.
struct OutcomeColon<'a>(&'a LookupView<'a>);

impl Display for OutcomeColon<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.0.detail {
            Some(detail) => write!(f, "{}: {detail}", self.0.outcome),
            None => write!(f, "{}", self.0.outcome),
        }
    }
}

/// `ERROR (SERVFAIL)`, or `TIMEOUT` when there is no detail.
struct OutcomeParen<'a>(&'a LookupView<'a>);

impl Display for OutcomeParen<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.0.detail {
            Some(detail) => write!(f, "{} ({detail})", self.0.outcome),
            None => write!(f, "{}", self.0.outcome),
        }
    }
}

struct Millis(Duration);

impl Display for Millis {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}ms", self.0.as_millis())
    }
}

pub(crate) fn log_srv_resolution(srv: &SrvResolution) {
    match srv {
        SrvResolution::Attempted(lookup) => log_lookup(&LookupView::from(lookup)),
        SrvResolution::Skipped(reason) => log_skipped(reason),
        _ => {}
    }
}

fn log_lookup(lookup: &LookupView<'_>) {
    let duration = Millis(lookup.duration);
    if lookup.outcome == SrvLookupOutcome::Found {
        let records = if lookup.targets.len() == 1 {
            "record"
        } else {
            "records"
        };
        info!(
            "DNS SRV lookup for {} ({}) found {} {} in {}: {}",
            system_data(lookup.host),
            system_data(lookup.record_name),
            not_sensitive(&lookup.targets.len()),
            not_sensitive(records),
            not_sensitive(&duration),
            system_data_list(lookup.targets.iter().map(LoggedTarget)),
        );
        return;
    }

    if let Some(evidence) = srv_evidence(lookup.host) {
        // The detail tags its own sensitive parts.
        warn!(
            "DNS SRV lookup for {} ({}): {} after {}, so treating it as a regular hostname.  {}",
            system_data(lookup.host),
            system_data(lookup.record_name),
            not_sensitive(&OutcomeParen(lookup)),
            not_sensitive(&duration),
            not_sensitive(evidence.explanation()),
        );
        return;
    }

    // At INFO the line reads as normal operation: no DNS SRV record is the usual case.
    match (lookup.outcome, &lookup.detail) {
        (SrvLookupOutcome::NoRecord, _) => info!(
            "No DNS SRV record for {} ({}, {}, {}), so treating it as a regular hostname",
            system_data(lookup.host),
            system_data(lookup.record_name),
            not_sensitive(&OutcomeColon(lookup)),
            not_sensitive(&duration),
        ),
        (SrvLookupOutcome::Timeout, _) => info!(
            "Treating {} as a regular hostname, as its DNS SRV lookup did not complete in time \
             ({}, {}, {})",
            system_data(lookup.host),
            system_data(lookup.record_name),
            not_sensitive(&OutcomeColon(lookup)),
            not_sensitive(&duration),
        ),
        // A DNS server answered with an error response code, e.g. SERVFAIL.
        (_, Some(Detail::Reason(reason))) => info!(
            "Treating {} as a regular hostname, as the DNS server answered its DNS SRV lookup \
             with {} ({}, {}, {})",
            system_data(lookup.host),
            not_sensitive(reason),
            system_data(lookup.record_name),
            not_sensitive(&lookup.outcome),
            not_sensitive(&duration),
        ),
        // No answer at all: no usable nameserver, a connection refused, no DNS configuration.
        _ => info!(
            "Treating {} as a regular hostname, as its DNS SRV lookup did not get an answer \
             ({}, {}, {})",
            system_data(lookup.host),
            system_data(lookup.record_name),
            not_sensitive(&OutcomeColon(lookup)),
            not_sensitive(&duration),
        ),
    }
}

fn log_skipped(reason: &SrvSkipReason) {
    match reason {
        SrvSkipReason::Disabled => info!(
            "No DNS SRV lookup, as DNS SRV support is not compiled in (the dns-srv feature is \
             off), so the connection string's host is used as given"
        ),
        SrvSkipReason::NoScheme => info!(
            "No DNS SRV lookup, as the connection string has no couchbase:// or couchbases:// \
             scheme"
        ),
        // Only couchbase2 gets here: an unrecognised scheme fails the parse.
        SrvSkipReason::Scheme(scheme) => info!(
            "No DNS SRV lookup, as the connection string uses the {}:// scheme",
            not_sensitive(scheme),
        ),
        SrvSkipReason::NoHosts => info!("No DNS SRV lookup, as the connection string has no hosts"),
        SrvSkipReason::MultipleHosts(count) => info!(
            "No DNS SRV lookup, as the connection string has {} hosts",
            not_sensitive(count),
        ),
        SrvSkipReason::PortGiven => {
            info!("No DNS SRV lookup, as the connection string gives a port")
        }
        SrvSkipReason::IpAddress => {
            info!("No DNS SRV lookup, as the connection string gives an IP address")
        }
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
        }
        _ => info!("No DNS SRV lookup for this connection string"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{at_level, capture_logs};
    use couchbase_core::log_redaction::set_log_redaction;

    fn view<'a>(
        host: &'a str,
        record_name: &'a str,
        outcome: SrvLookupOutcome,
        detail: Option<Detail>,
        targets: &'a [Address],
    ) -> LookupView<'a> {
        LookupView {
            host,
            record_name,
            outcome,
            detail,
            duration: Duration::from_millis(12),
            targets,
        }
    }

    fn reason(r: &str) -> Option<Detail> {
        Some(Detail::Reason(r.to_string()))
    }

    fn lines_for(lookup: &LookupView<'_>) -> Vec<String> {
        capture_logs(|| log_lookup(lookup)).1
    }

    #[test]
    fn evidence() {
        assert_eq!(
            srv_evidence("cb.abc123.cloud.couchbase.com"),
            Some(SrvEvidence::CapellaHost)
        );
        assert_eq!(
            srv_evidence("CB.abc123.Cloud.Couchbase.com."),
            Some(SrvEvidence::CapellaHost)
        );
        assert_eq!(
            srv_evidence("_couchbases._tcp.cb.example.com"),
            Some(SrvEvidence::RecordName)
        );
        assert_eq!(
            srv_evidence("_couchbase._tcp.cb.example.com"),
            Some(SrvEvidence::RecordName)
        );
        // Capella wins when both apply.
        assert_eq!(
            srv_evidence("_couchbases._tcp.cb.abc123.cloud.couchbase.com"),
            Some(SrvEvidence::CapellaHost)
        );
        assert_eq!(srv_evidence("db.example.com"), None);
        assert_eq!(srv_evidence("cloud.couchbase.com"), None);
        assert_eq!(srv_evidence("couchbases._tcp.db.example.com"), None);
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn found_is_info_with_the_targets() {
        set_log_redaction(false);
        // As hickory returns them, with the trailing dot; the line leaves it off.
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
        // Found is INFO even with evidence.
        for host in ["cb.example.com", "cb.abc123.cloud.couchbase.com"] {
            let record = format!("_couchbases._tcp.{host}");
            let lines = lines_for(&view(
                host,
                &record,
                SrvLookupOutcome::Found,
                None,
                &targets,
            ));
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert_eq!(
                lines[0],
                format!(
                    "INFO DNS SRV lookup for {host} ({record}) found 2 records in 12ms: \
                     node1.example.com:11207, node2.example.com:11207"
                )
            );
        }
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn without_evidence_a_miss_is_info_and_reads_as_normal() {
        set_log_redaction(false);
        let record = "_couchbase._tcp.db.example.com";
        let cases = [
            (
                SrvLookupOutcome::NoRecord,
                reason("NXDOMAIN"),
                "INFO No DNS SRV record for db.example.com (_couchbase._tcp.db.example.com, \
                 NO_RECORD: NXDOMAIN, 12ms), so treating it as a regular hostname",
            ),
            (
                SrvLookupOutcome::Timeout,
                None,
                "INFO Treating db.example.com as a regular hostname, as its DNS SRV lookup did \
                 not complete in time (_couchbase._tcp.db.example.com, TIMEOUT, 12ms)",
            ),
            (
                SrvLookupOutcome::Error,
                reason("SERVFAIL"),
                "INFO Treating db.example.com as a regular hostname, as the DNS server answered \
                 its DNS SRV lookup with SERVFAIL (_couchbase._tcp.db.example.com, ERROR, 12ms)",
            ),
            (
                SrvLookupOutcome::Error,
                Some(Detail::Error(strip_error_prefixes(
                    "Resolve error: io error: Connection refused",
                ))),
                "INFO Treating db.example.com as a regular hostname, as its DNS SRV lookup did \
                 not get an answer (_couchbase._tcp.db.example.com, ERROR: Connection refused, \
                 12ms)",
            ),
            (
                SrvLookupOutcome::Error,
                None,
                "INFO Treating db.example.com as a regular hostname, as its DNS SRV lookup did \
                 not get an answer (_couchbase._tcp.db.example.com, ERROR, 12ms)",
            ),
        ];
        for (outcome, detail, expected) in cases {
            let lines = lines_for(&view("db.example.com", record, outcome, detail, &[]));
            assert_eq!(lines, vec![expected.to_string()]);
            // Wording that suggests a problem is kept for the WARN line.
            let lower = lines[0].to_lowercase();
            assert!(!lower.contains("failed"), "{}", lines[0]);
            // Case-sensitive: the outcome is ERROR, but no prose says "error".
            assert!(!lines[0].contains("error"), "{}", lines[0]);
            assert!(!lower.contains("will likely"), "{}", lines[0]);
        }
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn with_evidence_a_miss_is_warn_with_the_evidence() {
        set_log_redaction(false);
        let host = "cb.abc123.cloud.couchbase.com";
        let record = "_couchbases._tcp.cb.abc123.cloud.couchbase.com";
        let lines = lines_for(&view(host, record, SrvLookupOutcome::Timeout, None, &[]));
        assert_eq!(
            lines,
            vec![format!(
                "WARN DNS SRV lookup for {host} ({record}): TIMEOUT after 12ms, so treating it \
                 as a regular hostname.  This is a Capella hostname, which requires DNS SRV, so \
                 bootstrap will likely fail.  Check DNS resolution from this machine."
            )]
        );

        let host = "_couchbases._tcp.cb.example.com";
        for (outcome, detail, shown) in [
            (
                SrvLookupOutcome::NoRecord,
                reason("NXDOMAIN"),
                "NO_RECORD (NXDOMAIN)",
            ),
            (
                SrvLookupOutcome::Error,
                reason("SERVFAIL"),
                "ERROR (SERVFAIL)",
            ),
        ] {
            let lines = lines_for(&view(host, host, outcome, detail, &[]));
            assert_eq!(at_level(&lines, "WARN").len(), 1, "{lines:?}");
            assert!(
                lines[0].starts_with(&format!(
                    "WARN DNS SRV lookup for {host} ({host}): {shown} after 12ms, so treating"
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
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn hosts_records_targets_and_errors_are_system_data() {
        set_log_redaction(true);
        let targets = [Address {
            host: "node1.example.com".into(),
            port: 11207,
        }];
        let found = lines_for(&view(
            "cb.example.com",
            "_couchbases._tcp.cb.example.com",
            SrvLookupOutcome::Found,
            None,
            &targets,
        ));
        let error = lines_for(&view(
            "cb.abc123.cloud.couchbase.com",
            "_couchbases._tcp.cb.abc123.cloud.couchbase.com",
            SrvLookupOutcome::Error,
            Some(Detail::Error("io error: 10.0.0.53 unreachable".into())),
            &[],
        ));
        let nxdomain = lines_for(&view(
            "db.example.com",
            "_couchbase._tcp.db.example.com",
            SrvLookupOutcome::NoRecord,
            reason("NXDOMAIN"),
            &[],
        ));
        set_log_redaction(false);

        assert_eq!(
            found,
            vec![
                "INFO DNS SRV lookup for <sd>cb.example.com</sd> \
                 (<sd>_couchbases._tcp.cb.example.com</sd>) found 1 record in 12ms: \
                 <sd>node1.example.com:11207</sd>"
            ]
        );
        assert!(
            error[0].starts_with(
                "WARN DNS SRV lookup for <sd>cb.abc123.cloud.couchbase.com</sd> \
                 (<sd>_couchbases._tcp.cb.abc123.cloud.couchbase.com</sd>): \
                 ERROR (<sd>io error: 10.0.0.53 unreachable</sd>) after 12ms"
            ),
            "{}",
            error[0]
        );
        assert!(
            nxdomain[0].contains("(<sd>_couchbase._tcp.db.example.com</sd>, NO_RECORD: NXDOMAIN,"),
            "{}",
            nxdomain[0]
        );
    }

    /// The nameserver is a closed port on localhost, so no real DNS is involved.
    #[cfg(feature = "dns-srv")]
    #[test]
    #[serial_test::serial(log_redaction)]
    fn a_lookup_from_connstr_is_logged() {
        set_log_redaction(false);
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
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with(
                "INFO Treating db.example.com as a regular hostname, as its DNS SRV lookup"
            ),
            "{}",
            lines[0]
        );
        assert!(
            lines[0].contains("(_couchbase._tcp.db.example.com, "),
            "{}",
            lines[0]
        );
        assert!(!lines[0].contains("hunter2"), "{}", lines[0]);
        assert!(!lines[0].contains("user"), "{}", lines[0]);
    }

    #[test]
    fn resolver_error_labels_are_stripped() {
        assert_eq!(
            strip_error_prefixes("Resolve error: io error: Connection refused (os error 61)"),
            "Connection refused (os error 61)"
        );
        assert_eq!(
            strip_error_prefixes("IO error: no resolv.conf"),
            "no resolv.conf"
        );
        assert_eq!(
            strip_error_prefixes("Resolve error: no connections available"),
            "no connections available"
        );
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn a_record_name_for_the_other_scheme_is_warn() {
        set_log_redaction(true);
        let mut all = vec![];
        for (scheme, host) in [
            ("couchbase", "_couchbases._tcp.cb.example.com"),
            ("couchbases", "_couchbase._tcp.cb.example.com"),
        ] {
            // Built through connstr: SrvSkipReason::SchemeMismatch can't be constructed here.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            #[cfg(feature = "dns-srv")]
            let resolution = runtime
                .block_on(couchbase_connstr::resolve_detailed(
                    couchbase_connstr::parse(format!("{scheme}://{host}")).unwrap(),
                    None,
                ))
                .unwrap();
            #[cfg(not(feature = "dns-srv"))]
            let resolution = runtime
                .block_on(couchbase_connstr::resolve_detailed(
                    couchbase_connstr::parse(format!("{scheme}://{host}")).unwrap(),
                ))
                .unwrap();
            let (_, lines) = capture_logs(|| log_srv_resolution(&resolution.srv));
            all.push((scheme, host, lines));
        }
        set_log_redaction(false);

        assert_eq!(
            all[0].2,
            vec![
                "WARN No DNS SRV lookup for <sd>_couchbases._tcp.cb.example.com</sd>, as it is a \
                 DNS SRV record name for couchbases:// but the connection string uses \
                 couchbase://, so treating it as a regular hostname, and bootstrap will likely \
                 fail.  Use couchbases:// with this record name, or couchbase:// with the \
                 _couchbase._tcp. record name."
            ]
        );
        assert_eq!(all[1].2.len(), 1, "{:?}", all[1].2);
        assert!(
            all[1].2[0].starts_with(
                "WARN No DNS SRV lookup for <sd>_couchbase._tcp.cb.example.com</sd>, as it is a \
                 DNS SRV record name for couchbase:// but the connection string uses \
                 couchbases://"
            ),
            "{}",
            all[1].2[0]
        );
    }

    #[test]
    fn skipped_lines_are_info() {
        let cases = [
            (
                SrvSkipReason::MultipleHosts(3),
                "INFO No DNS SRV lookup, as the connection string has 3 hosts",
            ),
            (
                SrvSkipReason::PortGiven,
                "INFO No DNS SRV lookup, as the connection string gives a port",
            ),
            (
                SrvSkipReason::IpAddress,
                "INFO No DNS SRV lookup, as the connection string gives an IP address",
            ),
            (
                SrvSkipReason::NoScheme,
                "INFO No DNS SRV lookup, as the connection string has no couchbase:// or \
                 couchbases:// scheme",
            ),
            (
                SrvSkipReason::Scheme("couchbase2".into()),
                "INFO No DNS SRV lookup, as the connection string uses the couchbase2:// scheme",
            ),
            (
                SrvSkipReason::NoHosts,
                "INFO No DNS SRV lookup, as the connection string has no hosts",
            ),
            (
                SrvSkipReason::Disabled,
                "INFO No DNS SRV lookup, as DNS SRV support is not compiled in (the dns-srv \
                 feature is off), so the connection string's host is used as given",
            ),
        ];
        for (reason, expected) in cases {
            let (_, lines) =
                capture_logs(|| log_srv_resolution(&SrvResolution::Skipped(reason.clone())));
            assert_eq!(lines, vec![expected.to_string()], "{reason:?}");
        }
    }
}
