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

pub mod error;

use error::ErrorKind;
use regex::Regex;
use std::collections::HashMap;
use std::fmt;
use std::fmt::{Display, Formatter};
use std::time::Duration;
use url::form_urlencoded;
#[cfg(feature = "dns-srv")]
use {
    hickory_resolver::config::*,
    hickory_resolver::net::runtime::TokioRuntimeProvider,
    hickory_resolver::net::{DnsError, NetError},
    hickory_resolver::proto::op::ResponseCode,
    hickory_resolver::proto::rr::RData,
    hickory_resolver::system_conf::read_system_conf,
    hickory_resolver::TokioResolver,
    std::io,
    std::net::SocketAddr,
    std::time::Instant,
};

pub const DEFAULT_LEGACY_HTTP_PORT: u16 = 8091;
pub const DEFAULT_LEGACY_HTTPS_PORT: u16 = 18091;
pub const DEFAULT_MEMD_PORT: u16 = 11210;
pub const DEFAULT_SSL_MEMD_PORT: u16 = 11207;
pub const DEFAULT_COUCHBASE2_PORT: u16 = 18098;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConnSpec {
    scheme: Option<String>,
    hosts: Vec<ConnSpecAddress>,
    options: HashMap<String, Vec<String>>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Address {
    pub host: String,
    pub port: u16,
}

#[cfg(feature = "dns-srv")]
#[derive(Debug, Clone, PartialEq)]
pub struct DnsConfig {
    pub namespace: SocketAddr,
    pub timeout: Option<Duration>,
}

impl Display for Address {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') && !self.host.starts_with('[') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConnSpecAddress {
    host: String,
    port: Option<u16>,
}

impl ConnSpec {
    pub fn hosts(&self) -> &[ConnSpecAddress] {
        &self.hosts
    }
}

impl ConnSpecAddress {
    pub fn host(&self) -> &str {
        &self.host
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SrvRecord {
    pub proto: String,
    pub scheme: String,
    pub host: String,
}

impl SrvRecord {
    /// The DNS name to query. A host that is already a record name is queried as given.
    pub fn name(&self) -> String {
        if host_is_srv_record_name(&self.host) {
            self.host.clone()
        } else {
            format!("_{}._{}.{}", self.scheme, self.proto, self.host)
        }
    }
}

pub fn host_is_srv_record_name(host: &str) -> bool {
    srv_record_name_scheme(host).is_some()
}

fn srv_record_name_scheme(host: &str) -> Option<&'static str> {
    let host = host.to_ascii_lowercase();
    if host.starts_with("_couchbase._tcp.") {
        Some("couchbase")
    } else if host.starts_with("_couchbases._tcp.") {
        Some("couchbases")
    } else {
        None
    }
}

impl ConnSpec {
    fn srv_eligibility(&self) -> Result<SrvRecord, SrvSkipReason> {
        let scheme = match self.scheme.as_deref() {
            None | Some("") => return Err(SrvSkipReason::NoScheme),
            Some(scheme @ ("couchbase" | "couchbases")) => scheme,
            Some(other) => return Err(SrvSkipReason::Scheme(other.to_string())),
        };
        match self.hosts.len() {
            0 => return Err(SrvSkipReason::NoHosts),
            1 => {}
            n => return Err(SrvSkipReason::MultipleHosts(n)),
        }
        let address = &self.hosts[0];
        if address.port.is_some() {
            return Err(SrvSkipReason::PortGiven);
        }
        if host_is_ip_address(&address.host) {
            return Err(SrvSkipReason::IpAddress);
        }
        // The scheme decides TLS, and the record decides the ports: a mismatch would connect in
        // plain text to TLS ports, or the reverse.
        if let Some(record_scheme) = srv_record_name_scheme(&address.host) {
            if record_scheme != scheme {
                return Err(SrvSkipReason::SchemeMismatch {
                    scheme: scheme.to_string(),
                    host: address.host.clone(),
                });
            }
        }

        Ok(SrvRecord {
            scheme: scheme.to_string(),
            proto: "tcp".to_string(),
            host: address.host.clone(),
        })
    }
}

/// Why a connection string did not get a DNS SRV lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SrvSkipReason {
    NoScheme,
    /// Not `couchbase` or `couchbases`.
    Scheme(String),
    NoHosts,
    MultipleHosts(usize),
    PortGiven,
    IpAddress,
    /// The host is a record name for the other scheme, e.g.
    /// `couchbase://_couchbases._tcp.cb.example.com`.
    SchemeMismatch {
        scheme: String,
        host: String,
    },
    /// The `dns-srv` feature is off.
    Disabled,
}

/// The outcome of a DNS SRV lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SrvLookupOutcome {
    Found,
    /// NXDOMAIN, or no SRV records.
    NoRecord,
    Timeout,
    /// Any other failure, e.g. SERVFAIL or no usable nameserver.
    Error,
}

impl Display for SrvLookupOutcome {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SrvLookupOutcome::Found => "FOUND",
            SrvLookupOutcome::NoRecord => "NO_RECORD",
            SrvLookupOutcome::Timeout => "TIMEOUT",
            SrvLookupOutcome::Error => "ERROR",
        })
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SrvLookup {
    pub host: String,
    pub record_name: String,
    pub outcome: SrvLookupOutcome,
    /// `NXDOMAIN` or `no SRV records` for `NoRecord`, or the DNS response code (`SERVFAIL`,
    /// `REFUSED`, ...) for `Error`.
    pub reason: Option<String>,
    pub duration: Duration,
    /// Empty unless the outcome is `Found`.
    pub targets: Vec<Address>,
    pub error: Option<error::Error>,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum SrvResolution {
    Skipped(SrvSkipReason),
    /// If it found no records, the connection string's hosts are used.
    Attempted(SrvLookup),
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Resolution {
    pub spec: ResolvedConnSpec,
    pub srv: SrvResolution,
}

impl Display for ConnSpec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let scheme = self
            .scheme
            .clone()
            .map(|scheme| format!("{scheme}://"))
            .unwrap_or_default();

        let hosts = self
            .hosts
            .iter()
            .map(|host| {
                if let Some(port) = &host.port {
                    if host.host.contains(':') && !host.host.starts_with('[') {
                        format!("[{}]:{}", host.host, port)
                    } else {
                        format!("{}:{}", host.host, port)
                    }
                } else {
                    host.host.clone()
                }
            })
            .collect::<Vec<String>>()
            .join(",");

        // Keys in order, so the same options always render the same way, and keys and values
        // encoded as they were in the connection string.
        let mut keys: Vec<&String> = self.options.keys().collect();
        keys.sort();
        let mut serializer = form_urlencoded::Serializer::new(String::new());
        for k in keys {
            for value in &self.options[k] {
                serializer.append_pair(k, value);
            }
        }
        let mut url_options = serializer.finish();
        if !url_options.is_empty() {
            url_options = format!("?{url_options}");
        }

        let out = format!("{scheme}{hosts}{url_options}");

        write!(f, "{out}")
    }
}

pub fn parse(conn_str: impl AsRef<str>) -> error::Result<ConnSpec> {
    let conn_str = conn_str.as_ref();

    // The userinfo runs to the last `@` before the path or options, so a password containing
    // `@` or `:` is never taken for part of a host.
    let parts_matcher =
        Regex::new(r"((.*)://)?(([^/?:]*)(:([^/?]*))?@)?([^/?]*)(/([^?]*))?(\?(.*))?").unwrap();
    let host_matcher = Regex::new(r"((\[[^]]+]+)|([^;,:]+))(:([0-9]*))?(;,)?").unwrap();

    if let Some(parts) = parts_matcher.captures(conn_str) {
        let scheme = parts.get(2).map(|m| m.as_str().to_string());

        let hosts = if let Some(hosts) = parts.get(7) {
            let mut addresses = vec![];
            for host_info in host_matcher.captures_iter(hosts.as_str()) {
                let mut address = ConnSpecAddress {
                    host: host_info[1].to_string(),
                    port: None,
                };

                if let Some(port) = host_info.get(5) {
                    address.port = Some(
                        port.as_str()
                            .parse()
                            .map_err(|e| ErrorKind::Parse(format!("failed to parse port: {e}")))?,
                    );
                }

                addresses.push(address);
            }
            addresses
        } else {
            vec![]
        };

        let options = if let Some(options) = parts.get(11) {
            form_urlencoded::parse(options.as_str().as_bytes())
                .into_owned()
                .fold(
                    HashMap::new(),
                    |mut acc: HashMap<String, Vec<String>>, (k, v)| {
                        acc.entry(k).or_default().push(v);
                        acc
                    },
                )
        } else {
            HashMap::default()
        };

        return Ok(ConnSpec {
            scheme,
            hosts,
            options,
        });
    }

    Ok(ConnSpec::default())
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResolvedConnSpec {
    pub use_ssl: bool,
    pub memd_hosts: Vec<Address>,
    pub http_hosts: Vec<Address>,
    pub couchbase2_host: Option<Address>,
    pub srv_record: Option<SrvRecord>,
    pub options: HashMap<String, Vec<String>>,
    /// Why a DNS SRV lookup failed, when one was attempted and the hosts in the connection string
    /// were used instead. Purposefully returned rather than logged here, so we can leave
    /// logging details to the caller.
    pub srv_lookup_error: Option<String>,
}

/// `(default_port, has_explicit_scheme, use_ssl)`, or `None` for `couchbase2`.
fn memd_scheme(conn_spec: &ConnSpec) -> error::Result<Option<(u16, bool, bool)>> {
    Ok(Some(match conn_spec.scheme.as_deref() {
        Some("couchbase") => (DEFAULT_MEMD_PORT, true, false),
        Some("couchbases") => (DEFAULT_SSL_MEMD_PORT, true, true),
        Some("couchbase2") => return Ok(None),
        Some("") | None => (DEFAULT_MEMD_PORT, false, false),
        Some(_) => {
            return Err(ErrorKind::InvalidArgument {
                msg: "unrecognized scheme".to_string(),
                arg: "scheme".to_string(),
            }
            .into());
        }
    }))
}

#[cfg(feature = "dns-srv")]
pub async fn resolve(
    conn_spec: ConnSpec,
    dns_config: impl Into<Option<DnsConfig>>,
) -> error::Result<ResolvedConnSpec> {
    resolve_detailed(conn_spec, dns_config)
        .await
        .map(|resolution| resolution.spec)
}

#[cfg(not(feature = "dns-srv"))]
pub async fn resolve(conn_spec: ConnSpec) -> error::Result<ResolvedConnSpec> {
    resolve_detailed(conn_spec)
        .await
        .map(|resolution| resolution.spec)
}

/// As [`resolve`], also returning what the DNS SRV step did.
#[cfg(feature = "dns-srv")]
pub async fn resolve_detailed(
    conn_spec: ConnSpec,
    dns_config: impl Into<Option<DnsConfig>>,
) -> error::Result<Resolution> {
    let Some((default_port, has_explicit_scheme, use_ssl)) = memd_scheme(&conn_spec)? else {
        let srv = skipped(&conn_spec);
        return Ok(Resolution {
            spec: handle_couchbase2_scheme(conn_spec)?,
            srv,
        });
    };

    let srv_record = match conn_spec.srv_eligibility() {
        Ok(srv_record) => srv_record,
        Err(reason) => {
            return Ok(Resolution {
                spec: resolve_without_srv(conn_spec, default_port, has_explicit_scheme, use_ssl)?,
                srv: SrvResolution::Skipped(reason),
            });
        }
    };

    let lookup = lookup_srv(&srv_record, dns_config.into()).await;
    // RFC 2782: a single target of "." means the service is decidedly not available, so abort
    // rather than fall back to the host.
    if let [target] = lookup.targets.as_slice() {
        if target.host.trim_end_matches('.').is_empty() {
            return Err(ErrorKind::InvalidArgument {
                msg: format!(
                    "DNS SRV record {} says the Couchbase service is not available (target \".\")",
                    lookup.record_name
                ),
                arg: "connection string".to_string(),
            }
            .into());
        }
    }
    if lookup.outcome == SrvLookupOutcome::Found {
        return Ok(Resolution {
            spec: ResolvedConnSpec {
                use_ssl,
                memd_hosts: lookup.targets.clone(),
                http_hosts: vec![],
                couchbase2_host: None,
                srv_record: Some(srv_record),
                options: conn_spec.options,
                srv_lookup_error: None,
            },
            srv: SrvResolution::Attempted(lookup),
        });
    }

    let mut spec = resolve_without_srv(conn_spec, default_port, has_explicit_scheme, use_ssl)?;
    spec.srv_lookup_error = Some(match (&lookup.error, &lookup.reason) {
        (Some(error), _) => error.to_string(),
        (None, Some(reason)) => reason.clone(),
        (None, None) => lookup.outcome.to_string(),
    });
    Ok(Resolution {
        spec,
        srv: SrvResolution::Attempted(lookup),
    })
}

/// As [`resolve`], also returning what the DNS SRV step did.
#[cfg(not(feature = "dns-srv"))]
pub async fn resolve_detailed(conn_spec: ConnSpec) -> error::Result<Resolution> {
    let srv = skipped(&conn_spec);
    let spec = match memd_scheme(&conn_spec)? {
        None => handle_couchbase2_scheme(conn_spec)?,
        Some((default_port, has_explicit_scheme, use_ssl)) => {
            resolve_without_srv(conn_spec, default_port, has_explicit_scheme, use_ssl)?
        }
    };
    Ok(Resolution { spec, srv })
}

fn skipped(conn_spec: &ConnSpec) -> SrvResolution {
    SrvResolution::Skipped(
        conn_spec
            .srv_eligibility()
            .err()
            .unwrap_or(SrvSkipReason::Disabled),
    )
}

fn resolve_without_srv(
    conn_spec: ConnSpec,
    default_port: u16,
    has_explicit_scheme: bool,
    use_ssl: bool,
) -> error::Result<ResolvedConnSpec> {
    if conn_spec.hosts.is_empty() {
        let (memd_port, http_port) = if use_ssl {
            (DEFAULT_SSL_MEMD_PORT, DEFAULT_LEGACY_HTTPS_PORT)
        } else {
            (DEFAULT_MEMD_PORT, DEFAULT_LEGACY_HTTP_PORT)
        };

        return Ok(ResolvedConnSpec {
            use_ssl,
            memd_hosts: vec![Address {
                host: "127.0.0.1".to_string(),
                port: memd_port,
            }],
            http_hosts: vec![Address {
                host: "127.0.0.1".to_string(),
                port: http_port,
            }],
            couchbase2_host: None,
            srv_record: None,
            options: conn_spec.options,
            srv_lookup_error: None,
        });
    }

    let mut memd_hosts = vec![];
    let mut http_hosts = vec![];
    for address in conn_spec.hosts {
        if let Some(port) = &address.port {
            if *port == DEFAULT_LEGACY_HTTP_PORT {
                return Err(ErrorKind::InvalidArgument{msg: "couchbase://host:8091 not supported for couchbase:// scheme. Use couchbase://host".to_string(), arg: "port".to_string()}.into());
            }

            if !has_explicit_scheme && address.port != Some(default_port) {
                return Err(ErrorKind::InvalidArgument {
                    msg: "ambiguous port without scheme".to_string(),
                    arg: "port".to_string(),
                }
                .into());
            }

            memd_hosts.push(Address {
                host: address.host,
                port: *port,
            });
        } else {
            let (memd_port, http_port) = if use_ssl {
                (DEFAULT_SSL_MEMD_PORT, DEFAULT_LEGACY_HTTPS_PORT)
            } else {
                (DEFAULT_MEMD_PORT, DEFAULT_LEGACY_HTTP_PORT)
            };

            memd_hosts.push(Address {
                host: address.host.clone(),
                port: memd_port,
            });

            http_hosts.push(Address {
                host: address.host,
                port: http_port,
            });
        }
    }

    Ok(ResolvedConnSpec {
        use_ssl,
        memd_hosts,
        http_hosts,
        couchbase2_host: None,
        srv_record: None,
        options: conn_spec.options,
        srv_lookup_error: None,
    })
}

fn handle_couchbase2_scheme(conn_spec: ConnSpec) -> error::Result<ResolvedConnSpec> {
    if conn_spec.hosts.len() > 1 {
        return Err(ErrorKind::InvalidArgument {
            msg: "couchbase2 scheme can only be used with a single host".to_string(),
            arg: "scheme".to_string(),
        }
        .into());
    }

    let host = if conn_spec.hosts.is_empty() {
        Address {
            host: "127.0.0.1".to_string(),
            port: DEFAULT_COUCHBASE2_PORT,
        }
    } else {
        let address = conn_spec.hosts[0].clone();
        if let Some(port) = &address.port {
            Address {
                host: address.host,
                port: *port,
            }
        } else {
            Address {
                host: address.host,
                port: DEFAULT_COUCHBASE2_PORT,
            }
        }
    };

    Ok(ResolvedConnSpec {
        use_ssl: true,
        memd_hosts: vec![],
        http_hosts: vec![],
        couchbase2_host: Some(host),
        srv_record: None,
        options: conn_spec.options,
        srv_lookup_error: None,
    })
}

#[cfg(feature = "dns-srv")]
async fn lookup_srv(srv_record: &SrvRecord, dns_config: Option<DnsConfig>) -> SrvLookup {
    let record_name = srv_record.name();
    let start = Instant::now();
    let result = query_srv(&record_name, dns_config).await;
    srv_lookup_from_result(
        srv_record.host.clone(),
        record_name,
        result,
        start.elapsed(),
    )
}

#[cfg(feature = "dns-srv")]
async fn query_srv(name: &str, dns_config: Option<DnsConfig>) -> error::Result<Vec<Address>> {
    let (resolver_config, resolver_opts) = match dns_config {
        Some(dns) => {
            let mut ns_config = NameServerConfig::udp_and_tcp(dns.namespace.ip());
            for conn in &mut ns_config.connections {
                conn.port = dns.namespace.port();
            }

            let config = ResolverConfig::from_name_servers(vec![ns_config]);

            let mut opts = ResolverOpts::default();
            if let Some(timeout) = dns.timeout {
                opts.timeout = timeout;
            }

            (config, opts)
        }
        None => read_system_conf().map_err(|e| ErrorKind::Io(io::Error::other(e.to_string())))?,
    };

    let resolver =
        TokioResolver::builder_with_config(resolver_config, TokioRuntimeProvider::default())
            .with_options(resolver_opts)
            .build()
            .map_err(ErrorKind::Resolve)?;

    let response = resolver.srv_lookup(name).await?;

    let mut addresses = vec![];
    for record in response.answers() {
        if let RData::SRV(srv) = &record.data {
            addresses.push(Address {
                host: srv.target.to_string(),
                port: srv.port,
            });
        }
    }

    Ok(addresses)
}

#[cfg(feature = "dns-srv")]
fn srv_lookup_from_result(
    host: String,
    record_name: String,
    result: error::Result<Vec<Address>>,
    duration: Duration,
) -> SrvLookup {
    let mut lookup = SrvLookup {
        host,
        record_name,
        outcome: SrvLookupOutcome::NoRecord,
        reason: None,
        duration,
        targets: vec![],
        error: None,
    };
    match result {
        Ok(targets) if targets.is_empty() => lookup.reason = Some(NO_SRV_RECORDS.to_string()),
        Ok(targets) => {
            lookup.outcome = SrvLookupOutcome::Found;
            lookup.targets = targets;
        }
        Err(e) => {
            (lookup.outcome, lookup.reason) = match e.kind() {
                ErrorKind::Resolve(net) => classify_net_error(net),
                _ => (SrvLookupOutcome::Error, None),
            };
            lookup.error = Some(e);
        }
    }
    lookup
}

#[cfg(feature = "dns-srv")]
const NO_SRV_RECORDS: &str = "no SRV records";

#[cfg(feature = "dns-srv")]
fn classify_net_error(error: &NetError) -> (SrvLookupOutcome, Option<String>) {
    match error {
        NetError::Dns(DnsError::NoRecordsFound(no_records)) => {
            let reason = if no_records.response_code == ResponseCode::NXDomain {
                "NXDOMAIN"
            } else {
                NO_SRV_RECORDS
            };
            (SrvLookupOutcome::NoRecord, Some(reason.to_string()))
        }
        NetError::Dns(DnsError::ResponseCode(code)) => {
            // Debug gives the names `dig` shows: ServFail -> SERVFAIL, NXDomain -> NXDOMAIN.
            let name = format!("{code:?}").to_ascii_uppercase();
            (SrvLookupOutcome::Error, Some(name))
        }
        NetError::Timeout => (SrvLookupOutcome::Timeout, None),
        NetError::Io(io) if io.kind() == io::ErrorKind::TimedOut => {
            (SrvLookupOutcome::Timeout, None)
        }
        _ => (SrvLookupOutcome::Error, None),
    }
}

fn host_is_ip_address(host: &str) -> bool {
    host.starts_with('[') || host.parse::<std::net::IpAddr>().is_ok()
}

#[cfg(test)]
mod test {
    use crate::{
        parse, resolve, Address, ConnSpec, ConnSpecAddress, ResolvedConnSpec,
        DEFAULT_COUCHBASE2_PORT, DEFAULT_MEMD_PORT, DEFAULT_SSL_MEMD_PORT,
    };
    use std::collections::HashMap;

    fn parse_or_die(conn_str: &str) -> ConnSpec {
        parse(conn_str).unwrap_or_else(|e| panic!("Failed to parse {conn_str}: {e:?}"))
    }

    async fn resolve_or_die(conn_spec: ConnSpec) -> ResolvedConnSpec {
        #[cfg(feature = "dns-srv")]
        let result = resolve(conn_spec.clone(), None)
            .await
            .unwrap_or_else(|e| panic!("Failed to resolve {conn_spec:?}: {e:?}"));
        #[cfg(not(feature = "dns-srv"))]
        let result = resolve(conn_spec.clone())
            .await
            .unwrap_or_else(|e| panic!("Failed to resolve {conn_spec:?}: {e:?}"));
        result
    }

    async fn resolve_is_err(conn_spec: ConnSpec) -> bool {
        #[cfg(feature = "dns-srv")]
        return resolve(conn_spec, None).await.is_err();
        #[cfg(not(feature = "dns-srv"))]
        return resolve(conn_spec).await.is_err();
    }

    fn check_address_parsing(
        conn_str: &str,
        cs: &ConnSpec,
        expected_spec: &ConnSpec,
        check_str: bool,
    ) {
        if check_str && cs.to_string() != conn_str {
            panic!("ConnStr round-trip should match. {cs} != {conn_str}");
        }

        assert_eq!(cs.scheme, expected_spec.scheme, "Parsed incorrect scheme");
        assert_eq!(
            cs.hosts.len(),
            expected_spec.hosts.len(),
            "Some addresses were not parsed"
        );

        for (cs_addr, expected_addr) in cs.hosts.iter().zip(expected_spec.hosts.iter()) {
            assert_eq!(cs_addr.host, expected_addr.host, "Parsed incorrect host");
            assert_eq!(cs_addr.port, expected_addr.port, "Parsed incorrect port");
        }
    }

    fn check_option_parsing(cs: &ConnSpec, expected_spec: &ConnSpec) {
        assert_eq!(
            cs.options.len(),
            expected_spec.options.len(),
            "Some options were not parsed"
        );

        for (key, opts) in &cs.options {
            let expected_opts = expected_spec
                .options
                .get(key)
                .expect("Missing expected option");
            assert_eq!(
                opts.len(),
                expected_opts.len(),
                "Some option values were not parsed"
            );

            for (opt, expected_opt) in opts.iter().zip(expected_opts.iter()) {
                assert_eq!(opt, expected_opt, "Parsed incorrect option value");
            }
        }
    }

    async fn check_default_spec(
        conn_str: &str,
        expected_spec: ConnSpec,
        expect_memd_hosts: Vec<Address>,
        use_ssl: bool,
        check_hosts: bool,
        check_str: bool,
    ) {
        let cs = parse_or_die(conn_str);

        check_address_parsing(conn_str, &cs, &expected_spec, check_str);
        check_option_parsing(&cs, &expected_spec);

        let rcs = resolve_or_die(cs).await;

        assert_eq!(rcs.use_ssl, use_ssl, "Did not correctly mark SSL");

        if check_hosts {
            assert_eq!(
                rcs.memd_hosts.len(),
                expect_memd_hosts.len(),
                "Some memd hosts were missing"
            );
            for (host, expect_host) in rcs.memd_hosts.iter().zip(expect_memd_hosts.iter()) {
                assert_eq!(host.host, expect_host.host, "Resolved incorrect memd host");
                assert_eq!(host.port, expect_host.port, "Resolved incorrect memd port");
            }
        }
    }

    async fn check_couchbase2_server_spec(
        conn_str: &str,
        expected_spec: ConnSpec,
        expect_address: Address,
    ) {
        let cs = parse_or_die(conn_str);

        check_address_parsing(conn_str, &cs, &expected_spec, true);
        check_option_parsing(&cs, &expected_spec);

        let rcs = resolve_or_die(cs).await;

        assert!(rcs.couchbase2_host.is_some(), "Couchbase2 host was missing");
        let couchbase2_host = rcs.couchbase2_host.unwrap();
        assert_eq!(
            couchbase2_host.host, expect_address.host,
            "Resolved incorrect couchbase2 host"
        );
        assert_eq!(
            couchbase2_host.port, expect_address.port,
            "Resolved incorrect couchbase2 port"
        );
    }

    #[tokio::test]
    async fn test_parse_basic() {
        check_default_spec(
            "couchbase://1.2.3.4",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                hosts: vec![ConnSpecAddress {
                    host: "1.2.3.4".to_string(),
                    port: None,
                }],
                ..Default::default()
            },
            vec![Address {
                host: "1.2.3.4".to_string(),
                port: DEFAULT_MEMD_PORT,
            }],
            false,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbase://[2001:4860:4860::8888]",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                hosts: vec![ConnSpecAddress {
                    host: "[2001:4860:4860::8888]".to_string(),
                    port: None,
                }],
                ..Default::default()
            },
            vec![Address {
                host: "[2001:4860:4860::8888]".to_string(),
                port: DEFAULT_MEMD_PORT,
            }],
            false,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbase://",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                ..Default::default()
            },
            vec![Address {
                host: "127.0.0.1".to_string(),
                port: DEFAULT_MEMD_PORT,
            }],
            false,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbase://?",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                ..Default::default()
            },
            vec![Address {
                host: "127.0.0.1".to_string(),
                port: DEFAULT_MEMD_PORT,
            }],
            false,
            true,
            false,
        )
        .await;

        check_default_spec(
            "1.2.3.4",
            ConnSpec {
                hosts: vec![ConnSpecAddress {
                    host: "1.2.3.4".to_string(),
                    port: None,
                }],
                ..Default::default()
            },
            vec![Address {
                host: "1.2.3.4".to_string(),
                port: DEFAULT_MEMD_PORT,
            }],
            false,
            true,
            true,
        )
        .await;

        check_default_spec(
            "[2001:4860:4860::8888]",
            ConnSpec {
                hosts: vec![ConnSpecAddress {
                    host: "[2001:4860:4860::8888]".to_string(),
                    port: None,
                }],
                ..Default::default()
            },
            vec![Address {
                host: "[2001:4860:4860::8888]".to_string(),
                port: DEFAULT_MEMD_PORT,
            }],
            false,
            true,
            true,
        )
        .await;

        let cs = parse_or_die("1.2.3.4:8091");
        assert!(resolve_is_err(cs).await, "Expected error with http port");

        let cs = parse_or_die("1.2.3.4:999");
        assert!(
            resolve_is_err(cs).await,
            "Expected error with non-default port without scheme"
        );
    }

    #[test]
    fn options_render_sorted_and_encoded() {
        let spec = parse("couchbase://h?c=3&a=1&b=x%26y&a=2").unwrap();
        assert_eq!(spec.to_string(), "couchbase://h?a=1&a=2&b=x%26y&c=3");
        // The rendering parses back to the same options.
        assert_eq!(parse(spec.to_string()).unwrap(), spec);
    }

    #[test]
    fn userinfo_is_dropped_up_to_the_last_at() {
        for conn_str in [
            "couchbase://user:p@ss@cb.example.com",
            "couchbase://user:p:a@s@s@cb.example.com/bucket?a=1",
            "couchbase://user@example.com:secret@cb.example.com",
            "couchbase://user:secret@cb.example.com",
        ] {
            let spec = parse(conn_str).unwrap();
            let hosts: Vec<&str> = spec.hosts().iter().map(|h| h.host()).collect();
            assert_eq!(hosts, vec!["cb.example.com"], "{conn_str}");
            let rendered = spec.to_string();
            assert!(
                rendered.starts_with("couchbase://cb.example.com"),
                "{rendered}"
            );
            assert!(!rendered.contains('@'), "{rendered}");
        }
    }

    #[tokio::test]
    async fn test_parse_hosts() {
        check_default_spec(
            "couchbase://foo.com,bar.com,baz.com",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                hosts: vec![
                    ConnSpecAddress {
                        host: "foo.com".to_string(),
                        port: None,
                    },
                    ConnSpecAddress {
                        host: "bar.com".to_string(),
                        port: None,
                    },
                    ConnSpecAddress {
                        host: "baz.com".to_string(),
                        port: None,
                    },
                ],
                ..Default::default()
            },
            vec![
                Address {
                    host: "foo.com".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
                Address {
                    host: "bar.com".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
                Address {
                    host: "baz.com".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
            ],
            false,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbase://[2001:4860:4860::8822],[2001:4860:4860::8833]:888",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                hosts: vec![
                    ConnSpecAddress {
                        host: "[2001:4860:4860::8822]".to_string(),
                        port: None,
                    },
                    ConnSpecAddress {
                        host: "[2001:4860:4860::8833]".to_string(),
                        port: Some(888),
                    },
                ],
                ..Default::default()
            },
            vec![
                Address {
                    host: "[2001:4860:4860::8822]".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
                Address {
                    host: "[2001:4860:4860::8833]".to_string(),
                    port: 888,
                },
            ],
            false,
            true,
            true,
        )
        .await;

        let cs = parse_or_die("couchbase://foo.com:8091");
        assert!(
            resolve_is_err(cs).await,
            "Expected error for couchbase://XXX:8091"
        );

        check_default_spec(
            "couchbase://foo.com:4444",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                hosts: vec![ConnSpecAddress {
                    host: "foo.com".to_string(),
                    port: Some(4444),
                }],
                ..Default::default()
            },
            vec![Address {
                host: "foo.com".to_string(),
                port: 4444,
            }],
            false,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbases://foo.com:4444",
            ConnSpec {
                scheme: Some("couchbases".to_string()),
                hosts: vec![ConnSpecAddress {
                    host: "foo.com".to_string(),
                    port: Some(4444),
                }],
                ..Default::default()
            },
            vec![Address {
                host: "foo.com".to_string(),
                port: 4444,
            }],
            true,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbases://",
            ConnSpec {
                scheme: Some("couchbases".to_string()),
                ..Default::default()
            },
            vec![Address {
                host: "127.0.0.1".to_string(),
                port: DEFAULT_SSL_MEMD_PORT,
            }],
            true,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbase://foo.com,bar.com:4444",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                hosts: vec![
                    ConnSpecAddress {
                        host: "foo.com".to_string(),
                        port: None,
                    },
                    ConnSpecAddress {
                        host: "bar.com".to_string(),
                        port: Some(4444),
                    },
                ],
                ..Default::default()
            },
            vec![
                Address {
                    host: "foo.com".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
                Address {
                    host: "bar.com".to_string(),
                    port: 4444,
                },
            ],
            false,
            true,
            true,
        )
        .await;

        check_default_spec(
            "couchbase://foo.com;bar.com;baz.com",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                hosts: vec![
                    ConnSpecAddress {
                        host: "foo.com".to_string(),
                        port: None,
                    },
                    ConnSpecAddress {
                        host: "bar.com".to_string(),
                        port: None,
                    },
                    ConnSpecAddress {
                        host: "baz.com".to_string(),
                        port: None,
                    },
                ],
                ..Default::default()
            },
            vec![
                Address {
                    host: "foo.com".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
                Address {
                    host: "bar.com".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
                Address {
                    host: "baz.com".to_string(),
                    port: DEFAULT_MEMD_PORT,
                },
            ],
            false,
            true,
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn test_options_passthrough() {
        check_default_spec(
            "couchbase:///?foo=bar",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                options: {
                    let mut map = HashMap::new();
                    map.insert("foo".to_string(), vec!["bar".to_string()]);
                    map
                },
                ..Default::default()
            },
            vec![],
            false,
            false,
            false,
        )
        .await;

        check_default_spec(
            "couchbase://?foo=bar",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                options: {
                    let mut map = HashMap::new();
                    map.insert("foo".to_string(), vec!["bar".to_string()]);
                    map
                },
                ..Default::default()
            },
            vec![],
            false,
            false,
            true,
        )
        .await;

        check_default_spec(
            "couchbase://?foo=fooval&bar=barval",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                options: {
                    let mut map = HashMap::new();
                    map.insert("foo".to_string(), vec!["fooval".to_string()]);
                    map.insert("bar".to_string(), vec!["barval".to_string()]);
                    map
                },
                ..Default::default()
            },
            vec![],
            false,
            false,
            false,
        )
        .await;

        check_default_spec(
            "couchbase://?foo=fooval&bar=barval&",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                options: {
                    let mut map = HashMap::new();
                    map.insert("foo".to_string(), vec!["fooval".to_string()]);
                    map.insert("bar".to_string(), vec!["barval".to_string()]);
                    map
                },
                ..Default::default()
            },
            vec![],
            false,
            false,
            false,
        )
        .await;

        check_default_spec(
            "couchbase://?foo=val1&foo=val2&",
            ConnSpec {
                scheme: Some("couchbase".to_string()),
                options: {
                    let mut map = HashMap::new();
                    map.insert(
                        "foo".to_string(),
                        vec!["val1".to_string(), "val2".to_string()],
                    );
                    map
                },
                ..Default::default()
            },
            vec![],
            false,
            false,
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn test_parse_couchbase2() {
        check_couchbase2_server_spec(
            "couchbase2://1.2.3.4",
            ConnSpec {
                scheme: Some("couchbase2".to_string()),
                hosts: vec![ConnSpecAddress {
                    host: "1.2.3.4".to_string(),
                    port: None,
                }],
                ..Default::default()
            },
            Address {
                host: "1.2.3.4".to_string(),
                port: DEFAULT_COUCHBASE2_PORT,
            },
        )
        .await;

        check_couchbase2_server_spec(
            "couchbase2://",
            ConnSpec {
                scheme: Some("couchbase2".to_string()),
                ..Default::default()
            },
            Address {
                host: "127.0.0.1".to_string(),
                port: DEFAULT_COUCHBASE2_PORT,
            },
        )
        .await;

        check_couchbase2_server_spec(
            "couchbase2://1.2.3.4:1234",
            ConnSpec {
                scheme: Some("couchbase2".to_string()),
                hosts: vec![ConnSpecAddress {
                    host: "1.2.3.4".to_string(),
                    port: Some(1234),
                }],
                ..Default::default()
            },
            Address {
                host: "1.2.3.4".to_string(),
                port: 1234,
            },
        )
        .await;

        check_couchbase2_server_spec(
            "couchbase2://1.2.3.4:18098",
            ConnSpec {
                scheme: Some("couchbase2".to_string()),
                hosts: vec![ConnSpecAddress {
                    host: "1.2.3.4".to_string(),
                    port: Some(18098),
                }],
                ..Default::default()
            },
            Address {
                host: "1.2.3.4".to_string(),
                port: DEFAULT_COUCHBASE2_PORT,
            },
        )
        .await;
    }

    #[test]
    fn srv_eligibility_reasons() {
        use crate::SrvSkipReason;
        let cases = [
            ("cb.example.com", Err(SrvSkipReason::NoScheme)),
            (
                "couchbase2://cb.example.com",
                Err(SrvSkipReason::Scheme("couchbase2".into())),
            ),
            ("couchbase://", Err(SrvSkipReason::NoHosts)),
            (
                "couchbase://a.example.com,b.example.com",
                Err(SrvSkipReason::MultipleHosts(2)),
            ),
            (
                "couchbase://cb.example.com:11210",
                Err(SrvSkipReason::PortGiven),
            ),
            ("couchbases://10.0.0.1", Err(SrvSkipReason::IpAddress)),
            ("couchbases://[::1]", Err(SrvSkipReason::IpAddress)),
            (
                "couchbases://cb.example.com",
                Ok("_couchbases._tcp.cb.example.com"),
            ),
            (
                "couchbase://cb.example.com",
                Ok("_couchbase._tcp.cb.example.com"),
            ),
            (
                "couchbase://_couchbases._tcp.cb.example.com",
                Err(SrvSkipReason::SchemeMismatch {
                    scheme: "couchbase".into(),
                    host: "_couchbases._tcp.cb.example.com".into(),
                }),
            ),
            (
                "couchbases://_Couchbase._tcp.cb.example.com",
                Err(SrvSkipReason::SchemeMismatch {
                    scheme: "couchbases".into(),
                    host: "_Couchbase._tcp.cb.example.com".into(),
                }),
            ),
        ];
        for (conn_str, expected) in cases {
            let got = parse_or_die(conn_str).srv_eligibility().map(|r| r.name());
            assert_eq!(got, expected.map(String::from), "{conn_str}");
        }
    }

    #[test]
    fn a_host_that_is_a_record_name_is_queried_as_given() {
        for conn_str in [
            "couchbases://_couchbases._tcp.cb.example.com",
            "couchbase://_couchbase._tcp.cb.example.com",
            "couchbases://_COUCHBASES._TCP.cb.example.com",
        ] {
            let spec = parse_or_die(conn_str);
            let host = spec.hosts()[0].host().to_string();
            assert_eq!(spec.srv_eligibility().unwrap().name(), host, "{conn_str}");
        }
        assert!(crate::host_is_srv_record_name(
            "_couchbase._tcp.x.example.com"
        ));
        assert!(!crate::host_is_srv_record_name(
            "couchbase._tcp.x.example.com"
        ));
        assert!(!crate::host_is_srv_record_name(
            "_couchbases._udp.x.example.com"
        ));
    }

    #[cfg(not(feature = "dns-srv"))]
    #[tokio::test]
    async fn without_the_feature_a_qualifying_string_is_reported_disabled() {
        use crate::{resolve_detailed, SrvResolution, SrvSkipReason};
        let resolution = resolve_detailed(parse_or_die("couchbases://cb.example.com"))
            .await
            .unwrap();
        assert!(matches!(
            resolution.srv,
            SrvResolution::Skipped(SrvSkipReason::Disabled)
        ));
        let resolution = resolve_detailed(parse_or_die("couchbases://a,b"))
            .await
            .unwrap();
        assert!(matches!(
            resolution.srv,
            SrvResolution::Skipped(SrvSkipReason::MultipleHosts(2))
        ));
    }

    #[cfg(feature = "dns-srv")]
    mod srv_outcomes {
        use super::parse_or_die;
        use crate::error::{Error, ErrorKind};
        use crate::{
            classify_net_error, resolve_detailed, srv_lookup_from_result, Address, DnsConfig,
            SrvLookup, SrvLookupOutcome, SrvResolution, SrvSkipReason, DEFAULT_MEMD_PORT,
        };
        use hickory_resolver::net::{DnsError, NetError, NoRecords};
        use hickory_resolver::proto::op::{Message, OpCode, Query, ResponseCode};
        use hickory_resolver::proto::rr::rdata::SRV;
        use hickory_resolver::proto::rr::{Name, RData, Record, RecordType};
        use hickory_resolver::proto::serialize::binary::BinEncodable;
        use std::io;
        use std::net::SocketAddr;
        use std::str::FromStr;
        use std::sync::{Arc, Mutex};
        use std::time::Duration;
        use tokio::net::UdpSocket;

        fn no_records(code: ResponseCode) -> NetError {
            let query = Query::query(
                Name::from_str("_couchbase._tcp.db.example.com.").unwrap(),
                RecordType::SRV,
            );
            NetError::Dns(DnsError::NoRecordsFound(NoRecords::new(query, code)))
        }

        #[test]
        fn net_errors_map_to_outcomes() {
            let cases: Vec<(NetError, SrvLookupOutcome, Option<&str>)> = vec![
                (
                    no_records(ResponseCode::NXDomain),
                    SrvLookupOutcome::NoRecord,
                    Some("NXDOMAIN"),
                ),
                (
                    no_records(ResponseCode::NoError),
                    SrvLookupOutcome::NoRecord,
                    Some("no SRV records"),
                ),
                (
                    NetError::Dns(DnsError::ResponseCode(ResponseCode::ServFail)),
                    SrvLookupOutcome::Error,
                    Some("SERVFAIL"),
                ),
                (
                    NetError::Dns(DnsError::ResponseCode(ResponseCode::Refused)),
                    SrvLookupOutcome::Error,
                    Some("REFUSED"),
                ),
                (NetError::Timeout, SrvLookupOutcome::Timeout, None),
                (
                    NetError::Io(Arc::new(io::Error::from(io::ErrorKind::TimedOut))),
                    SrvLookupOutcome::Timeout,
                    None,
                ),
                (
                    NetError::Io(Arc::new(io::Error::from(io::ErrorKind::ConnectionRefused))),
                    SrvLookupOutcome::Error,
                    None,
                ),
                (NetError::NoConnections, SrvLookupOutcome::Error, None),
                (NetError::Busy, SrvLookupOutcome::Error, None),
            ];
            for (error, outcome, reason) in cases {
                let got = classify_net_error(&error);
                assert_eq!(got, (outcome, reason.map(String::from)), "{error:?}");
            }
        }

        fn from_result(result: crate::error::Result<Vec<Address>>) -> SrvLookup {
            srv_lookup_from_result(
                "db.example.com".into(),
                "_couchbase._tcp.db.example.com".into(),
                result,
                Duration::from_millis(4),
            )
        }

        #[test]
        fn an_empty_answer_is_no_record() {
            let lookup = from_result(Ok(vec![]));
            assert_eq!(lookup.outcome, SrvLookupOutcome::NoRecord);
            assert_eq!(lookup.reason.as_deref(), Some("no SRV records"));
            assert!(lookup.error.is_none());
        }

        #[tokio::test]
        async fn a_dot_target_is_an_error() {
            let (addr, _) = mock_dns(ResponseCode::NoError, vec![(".", 0)]).await;
            let error = resolve_detailed(parse_or_die("couchbase://db.example.com"), dns(addr))
                .await
                .unwrap_err();
            match error.kind() {
                ErrorKind::InvalidArgument { msg, .. } => assert!(
                    msg.contains("_couchbase._tcp.db.example.com") && msg.contains("not available"),
                    "{msg}"
                ),
                other => panic!("{other:?}"),
            }
        }

        #[test]
        fn errors_keep_the_underlying_error() {
            let lookup = from_result(Err(Error::from(NetError::Timeout)));
            assert_eq!(lookup.outcome, SrvLookupOutcome::Timeout);
            assert_eq!(
                lookup.error.unwrap().to_string(),
                "Resolve error: request timed out"
            );

            let lookup = from_result(Err(Error::from(io::Error::other("no resolv.conf"))));
            assert_eq!(lookup.outcome, SrvLookupOutcome::Error);
            assert!(matches!(lookup.error.unwrap().kind(), ErrorKind::Io(_)));
        }

        /// Answers every query with `rcode` and an SRV record per target, and records the names
        /// queried.
        async fn mock_dns(
            rcode: ResponseCode,
            targets: Vec<(&'static str, u16)>,
        ) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = socket.local_addr().unwrap();
            let queried = Arc::new(Mutex::new(vec![]));
            let names = queried.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                while let Ok((len, client)) = socket.recv_from(&mut buf).await {
                    let request = Message::from_vec(&buf[..len]).unwrap();
                    let query = request.queries[0].clone();
                    names.lock().unwrap().push(query.name().to_string());
                    let mut response = Message::error_msg(request.id, OpCode::Query, rcode);
                    response.add_query(query.clone());
                    for (target, port) in &targets {
                        let srv = SRV::new(0, 0, *port, Name::from_str(target).unwrap());
                        response.add_answer(Record::from_rdata(
                            query.name().clone(),
                            60,
                            RData::SRV(srv),
                        ));
                    }
                    let _ = socket.send_to(&response.to_bytes().unwrap(), client).await;
                }
            });
            (addr, queried)
        }

        fn dns(namespace: SocketAddr) -> DnsConfig {
            DnsConfig {
                namespace,
                timeout: Some(Duration::from_secs(2)),
            }
        }

        fn attempted(srv: SrvResolution) -> SrvLookup {
            match srv {
                SrvResolution::Attempted(lookup) => lookup,
                other => panic!("expected a lookup, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn found_records_become_the_seed_nodes() {
            let (addr, queried) = mock_dns(
                ResponseCode::NoError,
                vec![("node1.example.com.", 11207), ("node2.example.com.", 11207)],
            )
            .await;
            let resolution =
                resolve_detailed(parse_or_die("couchbases://cb.example.com"), dns(addr))
                    .await
                    .unwrap();
            let lookup = attempted(resolution.srv);
            assert_eq!(lookup.outcome, SrvLookupOutcome::Found);
            assert_eq!(lookup.host, "cb.example.com");
            assert_eq!(lookup.record_name, "_couchbases._tcp.cb.example.com");
            assert_eq!(lookup.targets.len(), 2);
            assert_eq!(resolution.spec.memd_hosts, lookup.targets);
            assert!(resolution.spec.srv_record.is_some());
            assert_eq!(
                queried.lock().unwrap()[0],
                "_couchbases._tcp.cb.example.com."
            );
        }

        #[tokio::test]
        async fn nxdomain_is_no_record_and_falls_back() {
            let (addr, _) = mock_dns(ResponseCode::NXDomain, vec![]).await;
            let resolution =
                resolve_detailed(parse_or_die("couchbase://db.example.com"), dns(addr))
                    .await
                    .unwrap();
            assert_eq!(
                resolution.spec.memd_hosts,
                vec![Address {
                    host: "db.example.com".into(),
                    port: DEFAULT_MEMD_PORT
                }]
            );
            assert!(resolution.spec.srv_lookup_error.is_some());
            let lookup = attempted(resolution.srv);
            assert_eq!(lookup.outcome, SrvLookupOutcome::NoRecord);
            assert_eq!(lookup.reason.as_deref(), Some("NXDOMAIN"));
        }

        #[tokio::test]
        async fn servfail_is_an_error() {
            let (addr, _) = mock_dns(ResponseCode::ServFail, vec![]).await;
            let resolution =
                resolve_detailed(parse_or_die("couchbase://db.example.com"), dns(addr))
                    .await
                    .unwrap();
            let lookup = attempted(resolution.srv);
            assert_eq!(lookup.outcome, SrvLookupOutcome::Error, "{lookup:?}");
            assert_eq!(lookup.reason.as_deref(), Some("SERVFAIL"));
        }

        #[tokio::test]
        async fn no_answer_is_a_timeout() {
            // Bound but never read: every query goes unanswered.
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let dns_config = DnsConfig {
                namespace: socket.local_addr().unwrap(),
                timeout: Some(Duration::from_millis(100)),
            };
            let resolution =
                resolve_detailed(parse_or_die("couchbase://db.example.com"), dns_config)
                    .await
                    .unwrap();
            let lookup = attempted(resolution.srv);
            assert_eq!(lookup.outcome, SrvLookupOutcome::Timeout, "{lookup:?}");
            assert!(lookup.duration >= Duration::from_millis(100));
            drop(socket);
        }

        #[tokio::test]
        async fn couchbase2_is_not_looked_up() {
            let resolution = resolve_detailed(parse_or_die("couchbase2://cb.example.com"), None)
                .await
                .unwrap();
            assert!(matches!(
                resolution.srv,
                SrvResolution::Skipped(SrvSkipReason::Scheme(_))
            ));
            assert!(resolution.spec.couchbase2_host.is_some());
        }
    }
}
