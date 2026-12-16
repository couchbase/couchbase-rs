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

//! HTTP service connection lines (SDK-RFC 87).
//!
//! reqwest pools connections internally, so this uses the RFC's escape clause for platform HTTP
//! clients: no attempt, connected or closed lines, and no `closed` stats field. Connect failures
//! and unexpected disconnects are found from the errors of the requests that hit them, and
//! logged at WARN; the SDK can't tell here whether the node is still in the topology.
//!
//! Known limitation: reqwest doesn't say whether a request used a reused pooled connection. If
//! a server or load balancer closes an idle keep-alive connection just as a request is written
//! on it, hyper reports it as a disconnect (it only retries requests it hadn't started writing),
//! so it is logged at WARN, not at DEBUG as for idle closes. The short default idle pool
//! timeout keeps this rare.

use crate::connection_outcome::{
    for_each_in_chain, CompactDuration, ConnectFailureCategory, ConnectStage, ErrorChain,
};
use crate::log_redaction::{not_sensitive, system_data, user_data};
use crate::service_type::ServiceType;
use crate::stats::{ConnectionEvent, StatsCollector, StatsService};
use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};
use std::io;
use std::net::SocketAddr;
use std::time::Duration;
use tracing::warn;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HttpConnectionFailure {
    ConnectFailed {
        /// `None` when reqwest doesn't say which stage failed.
        stage: Option<ConnectStage>,
        category: ConnectFailureCategory,
    },
    /// Includes a TLS alert after the handshake (e.g. a TLS 1.3 server rejecting the client
    /// certificate).
    UnexpectedDisconnect,
}

/// `None` for errors that aren't connection failures. reqwest's connect timeout covers TCP and
/// TLS together, and native-tls can report a handshake failure as a plain `io::Error`, so over
/// HTTPS only a refusal (tcp) or a TLS error (tls) gives the stage.
pub(crate) fn classify(err: &reqwest::Error) -> Option<HttpConnectionFailure> {
    let chain = ErrorChain::of(err);
    if err.is_connect() {
        let https = err.url().is_some_and(|u| u.scheme() == "https");
        let stage = if chain.tls {
            Some(ConnectStage::Tls)
        } else if chain.refused || !https {
            Some(ConnectStage::Tcp)
        } else {
            None
        };
        let category = if chain.timed_out || err.is_timeout() {
            ConnectFailureCategory::ConnectTimeout
        } else if chain.refused {
            ConnectFailureCategory::ConnectionRefused
        } else if chain.tls {
            ConnectFailureCategory::TlsFailure
        } else {
            ConnectFailureCategory::Other
        };
        return Some(HttpConnectionFailure::ConnectFailed { stage, category });
    }

    if chain.tls || is_disconnect(err) {
        return Some(HttpConnectionFailure::UnexpectedDisconnect);
    }
    None
}

fn is_disconnect(err: &(dyn StdError + 'static)) -> bool {
    let mut disconnect = false;
    for_each_in_chain(err, |e| {
        if let Some(hyper_err) = e.downcast_ref::<hyper::Error>() {
            if hyper_err.is_incomplete_message() {
                disconnect = true;
            }
        }
        if let Some(io_err) = e.downcast_ref::<io::Error>() {
            if matches!(
                io_err.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            ) {
                disconnect = true;
            }
        }
    });
    disconnect
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HttpEndpoint {
    pub service: Option<ServiceType>,
    /// `host:port`: the resolved address where reqwest reports it, else from the URL.
    pub remote: String,
    pub tls: bool,
}

impl HttpEndpoint {
    #[cfg(test)]
    pub(crate) fn from_uri(service: Option<ServiceType>, uri: &str) -> Option<Self> {
        let url = reqwest::Url::parse(uri).ok()?;
        Self::from_url(service, &url)
    }

    /// Host and port only: the path can name buckets, indexes and users.
    pub(crate) fn from_url(service: Option<ServiceType>, url: &reqwest::Url) -> Option<Self> {
        let host = url.host()?;
        let remote = match url.port_or_known_default() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };
        Some(Self {
            service,
            remote,
            tls: url.scheme() == "https",
        })
    }

    pub(crate) fn with_remote_addr(mut self, addr: Option<SocketAddr>) -> Self {
        if let Some(addr) = addr {
            self.remote = addr.to_string();
        }
        self
    }

    /// The RFC 0067 service identifier, or `HTTP service` where the caller did not say.
    fn service_name(&self) -> &'static str {
        match &self.service {
            Some(s) if *s == ServiceType::QUERY => "query",
            Some(s) if *s == ServiceType::SEARCH => "search",
            Some(s) if *s == ServiceType::ANALYTICS => "analytics",
            Some(s) if *s == ServiceType::MGMT => "management",
            Some(s) if *s == ServiceType::EVENTING => "eventing",
            _ => "HTTP service",
        }
    }
}

/// The error's sources joined with `: `, skipping reqwest's top-level message, which carries
/// the full URL.
struct ErrorText<'a>(&'a reqwest::Error);

impl Display for ErrorText<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Some(source) = self.0.source() else {
            return write!(f, "{}", self.0);
        };
        let mut texts: Vec<String> = Vec::new();
        for_each_in_chain(source, |e| {
            let text = e.to_string();
            // Wrappers often repeat the message of the error they wrap.
            if texts.last() != Some(&text) {
                texts.push(text);
            }
        });
        f.write_str(&texts.join(": "))
    }
}

/// `Failed to connect to query 10.0.0.12:18093 (TLS) after 3.1ms, at stage tls: TlsFailure (...)`
pub(crate) struct HttpConnectFailed<'a> {
    pub endpoint: &'a HttpEndpoint,
    /// From the start of the request, so includes any wait for a pooled connection.
    pub elapsed: Option<Duration>,
    pub stage: Option<ConnectStage>,
    pub category: ConnectFailureCategory,
    pub error: &'a reqwest::Error,
}

impl Display for HttpConnectFailed<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Failed to connect to {} {} ({})",
            self.endpoint.service_name(),
            system_data(&self.endpoint.remote),
            if self.endpoint.tls { "TLS" } else { "no TLS" },
        )?;
        if let Some(elapsed) = self.elapsed {
            write!(f, " after {}", CompactDuration(elapsed))?;
        }
        if let Some(stage) = self.stage {
            write!(f, ", at stage {stage}")?;
        }
        write!(
            f,
            ": {} ({})",
            self.category,
            user_data(&ErrorText(self.error)),
        )
    }
}

/// `Query connection to 10.0.0.12:18093 disconnected unexpectedly with a request in flight: ...`
/// reqwest doesn't expose the connection, so there is no local address or uptime.
pub(crate) struct HttpDisconnected<'a> {
    pub endpoint: &'a HttpEndpoint,
    pub error: &'a reqwest::Error,
}

impl Display for HttpDisconnected<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let service = self.endpoint.service_name();
        let mut chars = service.chars();
        if let Some(first) = chars.next() {
            write!(f, "{}{}", first.to_ascii_uppercase(), chars.as_str())?;
        }
        write!(
            f,
            " connection to {} disconnected unexpectedly with a request in flight: {}",
            system_data(&self.endpoint.remote),
            user_data(&ErrorText(self.error)),
        )
    }
}

impl HttpConnectionFailure {
    pub(crate) fn stats_event(self) -> ConnectionEvent {
        match self {
            HttpConnectionFailure::ConnectFailed { category, .. } => {
                ConnectionEvent::ConnectFailed(category)
            }
            HttpConnectionFailure::UnexpectedDisconnect => ConnectionEvent::UnexpectedDisconnect,
        }
    }
}

/// Logs and counts a request error if it is a connection failure. The endpoint is built only
/// here, from the error's URL (the one that failed, after any redirects), so successful
/// requests pay nothing for it.
pub(crate) fn report_request_error(
    stats: Option<&StatsCollector>,
    service: Option<&ServiceType>,
    remote_addr: Option<SocketAddr>,
    elapsed: Option<Duration>,
    err: &reqwest::Error,
) {
    let Some(failure) = classify(err) else {
        return;
    };
    if let (Some(stats), Some(service)) = (
        stats,
        service.and_then(|s| StatsService::from_service_type(s.clone())),
    ) {
        stats.record_connection_event(service, failure.stats_event());
    }
    // Errors reading a body have no URL; only the disconnect line, which shows no TLS, can
    // come from one.
    let endpoint = match err
        .url()
        .and_then(|url| HttpEndpoint::from_url(service.cloned(), url))
    {
        Some(endpoint) => endpoint.with_remote_addr(remote_addr),
        None => match remote_addr {
            Some(addr) => HttpEndpoint {
                service: service.cloned(),
                remote: addr.to_string(),
                tls: false,
            },
            None => return,
        },
    };
    match failure {
        HttpConnectionFailure::ConnectFailed { stage, category } => {
            let line = HttpConnectFailed {
                endpoint: &endpoint,
                elapsed,
                stage,
                category,
                error: err,
            };
            warn!("{}", not_sensitive(&line));
        }
        HttpConnectionFailure::UnexpectedDisconnect => {
            let line = HttpDisconnected {
                endpoint: &endpoint,
                error: err,
            };
            warn!("{}", not_sensitive(&line));
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::httpx::client::{Client, ClientConfig, ReqwestClient};
    use crate::httpx::error::Result as HttpxResult;
    use crate::httpx::request::Request;
    use crate::httpx::response::Response;
    use crate::log_redaction::tests::ScopedLogRedaction;
    use crate::test_support::{at_level, capture_logs};
    use futures::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// A local port with nothing listening on it.
    pub(crate) async fn closed_port() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        addr
    }

    /// Accepts one connection, reads the request, writes `reply`, then closes.
    pub(crate) async fn serve_once(reply: &'static [u8]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(reply).await;
            let _ = sock.flush().await;
            drop(sock);
        });
        addr
    }

    /// Accepts one connection, reads the request, then resets it (SO_LINGER 0).
    async fn reset_after_request() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            #[allow(deprecated)]
            sock.set_linger(Some(Duration::ZERO)).unwrap();
            drop(sock);
        });
        addr
    }

    async fn get(url: String) -> reqwest::Error {
        reqwest::Client::new().get(url).send().await.unwrap_err()
    }

    fn query(addr: SocketAddr, tls: bool) -> HttpEndpoint {
        let scheme = if tls { "https" } else { "http" };
        HttpEndpoint::from_uri(
            Some(ServiceType::QUERY),
            &format!("{scheme}://{addr}/query/service"),
        )
        .unwrap()
    }

    #[test]
    fn refused_is_a_tcp_connect_failure() {
        let rt = runtime();
        let err = rt.block_on(async { get(format!("http://{}/", closed_port().await)).await });
        assert_eq!(
            classify(&err),
            Some(HttpConnectionFailure::ConnectFailed {
                stage: Some(ConnectStage::Tcp),
                category: ConnectFailureCategory::ConnectionRefused,
            }),
            "{err:?}"
        );
    }

    #[test]
    fn an_https_connect_timeout_has_no_stage() {
        let rt = runtime();
        let err = rt.block_on(async {
            // Accepts and never answers, so the TLS handshake stalls after TCP connects.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((sock, _)) = listener.accept().await {
                    held.push(sock);
                }
            });
            reqwest::Client::builder()
                .connect_timeout(Duration::from_millis(200))
                .build()
                .unwrap()
                .get(format!("https://{addr}/"))
                .send()
                .await
                .unwrap_err()
        });
        assert_eq!(
            classify(&err),
            Some(HttpConnectionFailure::ConnectFailed {
                stage: None,
                category: ConnectFailureCategory::ConnectTimeout,
            }),
            "{err:?}"
        );
    }

    #[test]
    fn garbage_from_a_tls_server_is_a_tls_connect_failure() {
        let rt = runtime();
        let err = rt.block_on(async {
            let addr = serve_once(b"this is not a TLS server hello\r\n\r\n").await;
            get(format!("https://{addr}/")).await
        });
        assert!(err.is_connect(), "{err:?}");
        let failure = classify(&err);
        // native-tls reports some handshake failures as plain I/O errors, which have no stage
        // and category Other.
        #[cfg(not(feature = "native-tls"))]
        assert_eq!(
            failure,
            Some(HttpConnectionFailure::ConnectFailed {
                stage: Some(ConnectStage::Tls),
                category: ConnectFailureCategory::TlsFailure,
            }),
            "{err:?}"
        );
        #[cfg(feature = "native-tls")]
        assert!(
            matches!(
                failure,
                Some(HttpConnectionFailure::ConnectFailed {
                    stage: Some(ConnectStage::Tls),
                    category: ConnectFailureCategory::TlsFailure,
                }) | Some(HttpConnectionFailure::ConnectFailed {
                    stage: None,
                    category: ConnectFailureCategory::Other,
                })
            ),
            "{failure:?} {err:?}"
        );
    }

    #[cfg(not(feature = "native-tls"))]
    #[test]
    fn tls_connect_failed_line_names_the_tls_error() {
        let _r = ScopedLogRedaction::new(false);
        let rt = runtime();
        let (addr, err) = rt.block_on(async {
            let addr = serve_once(b"this is not a TLS server hello\r\n\r\n").await;
            (addr, get(format!("https://{addr}/")).await)
        });
        let ((), lines) = capture_logs(|| {
            report_request_error(
                None,
                Some(&ServiceType::QUERY),
                None,
                Some(Duration::from_millis(12)),
                &err,
            )
        });
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        let prefix = format!(
            "WARN Failed to connect to query {addr} (TLS) after 12ms, at stage tls: TlsFailure ("
        );
        assert!(warn_lines[0].starts_with(&prefix), "{}", warn_lines[0]);
        // The TLS library's own message, which io::Error::source would skip.
        assert!(
            warn_lines[0].contains("InvalidContentType"),
            "{}",
            warn_lines[0]
        );
    }

    #[test]
    fn closed_mid_response_is_an_unexpected_disconnect() {
        let rt = runtime();
        let err = rt.block_on(async {
            let addr = serve_once(b"HTTP/1.1 200 OK\r\nContent-Le").await;
            get(format!("http://{addr}/")).await
        });
        assert!(!err.is_connect(), "{err:?}");
        assert_eq!(
            classify(&err),
            Some(HttpConnectionFailure::UnexpectedDisconnect),
            "{err:?}"
        );
    }

    #[test]
    fn reset_with_a_request_in_flight_is_an_unexpected_disconnect() {
        let rt = runtime();
        let err =
            rt.block_on(async { get(format!("http://{}/", reset_after_request().await)).await });
        assert_eq!(
            classify(&err),
            Some(HttpConnectionFailure::UnexpectedDisconnect),
            "{err:?}"
        );
    }

    #[test]
    fn non_connection_errors_are_not_classified_or_logged() {
        let rt = runtime();
        let err = rt.block_on(async {
            let addr = serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnot").await;
            reqwest::Client::new()
                .get(format!("http://{addr}/"))
                .send()
                .await
                .unwrap()
                .json::<serde_json::Value>()
                .await
                .unwrap_err()
        });
        assert_eq!(classify(&err), None, "{err:?}");
        let ((), lines) = capture_logs(|| report_request_error(None, None, None, None, &err));
        assert!(at_level(&lines, "WARN").is_empty(), "{lines:?}");
    }

    #[test]
    fn connect_failed_line_is_warn() {
        let _r = ScopedLogRedaction::new(false);
        let rt = runtime();
        let (addr, err) = rt.block_on(async {
            let addr = closed_port().await;
            (addr, get(format!("http://{addr}/")).await)
        });
        let ((), lines) = capture_logs(|| {
            report_request_error(
                None,
                Some(&ServiceType::QUERY),
                None,
                Some(Duration::from_millis(3)),
                &err,
            )
        });
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        let prefix = format!(
            "WARN Failed to connect to query {addr} (no TLS) after 3.0ms, at stage tcp: \
             ConnectionRefused ("
        );
        assert!(warn_lines[0].starts_with(&prefix), "{}", warn_lines[0]);
        assert!(
            warn_lines[0].to_lowercase().contains("refused"),
            "{}",
            warn_lines[0]
        );
        // The URL path is not repeated in the error text.
        assert!(!warn_lines[0].contains("http://"), "{}", warn_lines[0]);
    }

    #[test]
    fn unexpected_disconnect_line_is_warn() {
        let _r = ScopedLogRedaction::new(false);
        let rt = runtime();
        let (addr, err) = rt.block_on(async {
            let addr = serve_once(b"HTTP/1.1 200 OK\r\nContent-Le").await;
            (addr, get(format!("http://{addr}/")).await)
        });
        let ((), lines) = capture_logs(|| {
            report_request_error(None, Some(&ServiceType::SEARCH), None, None, &err)
        });
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        let prefix = format!(
            "WARN Search connection to {addr} disconnected unexpectedly with a request in \
             flight: "
        );
        assert!(warn_lines[0].starts_with(&prefix), "{}", warn_lines[0]);
    }

    #[test]
    fn endpoint_without_service_falls_back_to_the_url() {
        let _r = ScopedLogRedaction::new(false);
        let rt = runtime();
        let (addr, err) = rt.block_on(async {
            let addr = closed_port().await;
            (
                addr,
                get(format!("http://{addr}/pools/default/b/bucket")).await,
            )
        });
        let ((), lines) = capture_logs(|| report_request_error(None, None, None, None, &err));
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert!(
            warn_lines[0].starts_with(&format!("WARN Failed to connect to HTTP service {addr} ")),
            "{}",
            warn_lines[0]
        );
    }

    #[test]
    fn endpoint_is_host_and_port_only() {
        let endpoint = HttpEndpoint::from_uri(
            Some(ServiceType::MGMT),
            "https://node1.example.com/pools/default/buckets/secret-bucket",
        )
        .unwrap();
        assert_eq!(endpoint.remote, "node1.example.com:443");
        assert!(endpoint.tls);
        assert_eq!(endpoint.service_name(), "management");
        let endpoint = endpoint.with_remote_addr(Some("10.0.0.12:18091".parse().unwrap()));
        assert_eq!(endpoint.remote, "10.0.0.12:18091");
    }

    #[test]
    fn remote_and_error_are_tagged() {
        let _r = ScopedLogRedaction::new(true);
        let rt = runtime();
        let (addr, refused) = rt.block_on(async {
            let addr = closed_port().await;
            (addr, get(format!("http://{addr}/")).await)
        });
        let (cut_addr, cut) = rt.block_on(async {
            let addr = serve_once(b"HTTP/1.1 200 OK\r\nContent-Le").await;
            (addr, get(format!("http://{addr}/")).await)
        });
        let endpoint = query(addr, true);
        let cut_endpoint = query(cut_addr, false);
        let failed = HttpConnectFailed {
            endpoint: &endpoint,
            elapsed: Some(Duration::ZERO),
            stage: Some(ConnectStage::Tcp),
            category: ConnectFailureCategory::ConnectionRefused,
            error: &refused,
        }
        .to_string();
        let disconnected = HttpDisconnected {
            endpoint: &cut_endpoint,
            error: &cut,
        }
        .to_string();
        for (line, addr) in [(&failed, addr), (&disconnected, cut_addr)] {
            let tagged = format!("<sd>{addr}</sd>");
            assert!(line.contains(&tagged), "{line}");
            assert!(line.contains("<ud>"), "{line}");
            assert!(
                !line.replace(&tagged, "").contains(&addr.to_string()),
                "{line}"
            );
        }
    }

    async fn execute(addr: SocketAddr, service: ServiceType) -> HttpxResult<Response> {
        ReqwestClient::new(ClientConfig::new())
            .unwrap()
            .execute(Request::new(http::Method::GET, format!("http://{addr}/")).service(service))
            .await
    }

    #[test]
    fn execute_logs_a_connect_failure_once_against_the_service() {
        let _r = ScopedLogRedaction::new(false);
        let rt = runtime();
        let addr = rt.block_on(closed_port());
        let (result, lines) = capture_logs(|| rt.block_on(execute(addr, ServiceType::QUERY)));
        assert!(result.unwrap_err().is_connect_error());
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert!(
            warn_lines[0].starts_with(&format!(
                "WARN Failed to connect to query {addr} (no TLS) after "
            )),
            "{}",
            warn_lines[0]
        );
        assert!(
            warn_lines[0].contains("at stage tcp: ConnectionRefused ("),
            "{}",
            warn_lines[0]
        );
    }

    #[test]
    fn reading_a_body_cut_short_logs_an_unexpected_disconnect() {
        let _r = ScopedLogRedaction::new(false);
        let rt = runtime();
        let addr = rt.block_on(serve_once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial",
        ));
        let (result, lines) = capture_logs(|| {
            rt.block_on(async {
                execute(addr, ServiceType::SEARCH)
                    .await
                    .unwrap()
                    .bytes()
                    .await
            })
        });
        assert!(result.is_err());
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert!(
            warn_lines[0].starts_with(&format!(
                "WARN Search connection to {addr} disconnected unexpectedly with a request in \
                 flight: "
            )),
            "{}",
            warn_lines[0]
        );
    }

    /// Reads a search response's body as a stream to its end or first error. Returns the bytes
    /// read, whether it failed, and the lines logged.
    fn stream_from(reply: &'static [u8]) -> (Vec<u8>, bool, Vec<String>) {
        let rt = runtime();
        let addr = rt.block_on(serve_once(reply));
        let ((body, failed), lines) = capture_logs(|| {
            rt.block_on(async {
                let mut stream = execute(addr, ServiceType::SEARCH)
                    .await
                    .unwrap()
                    .bytes_stream();
                let mut body = Vec::new();
                let mut failed = false;
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(chunk) => body.extend_from_slice(&chunk),
                        Err(_) => failed = true,
                    }
                }
                (body, failed)
            })
        });
        (body, failed, lines)
    }

    #[test]
    fn server_error_response_read_to_the_end_logs_nothing() {
        let rt = runtime();
        let addr = rt.block_on(serve_once(
            b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 5\r\n\r\noops!",
        ));
        let (body, lines) = capture_logs(|| {
            rt.block_on(async {
                let resp = execute(addr, ServiceType::QUERY).await.unwrap();
                assert_eq!(resp.status(), http::StatusCode::INTERNAL_SERVER_ERROR);
                resp.bytes().await.unwrap()
            })
        });
        assert_eq!(&body[..], b"oops!");
        assert!(at_level(&lines, "WARN").is_empty(), "{lines:?}");
    }

    #[test]
    fn chunked_stream_read_to_its_end_logs_nothing() {
        let (body, failed, lines) = stream_from(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
              5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
        );
        assert!(!failed);
        assert_eq!(body, b"hello world");
        assert!(at_level(&lines, "WARN").is_empty(), "{lines:?}");
    }

    #[test]
    fn chunked_stream_cut_mid_chunk_logs_one_warn() {
        let _r = ScopedLogRedaction::new(false);
        let (body, failed, lines) = stream_from(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
              5\r\nhello\r\n20\r\n wor",
        );
        assert!(failed);
        assert!(body.starts_with(b"hello"), "{body:?}");
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert!(
            warn_lines[0].starts_with("WARN Search connection to 127.0.0.1:"),
            "{}",
            warn_lines[0]
        );
        assert!(
            warn_lines[0].contains("disconnected unexpectedly with a request in flight"),
            "{}",
            warn_lines[0]
        );
    }
}
