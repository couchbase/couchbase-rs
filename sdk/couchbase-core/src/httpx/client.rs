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

use crate::httpx::connect_stats::{with_connect_service, ConnectStatsLayer};
use crate::httpx::connection_log::report_request_error;
use crate::httpx::error::{Error, Result as HttpxResult};
use crate::httpx::request::{Auth, OboPasswordOrDomain, Request};
use crate::httpx::response::Response;
use crate::log_redaction::user_data;
use crate::stats::request_scope::{self, HttpRequestPhases};
use crate::stats::{Phase, StatsCollector, StatsService};
use crate::tls_config::TlsConfig;
use arc_swap::ArcSwap;
use async_trait::async_trait;
use base64::prelude::BASE64_STANDARD;
use base64::Engine;
use http::header::{CONTENT_TYPE, USER_AGENT};
use reqwest::redirect::Policy;
use std::error::Error as StdError;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, trace};
use uuid::Uuid;

#[async_trait]
pub trait Client: Send + Sync {
    async fn execute(&self, req: Request) -> HttpxResult<Response>;
}

#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ClientConfig {
    pub tls_config: Option<TlsConfig>,
    pub idle_connection_timeout: Duration,
    pub max_idle_connections_per_host: Option<usize>,
    /// The TCP keepalive idle time. `None` turns keepalive off.
    pub tcp_keep_alive_time: Option<Duration>,
    /// TCP connect and TLS handshake timeout. `None` leaves it to the OS (75s+), so a request
    /// would time out first and a node dropping connection attempts would never be logged.
    pub connect_timeout: Option<Duration>,
    /// Defaults to a disabled collector.
    pub stats: Arc<StatsCollector>,
}

impl ClientConfig {
    pub fn new() -> Self {
        Default::default()
    }

    pub fn tls_config(mut self, tls_config: impl Into<Option<TlsConfig>>) -> Self {
        self.tls_config = tls_config.into();
        self
    }

    pub fn idle_connection_timeout(mut self, timeout: Duration) -> Self {
        self.idle_connection_timeout = timeout;
        self
    }

    pub fn max_idle_connections_per_host(mut self, max_idle_connections_per_host: usize) -> Self {
        self.max_idle_connections_per_host = Some(max_idle_connections_per_host);
        self
    }

    pub fn connect_timeout(mut self, connect_timeout: impl Into<Option<Duration>>) -> Self {
        self.connect_timeout = connect_timeout.into();
        self
    }

    pub fn stats(mut self, stats: Arc<StatsCollector>) -> Self {
        self.stats = stats;
        self
    }
}

#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct UpdateTlsOptions {
    pub tls_config: Option<TlsConfig>,
}

impl UpdateTlsOptions {
    pub fn new() -> Self {
        Default::default()
    }

    pub fn tls_config(mut self, tls_config: impl Into<Option<TlsConfig>>) -> Self {
        self.tls_config = tls_config.into();
        self
    }
}

#[derive(Debug)]
pub struct ReqwestClient {
    inner: ArcSwap<reqwest::Client>,
    client_id: String,

    idle_connection_timeout: Duration,
    max_idle_connections_per_host: Option<usize>,
    tcp_keep_alive_time: Option<Duration>,
    connect_timeout: Option<Duration>,
    stats: Arc<StatsCollector>,
}

impl ReqwestClient {
    pub fn new(cfg: ClientConfig) -> HttpxResult<Self> {
        let idle_connection_timeout = cfg.idle_connection_timeout;
        let max_idle_connections_per_host = cfg.max_idle_connections_per_host;
        let tcp_keep_alive_time = cfg.tcp_keep_alive_time;
        let connect_timeout = cfg.connect_timeout;
        let stats = cfg.stats.clone();

        let inner = Self::new_client(cfg)?;

        Ok(Self {
            inner: ArcSwap::from_pointee(inner),
            client_id: Uuid::new_v4().to_string(),
            idle_connection_timeout,
            max_idle_connections_per_host,
            tcp_keep_alive_time,
            connect_timeout,
            stats,
        })
    }

    pub fn update_tls(&self, opts: UpdateTlsOptions) -> HttpxResult<()> {
        let cfg = ClientConfig {
            tls_config: opts.tls_config,
            idle_connection_timeout: self.idle_connection_timeout,
            max_idle_connections_per_host: self.max_idle_connections_per_host,
            tcp_keep_alive_time: self.tcp_keep_alive_time,
            connect_timeout: self.connect_timeout,
            stats: self.stats.clone(),
        };

        let new_client = Self::new_client(cfg)?;

        self.inner.store(Arc::new(new_client));

        debug!("Reconfigured HTTP Client {}", &self.client_id);

        Ok(())
    }

    fn new_client(cfg: ClientConfig) -> HttpxResult<reqwest::Client> {
        let mut builder = reqwest::Client::builder()
            .redirect(Policy::limited(10))
            .pool_idle_timeout(cfg.idle_connection_timeout)
            .tcp_keepalive(cfg.tcp_keep_alive_time)
            .connector_layer(ConnectStatsLayer::new(cfg.stats.clone()));

        if cfg.tcp_keep_alive_time.is_none() {
            // reqwest's default probe interval and retries would turn keepalive on regardless.
            builder = builder
                .tcp_keepalive_interval(None)
                .tcp_keepalive_retries(None);
        }

        if let Some(connect_timeout) = cfg.connect_timeout {
            builder = builder.connect_timeout(connect_timeout);
        }

        if let Some(max_idle) = cfg.max_idle_connections_per_host {
            builder = builder.pool_max_idle_per_host(max_idle);
        }

        if let Some(config) = cfg.tls_config {
            builder = Self::add_tls_config(builder, config);
        }

        let client = builder
            .build()
            .map_err(|e| Error::new_message_error(format!("failed to build http client {e}")))?;
        Ok(client)
    }

    #[cfg(all(feature = "rustls-tls", not(feature = "native-tls")))]
    fn add_tls_config(
        builder: reqwest::ClientBuilder,
        tls_config: TlsConfig,
    ) -> reqwest::ClientBuilder {
        // We have to deref the Arc, otherwise we'll get a runtime error from reqwest.
        builder.use_preconfigured_tls((*tls_config).clone())
    }

    #[cfg(feature = "native-tls")]
    fn add_tls_config(
        builder: reqwest::ClientBuilder,
        tls_config: TlsConfig,
    ) -> reqwest::ClientBuilder {
        builder.use_preconfigured_tls(tls_config)
    }
}

#[async_trait]
impl Client for ReqwestClient {
    async fn execute(&self, req: Request) -> HttpxResult<Response> {
        let inner = self.inner.load();

        let id = if let Some(unique_id) = req.unique_id {
            unique_id
        } else {
            Uuid::new_v4().to_string()
        };

        trace!(
            "Writing request on {} to {}. Method={}. Request id={}",
            &self.client_id,
            // The URI carries the host and a path that can name buckets, indexes and users, so
            // it is tagged whole at the strictest category any part of it can hold.
            user_data(&req.uri),
            &req.method,
            user_data(&id)
        );

        let service = req.service;
        // One attempt from here to the end of the response body (for a stream, including the
        // application's backpressure). reqwest connects inside send(), so a new connection's
        // setup is in its request's latency.
        let stats_enabled = self.stats.is_enabled();
        let connect_service = service.clone().and_then(StatsService::from_service_type);
        let stats_service = connect_service.filter(|_| stats_enabled && !req.is_housekeeping);
        let started = Instant::now();
        let mut attempt = match stats_service {
            Some(s) => HttpAttempt::start(&self.stats, s, started),
            None => HttpAttempt::inert(),
        };

        let mut builder = inner.request(req.method, req.uri);

        if let Some(body) = req.body {
            builder = builder.body(body);
        }

        if let Some(content_type) = req.content_type {
            builder = builder.header(CONTENT_TYPE, content_type);
        }

        if let Some(user_agent) = req.user_agent {
            builder = builder.header(USER_AGENT, user_agent);
        }

        if let Some(auth) = &req.auth {
            match auth {
                Auth::BasicAuth(basic) => {
                    builder = builder.basic_auth(&basic.username, Some(&basic.password))
                }
                Auth::BearerAuth(bearer) => builder = builder.bearer_auth(&bearer.token),
                Auth::OnBehalfOf(obo) => {
                    match &obo.password_or_domain {
                        OboPasswordOrDomain::Password(password) => {
                            // If we have the OBO users password, we just directly set the basic auth
                            // on the request with those credentials rather than using an on-behalf-of
                            // header.  This enables support for older server versions.
                            builder = builder.basic_auth(&obo.username, Some(password));
                        }
                        OboPasswordOrDomain::Domain(domain) => {
                            // Otherwise we send the user/domain using an OBO header.
                            let obo_hdr_string =
                                BASE64_STANDARD.encode(format!("{}:{}", obo.username, domain));
                            builder = builder.header("cb-on-behalf-of", obo_hdr_string);
                        }
                    }
                }
            }
        }

        let result = with_connect_service(connect_service, builder.send()).await;
        // A request that never went out is not an attempt.
        if let Err(err) = &result {
            let sent = !err.is_builder() && !err.is_connect() && !is_request_not_sent(err);
            attempt.end(sent);
        }

        match result {
            Ok(response) => Ok({
                trace!(
                    "Received response on {}. Request id={}. Status: {}",
                    &self.client_id,
                    user_data(&id),
                    response.status()
                );
                let stats = stats_enabled.then(|| self.stats.clone());
                Response::new(response, service, stats, attempt.responded())
            }),
            Err(err) => {
                match err.source() {
                    Some(source) => trace!(
                        "Received error on {}. Request id={}. Err: {}. Source: {}",
                        self.client_id,
                        user_data(&id),
                        user_data(&err),
                        user_data(source)
                    ),
                    None => trace!(
                        "Received error on {}. Request id={}. Err: {}",
                        self.client_id,
                        user_data(&id),
                        user_data(&err)
                    ),
                }

                report_request_error(
                    Some(&self.stats),
                    service.as_ref(),
                    None,
                    Some(started.elapsed()),
                    &err,
                );

                if err.is_connect() {
                    Err(Error::new_connect_error(err.to_string()))
                } else if is_request_not_sent(&err) {
                    Err(Error::new_request_error(err.to_string()))
                } else if err.is_request() {
                    Err(Error::new_response_not_received_error(err.to_string()))
                } else {
                    Err(Error::new_message_error(err.to_string()))
                }
            }
        }
    }
}

/// One HTTP attempt for the periodic stats, recorded on drop: when the body has been read,
/// failed or dropped, or the request was dropped in flight. A timed attempt adds `net` (to the
/// headers for a streaming service, else to its end) and `stream` (headers to end of body) to
/// its request's phases.
pub(crate) struct HttpAttempt {
    active: Option<ActiveHttpAttempt>,
}

struct ActiveHttpAttempt {
    stats: Arc<StatsCollector>,
    service: StatsService,
    started: Instant,
    timed: bool,
    /// Outside a request scope only; inside one the request holds the count.
    in_flight: Option<crate::stats::OwnedGaugeGuard>,
    phases: Option<Arc<HttpRequestPhases>>,
    /// Made outside a retry loop, so it completes its own request.
    own_request: bool,
    headers_at: Option<Instant>,
}

impl HttpAttempt {
    pub(crate) fn start(
        stats: &Arc<StatsCollector>,
        service: StatsService,
        started: Instant,
    ) -> Self {
        // E.g. a prepared query's second request, after the first response was read.
        request_scope::next_attempt();
        let timing = request_scope::http_attempt(stats, service, started);
        Self {
            active: Some(ActiveHttpAttempt {
                started,
                timed: timing.timed,
                in_flight: (!request_scope::in_request()).then(|| stats.in_flight_owned()),
                phases: timing.phases,
                own_request: timing.own,
                headers_at: None,
                stats: stats.clone(),
                service,
            }),
        }
    }

    pub(crate) fn inert() -> Self {
        Self { active: None }
    }

    /// The response arrived: it takes over its request's in-flight count until the body ends.
    pub(crate) fn responded(mut self) -> Self {
        if let Some(active) = &mut self.active {
            if active.in_flight.is_none() {
                active.in_flight = request_scope::take_in_flight();
            }
            if let Some(phases) = &active.phases {
                if active.service.is_streaming() {
                    let now = Instant::now();
                    phases.add(Phase::Net, now - active.started);
                    active.headers_at = Some(now);
                }
                if active.own_request {
                    phases.complete();
                }
            }
        }
        self
    }

    /// Ends the attempt now, failed; counted only if `sent`.
    pub(crate) fn end(&mut self, sent: bool) {
        if let Some(active) = self.active.take() {
            if active.own_request {
                if let Some(phases) = &active.phases {
                    phases.complete();
                }
            }
            active.finish(sent);
        }
    }
}

impl ActiveHttpAttempt {
    fn finish(self, sent: bool) {
        let now = Instant::now();
        if let Some(phases) = &self.phases {
            match self.headers_at {
                Some(headers_at) => phases.add(Phase::Stream, now - headers_at),
                None => phases.add(Phase::Net, now - self.started),
            }
        }
        if !sent {
            return;
        }
        if self.timed {
            self.stats
                .record_attempt_at(self.service, now - self.started, None, now);
        } else {
            self.stats.record_unsampled_attempt(self.service);
        }
    }
}

impl Drop for HttpAttempt {
    fn drop(&mut self) {
        if let Some(active) = self.active.take() {
            active.finish(true);
        }
    }
}

/// Returns `true` if the request is known to have never been written to the server.
///
/// hyper only reports a "canceled" error when its dispatcher hands back a request it
/// never started writing (e.g. the connection closed while the request was still queued).
/// hyper-util retries these itself on reused pooled connections, but surfaces them for
/// fresh connections. Any other request error is ambiguous: the server may have already
/// processed the request.
fn is_request_not_sent(err: &reqwest::Error) -> bool {
    let mut source = err.source();
    while let Some(e) = source {
        if let Some(hyper_err) = e.downcast_ref::<hyper::Error>() {
            return hyper_err.is_canceled();
        }
        source = e.source();
    }
    false
}

impl Drop for ReqwestClient {
    fn drop(&mut self) {
        debug!("Dropping HTTP Client {}", &self.client_id);
    }
}

#[cfg(test)]
mod tests {
    use super::{is_request_not_sent, Client, ClientConfig, ReqwestClient, UpdateTlsOptions};
    use crate::httpx::error::ErrorKind;
    use crate::httpx::request::Request;
    use bytes::Bytes;
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    /// Accepts one connection, reads the request, then closes without responding: the server
    /// could have processed it.
    async fn spawn_read_then_drop_server() -> (SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await.unwrap();
            drop(sock);
        });

        (addr, server)
    }

    /// Accepts connections and never answers, so a TLS handshake stalls.
    async fn spawn_silent_server() -> (SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let mut held = vec![];
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });

        (addr, server)
    }

    #[cfg(any(feature = "rustls-tls", feature = "native-tls"))]
    #[tokio::test]
    async fn a_stalled_tls_handshake_hits_the_connect_timeout_before_and_after_a_tls_update() {
        let (addr, server) = spawn_silent_server().await;
        let connect_timeout = Duration::from_millis(200);
        let client =
            ReqwestClient::new(ClientConfig::new().connect_timeout(connect_timeout)).unwrap();

        for update_tls in [false, true] {
            if update_tls {
                client.update_tls(UpdateTlsOptions::new()).unwrap();
            }
            let start = std::time::Instant::now();
            let err = tokio::time::timeout(
                Duration::from_secs(10),
                client.execute(Request::new(http::Method::GET, format!("https://{addr}/"))),
            )
            .await
            .expect("the handshake was not bounded by the connect timeout")
            .unwrap_err();

            assert!(err.is_connect_error(), "{err}");
            assert!(start.elapsed() >= connect_timeout);
        }

        server.abort();
    }

    #[tokio::test]
    async fn execute_classifies_request_written_then_connection_dropped_as_response_not_received() {
        let (addr, server) = spawn_read_then_drop_server().await;

        let client = ReqwestClient::new(ClientConfig::new()).unwrap();
        let err = client
            .execute(
                Request::new(http::Method::POST, format!("http://{addr}/"))
                    .body(Bytes::from_static(b"payload")),
            )
            .await
            .unwrap_err();
        server.await.unwrap();

        assert!(
            matches!(err.kind(), ErrorKind::ResponseNotReceived(_)),
            "expected ResponseNotReceived, got {:?}",
            err.kind()
        );
    }

    #[tokio::test]
    async fn request_written_then_connection_dropped_is_not_classified_as_not_sent() {
        let (addr, server) = spawn_read_then_drop_server().await;

        let err = reqwest::Client::new()
            .post(format!("http://{addr}/"))
            .body("payload")
            .send()
            .await
            .unwrap_err();
        server.await.unwrap();

        assert!(err.is_request());
        assert!(!is_request_not_sent(&err));
    }

    mod stats {
        use super::*;
        use crate::connection_outcome::ConnectFailureCategory;
        use crate::httpx::connection_log::tests::{closed_port, serve_once};
        use crate::service_type::ServiceType;
        use crate::stats::{request_scope, Phase, StatsCollector, StatsService};
        use futures::StreamExt;
        use std::sync::Arc;

        const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";

        fn client(stats: &Arc<StatsCollector>) -> ReqwestClient {
            ReqwestClient::new(ClientConfig::new().stats(stats.clone())).unwrap()
        }

        fn get(addr: SocketAddr, service: Option<ServiceType>) -> Request {
            Request::new(http::Method::GET, format!("http://{addr}/")).service(service)
        }

        #[tokio::test]
        async fn a_request_is_one_attempt_against_its_service() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = serve_once(OK).await;
            let resp = client(&stats)
                .execute(get(addr, Some(ServiceType::QUERY)))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            // Not recorded until the body has been read.
            let snap = stats.rotate();
            assert_eq!(snap.service(StatsService::Query).attempts, 0);
            assert_eq!(snap.net.in_flight_peak, 1);
            resp.bytes().await.unwrap();

            let snap = stats.rotate();
            let query = snap.service(StatsService::Query);
            assert_eq!(query.attempts, 1);
            assert!(query.latency.max().is_some());
            assert_eq!(query.server_latency.count(), 0);
            assert_eq!(snap.active_services().count(), 1);
            assert_eq!(snap.net.in_flight_peak, 1);
            assert_eq!(stats.rotate().net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn a_new_connection_is_a_connect_success_for_its_service() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let addr = serve_once(OK).await;
            let resp = client
                .execute(get(addr, Some(ServiceType::SEARCH)))
                .await
                .unwrap();
            resp.bytes().await.unwrap();
            let addr = closed_port().await;
            let _ = client.execute(get(addr, Some(ServiceType::SEARCH))).await;

            let snap = stats.rotate();
            let search = &snap.service(StatsService::Search).connections;
            assert_eq!(search.connected, 1);
            assert_eq!(search.connect_failed.len(), 1, "{search:?}");
        }

        #[tokio::test]
        async fn connections_outside_any_request_or_with_stats_off_count_nowhere() {
            let stats = Arc::new(StatsCollector::new(false));
            let addr = serve_once(OK).await;
            client(&stats)
                .execute(get(addr, Some(ServiceType::QUERY)))
                .await
                .unwrap();
            let addr = serve_once(OK).await;
            let enabled = Arc::new(StatsCollector::new(true));
            client(&enabled).execute(get(addr, None)).await.unwrap();
            assert_eq!(
                enabled
                    .rotate()
                    .service(StatsService::Query)
                    .connections
                    .connected,
                0
            );
            assert_eq!(stats.rotate().active_services().count(), 0);
        }

        #[tokio::test]
        async fn a_request_stays_in_flight_until_its_body_ends() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let addr = serve_once(OK).await;
            let resp = request_scope::scope(&stats, async {
                client.execute(get(addr, Some(ServiceType::QUERY))).await
            })
            .await
            .unwrap();
            assert_eq!(stats.rotate().net.in_flight_peak, 1);
            assert_eq!(stats.rotate().net.in_flight_peak, 1);
            resp.bytes().await.unwrap();
            assert_eq!(stats.rotate().net.in_flight_peak, 1);
            assert_eq!(stats.rotate().net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn a_second_attempt_after_a_read_response_is_in_flight() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let first = serve_once(OK).await;
            let second = serve_once(OK).await;
            let resp = request_scope::scope(&stats, async {
                let resp = client.execute(get(first, Some(ServiceType::QUERY))).await?;
                resp.bytes().await.unwrap();
                client.execute(get(second, Some(ServiceType::QUERY))).await
            })
            .await
            .unwrap();
            stats.rotate();
            assert_eq!(stats.rotate().net.in_flight_peak, 1);
            resp.bytes().await.unwrap();
            stats.rotate();
            assert_eq!(stats.rotate().net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn a_streamed_body_ends_the_attempt_when_the_stream_ends() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = serve_once(OK).await;
            let resp = client(&stats)
                .execute(get(addr, Some(ServiceType::SEARCH)))
                .await
                .unwrap();
            let mut body = resp.bytes_stream();
            assert_eq!(&body.next().await.unwrap().unwrap()[..], b"{}");
            assert_eq!(stats.rotate().service(StatsService::Search).attempts, 0);
            assert!(body.next().await.is_none());
            let snap = stats.rotate();
            assert_eq!(snap.service(StatsService::Search).attempts, 1);
            assert!(snap.service(StatsService::Search).latency.max().is_some());
            drop(body);
            assert_eq!(stats.rotate().service(StatsService::Search).attempts, 0);
        }

        #[tokio::test]
        async fn a_response_dropped_unread_ends_the_attempt() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = serve_once(OK).await;
            let resp = client(&stats)
                .execute(get(addr, Some(ServiceType::QUERY)))
                .await
                .unwrap();
            drop(resp);
            let snap = stats.rotate();
            assert_eq!(snap.service(StatsService::Query).attempts, 1);
            assert_eq!(stats.rotate().net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn an_unsampled_request_counts_but_is_not_timed() {
            let stats = Arc::new(StatsCollector::new(true));
            stats.set_sample_every(u32::MAX);
            let addr = serve_once(OK).await;
            client(&stats)
                .execute(get(addr, Some(ServiceType::QUERY)))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let snap = stats.rotate();
            let query = snap.service(StatsService::Query);
            assert_eq!(query.attempts, 1);
            assert!(query.latency.max().is_none());
        }

        #[tokio::test]
        async fn housekeeping_and_unlabelled_requests_are_not_attempts() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let addr = serve_once(OK).await;
            client
                .execute(get(addr, Some(ServiceType::MGMT)).housekeeping(true))
                .await
                .unwrap();
            let addr = serve_once(OK).await;
            client.execute(get(addr, None)).await.unwrap();

            let snap = stats.rotate();
            assert_eq!(snap.net.in_flight_peak, 0);
            // The config fetch's connection still counts.
            let active: Vec<_> = snap.active_services().map(|s| s.service).collect();
            assert_eq!(active, [StatsService::Management]);
            let mgmt = snap.service(StatsService::Management);
            assert_eq!(mgmt.attempts, 0);
            assert_eq!(mgmt.connections.connected, 1);
        }

        #[tokio::test]
        async fn a_connect_failure_is_counted_but_is_not_an_attempt() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = closed_port().await;
            let err = client(&stats)
                .execute(get(addr, Some(ServiceType::QUERY)))
                .await
                .unwrap_err();
            assert!(err.is_connect_error());

            let snap = stats.rotate();
            let query = snap.service(StatsService::Query);
            assert_eq!(query.attempts, 0);
            assert_eq!(
                query.connections.connect_failed,
                vec![(ConnectFailureCategory::ConnectionRefused, 1)]
            );
        }

        #[tokio::test]
        async fn a_connect_failure_on_a_config_fetch_is_still_counted() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = closed_port().await;
            let _ = client(&stats)
                .execute(get(addr, Some(ServiceType::MGMT)).housekeeping(true))
                .await;

            let management = stats.rotate().service(StatsService::Management).clone();
            assert_eq!(management.attempts, 0);
            assert_eq!(management.connections.connect_failed_total(), 1);
        }

        #[tokio::test]
        async fn a_body_cut_short_counts_an_unexpected_disconnect() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial").await;
            let resp = client(&stats)
                .execute(get(addr, Some(ServiceType::SEARCH)))
                .await
                .unwrap();
            assert!(resp.bytes().await.is_err());

            let search = stats.rotate().service(StatsService::Search).clone();
            assert_eq!(search.attempts, 1);
            assert_eq!(search.connections.unexpected_disconnects, 1);
        }

        #[tokio::test]
        async fn a_request_that_fails_to_build_is_not_an_attempt() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = closed_port().await;
            let err = client(&stats)
                .execute(get(addr, Some(ServiceType::QUERY)).user_agent("bad\nagent".to_string()))
                .await
                .unwrap_err();
            assert!(!err.is_connect_error(), "{err:?}");

            let query = stats.rotate().service(StatsService::Query).clone();
            assert_eq!(query.attempts, 0);
            assert!(!query.connections.has_activity());
        }

        #[tokio::test]
        async fn a_dropped_request_is_one_attempt_with_its_latency_so_far() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                std::future::pending::<()>().await;
            });

            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let timeout = Duration::from_millis(50);
            let started = std::time::Instant::now();
            let result =
                tokio::time::timeout(timeout, client.execute(get(addr, Some(ServiceType::QUERY))))
                    .await;
            let elapsed = started.elapsed();
            assert!(result.is_err());
            server.abort();

            let snap = stats.rotate();
            let query = snap.service(StatsService::Query);
            assert_eq!(query.attempts, 1);
            // The attempt starts a little after the timeout does.
            let latency = query.latency.max().unwrap().value;
            assert!(latency >= timeout / 2 && latency <= elapsed, "{latency:?}");
            assert_eq!(stats.rotate().net.in_flight_peak, 0);
        }

        /// Accepts one connection, reads the request, waits `head_after`, writes the response
        /// headers, waits `body_after`, then writes the 2-byte body.
        async fn serve_in_two_parts(head_after: Duration, body_after: Duration) -> SocketAddr {
            use tokio::io::AsyncWriteExt;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                tokio::time::sleep(head_after).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n")
                    .await;
                let _ = sock.flush().await;
                tokio::time::sleep(body_after).await;
                let _ = sock.write_all(b"{}").await;
                let _ = sock.flush().await;
            });
            addr
        }

        const MS_30: Duration = Duration::from_millis(30);

        #[tokio::test]
        async fn a_streamed_request_splits_net_and_stream() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let addr = serve_in_two_parts(MS_30, MS_30).await;
            let started = std::time::Instant::now();
            let resp = request_scope::http_scope(&stats, async {
                client.execute(get(addr, Some(ServiceType::QUERY))).await
            })
            .await
            .unwrap();
            assert!(stats
                .rotate()
                .service(StatsService::Query)
                .phases
                .is_empty());
            // The application's backpressure is `stream` too.
            tokio::time::sleep(MS_30 * 2).await;
            resp.bytes().await.unwrap();
            let elapsed = started.elapsed();

            let p = stats.rotate().service(StatsService::Query).phases;
            let net = p.get(Phase::Net).unwrap();
            let stream = p.get(Phase::Stream).unwrap();
            assert!(net >= MS_30 && net < elapsed - MS_30, "{p:?}");
            assert!(stream >= MS_30 * 2, "{p:?}");
            assert_eq!(p.get(Phase::Retry), Some(Duration::ZERO));
            assert_eq!(p.get(Phase::Encode), Some(Duration::ZERO));
            let total: Duration = Phase::ALL.iter().filter_map(|&ph| p.get(ph)).sum();
            assert!(p.get(Phase::Sdk).is_some() && total <= elapsed, "{p:?}");
            for phase in [
                Phase::Conn,
                Phase::Compress,
                Phase::Out,
                Phase::Srv,
                Phase::Wake,
            ] {
                assert_eq!(p.get(phase), None, "{phase:?}");
            }
        }

        #[tokio::test]
        async fn a_management_request_has_net_to_the_end_of_its_body() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let addr = serve_in_two_parts(Duration::ZERO, MS_30).await;
            request_scope::http_scope(&stats, async {
                let resp = client.execute(get(addr, Some(ServiceType::MGMT))).await?;
                resp.bytes().await
            })
            .await
            .unwrap();

            let p = stats.rotate().service(StatsService::Management).phases;
            assert!(p.get(Phase::Net).unwrap() >= MS_30, "{p:?}");
            assert_eq!(p.get(Phase::Stream), None);
            assert_eq!(p.get(Phase::Encode), None);
            assert!(p.get(Phase::Sdk).is_some());
        }

        #[tokio::test]
        async fn a_request_sums_its_attempts_phases() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let first = serve_in_two_parts(MS_30, Duration::ZERO).await;
            let second = serve_in_two_parts(MS_30, Duration::ZERO).await;
            request_scope::http_scope(&stats, async {
                client
                    .execute(get(first, Some(ServiceType::QUERY)))
                    .await?
                    .bytes()
                    .await?;
                client
                    .execute(get(second, Some(ServiceType::QUERY)))
                    .await?
                    .bytes()
                    .await
            })
            .await
            .unwrap();

            let snap = stats.rotate();
            let query = snap.service(StatsService::Query);
            assert_eq!(query.attempts, 2);
            assert!(
                query.phases.get(Phase::Net).unwrap() >= MS_30 * 2,
                "{query:?}"
            );
        }

        #[tokio::test]
        async fn an_attempt_outside_a_request_is_its_own_request() {
            let stats = Arc::new(StatsCollector::new(true));
            let addr = serve_in_two_parts(Duration::ZERO, MS_30).await;
            let resp = client(&stats)
                .execute(get(addr, Some(ServiceType::SEARCH)))
                .await
                .unwrap();
            assert!(stats
                .rotate()
                .service(StatsService::Search)
                .phases
                .is_empty());
            resp.bytes().await.unwrap();
            let p = stats.rotate().service(StatsService::Search).phases;
            assert!(p.get(Phase::Stream).unwrap() >= MS_30, "{p:?}");
            assert!(p.get(Phase::Sdk).is_some());
        }

        #[tokio::test]
        async fn a_failed_connect_is_request_time_in_net() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let addr = closed_port().await;
            let _ = request_scope::http_scope(&stats, async {
                client.execute(get(addr, Some(ServiceType::QUERY))).await
            })
            .await;
            let snap = stats.rotate();
            let query = snap.service(StatsService::Query);
            assert_eq!(query.attempts, 0);
            assert!(query.phases.get(Phase::Net).is_some(), "{query:?}");
            assert!(query.phases.get(Phase::Sdk).is_some());
        }

        #[tokio::test]
        async fn a_dropped_request_has_no_sdk_phase() {
            let stats = Arc::new(StatsCollector::new(true));
            let client = client(&stats);
            let addr = serve_in_two_parts(Duration::from_secs(10), Duration::ZERO).await;
            let request = request_scope::http_scope(&stats, async {
                client.execute(get(addr, Some(ServiceType::QUERY))).await
            });
            assert!(tokio::time::timeout(MS_30, request).await.is_err());
            let p = stats.rotate().service(StatsService::Query).phases;
            assert!(p.get(Phase::Net).unwrap() >= MS_30 / 2, "{p:?}");
            assert_eq!(p.get(Phase::Sdk), None);
        }

        #[tokio::test]
        async fn an_unsampled_request_records_no_phases() {
            let stats = Arc::new(StatsCollector::new(true));
            stats.set_sample_every(u32::MAX);
            let client = client(&stats);
            let addr = serve_once(OK).await;
            request_scope::http_scope(&stats, async {
                client
                    .execute(get(addr, Some(ServiceType::QUERY)))
                    .await?
                    .bytes()
                    .await
            })
            .await
            .unwrap();
            let snap = stats.rotate();
            assert_eq!(snap.service(StatsService::Query).attempts, 1);
            assert!(snap.service(StatsService::Query).phases.is_empty());
        }

        #[tokio::test]
        async fn disabled_records_nothing() {
            let stats = Arc::new(StatsCollector::new(false));
            let client = client(&stats);
            let addr = serve_once(OK).await;
            client
                .execute(get(addr, Some(ServiceType::QUERY)))
                .await
                .unwrap();
            let addr = closed_port().await;
            let _ = client.execute(get(addr, Some(ServiceType::QUERY))).await;

            stats.set_enabled(true);
            let snap = stats.rotate();
            assert_eq!(snap.active_services().count(), 0);
            assert_eq!(snap.net.in_flight_peak, 0);
        }
    }
}
