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

use crate::httpx::connection_log::report_request_error;
use crate::httpx::error::ErrorKind::Connect;
use crate::httpx::error::{Error, Result as HttpxResult};
use crate::httpx::request::{Auth, OboPasswordOrDomain, Request};
use crate::httpx::response::Response;
use crate::log_redaction::user_data;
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
}

impl ReqwestClient {
    pub fn new(cfg: ClientConfig) -> HttpxResult<Self> {
        let idle_connection_timeout = cfg.idle_connection_timeout;
        let max_idle_connections_per_host = cfg.max_idle_connections_per_host;
        let tcp_keep_alive_time = cfg.tcp_keep_alive_time;
        let connect_timeout = cfg.connect_timeout;

        let inner = Self::new_client(cfg)?;

        Ok(Self {
            inner: ArcSwap::from_pointee(inner),
            client_id: Uuid::new_v4().to_string(),
            idle_connection_timeout,
            max_idle_connections_per_host,
            tcp_keep_alive_time,
            connect_timeout,
        })
    }

    pub fn update_tls(&self, opts: UpdateTlsOptions) -> HttpxResult<()> {
        let cfg = ClientConfig {
            tls_config: opts.tls_config,
            idle_connection_timeout: self.idle_connection_timeout,
            max_idle_connections_per_host: self.max_idle_connections_per_host,
            tcp_keep_alive_time: self.tcp_keep_alive_time,
            connect_timeout: self.connect_timeout,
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
            .tcp_keepalive(cfg.tcp_keep_alive_time);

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
        let started = Instant::now();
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

        match builder.send().await {
            Ok(response) => Ok({
                trace!(
                    "Received response on {}. Request id={}. Status: {}",
                    &self.client_id,
                    user_data(&id),
                    response.status()
                );
                Response::new(response, service)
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

                report_request_error(service.as_ref(), None, Some(started.elapsed()), &err);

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
}
