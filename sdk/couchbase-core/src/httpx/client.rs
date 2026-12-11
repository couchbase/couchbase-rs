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
use std::time::Duration;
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
    pub tcp_keep_alive_time: Duration,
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
    tcp_keep_alive_time: Duration,
}

impl ReqwestClient {
    pub fn new(cfg: ClientConfig) -> HttpxResult<Self> {
        let idle_connection_timeout = cfg.idle_connection_timeout;
        let max_idle_connections_per_host = cfg.max_idle_connections_per_host;
        let tcp_keep_alive_time = cfg.tcp_keep_alive_time;

        let inner = Self::new_client(cfg)?;

        Ok(Self {
            inner: ArcSwap::from_pointee(inner),
            client_id: Uuid::new_v4().to_string(),
            idle_connection_timeout,
            max_idle_connections_per_host,
            tcp_keep_alive_time,
        })
    }

    pub fn update_tls(&self, opts: UpdateTlsOptions) -> HttpxResult<()> {
        let cfg = ClientConfig {
            tls_config: opts.tls_config,
            idle_connection_timeout: self.idle_connection_timeout,
            max_idle_connections_per_host: self.max_idle_connections_per_host,
            tcp_keep_alive_time: self.tcp_keep_alive_time,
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

        if let Some(max_idle) = cfg.max_idle_connections_per_host {
            builder = builder.pool_max_idle_per_host(max_idle);
        }

        builder = match cfg.tls_config {
            Some(config) => Self::add_tls_config(builder, config),
            None => Self::disable_tls_roots(builder),
        };

        let client = builder.build().map_err(|e| {
            Error::new_message_error(format!(
                "failed to build http client: {}",
                error_with_sources(&e)
            ))
        })?;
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

    // Without TLS configured the client only ever makes plain http:// requests, so it needs no
    // trust roots. Without this reqwest's rustls backend eagerly loads the platform roots in
    // build() and fails on hosts that have no system CA store.
    #[cfg(all(feature = "rustls-tls", not(feature = "native-tls")))]
    fn disable_tls_roots(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder.tls_certs_only([])
    }

    // The eager platform root loading is specific to reqwest's rustls backend.
    #[cfg(not(all(feature = "rustls-tls", not(feature = "native-tls"))))]
    fn disable_tls_roots(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder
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
                Response::from(response)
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

// reqwest's Display only describes the outermost error (e.g. "builder error"), so append each
// source's message to keep the underlying cause.
fn error_with_sources(err: &dyn std::error::Error) -> String {
    let mut msg = err.to_string();
    let mut source = err.source();
    while let Some(e) = source {
        msg.push_str(": ");
        msg.push_str(&e.to_string());
        source = e.source();
    }
    msg
}

impl Drop for ReqwestClient {
    fn drop(&mut self) {
        debug!("Dropping HTTP Client {}", &self.client_id);
    }
}

#[cfg(test)]
mod tests {
    use super::{error_with_sources, is_request_not_sent, Client, ClientConfig, ReqwestClient};
    use crate::httpx::error::ErrorKind;
    use crate::httpx::request::Request;
    use bytes::Bytes;
    use std::net::SocketAddr;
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

    // On a host with no system CA store this used to fail with "failed to build http client
    // builder error" under rustls-tls, even though a non-TLS client never needs trust roots.
    //
    // On Linux the rustls platform verifier reads roots only from SSL_CERT_DIR / SSL_CERT_FILE
    // when either is set, so an empty SSL_CERT_DIR simulates a host with no CA store. Env vars
    // are process-wide, so the test re-runs itself in a child process to keep them away from
    // other tests. Apple and Windows read roots from OS APIs, which env vars cannot empty.
    #[cfg(all(
        feature = "rustls-tls",
        not(feature = "native-tls"),
        target_os = "linux"
    ))]
    #[test]
    fn new_client_without_tls_config_builds_with_no_system_ca_store() {
        const CHILD_ENV: &str = "CB_TEST_NO_SYSTEM_CA_STORE_CHILD";
        const TEST_NAME: &str =
            "httpx::client::tests::new_client_without_tls_config_builds_with_no_system_ca_store";

        if std::env::var_os(CHILD_ENV).is_some() {
            ReqwestClient::new(ClientConfig::new()).unwrap();
            return;
        }

        let empty_cert_dir = std::env::temp_dir().join(format!(
            "couchbase-core-empty-ca-store-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&empty_cert_dir).unwrap();

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST_NAME, "--nocapture", "--test-threads=1"])
            .env(CHILD_ENV, "1")
            .env("SSL_CERT_DIR", &empty_cert_dir)
            .env_remove("SSL_CERT_FILE")
            .output()
            .unwrap();

        let _ = std::fs::remove_dir(&empty_cert_dir);

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "client build failed with no system CA store\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        // Guard against the filter matching nothing, which also exits successfully.
        assert!(
            stdout.contains("1 passed"),
            "child test did not run\nstdout:\n{stdout}"
        );
    }

    #[test]
    fn error_with_sources_includes_every_cause() {
        #[derive(Debug)]
        struct Chained(&'static str, Option<Box<Chained>>);

        impl std::fmt::Display for Chained {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.0)
            }
        }

        impl std::error::Error for Chained {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                self.1.as_deref().map(|e| e as _)
            }
        }

        let err = Chained(
            "builder error",
            Some(Box::new(Chained(
                "No CA certificates were loaded from the system",
                None,
            ))),
        );

        assert_eq!(
            error_with_sources(&err),
            "builder error: No CA certificates were loaded from the system"
        );
    }
}
