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

use bytes::Bytes;
use futures::{Stream, StreamExt, TryStreamExt};
use http::StatusCode;
use serde::de::DeserializeOwned;
use std::net::SocketAddr;

use crate::httpx::client::HttpAttempt;
use crate::httpx::connection_log::report_request_error;
use crate::httpx::error;
use crate::httpx::error::Error;
use crate::service_type::ServiceType;
use crate::stats::StatsCollector;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

#[derive(Debug)]
pub struct Response {
    inner: reqwest::Response,
    // To log and count the connection ending while the body is read.
    service: Option<ServiceType>,
    remote_addr: Option<SocketAddr>,
    stats: Option<Arc<StatsCollector>>,
    /// Ends with the body.
    attempt: HttpAttempt,
}

impl std::fmt::Debug for HttpAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HttpAttempt")
    }
}

impl From<reqwest::Response> for Response {
    fn from(value: reqwest::Response) -> Self {
        Self::new(value, None, None, HttpAttempt::inert())
    }
}

impl Response {
    pub(crate) fn new(
        inner: reqwest::Response,
        service: Option<ServiceType>,
        stats: Option<Arc<StatsCollector>>,
        attempt: HttpAttempt,
    ) -> Self {
        let remote_addr = inner.remote_addr();
        Self {
            inner,
            service,
            remote_addr,
            stats,
            attempt,
        }
    }

    pub fn status(&self) -> StatusCode {
        self.inner.status()
    }

    pub async fn bytes(self) -> error::Result<Bytes> {
        let (service, remote_addr, stats) = (self.service, self.remote_addr, self.stats);
        // Held until the body is read, so the attempt ends with it.
        let _attempt = self.attempt;
        self.inner.bytes().await.map_err(|e| {
            report_request_error(stats.as_deref(), service.as_ref(), remote_addr, None, &e);
            Error::new_message_error(format!("failed to read bytes from response: {e}"))
        })
    }

    pub fn bytes_stream(self) -> impl Stream<Item = error::Result<Bytes>> + Unpin {
        let (service, remote_addr, stats) = (self.service, self.remote_addr, self.stats);
        AttemptStream {
            inner: self.inner.bytes_stream().map_err(move |e| {
                report_request_error(stats.as_deref(), service.as_ref(), remote_addr, None, &e);
                Error::new_message_error(format!("failed to read bytes stream from response: {e}"))
            }),
            attempt: Some(self.attempt),
        }
    }

    pub async fn json<T: DeserializeOwned>(self) -> error::Result<T> {
        let (service, remote_addr, stats) = (self.service, self.remote_addr, self.stats);
        // Held until the body is read, so the attempt ends with it.
        let _attempt = self.attempt;
        self.inner.json().await.map_err(|e| {
            report_request_error(stats.as_deref(), service.as_ref(), remote_addr, None, &e);
            Error::new_decoding_error(format!("failed to decode body into json: {e}"))
        })
    }

    pub fn url(&self) -> &str {
        self.inner.url().as_str()
    }
}

/// Ends its attempt when the stream ends or fails, not only when dropped.
struct AttemptStream<S> {
    inner: S,
    attempt: Option<HttpAttempt>,
}

impl<S> Stream for AttemptStream<S>
where
    S: Stream<Item = error::Result<Bytes>> + Unpin,
{
    type Item = error::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = self.inner.poll_next_unpin(cx);
        if matches!(item, Poll::Ready(None) | Poll::Ready(Some(Err(_)))) {
            self.attempt = None;
        }
        item
    }
}
