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
use futures::{Stream, TryStreamExt};
use http::StatusCode;
use serde::de::DeserializeOwned;
use std::net::SocketAddr;

use crate::httpx::connection_log::report_request_error;
use crate::httpx::error;
use crate::httpx::error::Error;
use crate::service_type::ServiceType;

#[derive(Debug)]
pub struct Response {
    inner: reqwest::Response,
    // To log the connection ending while the body is read.
    service: Option<ServiceType>,
    remote_addr: Option<SocketAddr>,
}

impl From<reqwest::Response> for Response {
    fn from(value: reqwest::Response) -> Self {
        Self::new(value, None)
    }
}

impl Response {
    pub(crate) fn new(inner: reqwest::Response, service: Option<ServiceType>) -> Self {
        let remote_addr = inner.remote_addr();
        Self {
            inner,
            service,
            remote_addr,
        }
    }

    pub fn status(&self) -> StatusCode {
        self.inner.status()
    }

    pub async fn bytes(self) -> error::Result<Bytes> {
        let (service, remote_addr) = (self.service, self.remote_addr);
        self.inner.bytes().await.map_err(|e| {
            report_request_error(service.as_ref(), remote_addr, None, &e);
            Error::new_message_error(format!("failed to read bytes from response: {e}"))
        })
    }

    pub fn bytes_stream(self) -> impl Stream<Item = error::Result<Bytes>> + Unpin {
        let (service, remote_addr) = (self.service, self.remote_addr);
        self.inner.bytes_stream().map_err(move |e| {
            report_request_error(service.as_ref(), remote_addr, None, &e);
            Error::new_message_error(format!("failed to read bytes stream from response: {e}"))
        })
    }

    pub async fn json<T: DeserializeOwned>(self) -> error::Result<T> {
        let (service, remote_addr) = (self.service, self.remote_addr);
        self.inner.json().await.map_err(|e| {
            report_request_error(service.as_ref(), remote_addr, None, &e);
            Error::new_decoding_error(format!("failed to decode body into json: {e}"))
        })
    }

    pub fn url(&self) -> &str {
        self.inner.url().as_str()
    }
}
