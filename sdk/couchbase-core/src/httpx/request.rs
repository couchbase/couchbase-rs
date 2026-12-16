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

use crate::secret::{self, Secret};
use crate::service_type::ServiceType;
use bytes::Bytes;
use serde::Serialize;
use std::collections::HashMap;

#[non_exhaustive]
pub struct Request {
    pub(crate) method: http::Method,
    pub(crate) uri: String,
    pub(crate) auth: Option<Auth>,
    pub(crate) user_agent: Option<String>,
    pub(crate) content_type: Option<String>,
    pub(crate) body: Option<Bytes>,
    pub(crate) headers: HashMap<String, String>,
    pub(crate) unique_id: Option<String>,
    pub(crate) service: Option<ServiceType>,
    pub(crate) is_housekeeping: bool,
}

// The body and header values can hold credentials, so only the header names are shown.
impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .field("uri", &self.uri)
            .field("auth", &self.auth)
            .field("user_agent", &self.user_agent)
            .field("content_type", &self.content_type)
            .field("body", &secret::optional(&self.body))
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("unique_id", &self.unique_id)
            .field("service", &self.service)
            .field("is_housekeeping", &self.is_housekeeping)
            .finish()
    }
}

impl Request {
    pub fn new(method: http::Method, uri: impl Into<String>) -> Self {
        Self {
            method,
            uri: uri.into(),
            auth: None,
            user_agent: None,
            content_type: None,
            body: None,
            headers: HashMap::new(),
            unique_id: None,
            service: None,
            is_housekeeping: false,
        }
    }

    pub fn auth(mut self, auth: impl Into<Option<Auth>>) -> Self {
        self.auth = auth.into();
        self
    }

    pub fn user_agent(mut self, user_agent: impl Into<Option<String>>) -> Self {
        self.user_agent = user_agent.into();
        self
    }

    pub fn content_type(mut self, content_type: impl Into<Option<String>>) -> Self {
        self.content_type = content_type.into();
        self
    }

    pub fn body(mut self, body: impl Into<Option<Bytes>>) -> Self {
        self.body = body.into();
        self
    }

    pub fn unique_id(mut self, unique_id: impl Into<Option<String>>) -> Self {
        self.unique_id = unique_id.into();
        self
    }

    /// Named in connection log lines; a request with no service isn't counted in the stats.
    pub fn service(mut self, service: impl Into<Option<ServiceType>>) -> Self {
        self.service = service.into();
        self
    }

    /// Config fetches and the like, which the periodic stats don't count as attempts.
    pub fn housekeeping(mut self, is_housekeeping: bool) -> Self {
        self.is_housekeeping = is_housekeeping;
        self
    }

    pub fn add_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }
}

#[derive(PartialEq, Eq, Clone)]
pub struct BasicAuth {
    pub(crate) username: String,
    pub(crate) password: String,
}

impl std::fmt::Debug for BasicAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BasicAuth")
            .field("username", &self.username)
            .field("password", &Secret)
            .finish()
    }
}

impl BasicAuth {
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
        }
    }
}

#[derive(PartialEq, Eq, Clone)]
pub struct BearerAuth {
    pub(crate) token: String,
}

impl std::fmt::Debug for BearerAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BearerAuth")
            .field("token", &Secret)
            .finish()
    }
}

impl BearerAuth {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
#[non_exhaustive]
pub enum Auth {
    BasicAuth(BasicAuth),
    BearerAuth(BearerAuth),
    OnBehalfOf(OnBehalfOfInfo),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
#[non_exhaustive]
pub struct OnBehalfOfInfo {
    pub(crate) username: String,
    pub(crate) password_or_domain: OboPasswordOrDomain,
}

impl OnBehalfOfInfo {
    pub fn new(username: impl Into<String>, password_or_domain: OboPasswordOrDomain) -> Self {
        Self {
            username: username.into(),
            password_or_domain,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub enum OboPasswordOrDomain {
    Password(String),
    Domain(String),
}

impl std::fmt::Debug for OboPasswordOrDomain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OboPasswordOrDomain::Password(_) => f.debug_tuple("Password").field(&Secret).finish(),
            OboPasswordOrDomain::Domain(domain) => f.debug_tuple("Domain").field(domain).finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_header_names_but_not_values() {
        let req = Request::new(http::Method::GET, "http://localhost")
            .add_header("x-secret-header", "hunter2");

        let rendered = format!("{req:?}");
        assert!(rendered.contains("x-secret-header"), "{rendered}");
        assert!(!rendered.contains("hunter2"), "{rendered}");
    }
}
