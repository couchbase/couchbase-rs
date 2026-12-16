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

use crate::authenticator::Authenticator;
use crate::componentconfigs::NetworkAndCanonicalEndpoint;
use crate::error;
use crate::error::ErrorKind;
use crate::httpx::client::Client;
use crate::httpx::request::{Auth, BasicAuth, BearerAuth};
use crate::retrybesteffort::BackoffCalculator;
use crate::service_type::ServiceType;
use crate::stats::{request_scope, StatsService};
use crate::util::get_host_port_from_uri;
use rand::{Rng, RngExt};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use tracing::debug;

pub(crate) struct HttpComponent<C: Client> {
    service_type: ServiceType,
    user_agent: String,
    client: Arc<C>,

    state: Mutex<HttpComponentState>,
}

pub(crate) struct HttpComponentState {
    endpoints: HashMap<String, NetworkAndCanonicalEndpoint>,
    authenticator: Authenticator,
    node_uuids: NodeUuids,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct NodeUuids {
    /// Node UUID to endpoint id
    pub endpoint_ids: HashMap<String, String>,
    /// Whether different node UUIDs map to the same host and port, e.g. when connecting through
    /// Private Links.
    pub shared_endpoint: bool,
}

impl NodeUuids {
    pub fn new(
        endpoint_ids: HashMap<String, String>,
        endpoints: &HashMap<String, NetworkAndCanonicalEndpoint>,
    ) -> Self {
        let mut network_endpoints = HashSet::with_capacity(endpoint_ids.len());
        let shared_endpoint = endpoint_ids
            .values()
            .filter_map(|endpoint_id| endpoints.get(endpoint_id))
            .any(|endpoint| !network_endpoints.insert(endpoint.network_endpoint.as_str()));

        Self {
            endpoint_ids,
            shared_endpoint,
        }
    }
}

pub(crate) struct HttpEndpointProperties {
    pub auth: Auth,
    pub endpoint: String,
    pub canonical_endpoint: String,
    pub endpoint_id: Option<String>,
}

pub(crate) fn auth_from_authenticator(
    authenticator: &Authenticator,
    service_type: &ServiceType,
    host: &str,
) -> error::Result<Auth> {
    match authenticator {
        Authenticator::PasswordAuthenticator(authenticator) => {
            let creds = authenticator.get_credentials(service_type, host.to_string())?;
            Ok(Auth::BasicAuth(BasicAuth::new(
                creds.username,
                creds.password,
            )))
        }
        Authenticator::CertificateAuthenticator(authenticator) => {
            let creds = authenticator.get_credentials(service_type, host.to_string())?;
            Ok(Auth::BasicAuth(BasicAuth::new(
                creds.username,
                creds.password,
            )))
        }
        Authenticator::JwtAuthenticator(authenticator) => {
            Ok(Auth::BearerAuth(BearerAuth::new(authenticator.get_token())))
        }
    }
}

impl<C: Client> HttpComponent<C> {
    pub fn new(
        service_type: ServiceType,
        user_agent: String,
        client: Arc<C>,
        state: HttpComponentState,
    ) -> Self {
        Self {
            service_type,
            user_agent,
            client,
            state: Mutex::new(state),
        }
    }

    pub fn reconfigure(&self, state: HttpComponentState) {
        let mut state_guard = self.state.lock().unwrap();
        *state_guard = state;
    }

    pub fn select_specific_endpoint(
        &self,
        endpoint_id: &str,
    ) -> error::Result<(Arc<C>, HttpEndpointProperties)> {
        let guard = self.state.lock().unwrap();
        self.specific_endpoint(&guard, endpoint_id)
    }

    pub fn select_node_endpoint(
        &self,
        node_uuid: &str,
    ) -> error::Result<(Arc<C>, String, HttpEndpointProperties)> {
        let guard = self.state.lock().unwrap();
        let endpoint_id = guard
            .node_uuids
            .endpoint_ids
            .get(node_uuid)
            .ok_or_else(|| {
                error::Error::from(ErrorKind::NodeNotKnown {
                    node_uuid: node_uuid.to_string(),
                })
            })?;
        let (client, endpoint) = self.specific_endpoint(&guard, endpoint_id)?;
        Ok((client, endpoint_id.clone(), endpoint))
    }

    /// `preferred` if it is a known node UUID, and otherwise the UUID of a node selected at
    /// random. `None` if no node UUIDs are known. Checked under one lock, so that the choice
    /// reflects a single config.
    pub fn select_node_uuid(&self, preferred: Option<&str>) -> Option<String> {
        let guard = self.state.lock().unwrap();
        let endpoint_ids = &guard.node_uuids.endpoint_ids;
        if let Some(preferred) = preferred.filter(|uuid| endpoint_ids.contains_key(*uuid)) {
            return Some(preferred.to_string());
        }
        if endpoint_ids.is_empty() {
            return None;
        }

        let idx = rand::rng().random_range(0..endpoint_ids.len());
        endpoint_ids.keys().nth(idx).cloned()
    }

    /// Whether different nodes share the same host and port, so they cannot be told apart.
    pub fn nodes_share_endpoint(&self) -> bool {
        self.state.lock().unwrap().node_uuids.shared_endpoint
    }

    fn specific_endpoint(
        &self,
        state: &HttpComponentState,
        endpoint_id: &str,
    ) -> error::Result<(Arc<C>, HttpEndpointProperties)> {
        let mut found_endpoint = None;
        for (ep_id, endpoint) in &state.endpoints {
            if ep_id == endpoint_id {
                found_endpoint = Some(endpoint);
            }
        }

        let found_endpoint = if let Some(ep) = found_endpoint {
            ep
        } else {
            return Err(ErrorKind::EndpointNotKnown {
                endpoint: endpoint_id.to_string(),
            }
            .into());
        };

        let host = get_host_port_from_uri(&found_endpoint.network_endpoint)?;
        let auth = auth_from_authenticator(&state.authenticator, &self.service_type, &host)?;

        Ok((
            self.client.clone(),
            HttpEndpointProperties {
                endpoint_id: None,
                endpoint: found_endpoint.network_endpoint.clone(),
                canonical_endpoint: found_endpoint.canonical_endpoint.clone(),
                auth,
            },
        ))
    }

    pub fn select_endpoint(
        &self,
        endpoint_ids_to_ignore: &[String],
    ) -> error::Result<Option<(Arc<C>, HttpEndpointProperties)>> {
        let mut guard = self.state.lock().unwrap();
        let state = &*guard;

        // If there are no endpoints to query, we can't proceed.
        if state.endpoints.is_empty() {
            return Ok(None);
        }

        let mut remaining_endpoints = HashMap::new();
        let mut endpoint_ids = vec![];
        for (ep_id, endpoint) in &state.endpoints {
            if !endpoint_ids_to_ignore.contains(ep_id) {
                remaining_endpoints.insert(ep_id, endpoint);
                endpoint_ids.push(ep_id);
            }
        }

        // If there are no more endpoints to try, we can't proceed.
        if remaining_endpoints.is_empty() {
            return Ok(None);
        }

        let endpoint_idx = rand::rng().random_range(0..remaining_endpoints.len());
        let endpoint_id = endpoint_ids[endpoint_idx];
        let endpoint = remaining_endpoints[endpoint_id];

        let host = get_host_port_from_uri(&endpoint.network_endpoint)?;
        let auth = auth_from_authenticator(&state.authenticator, &self.service_type, &host)?;

        Ok(Some((
            self.client.clone(),
            HttpEndpointProperties {
                endpoint_id: Some(endpoint_id.clone()),
                endpoint: endpoint.network_endpoint.clone(),
                canonical_endpoint: endpoint.canonical_endpoint.clone(),
                auth,
            },
        )))
    }

    /// Names the request's stats service before endpoint selection, so a request that fails
    /// before sending still records its phases.
    fn claim_service(&self) {
        if let Some(service) = StatsService::from_service_type(self.service_type.clone()) {
            request_scope::http_service(service);
        }
    }

    pub fn user_agent(&self) -> &str {
        &self.user_agent
    }

    pub async fn orchestrate_endpoint<Resp, Fut>(
        &self,
        endpoint_id: Option<String>,
        operation: impl Fn(Arc<C>, String, String, String, Auth) -> Fut + Send + Sync,
    ) -> error::Result<Resp>
    where
        C: Client,
        Fut: Future<Output = error::Result<Resp>> + Send,
        Resp: Send,
    {
        self.claim_service();
        if let Some(endpoint_id) = endpoint_id {
            let (client, endpoint_properties) = self.select_specific_endpoint(&endpoint_id)?;

            return operation(
                client,
                endpoint_id,
                endpoint_properties.endpoint,
                endpoint_properties.canonical_endpoint,
                endpoint_properties.auth,
            )
            .await;
        }

        let (client, endpoint_properties) = if let Some(selected) = self.select_endpoint(&[])? {
            selected
        } else {
            return Err(ErrorKind::ServiceNotAvailable {
                service: self.service_type.clone(),
            }
            .into());
        };

        operation(
            client,
            endpoint_properties.endpoint_id.unwrap_or_default(),
            endpoint_properties.endpoint,
            endpoint_properties.canonical_endpoint,
            endpoint_properties.auth,
        )
        .await
    }

    /// Like `orchestrate_endpoint`, but sends the request to the node with `node_uuid` when given.
    /// The node is resolved when called, so that node UUIDs follow the latest config.
    pub async fn orchestrate_node_endpoint<Resp, Fut>(
        &self,
        node_uuid: Option<&str>,
        operation: impl Fn(Arc<C>, String, String, String, Auth) -> Fut + Send + Sync,
    ) -> error::Result<Resp>
    where
        C: Client,
        Fut: Future<Output = error::Result<Resp>> + Send,
        Resp: Send,
    {
        let Some(node_uuid) = node_uuid else {
            return self.orchestrate_endpoint(None, operation).await;
        };
        self.claim_service();

        let (client, endpoint_id, endpoint) = self.select_node_endpoint(node_uuid)?;

        operation(
            client,
            endpoint_id,
            endpoint.endpoint,
            endpoint.canonical_endpoint,
            endpoint.auth,
        )
        .await
    }

    pub fn get_all_targets<T>(
        &self,
        endpoint_ids_to_ignore: &[String],
    ) -> error::Result<(Arc<C>, Vec<T>)>
    where
        T: NodeTarget,
    {
        self.claim_service();
        let guard = self.state.lock().unwrap();
        let state = &*guard;

        let mut remaining_endpoints = HashMap::new();
        for (ep_id, endpoint) in &state.endpoints {
            if !endpoint_ids_to_ignore.contains(ep_id) {
                remaining_endpoints.insert(ep_id, endpoint);
            }
        }

        let mut targets = Vec::with_capacity(remaining_endpoints.len());
        for (_ep_id, endpoint) in remaining_endpoints {
            let host = get_host_port_from_uri(&endpoint.network_endpoint)?;
            let auth = auth_from_authenticator(&state.authenticator, &self.service_type, &host)?;

            targets.push(T::new(
                endpoint.network_endpoint.clone(),
                endpoint.canonical_endpoint.clone(),
                auth,
            ));
        }

        Ok((self.client.clone(), targets))
    }

    pub async fn ensure_resource<B, Fut, T>(
        &self,
        backoff: B,
        mut poll_fn: impl FnMut(Arc<C>, Vec<T>) -> Fut + Send + Sync,
    ) -> error::Result<()>
    where
        B: BackoffCalculator,
        Fut: Future<Output = error::Result<bool>> + Send,
        T: NodeTarget,
    {
        let mut attempt_idx = 0;
        loop {
            let (client, targets) = self.get_all_targets::<T>(&[])?;

            let success = poll_fn(client, targets).await?;
            if success {
                return Ok(());
            }

            let sleep = backoff.backoff(attempt_idx);
            debug!("Retrying ensure_resource, after {sleep:?}, attempt number: {attempt_idx}");

            request_scope::retry_wait(tokio::time::sleep(sleep)).await;
            attempt_idx += 1;
        }
    }
}

impl HttpComponentState {
    pub fn new(
        endpoints: HashMap<String, NetworkAndCanonicalEndpoint>,
        authenticator: Authenticator,
    ) -> Self {
        Self {
            endpoints,
            authenticator,
            node_uuids: NodeUuids::default(),
        }
    }

    pub fn with_node_uuids(mut self, node_uuids: NodeUuids) -> Self {
        self.node_uuids = node_uuids;
        self
    }
}

pub(crate) trait NodeTarget {
    fn new(endpoint: String, canonical_endpoint: String, auth: Auth) -> Self;
}

#[cfg(test)]
mod tests {
    use super::NodeUuids;
    use crate::componentconfigs::NetworkAndCanonicalEndpoint;
    use std::collections::HashMap;

    fn endpoint(url: &str) -> NetworkAndCanonicalEndpoint {
        NetworkAndCanonicalEndpoint {
            network_endpoint: url.to_string(),
            canonical_endpoint: url.to_string(),
        }
    }

    fn node_uuids_with_urls(url_a: &str, url_c: &str) -> NodeUuids {
        NodeUuids::new(
            HashMap::from([
                ("uuid-a".to_string(), "ep-a-8091".to_string()),
                ("uuid-c".to_string(), "ep-c-8091".to_string()),
            ]),
            &HashMap::from([
                ("ep-a-8091".to_string(), endpoint(url_a)),
                ("ep-c-8091".to_string(), endpoint(url_c)),
            ]),
        )
    }

    fn node_uuids() -> NodeUuids {
        node_uuids_with_urls("http://a:8093", "http://c:8093")
    }

    // Two node UUIDs behind one address, as seen through Capella Private Link.
    fn shared_node_uuids() -> NodeUuids {
        node_uuids_with_urls("https://pl.example:18093", "https://pl.example:18093")
    }

    #[test]
    fn node_uuids_shared_endpoint_detection() {
        assert!(!node_uuids().shared_endpoint);
        assert!(shared_node_uuids().shared_endpoint);
        // Same host, different port is still individually addressable.
        assert!(!node_uuids_with_urls("http://a:8093", "http://a:9093").shared_endpoint);
        assert!(!NodeUuids::default().shared_endpoint);
    }
}
