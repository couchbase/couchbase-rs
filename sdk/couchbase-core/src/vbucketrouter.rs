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

use crate::error::ErrorKind;
use crate::error::Result;
use crate::memdx::error::ServerErrorKind;
use crate::memdx::response::TryFromClientResponse;
use crate::nmvbhandler::NotMyVbucketConfigHandler;
use crate::vbucketmap::VbucketMap;
use arc_swap::{ArcSwap, Guard};
use std::future::Future;
use std::sync::Arc;
use tracing::debug;

pub(crate) trait VbucketRouter: Send + Sync {
    fn update_vbucket_info(&self, info: VbucketRoutingInfo);
    fn dispatch_by_key(&self, key: &[u8], vbucket_server_idx: u32) -> Result<(Arc<str>, u16)>;
    fn dispatch_to_vbucket(&self, vb_id: u16) -> Result<Arc<str>>;
}

#[derive(Clone, Debug)]
pub(crate) struct VbucketRoutingInfo {
    pub vbucket_info: Option<VbucketMap>,
    pub server_list: Vec<Arc<str>>,
    pub bucket_selected: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct VbucketRouterOptions {}

pub(crate) struct StdVbucketRouter {
    routing_info: ArcSwap<VbucketRoutingInfo>,
}

impl StdVbucketRouter {
    pub(crate) fn new(info: VbucketRoutingInfo, _opts: VbucketRouterOptions) -> Self {
        Self {
            routing_info: ArcSwap::new(Arc::new(info)),
        }
    }

    fn get_vbucket_info(info: &Guard<Arc<VbucketRoutingInfo>>) -> Result<&VbucketMap> {
        if let Some(i) = &info.vbucket_info {
            return Ok(i);
        }

        Err(ErrorKind::NoVbucketMap.into())
    }
}

impl VbucketRouter for StdVbucketRouter {
    fn update_vbucket_info(&self, info: VbucketRoutingInfo) {
        self.routing_info.store(Arc::new(info));
    }

    fn dispatch_by_key(&self, key: &[u8], vbucket_server_idx: u32) -> Result<(Arc<str>, u16)> {
        let info = self.routing_info.load();
        if !info.bucket_selected {
            return Err(ErrorKind::NoBucket.into());
        }
        let vbucket_info = Self::get_vbucket_info(&info)?;
        let vb_id = vbucket_info.vbucket_by_key(key);
        let idx = vbucket_info.node_by_vbucket(vb_id, vbucket_server_idx)?;

        if idx >= 0 {
            if let Some(server) = info.server_list.get(idx as usize) {
                return Ok((server.clone(), vb_id));
            }
        }

        Err(ErrorKind::NoServerAssigned {
            requested_vb_id: vb_id,
            vb_server_idx: vbucket_server_idx,
            num_replicas: vbucket_info.num_replicas(),
        }
        .into())
    }

    fn dispatch_to_vbucket(&self, vb_id: u16) -> Result<Arc<str>> {
        let info = self.routing_info.load();
        if !info.bucket_selected {
            return Err(ErrorKind::NoBucket.into());
        }
        let vbucket_info = Self::get_vbucket_info(&info)?;
        let idx = vbucket_info.node_by_vbucket(vb_id, 0)?;

        if idx >= 0 {
            if let Some(server) = info.server_list.get(idx as usize) {
                return Ok(server.clone());
            }
        }

        Err(ErrorKind::NoServerAssigned {
            requested_vb_id: vb_id,
            vb_server_idx: 0,
            num_replicas: vbucket_info.num_replicas(),
        }
        .into())
    }
}

pub(crate) async fn orchestrate_memd_routing<V, Resp, Fut>(
    vb: Arc<V>,
    nmvb_handler: Arc<impl NotMyVbucketConfigHandler>,
    key: &[u8],
    vb_server_idx: u32,
    mut operation: impl Fn(Arc<str>, u16) -> Fut,
) -> Result<Resp>
where
    V: VbucketRouter,
    Fut: Future<Output = Result<Resp>> + Send,
{
    let (mut endpoint, vb_id) = vb.dispatch_by_key(key, vb_server_idx)?;

    let err = match operation(endpoint.clone(), vb_id).await {
        Ok(r) => return Ok(r),
        Err(e) => e,
    };

    let (config, source_hostname, source_node) = if let ErrorKind::Memdx(memdx_err) = err.kind() {
        if memdx_err.is_server_error_kind(ServerErrorKind::NotMyVbucket) {
            if let Some(config) = memdx_err.has_server_config() {
                (
                    config,
                    memdx_err.dispatched_to_hostname(),
                    memdx_err.dispatched_to(),
                )
            } else {
                // This will automatically get retried by the retry manager.
                debug!("Received empty NMVB response");
                return Err(err);
            }
        } else {
            return Err(err);
        }
    } else {
        return Err(err);
    };

    if config.is_empty() {
        // This shouldn't happen.
        return Err(err);
    }

    // The hostname must come from the client that received the response, rather than being
    // looked up by endpoint, as the endpoint's target may have changed since dispatch.
    let Some(source_hostname) = source_hostname else {
        debug!("Received NMVB response without a source hostname");
        return Err(err);
    };

    nmvb_handler
        .clone()
        .not_my_vbucket_config(config, source_hostname, source_node.map(|n| n.as_str()))
        .await;

    Err(err)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use std::sync::Mutex;

    use crate::error::{Error, MemdxError, Result};
    use crate::memdx;
    use crate::memdx::error::{ServerError, ServerErrorKind};
    use crate::memdx::opcode::OpCode;
    use crate::memdx::status::Status;
    use crate::replica_helpers::next_replica_index_to_try;
    use crate::vbucketmap::VbucketMap;
    use crate::vbucketrouter::{
        orchestrate_memd_routing, NotMyVbucketConfigHandler, StdVbucketRouter, VbucketRouter,
        VbucketRouterOptions, VbucketRoutingInfo,
    };

    struct NVMBHandler {}

    impl NotMyVbucketConfigHandler for NVMBHandler {
        async fn not_my_vbucket_config(
            &self,
            config: &[u8],
            source_hostname: &str,
            source_node: Option<&str>,
        ) {
        }
    }

    /// The config, source hostname and source node of each call.
    type Received = (Vec<u8>, String, Option<String>);

    #[derive(Default)]
    struct RecordingNVMBHandler {
        received: Mutex<Vec<Received>>,
    }

    impl NotMyVbucketConfigHandler for RecordingNVMBHandler {
        async fn not_my_vbucket_config(
            &self,
            config: &[u8],
            source_hostname: &str,
            source_node: Option<&str>,
        ) {
            self.received.lock().unwrap().push((
                config.to_vec(),
                source_hostname.to_string(),
                source_node.map(str::to_string),
            ));
        }
    }

    fn nmvb_error(config: &[u8], dispatched_to_hostname: Option<&str>) -> Error {
        let server_err = ServerError::new(
            ServerErrorKind::NotMyVbucket,
            OpCode::Get,
            Status::NotMyVbucket,
            0,
        )
        .with_config(config.to_vec());

        let mut err = MemdxError::new(memdx::error::Error::from(server_err));
        if let Some(hostname) = dispatched_to_hostname {
            err = err
                .with_dispatched_to_hostname(hostname)
                .with_dispatched_to(format!("{hostname}:11210"));
        }

        Error::new_contextual_memdx_error(err)
    }

    fn single_node_router() -> StdVbucketRouter {
        StdVbucketRouter::new(
            VbucketRoutingInfo {
                vbucket_info: Some(VbucketMap::new(vec![vec![0]], 0).unwrap()),
                server_list: vec![Arc::from("kvep-node-8091")],
                bucket_selected: true,
            },
            VbucketRouterOptions {},
        )
    }

    #[tokio::test]
    async fn nmvb_config_uses_dispatching_client_hostname() {
        let handler = Arc::new(RecordingNVMBHandler::default());

        let res: Result<()> = orchestrate_memd_routing(
            Arc::new(single_node_router()),
            handler.clone(),
            b"key",
            0,
            |_, _| async { Err(nmvb_error(b"{}", Some("10.0.0.1"))) },
        )
        .await;

        assert!(res.is_err());
        assert_eq!(
            vec![(
                b"{}".to_vec(),
                "10.0.0.1".to_string(),
                Some("10.0.0.1:11210".to_string())
            )],
            *handler.received.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn nmvb_config_without_hostname_is_not_applied() {
        let handler = Arc::new(RecordingNVMBHandler::default());

        let res: Result<()> = orchestrate_memd_routing(
            Arc::new(single_node_router()),
            handler.clone(),
            b"key",
            0,
            |_, _| async { Err(nmvb_error(b"{}", None)) },
        )
        .await;

        assert!(res.is_err());
        assert!(handler.received.lock().unwrap().is_empty());
    }

    #[test]
    fn wrap_end_to_end_wraps_out_of_bounds_index_to_first_replica() {
        let routing_info = VbucketRoutingInfo {
            vbucket_info: Some(VbucketMap::new(vec![vec![0, 1, 2]], 2).unwrap()),
            server_list: vec![Arc::from("active"), Arc::from("node7"), Arc::from("node3")],
            bucket_selected: true,
        };
        let router = StdVbucketRouter::new(routing_info, VbucketRouterOptions {});

        let err = router.dispatch_by_key(b"key", 3).unwrap_err();

        let mut hops_left = None;
        let next = next_replica_index_to_try(&err, 3, &mut hops_left);
        assert_eq!(Some(1), next);

        let (endpoint, _) = router.dispatch_by_key(b"key", next.unwrap()).unwrap();
        assert_eq!("node7", &*endpoint);
    }

    #[test]
    fn dispatch_to_key() {
        let routing_info = VbucketRoutingInfo {
            vbucket_info: Option::from(
                VbucketMap::new(
                    vec![vec![0, 1], vec![1, 0], vec![0, 1], vec![0, 1], vec![1, 0]],
                    1,
                )
                .unwrap(),
            ),
            server_list: vec![Arc::from("endpoint1"), Arc::from("endpoint2")],
            bucket_selected: true,
        };

        let dispatcher = StdVbucketRouter::new(routing_info, VbucketRouterOptions {});

        let (endpoint, vb_id) = dispatcher.dispatch_by_key(b"key1", 0).unwrap();

        assert_eq!("endpoint2", &*endpoint);
        assert_eq!(1, vb_id);

        let (endpoint, vb_id) = dispatcher.dispatch_by_key(b"key2", 0).unwrap();

        assert_eq!("endpoint1", &*endpoint);
        assert_eq!(3, vb_id);

        let (endpoint, vb_id) = dispatcher.dispatch_by_key(b"key2", 1).unwrap();

        assert_eq!("endpoint2", &*endpoint);
        assert_eq!(3, vb_id);
    }

    #[test]
    fn dispatch_to_vbucket() {
        let routing_info = VbucketRoutingInfo {
            vbucket_info: Option::from(VbucketMap::new(vec![vec![0, 1], vec![1, 0]], 1).unwrap()),
            server_list: vec![Arc::from("endpoint1"), Arc::from("endpoint2")],
            bucket_selected: true,
        };

        let dispatcher = StdVbucketRouter::new(routing_info, VbucketRouterOptions {});

        let endpoint = dispatcher.dispatch_to_vbucket(0).unwrap();
        assert_eq!("endpoint1", &*endpoint);

        let endpoint = dispatcher.dispatch_to_vbucket(1).unwrap();
        assert_eq!("endpoint2", &*endpoint);
    }
}
