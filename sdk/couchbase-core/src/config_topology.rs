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

//! Topology change logging (SDK-RFC 87, "Topology changes").
//!
//! A [`TopologySummary`] holds the fields the change categories compare, with the partition map
//! hashed, so diffing two configs under the config manager's lock is cheap.

use crate::cbconfig::{TerseConfig, TerseExtNodeAltAddresses, TerseExtNodePorts};
use crate::error::{Error, ErrorKind};
use crate::log_redaction::{metadata, not_sensitive, system_data, user_data};
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap};
use std::fmt::{Display, Formatter};
use std::hash::{DefaultHasher, Hash, Hasher};
use tracing::{debug, info, warn};

/// What the server writes for a node's hostname when it doesn't know it.
pub(crate) const HOST_PLACEHOLDER: &str = "$HOST";

/// How much of a config that can't be parsed is logged.
const MAX_UNPARSED_CONFIG_LOG_BYTES: usize = 4096;
const MAX_CONFIG_ERROR_LOG_BYTES: usize = 512;

/// How the SDK came to receive a config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfigMechanism {
    Bootstrap,
    HttpBootstrap,
    Poll,
    /// Fetched after the server announced a new revision.
    Push,
    NotMyVbucket,
}

impl Display for ConfigMechanism {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ConfigMechanism::Bootstrap => "bootstrap",
            ConfigMechanism::HttpBootstrap => "HTTP bootstrap",
            ConfigMechanism::Poll => "poll",
            ConfigMechanism::Push => "push",
            ConfigMechanism::NotMyVbucket => "not-my-vbucket",
        })
    }
}

/// Which node sent a config, as `host:port`, and how.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConfigSource {
    pub node: String,
    pub mechanism: ConfigMechanism,
}

impl ConfigSource {
    pub(crate) fn new(node: impl Into<String>, mechanism: ConfigMechanism) -> Self {
        Self {
            node: node.into(),
            mechanism,
        }
    }
}

/// `from <node> (<mechanism>)`, with the node as system data.
struct FromSource<'a>(&'a ConfigSource);

impl Display for FromSource<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "from {} ({})",
            system_data(&self.0.node),
            self.0.mechanism
        )
    }
}

/// The cluster-level config, or a bucket's. Fixed per agent.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct ConfigScope {
    pub bucket_name: Option<String>,
}

impl ConfigScope {
    pub(crate) fn new(bucket_name: Option<String>) -> Self {
        Self { bucket_name }
    }
}

impl Display for ConfigScope {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match &self.bucket_name {
            Some(name) => write!(f, "config for bucket [{}]", metadata(name)),
            None => f.write_str("cluster-level config"),
        }
    }
}

/// A config revision, rendered as `epoch.rev`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Revision {
    pub epoch: i64,
    pub rev: i64,
}

impl Display for Revision {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.epoch, self.rev)
    }
}

/// One node of `nodesExt`, without `thisNode`, which differs by the node that sent the config.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NodeSummary {
    hostname: Option<String>,
    node_uuid: Option<String>,
    /// Holds the bucket's data, by the same rule as routing: among the first `nodes.len()`.
    has_data: bool,
    services: TerseExtNodePorts,
    alternate_addresses: BTreeMap<String, TerseExtNodeAltAddresses>,
    server_group: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct BucketSummary {
    capabilities: Option<Vec<String>>,
    node_locator: Option<String>,
    bucket_type: Option<String>,
    uuid: Option<String>,
    fast_forward_map: bool,
    num_replicas: Option<usize>,
    num_partitions: Option<usize>,
    partition_map_hash: Option<u64>,
    collections_manifest_uid: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct TopologySummary {
    nodes: Vec<NodeSummary>,
    cluster_capabilities: BTreeMap<String, Vec<String>>,
    cluster_uuid: Option<String>,
    cluster_name: Option<String>,
    /// `None` for a cluster-level config.
    bucket: Option<BucketSummary>,
}

impl TopologySummary {
    /// `host_placeholder` is the hostname `$HOST` was replaced with, if any: it is summarised
    /// as `$HOST` again, so the summary doesn't depend on which name the config was fetched
    /// through.
    pub(crate) fn new(config: &TerseConfig, host_placeholder: Option<&str>) -> Self {
        let unbracket = |h: &str| h.trim_start_matches('[').trim_end_matches(']').to_string();
        let placeholder = host_placeholder.map(unbracket);
        let hostname = |h: &Option<String>| -> Option<String> {
            h.as_ref().map(|h| {
                let h = unbracket(h);
                if placeholder.as_deref() == Some(h.as_str()) {
                    HOST_PLACEHOLDER.to_string()
                } else {
                    h
                }
            })
        };

        let num_data_nodes = config.nodes.as_ref().map_or(0, |n| n.len());
        let mut nodes: Vec<NodeSummary> = config
            .nodes_ext
            .iter()
            .enumerate()
            .map(|(i, n)| NodeSummary {
                hostname: hostname(&n.hostname),
                node_uuid: n.node_uuid.clone().filter(|uuid| !uuid.is_empty()),
                has_data: i < num_data_nodes,
                services: n.services.clone().unwrap_or_default(),
                alternate_addresses: n
                    .alternate_addresses
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            TerseExtNodeAltAddresses {
                                ports: v.ports.clone(),
                                hostname: hostname(&v.hostname),
                            },
                        )
                    })
                    .collect(),
                server_group: n.server_group.clone(),
            })
            .collect();
        // The same nodes listed in another order are not a change, unless it moves partitions
        // between them, which the partition map hash catches.
        // A host runs one node per management port, as the node identity in `parsedconfig.rs`.
        let node_key = |n: &NodeSummary| {
            (
                n.hostname.clone(),
                n.services.mgmt,
                n.node_uuid.clone(),
                n.services.kv,
                n.services.kv_ssl,
            )
        };
        nodes.sort_by_key(node_key);

        let data_nodes: Vec<_> = config
            .nodes_ext
            .iter()
            .take(num_data_nodes)
            .map(|n| {
                (
                    hostname(&n.hostname),
                    n.services.as_ref().and_then(|s| s.kv),
                    n.services.as_ref().and_then(|s| s.kv_ssl),
                )
            })
            .collect();
        let bucket = config.name.as_ref().map(|_| {
            let map = config.vbucket_server_map.as_ref();
            BucketSummary {
                capabilities: config.bucket_capabilities.as_deref().map(sorted),
                node_locator: config.node_locator.clone(),
                bucket_type: config.bucket_type.clone(),
                uuid: config.uuid.clone(),
                fast_forward_map: map.is_some_and(|m| m.vbucket_map_forward.is_some()),
                num_replicas: map.map(|m| m.num_replicas),
                num_partitions: map.map(|m| m.vbucket_map.len()),
                // Over the nodes each partition resolves to, as routing does, rather than their
                // indexes: reordered nodes with the same indexes move partitions.
                partition_map_hash: map.map(|m| {
                    let owner =
                        |idx: i16| usize::try_from(idx).ok().and_then(|i| data_nodes.get(i));
                    let mut hasher = DefaultHasher::new();
                    for replicas in &m.vbucket_map {
                        for &idx in replicas {
                            owner(idx).hash(&mut hasher);
                        }
                        // Keeps [[a, b], [c]] apart from [[a], [b, c]].
                        replicas.len().hash(&mut hasher);
                    }
                    hasher.finish()
                }),
                collections_manifest_uid: config.collections_manifest_uuid.clone(),
            }
        });

        Self {
            nodes,
            cluster_capabilities: config
                .cluster_capabilities
                .iter()
                .map(|(k, v)| (k.clone(), sorted(v)))
                .collect(),
            cluster_uuid: config.cluster_uuid.clone(),
            cluster_name: config.cluster_name.clone(),
            bucket,
        }
    }
}

/// Capabilities are sets: the order the server lists them in is not a change.
fn sorted(capabilities: &[String]) -> Vec<String> {
    let mut capabilities = capabilities.to_vec();
    capabilities.sort();
    capabilities.dedup();
    capabilities
}

/// The categories of change the RFC defines, in its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfigChange {
    Nodes,
    ClusterCapabilities,
    ClusterIdentity,
    BucketCapabilities,
    Locator,
    BucketType,
    BucketUuid,
    FastForwardMap,
    NumReplicas,
    NumPartitions,
    PartitionMap,
    CollectionsManifest,
}

impl ConfigChange {
    fn name(self) -> &'static str {
        match self {
            ConfigChange::Nodes => "NODES",
            ConfigChange::ClusterCapabilities => "CLUSTER_CAPABILITIES",
            ConfigChange::ClusterIdentity => "CLUSTER_IDENTITY",
            ConfigChange::BucketCapabilities => "BUCKET_CAPABILITIES",
            ConfigChange::Locator => "LOCATOR",
            ConfigChange::BucketType => "BUCKET_TYPE",
            ConfigChange::BucketUuid => "BUCKET_UUID",
            ConfigChange::FastForwardMap => "FAST_FORWARD_MAP",
            ConfigChange::NumReplicas => "NUM_REPLICAS",
            ConfigChange::NumPartitions => "NUM_PARTITIONS",
            ConfigChange::PartitionMap => "PARTITION_MAP",
            ConfigChange::CollectionsManifest => "COLLECTIONS_MANIFEST",
        }
    }

    /// Partition map moves are constant during a rebalance, and the manifest changes with every
    /// scope or collection created or dropped: neither is logged at INFO on its own.
    fn is_meaningful(self) -> bool {
        !matches!(
            self,
            ConfigChange::PartitionMap | ConfigChange::CollectionsManifest
        )
    }
}

pub(crate) fn diff(old: &TopologySummary, new: &TopologySummary) -> Vec<ConfigChange> {
    let mut changes = vec![];
    if old.nodes != new.nodes {
        changes.push(ConfigChange::Nodes);
    }
    if old.cluster_capabilities != new.cluster_capabilities {
        changes.push(ConfigChange::ClusterCapabilities);
    }
    if old.cluster_uuid != new.cluster_uuid || old.cluster_name != new.cluster_name {
        changes.push(ConfigChange::ClusterIdentity);
    }

    // A config that gains or loses its bucket (a takeover) compares against an empty one, so
    // every bucket field that is set shows as changed.
    if old.bucket.is_some() || new.bucket.is_some() {
        let empty = BucketSummary::default();
        let o = old.bucket.as_ref().unwrap_or(&empty);
        let n = new.bucket.as_ref().unwrap_or(&empty);
        let checks = [
            (
                o.capabilities != n.capabilities,
                ConfigChange::BucketCapabilities,
            ),
            (o.node_locator != n.node_locator, ConfigChange::Locator),
            (o.bucket_type != n.bucket_type, ConfigChange::BucketType),
            (o.uuid != n.uuid, ConfigChange::BucketUuid),
            (
                o.fast_forward_map != n.fast_forward_map,
                ConfigChange::FastForwardMap,
            ),
            (o.num_replicas != n.num_replicas, ConfigChange::NumReplicas),
            (
                o.num_partitions != n.num_partitions,
                ConfigChange::NumPartitions,
            ),
            (
                o.partition_map_hash != n.partition_map_hash,
                ConfigChange::PartitionMap,
            ),
            (
                o.collections_manifest_uid != n.collections_manifest_uid,
                ConfigChange::CollectionsManifest,
            ),
        ];
        changes.extend(checks.into_iter().filter(|(c, _)| *c).map(|(_, k)| k));
    }

    changes
}

/// `[NODES, FAST_FORWARD_MAP]`.
struct Changes<'a>(&'a [ConfigChange]);

impl Display for Changes<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("[")?;
        for (i, c) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            f.write_str(c.name())?;
        }
        f.write_str("]")
    }
}

/// The config as received, rendered as text without failing on invalid UTF-8. A bounded preview
/// of a config that failed to parse has its control characters escaped, so it stays on one line.
struct RawConfig<'a> {
    raw: &'a [u8],
    limit: Option<usize>,
}

impl Display for RawConfig<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Some(limit) = self.limit else {
            return f.write_str(&String::from_utf8_lossy(self.raw));
        };
        let raw = &self.raw[..self.raw.len().min(limit)];
        write_escaped(f, &String::from_utf8_lossy(raw))?;
        if raw.len() < self.raw.len() {
            write!(f, "... ({} bytes)", self.raw.len())?;
        }
        Ok(())
    }
}

fn write_escaped(f: &mut Formatter<'_>, text: &str) -> std::fmt::Result {
    for c in text.chars() {
        if c.is_control() {
            write!(f, "{}", c.escape_default())?;
        } else {
            write!(f, "{c}")?;
        }
    }
    Ok(())
}

/// A parse error can quote a value from the config in full, so it is bounded like the preview.
struct BoundedError<'a>(&'a dyn Display);

impl Display for BoundedError<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let text = self.0.to_string();
        if text.len() <= MAX_CONFIG_ERROR_LOG_BYTES {
            return write_escaped(f, &text);
        }
        let mut end = MAX_CONFIG_ERROR_LOG_BYTES;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        write_escaped(f, &text[..end])?;
        write!(f, "... ({} bytes)", text.len())
    }
}

pub(crate) fn log_first_config(
    scope: &ConfigScope,
    revision: Revision,
    source: Option<&ConfigSource>,
    raw: &Bytes,
) {
    match source {
        Some(source) => info!(
            "Saw {} for the first time, at revision {}, {}: {}",
            // The bucket name is tagged as metadata inside.
            not_sensitive(scope),
            not_sensitive(&revision),
            // The node is tagged as system data inside.
            not_sensitive(&FromSource(source)),
            system_data(&RawConfig { raw, limit: None }),
        ),
        None => info!(
            "Saw {} for the first time, at revision {}: {}",
            not_sensitive(scope),
            not_sensitive(&revision),
            system_data(&RawConfig { raw, limit: None }),
        ),
    }
}

/// Logs a config newer than the latest one: at INFO if anything meaningful changed, else DEBUG.
pub(crate) fn log_config_change(
    scope: &ConfigScope,
    old: Revision,
    new: Revision,
    changes: &[ConfigChange],
    source: Option<&ConfigSource>,
    raw: &Bytes,
) {
    let meaningful = changes.iter().any(|c| c.is_meaningful());
    let from = source.map(FromSource);
    let from: &dyn Display = match &from {
        Some(from) => from,
        None => &"from unknown source",
    };
    let raw = RawConfig { raw, limit: None };
    if meaningful {
        info!(
            "Change to {} (revision {} -> {}) {} {}: {}",
            not_sensitive(scope),
            not_sensitive(&old),
            not_sensitive(&new),
            not_sensitive(&Changes(changes)),
            not_sensitive(from),
            system_data(&raw),
        );
    } else {
        debug!(
            "Change to {} (revision {} -> {}) {} {}: {}",
            not_sensitive(scope),
            not_sensitive(&old),
            not_sensitive(&new),
            not_sensitive(&Changes(changes)),
            not_sensitive(from),
            system_data(&raw),
        );
    }
}

pub(crate) fn log_older_config(
    scope: &ConfigScope,
    current: Revision,
    received: Revision,
    source: Option<&ConfigSource>,
) {
    let node: &str = source.map_or("unknown node", |s| s.node.as_str());
    debug!(
        "Ignored {} from {}: revision {} is older than current {}",
        not_sensitive(scope),
        system_data(node),
        not_sensitive(&received),
        not_sensitive(&current),
    );
}

pub(crate) fn log_unparsed_config(
    scope: &ConfigScope,
    source: &ConfigSource,
    raw: &[u8],
    error: &dyn Display,
) {
    warn!(
        "Ignored {} {}, as it could not be parsed ({}): {}",
        not_sensitive(scope),
        not_sensitive(&FromSource(source)),
        user_data(&BoundedError(error)),
        system_data(&RawConfig {
            raw,
            limit: Some(MAX_UNPARSED_CONFIG_LOG_BYTES),
        }),
    );
}

/// WARN, except for a warming-up bucket's config (no partition map yet), which is sent on every
/// poll until the bucket is ready and so is DEBUG.
pub(crate) fn log_unusable_config(
    scope: &ConfigScope,
    source: &ConfigSource,
    raw: &[u8],
    error: &Error,
) {
    let raw = RawConfig {
        raw,
        limit: Some(MAX_UNPARSED_CONFIG_LOG_BYTES),
    };
    if matches!(error.kind(), ErrorKind::NoVbucketMap) {
        debug!(
            "Ignored {} {}, as it cannot be used ({}): {}",
            not_sensitive(scope),
            not_sensitive(&FromSource(source)),
            user_data(&BoundedError(error)),
            system_data(&raw),
        );
    } else {
        warn!(
            "Ignored {} {}, as it cannot be used ({}): {}",
            not_sensitive(scope),
            not_sensitive(&FromSource(source)),
            user_data(&BoundedError(error)),
            system_data(&raw),
        );
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::cbconfig::parse::parse_terse_config;
    use crate::log_redaction::tests::ScopedLogRedaction;
    use crate::test_support::{at_level, capture_logs};
    use serde_json::{json, Value};

    pub(crate) fn bucket_config() -> Value {
        json!({
            "rev": 10,
            "revEpoch": 1,
            "name": "travel-sample",
            "uuid": "b-uuid-1",
            "bucketType": "membase",
            "nodeLocator": "vbucket",
            "bucketCapabilities": ["rangeScan", "durableWrite"],
            "collectionsManifestUid": "5",
            "vBucketServerMap": {
                "hashAlgorithm": "CRC",
                "numReplicas": 1,
                "serverList": ["10.0.0.1:11210", "10.0.0.2:11210"],
                "vBucketMap": [[0, 1], [1, 0]]
            },
            "nodes": [{"hostname": "10.0.0.1:8091"}, {"hostname": "10.0.0.2:8091"}],
            "nodesExt": [
                {
                    "hostname": "10.0.0.1",
                    "thisNode": true,
                    "services": {"kv": 11210, "mgmt": 8091, "n1ql": 8093},
                    "serverGroup": "Group 1"
                },
                {
                    "hostname": "10.0.0.2",
                    "services": {"kv": 11210, "mgmt": 8091},
                    "serverGroup": "Group 1"
                }
            ],
            "clusterCapabilitiesVer": [1, 0],
            "clusterCapabilities": {"n1ql": ["enhancedPreparedStatements"]},
            "clusterUUID": "c-uuid",
            "clusterName": "prod"
        })
    }

    fn summary(config: &Value) -> TopologySummary {
        let raw = serde_json::to_vec(config).unwrap();
        TopologySummary::new(&parse_terse_config(&raw, "10.0.0.1").unwrap(), None)
    }

    #[test]
    fn host_placeholder_does_not_depend_on_the_source() {
        let mut config = bucket_config();
        config["nodesExt"] =
            json!([{"hostname": "$HOST", "services": {"kv": 11210, "mgmt": 8091}}]);
        let raw = serde_json::to_vec(&config).unwrap();
        let via =
            |host: &str| TopologySummary::new(&parse_terse_config(&raw, host).unwrap(), Some(host));

        // The same config fetched through different names for the same node.
        assert!(diff(&via("::1"), &via("[::1]")).is_empty());
        assert!(diff(&via("localhost"), &via("127.0.0.1")).is_empty());

        // A real rename still shows.
        let mut renamed = config.clone();
        renamed["nodesExt"][0]["hostname"] = json!("10.0.0.9");
        let raw = serde_json::to_vec(&renamed).unwrap();
        let renamed = TopologySummary::new(&parse_terse_config(&raw, "::1").unwrap(), None);
        assert!(diff(&via("::1"), &renamed).contains(&ConfigChange::Nodes));
    }

    #[test]
    fn an_unexpected_fast_forward_map_shape_still_parses() {
        let mut config = bucket_config();
        config["vBucketServerMap"]["vBucketMapForward"] = json!({"unexpected": "shape"});
        let raw = serde_json::to_vec(&config).unwrap();
        let summary = TopologySummary::new(&parse_terse_config(&raw, "10.0.0.1").unwrap(), None);
        assert_eq!(
            diff(&self::summary(&bucket_config()), &summary),
            vec![ConfigChange::FastForwardMap]
        );
    }

    fn changes_after(edit: impl FnOnce(&mut Value)) -> Vec<ConfigChange> {
        let old = bucket_config();
        let mut new = old.clone();
        edit(&mut new);
        diff(&summary(&old), &summary(&new))
    }

    #[test]
    fn identical_configs_have_no_changes() {
        assert!(changes_after(|_| {}).is_empty());
        // Only the revision changed: nothing to report.
        assert!(changes_after(|c| c["rev"] = json!(11)).is_empty());
        // Fields no category covers are ignored.
        assert!(changes_after(|c| c["someFutureField"] = json!(1)).is_empty());
    }

    #[test]
    fn reordered_nodes_are_a_change_only_if_partitions_move() {
        assert_eq!(
            changes_after(|c| c["nodesExt"].as_array_mut().unwrap().reverse()),
            vec![ConfigChange::PartitionMap]
        );
        assert!(changes_after(|c| {
            c["nodesExt"].as_array_mut().unwrap().reverse();
            c["vBucketServerMap"]["vBucketMap"] = json!([[1, 0], [0, 1]]);
        })
        .is_empty());
    }

    #[test]
    fn reordered_nodes_on_one_host_are_not_a_change() {
        let with_query_nodes = |first: u16, second: u16| {
            let mut c = bucket_config();
            let nodes = c["nodesExt"].as_array_mut().unwrap();
            for mgmt in [first, second] {
                nodes.push(json!({
                    "hostname": "10.0.0.5",
                    "services": {"mgmt": mgmt, "n1ql": mgmt + 2},
                }));
            }
            c
        };
        let old = with_query_nodes(9000, 9001);
        let new = with_query_nodes(9001, 9000);
        assert!(diff(&summary(&old), &summary(&new)).is_empty());
    }

    #[test]
    fn a_node_joining_the_bucket_is_a_nodes_change() {
        let old = {
            let mut c = bucket_config();
            c["nodes"].as_array_mut().unwrap().truncate(1);
            c["vBucketServerMap"]["vBucketMap"] = json!([[0, -1], [0, -1]]);
            c
        };
        let mut new = old.clone();
        new["nodes"] = bucket_config()["nodes"].clone();
        assert_eq!(
            diff(&summary(&old), &summary(&new)),
            vec![ConfigChange::Nodes]
        );
    }

    #[test]
    fn capability_order_is_ignored() {
        assert!(changes_after(|c| {
            c["bucketCapabilities"] = json!(["durableWrite", "rangeScan"]);
            c["clusterCapabilities"]["n1ql"] =
                json!(["enhancedPreparedStatements", "enhancedPreparedStatements"]);
        })
        .is_empty());
    }

    #[test]
    fn this_node_is_ignored() {
        assert!(changes_after(|c| {
            c["nodesExt"][0]["thisNode"] = json!(false);
            c["nodesExt"][1]["thisNode"] = json!(true);
        })
        .is_empty());
    }

    #[test]
    fn each_category_is_detected() {
        use ConfigChange::*;
        type Edit = Box<dyn FnOnce(&mut Value)>;
        let cases: Vec<(Vec<ConfigChange>, Edit)> = vec![
            (
                // A data node: its partitions now resolve to another address.
                vec![Nodes, PartitionMap],
                Box::new(|c| c["nodesExt"][1]["hostname"] = json!("10.0.0.3")),
            ),
            (
                vec![Nodes],
                Box::new(|c| c["nodesExt"][1]["services"]["n1ql"] = json!(8093)),
            ),
            (
                vec![Nodes],
                // A service the SDK has no field for.
                Box::new(|c| c["nodesExt"][1]["services"]["newService"] = json!(9999)),
            ),
            (
                vec![Nodes],
                Box::new(|c| c["nodesExt"][1]["serverGroup"] = json!("Group 2")),
            ),
            (
                vec![Nodes],
                Box::new(|c| c["nodesExt"][1]["nodeUUID"] = json!("n-uuid-2")),
            ),
            (
                vec![Nodes],
                Box::new(|c| {
                    c["nodesExt"][1]["alternateAddresses"] =
                        json!({"external": {"hostname": "ext", "ports": {"kv": 1}}})
                }),
            ),
            (
                vec![Nodes, PartitionMap],
                Box::new(|c| c["nodesExt"].as_array_mut().unwrap().truncate(1)),
            ),
            (
                vec![ClusterCapabilities],
                Box::new(|c| c["clusterCapabilities"]["search"] = json!(["vectorSearch"])),
            ),
            (
                vec![ClusterIdentity],
                Box::new(|c| c["clusterUUID"] = json!("other")),
            ),
            (
                vec![ClusterIdentity],
                Box::new(|c| c["clusterName"] = json!("other")),
            ),
            (
                vec![BucketCapabilities],
                Box::new(|c| c["bucketCapabilities"] = json!(["rangeScan"])),
            ),
            (
                vec![Locator],
                Box::new(|c| c["nodeLocator"] = json!("ketama")),
            ),
            (
                vec![BucketType],
                Box::new(|c| c["bucketType"] = json!("ephemeral")),
            ),
            (
                vec![BucketUuid],
                Box::new(|c| c["uuid"] = json!("b-uuid-2")),
            ),
            (
                vec![FastForwardMap],
                Box::new(|c| c["vBucketServerMap"]["vBucketMapForward"] = json!([[1, 0], [0, 1]])),
            ),
            (
                vec![NumReplicas],
                Box::new(|c| c["vBucketServerMap"]["numReplicas"] = json!(2)),
            ),
            (
                vec![PartitionMap],
                Box::new(|c| c["vBucketServerMap"]["vBucketMap"] = json!([[1, 0], [0, 1]])),
            ),
            (
                vec![CollectionsManifest],
                Box::new(|c| c["collectionsManifestUid"] = json!("6")),
            ),
        ];

        for (expected, edit) in cases {
            assert_eq!(changes_after(edit), expected);
        }

        // A different partition count also changes the map's contents.
        assert_eq!(
            changes_after(|c| c["vBucketServerMap"]["vBucketMap"] = json!([[0, 1]])),
            vec![NumPartitions, PartitionMap]
        );
    }

    #[test]
    fn meaningful_categories() {
        use ConfigChange::*;
        for c in [
            Nodes,
            ClusterCapabilities,
            ClusterIdentity,
            BucketCapabilities,
            Locator,
            BucketType,
            BucketUuid,
            FastForwardMap,
            NumReplicas,
            NumPartitions,
        ] {
            assert!(c.is_meaningful(), "{c:?}");
        }
        assert!(!PartitionMap.is_meaningful());
        assert!(!CollectionsManifest.is_meaningful());
    }

    #[test]
    fn a_cluster_config_has_no_bucket_categories() {
        let mut config = bucket_config();
        let obj = config.as_object_mut().unwrap();
        for key in [
            "name",
            "uuid",
            "bucketType",
            "nodeLocator",
            "bucketCapabilities",
            "collectionsManifestUid",
            "vBucketServerMap",
        ] {
            obj.remove(key);
        }
        let mut new = config.clone();
        new["clusterCapabilities"]["search"] = json!(["vectorSearch"]);
        assert_eq!(
            diff(&summary(&config), &summary(&new)),
            vec![ConfigChange::ClusterCapabilities]
        );
    }

    fn source() -> ConfigSource {
        ConfigSource::new("10.0.0.2:11210", ConfigMechanism::Push)
    }

    fn rev(rev: i64) -> Revision {
        Revision { epoch: 1, rev }
    }

    #[test]
    fn a_meaningful_change_is_info_with_every_fact() {
        let _redaction = ScopedLogRedaction::new(false);
        let raw = Bytes::from_static(br#"{"rev":20}"#);
        let scope = ConfigScope::new(Some("travel-sample".to_string()));
        let ((), lines) = capture_logs(|| {
            log_config_change(
                &scope,
                rev(10),
                rev(20),
                &[ConfigChange::Nodes, ConfigChange::PartitionMap],
                Some(&source()),
                &raw,
            )
        });
        let info = at_level(&lines, "INFO");
        assert_eq!(info.len(), 1, "{lines:?}");
        assert!(
            info[0].ends_with(
                r#"Change to config for bucket [travel-sample] (revision 1.10 -> 1.20) [NODES, PARTITION_MAP] from 10.0.0.2:11210 (push): {"rev":20}"#
            ),
            "{}",
            info[0]
        );
    }

    #[test]
    fn only_a_warming_up_bucket_config_is_ignored_quietly() {
        let ((), lines) = capture_logs(|| {
            log_unusable_config(
                &ConfigScope::default(),
                &source(),
                b"{}",
                &Error::from(ErrorKind::NoVbucketMap),
            );
            log_unusable_config(
                &ConfigScope::default(),
                &source(),
                b"{}",
                &Error::from(ErrorKind::InvalidVbucket {
                    requested_vb_id: 5,
                    num_vbuckets: 2,
                }),
            );
        });
        assert_eq!(at_level(&lines, "DEBUG").len(), 1, "{lines:?}");
        assert_eq!(at_level(&lines, "WARN").len(), 1, "{lines:?}");
    }

    #[test]
    fn a_change_with_nothing_meaningful_is_debug() {
        let raw = Bytes::from_static(b"{}");
        let ((), lines) = capture_logs(|| {
            log_config_change(
                &ConfigScope::default(),
                rev(10),
                rev(11),
                &[
                    ConfigChange::PartitionMap,
                    ConfigChange::CollectionsManifest,
                ],
                Some(&source()),
                &raw,
            );
            log_config_change(&ConfigScope::default(), rev(11), rev(12), &[], None, &raw);
        });
        assert!(at_level(&lines, "INFO").is_empty(), "{lines:?}");
        let debug = at_level(&lines, "DEBUG");
        assert_eq!(debug.len(), 2, "{lines:?}");
        assert!(
            debug[0].contains("Change to cluster-level config"),
            "{}",
            debug[0]
        );
        assert!(debug[1].contains("[] from unknown source"), "{}", debug[1]);
    }

    #[test]
    fn first_config_is_info() {
        let _redaction = ScopedLogRedaction::new(false);
        let raw = Bytes::from_static(br#"{"rev":10}"#);
        let src = ConfigSource::new("10.0.0.1:11210", ConfigMechanism::Bootstrap);
        let ((), lines) =
            capture_logs(|| log_first_config(&ConfigScope::default(), rev(10), Some(&src), &raw));
        let info = at_level(&lines, "INFO");
        assert_eq!(info.len(), 1, "{lines:?}");
        assert!(
            info[0].ends_with(
                r#"Saw cluster-level config for the first time, at revision 1.10, from 10.0.0.1:11210 (bootstrap): {"rev":10}"#
            ),
            "{}",
            info[0]
        );
    }

    #[test]
    fn older_config_is_debug_with_node_and_revisions() {
        let _redaction = ScopedLogRedaction::new(false);
        let scope = ConfigScope::new(Some("b".to_string()));
        let ((), lines) =
            capture_logs(|| log_older_config(&scope, rev(20), rev(19), Some(&source())));
        let debug = at_level(&lines, "DEBUG");
        assert_eq!(debug.len(), 1, "{lines:?}");
        assert!(
            debug[0].ends_with(
                "Ignored config for bucket [b] from 10.0.0.2:11210: revision 1.19 is older than current 1.20"
            ),
            "{}",
            debug[0]
        );
    }

    #[test]
    fn unparsed_config_is_warn_and_truncated() {
        let _redaction = ScopedLogRedaction::new(false);
        let mut raw = b"{\"rev\":1,".to_vec();
        raw.resize(10_000, b'x');
        let ((), lines) = capture_logs(|| {
            log_unparsed_config(&ConfigScope::default(), &source(), &raw, &"bad JSON")
        });
        let warn = at_level(&lines, "WARN");
        assert_eq!(warn.len(), 1, "{lines:?}");
        assert!(
            warn[0].contains(
                "Ignored cluster-level config from 10.0.0.2:11210 (push), as it could not be parsed (bad JSON): {\"rev\":1,xxx"
            ),
            "{}",
            warn[0]
        );
        assert!(
            warn[0].ends_with("... (10000 bytes)"),
            "{}",
            &warn[0][warn[0].len() - 40..]
        );
        assert!(warn[0].len() < 4096 + 200, "{}", warn[0].len());
    }

    #[test]
    fn unparsed_config_stays_on_one_line() {
        let _redaction = ScopedLogRedaction::new(false);
        let raw = b"{\"rev\":1,\nWARN forged\r\n";
        let ((), lines) = capture_logs(|| {
            log_unparsed_config(&ConfigScope::default(), &source(), raw, &"bad JSON")
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].ends_with(r#"{"rev":1,\nWARN forged\r\n"#),
            "{}",
            lines[0]
        );
    }

    #[test]
    fn a_long_parse_error_is_bounded() {
        let _redaction = ScopedLogRedaction::new(false);
        let error = format!("invalid type: string \"{}\"", "x".repeat(10_000));
        let ((), lines) =
            capture_logs(|| log_unparsed_config(&ConfigScope::default(), &source(), b"{}", &error));
        assert_eq!(lines.len(), 1, "{lines:?}");
        let suffix = format!("... ({} bytes)): {{}}", error.len());
        assert!(lines[0].ends_with(&suffix), "{}", lines[0]);
        assert!(lines[0].len() < 1024, "{}", lines[0].len());
    }

    #[test]
    fn redaction_tags_bucket_node_and_config() {
        let _redaction = ScopedLogRedaction::new(true);
        let raw = Bytes::from_static(br#"{"rev":20}"#);
        let scope = ConfigScope::new(Some("travel-sample".to_string()));
        let ((), lines) = capture_logs(|| {
            log_config_change(
                &scope,
                rev(10),
                rev(20),
                &[ConfigChange::Nodes],
                Some(&source()),
                &raw,
            )
        });
        let line = at_level(&lines, "INFO")[0];
        assert!(line.contains("bucket [<md>travel-sample</md>]"), "{line}");
        assert!(
            line.contains("from <sd>10.0.0.2:11210</sd> (push)"),
            "{line}"
        );
        assert!(line.ends_with(r#": <sd>{"rev":20}</sd>"#), "{line}");
    }

    #[test]
    fn invalid_utf8_never_fails() {
        let raw = Bytes::from_static(b"{\xff\xfe}");
        let ((), lines) =
            capture_logs(|| log_first_config(&ConfigScope::default(), rev(1), None, &raw));
        assert_eq!(at_level(&lines, "INFO").len(), 1, "{lines:?}");
    }
}
