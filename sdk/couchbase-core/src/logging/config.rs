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

use super::log_at;
use crate::error::{Error, ErrorKind};
use crate::log_redaction::{metadata, not_sensitive, system_data, user_data};
use serde_json::Value;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use tracing::{debug, info, Level};

const MAX_UNPARSED_CONFIG_LOG_BYTES: usize = 4096;
const MAX_CONFIG_ERROR_LOG_BYTES: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfigMechanism {
    Bootstrap,
    HttpBootstrap,
    Poll,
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

struct FromSource<'a>(Option<&'a ConfigSource>);

impl Display for FromSource<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(source) => write!(
                f,
                "from {} ({})",
                system_data(&source.node),
                source.mechanism
            ),
            None => f.write_str("from unknown source"),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ConfigScope {
    pub bucket_name: Option<String>,
    /// A hash of the last config from each node that was ignored with a WARN. Shared by clones,
    /// so an agent uses clones of one scope.
    ignored: Arc<Mutex<HashMap<String, u64>>>,
}

impl ConfigScope {
    pub(crate) fn new(bucket_name: Option<String>) -> Self {
        Self {
            bucket_name,
            ignored: Default::default(),
        }
    }

    /// WARN the first time a node sends this config, then DEBUG: a config that is ignored never
    /// becomes the latest, so it is received again on every poll. Its revision may be unreadable,
    /// so it is recognised by its content.
    fn ignored_level(&self, source: &ConfigSource, raw: &[u8]) -> Level {
        let mut hasher = DefaultHasher::new();
        raw.hash(&mut hasher);
        let hash = hasher.finish();
        let previous = self
            .ignored
            .lock()
            .unwrap()
            .insert(source.node.clone(), hash);
        if previous == Some(hash) {
            Level::DEBUG
        } else {
            Level::WARN
        }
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

    fn is_meaningful(self) -> bool {
        !matches!(
            self,
            ConfigChange::PartitionMap | ConfigChange::CollectionsManifest
        )
    }
}

/// The fields RFC 0087 compares, so a field added by a future server is not a change.
const NODE_FIELDS: [&str; 4] = ["hostname", "services", "alternateAddresses", "serverGroup"];

fn nodes(config: &Value) -> Vec<[&Value; NODE_FIELDS.len()]> {
    config["nodesExt"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|node| NODE_FIELDS.map(|field| &node[field]))
        .collect()
}

fn same_nodes(old: &Value, new: &Value) -> bool {
    let mut remaining = nodes(new);
    nodes(old)
        .iter()
        .all(|node| match remaining.iter().position(|n| n == node) {
            Some(i) => {
                remaining.swap_remove(i);
                true
            }
            None => false,
        })
        && remaining.is_empty()
}

/// Compares the raw JSON, so `$HOST` and fields the SDK does not parse compare as sent.
pub(crate) fn diff(old: &[u8], new: &[u8]) -> Vec<ConfigChange> {
    let old: Value = serde_json::from_slice(old).unwrap_or_default();
    let new: Value = serde_json::from_slice(new).unwrap_or_default();
    let (old_map, new_map) = (&old["vBucketServerMap"], &new["vBucketServerMap"]);
    let len = |v: &Value| v.as_array().map(Vec::len);
    let changed = |key: &str| old[key] != new[key];

    [
        (!same_nodes(&old, &new), ConfigChange::Nodes),
        (
            changed("clusterCapabilities"),
            ConfigChange::ClusterCapabilities,
        ),
        (
            changed("clusterUUID") || changed("clusterName"),
            ConfigChange::ClusterIdentity,
        ),
        (
            changed("bucketCapabilities"),
            ConfigChange::BucketCapabilities,
        ),
        (changed("nodeLocator"), ConfigChange::Locator),
        (changed("bucketType"), ConfigChange::BucketType),
        (changed("uuid"), ConfigChange::BucketUuid),
        (
            old_map["vBucketMapForward"].is_null() != new_map["vBucketMapForward"].is_null(),
            ConfigChange::FastForwardMap,
        ),
        (
            old_map["numReplicas"] != new_map["numReplicas"],
            ConfigChange::NumReplicas,
        ),
        (
            len(&old_map["vBucketMap"]) != len(&new_map["vBucketMap"]),
            ConfigChange::NumPartitions,
        ),
        (
            old_map["vBucketMap"] != new_map["vBucketMap"],
            ConfigChange::PartitionMap,
        ),
        (
            changed("collectionsManifestUid"),
            ConfigChange::CollectionsManifest,
        ),
    ]
    .into_iter()
    .filter_map(|(changed, change)| changed.then_some(change))
    .collect()
}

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

struct RawConfig<'a>(&'a [u8]);

impl Display for RawConfig<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&String::from_utf8_lossy(self.0))
    }
}

/// Truncated, with control characters escaped so a malformed input stays on one line.
struct Bounded {
    text: String,
    truncated: Option<usize>,
}

impl Bounded {
    fn new(text: impl Display, limit: usize) -> Self {
        let text = text.to_string();
        let total = text.len();
        Self::truncated(text, total, limit)
    }

    fn raw(raw: &[u8], limit: usize) -> Self {
        let text = String::from_utf8_lossy(&raw[..raw.len().min(limit)]).into_owned();
        Self::truncated(text, raw.len(), limit)
    }

    fn truncated(mut text: String, total: usize, limit: usize) -> Self {
        let mut end = text.len().min(limit);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        let truncated = end < text.len() || total > limit;
        text.truncate(end);
        Self {
            text,
            truncated: truncated.then_some(total),
        }
    }
}

impl Display for Bounded {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        for c in self.text.chars() {
            if c.is_control() {
                write!(f, "{}", c.escape_default())?;
            } else {
                write!(f, "{c}")?;
            }
        }
        if let Some(total) = self.truncated {
            write!(f, "... ({total} bytes)")?;
        }
        Ok(())
    }
}

pub(crate) fn log_first_config(
    scope: &ConfigScope,
    revision: Revision,
    source: Option<&ConfigSource>,
    raw: &[u8],
) {
    info!(
        "Saw {} for the first time, at revision {}, {}: {}",
        not_sensitive(scope),
        not_sensitive(&revision),
        not_sensitive(&FromSource(source)),
        system_data(&RawConfig(raw)),
    );
}

pub(crate) fn log_config_change(
    scope: &ConfigScope,
    old: Revision,
    new: Revision,
    changes: &[ConfigChange],
    source: Option<&ConfigSource>,
    raw: &[u8],
) {
    let level = if changes.iter().any(|c| c.is_meaningful()) {
        Level::INFO
    } else {
        Level::DEBUG
    };
    log_at(
        level,
        &format_args!(
            "Change to {} (revision {} -> {}) {} {}: {}",
            not_sensitive(scope),
            not_sensitive(&old),
            not_sensitive(&new),
            not_sensitive(&Changes(changes)),
            not_sensitive(&FromSource(source)),
            system_data(&RawConfig(raw)),
        ),
    );
}

pub(crate) fn log_older_config(
    scope: &ConfigScope,
    current: Revision,
    received: Revision,
    source: Option<&ConfigSource>,
) {
    debug!(
        "Ignored {} from {}: revision {} is older than current {}",
        not_sensitive(scope),
        system_data(source.map_or("unknown node", |s| s.node.as_str())),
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
    log_at(
        scope.ignored_level(source, raw),
        &format_args!(
            "Ignored {} {}, as it could not be parsed ({}): {}",
            not_sensitive(scope),
            not_sensitive(&FromSource(Some(source))),
            user_data(&Bounded::new(error, MAX_CONFIG_ERROR_LOG_BYTES)),
            system_data(&Bounded::raw(raw, MAX_UNPARSED_CONFIG_LOG_BYTES)),
        ),
    );
}

/// A warming-up bucket has no partition map and is resent on every poll until ready.
pub(crate) fn log_unusable_config(
    scope: &ConfigScope,
    source: &ConfigSource,
    raw: &[u8],
    error: &Error,
) {
    let level = if matches!(error.kind(), ErrorKind::NoVbucketMap) {
        Level::DEBUG
    } else {
        scope.ignored_level(source, raw)
    };
    log_at(
        level,
        &format_args!(
            "Ignored {} {}, as it cannot be used ({}): {}",
            not_sensitive(scope),
            not_sensitive(&FromSource(Some(source))),
            user_data(&Bounded::new(error, MAX_CONFIG_ERROR_LOG_BYTES)),
            system_data(&Bounded::raw(raw, MAX_UNPARSED_CONFIG_LOG_BYTES)),
        ),
    );
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::log_redaction::tests::ScopedLogRedaction;
    use crate::test_support::{at_level, capture_logs};
    use serde_json::json;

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

    fn changes_after(edit: impl FnOnce(&mut Value)) -> Vec<ConfigChange> {
        let old = bucket_config();
        let mut new = old.clone();
        edit(&mut new);
        diff(old.to_string().as_bytes(), new.to_string().as_bytes())
    }

    #[test]
    fn unchanged_categories_are_not_changes() {
        assert!(changes_after(|_| {}).is_empty());
        assert!(changes_after(|c| c["rev"] = json!(11)).is_empty());
        assert!(changes_after(|c| c["someFutureField"] = json!(1)).is_empty());
        assert!(changes_after(|c| c["nodesExt"][1]["someFutureField"] = json!(1)).is_empty());
        assert!(changes_after(|c| c["nodesExt"][1]["nodeUUID"] = json!("n-uuid-2")).is_empty());
        assert!(changes_after(|c| {
            c["nodesExt"][0]["thisNode"] = json!(false);
            c["nodesExt"][1]["thisNode"] = json!(true);
        })
        .is_empty());
        assert!(changes_after(|c| c["nodesExt"].as_array_mut().unwrap().reverse()).is_empty());
    }

    #[test]
    fn configs_from_different_nodes_have_no_node_changes() {
        let from = |this: usize| {
            let nodes: Vec<String> = (0..2)
                .map(|i| {
                    let this_node = if i == this { r#""thisNode":true,"# } else { "" };
                    format!(
                        r#"{{"hostname":"10.0.0.{i}",{this_node}"services":{{"kv":11210}},"serverGroup":"g"}}"#
                    )
                })
                .collect();
            format!(r#"{{"rev":1,"nodesExt":[{}]}}"#, nodes.join(","))
        };
        assert!(diff(from(0).as_bytes(), from(1).as_bytes()).is_empty());
    }

    #[test]
    fn each_category_is_detected() {
        use ConfigChange::*;
        type Edit = Box<dyn FnOnce(&mut Value)>;
        let cases: Vec<(Vec<ConfigChange>, Edit)> = vec![
            (
                vec![Nodes],
                Box::new(|c| c["nodesExt"][1]["hostname"] = json!("10.0.0.3")),
            ),
            (
                vec![Nodes],
                Box::new(|c| c["nodesExt"][1]["services"]["n1ql"] = json!(8093)),
            ),
            (
                vec![Nodes],
                Box::new(|c| c["nodesExt"][1]["services"]["newService"] = json!(9999)),
            ),
            (
                vec![Nodes],
                Box::new(|c| c["nodesExt"][1]["serverGroup"] = json!("Group 2")),
            ),
            (
                vec![Nodes],
                Box::new(|c| {
                    c["nodesExt"][1]["alternateAddresses"] =
                        json!({"external": {"hostname": "ext", "ports": {"kv": 1}}})
                }),
            ),
            (
                vec![Nodes],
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

        assert_eq!(
            changes_after(|c| c["vBucketServerMap"]["vBucketMap"] = json!([[0, 1]])),
            vec![NumPartitions, PartitionMap]
        );
    }

    #[test]
    fn a_cluster_config_has_no_bucket_categories() {
        let mut old = bucket_config();
        let obj = old.as_object_mut().unwrap();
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
        let mut new = old.clone();
        new["clusterCapabilities"]["search"] = json!(["vectorSearch"]);
        assert_eq!(
            diff(old.to_string().as_bytes(), new.to_string().as_bytes()),
            vec![ConfigChange::ClusterCapabilities]
        );
    }

    #[test]
    fn a_repeated_unparsed_config_is_one_warning_per_node() {
        let _redaction = ScopedLogRedaction::new(false);
        let node = |n: u8| ConfigSource::new(format!("10.0.0.{n}:11210"), ConfigMechanism::Poll);
        let scope = ConfigScope::default();
        let log = |scope: &ConfigScope, node: &ConfigSource, raw: &[u8]| {
            let ((), lines) = capture_logs(|| log_unparsed_config(scope, node, raw, &"bad JSON"));
            assert_eq!(lines.len(), 1, "{lines:?}");
            lines[0].split_whitespace().next().unwrap().to_string()
        };

        assert_eq!(log(&scope, &node(1), b"{1"), "WARN");
        assert_eq!(log(&scope, &node(1), b"{1"), "DEBUG");
        assert_eq!(log(&scope.clone(), &node(1), b"{1"), "DEBUG");
        assert_eq!(log(&scope, &node(2), b"{1"), "WARN");
        assert_eq!(log(&scope, &node(1), b"{2"), "WARN");
        assert_eq!(log(&ConfigScope::default(), &node(1), b"{2"), "WARN");
    }

    #[test]
    fn unparsed_config_is_truncated_to_one_line() {
        let _redaction = ScopedLogRedaction::new(false);
        let mut raw = b"{\"rev\":1,\nWARN forged".to_vec();
        raw.resize(10_000, b'x');
        let source = ConfigSource::new("10.0.0.2:11210", ConfigMechanism::Push);
        let ((), lines) = capture_logs(|| {
            log_unparsed_config(&ConfigScope::default(), &source, &raw, &"bad JSON")
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        let warn = at_level(&lines, "WARN");
        assert_eq!(warn.len(), 1, "{lines:?}");
        assert!(
            warn[0].contains(r#"(bad JSON): {"rev":1,\nWARN forgedxxx"#),
            "{}",
            warn[0]
        );
        assert!(warn[0].ends_with("... (10000 bytes)"), "{}", warn[0]);
        assert!(warn[0].len() < 4096 + 200, "{}", warn[0].len());
    }
}
