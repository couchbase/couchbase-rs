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

use std::collections::HashMap;

use crate::cbconfig;
use crate::cbconfig::{TerseConfig, TerseExtNodePorts, VBucketServerMap};
use crate::clusterlabels::ClusterLabels;
use crate::config_topology::{
    log_unparsed_config, log_unusable_config, ConfigScope, ConfigSource, TopologySummary,
    HOST_PLACEHOLDER,
};
use crate::error;
use crate::error::{ErrorKind, Result};
use crate::parsedconfig::{
    BucketType, ParsedConfig, ParsedConfigBucket, ParsedConfigBucketFeature, ParsedConfigFeature,
    ParsedConfigNode, ParsedConfigNodeAddresses, ParsedConfigNodePorts,
};
use crate::vbucketmap::VbucketMap;
use bytes::Bytes;
use std::sync::Arc;

pub(crate) struct ConfigParser {}

impl ConfigParser {
    pub fn parse_terse_config(config: TerseConfig, source_hostname: &str) -> Result<ParsedConfig> {
        let rev_id = config.rev;
        let rev_epoch = config.rev_epoch.unwrap_or_default();

        let len_nodes = if let Some(nodes) = config.nodes {
            nodes.len()
        } else {
            0
        };
        let mut nodes = Vec::with_capacity(config.nodes_ext.len());
        for (node_idx, node) in config.nodes_ext.into_iter().enumerate() {
            let node_hostname = Self::parse_config_hostname(&node.hostname, source_hostname);

            let mut alt_addresses = HashMap::new();
            for (network_type, alt_addrs) in node.alternate_addresses {
                let alt_hostname = Self::parse_config_hostname(&alt_addrs.hostname, &node_hostname);
                let this_address = Self::parse_config_hosts_into(&alt_hostname, alt_addrs.ports);

                alt_addresses.insert(network_type, this_address);
            }

            let this_node = ParsedConfigNode {
                node_uuid: node.node_uuid.filter(|uuid| !uuid.is_empty()),
                has_data: node_idx < len_nodes,
                addresses: Self::parse_config_hosts_into(
                    &node_hostname,
                    node.services.unwrap_or_default(),
                ),
                alt_addresses,
            };

            nodes.push(this_node);
        }

        let bucket = if let Some(bucket_name) = config.name {
            let bucket_uuid = config.uuid.unwrap_or_default();
            let (bucket_type, vbucket_map) = if let Some(locator) = config.node_locator {
                match locator.as_str() {
                    "vbucket" => (
                        BucketType::Couchbase,
                        Self::parse_vbucket_server_map(config.vbucket_server_map)?,
                    ),
                    _ => (BucketType::Invalid, None),
                }
            } else {
                (BucketType::Invalid, None)
            };

            let mut features = vec![];
            if let Some(bucket_capabilities) = config.bucket_capabilities {
                for cap in bucket_capabilities {
                    let feat = ParsedConfigBucketFeature::from(cap);
                    if feat != ParsedConfigBucketFeature::Unknown {
                        features.push(feat);
                    }
                }
            }

            Some(ParsedConfigBucket {
                bucket_uuid,
                bucket_name,
                bucket_type,
                vbucket_map,
                features,
            })
        } else {
            None
        };

        let mut features = vec![];
        if let Some(caps) = config.cluster_capabilities.get("search") {
            if caps.contains(&"vectorSearch".to_string()) {
                features.push(ParsedConfigFeature::FtsVectorSearch);
            }
            if caps.contains(&"scoreFusion".to_string()) {
                features.push(ParsedConfigFeature::FtsScoreFusion);
            }
            if caps.contains(&"udfQuery".to_string()) {
                features.push(ParsedConfigFeature::FtsCustomScriptQueries);
            }
        }

        if let Some(caps) = config.cluster_capabilities.get("n1ql") {
            if caps.contains(&"conversationalQuery".to_string()) {
                features.push(ParsedConfigFeature::QueryConversationalQuery);
            }
        }

        let cluster_labels = if config.cluster_name.is_some() || config.cluster_uuid.is_some() {
            Some(ClusterLabels {
                cluster_name: config.cluster_name,
                cluster_uuid: config.cluster_uuid,
            })
        } else {
            None
        };

        Ok(ParsedConfig {
            rev_id,
            rev_epoch,
            bucket,
            nodes,
            features,
            source_hostname: source_hostname.to_string(),
            cluster_labels,
            ..ParsedConfig::default()
        })
    }

    /// Parses a config as received from `source`, keeping its raw bytes, source and topology
    /// summary for logging, and logs it if it can't be parsed or used.
    pub(crate) fn parse_received_config(
        raw: &[u8],
        source_hostname: &str,
        source: ConfigSource,
        scope: &ConfigScope,
    ) -> Result<ParsedConfig> {
        // Copied: a KV response's bytes share the connection's read buffer, which the config
        // would otherwise pin while it is the latest.
        let raw = Bytes::copy_from_slice(raw);
        // $HOST is replaced by the name the config was fetched through, which varies by source:
        // the summary undoes that, so the same config never shows a NODES change.
        let host_placeholder = raw
            .windows(HOST_PLACEHOLDER.len())
            .any(|w| w == HOST_PLACEHOLDER.as_bytes())
            .then_some(source_hostname);
        let terse = match cbconfig::parse::parse_terse_config(&raw, source_hostname) {
            Ok(terse) => terse,
            Err(e) => {
                log_unparsed_config(scope, &source, &raw, &e);
                return Err(e);
            }
        };
        let topology = TopologySummary::new(&terse, host_placeholder);
        match Self::parse_terse_config(terse, source_hostname) {
            Ok(parsed) => Ok(ParsedConfig {
                raw,
                source: Some(source),
                topology: Arc::new(topology),
                ..parsed
            }),
            Err(e) => {
                log_unusable_config(scope, &source, &raw, &e);
                Err(e)
            }
        }
    }

    fn parse_config_hostname(hostname: &Option<String>, source_hostname: &str) -> String {
        let hostname = hostname.as_deref().unwrap_or(source_hostname);
        if hostname.contains(':') && !hostname.starts_with('[') {
            return format!("[{hostname}]");
        }
        hostname.to_string()
    }

    fn parse_config_hosts_into(
        hostname: &str,
        ports: TerseExtNodePorts,
    ) -> ParsedConfigNodeAddresses {
        ParsedConfigNodeAddresses {
            hostname: hostname.to_string(),
            non_ssl_ports: ParsedConfigNodePorts {
                kv: ports.kv,
                mgmt: ports.mgmt,
                analytics: ports.cbas,
                query: ports.n1ql,
                search: ports.fts,
            },
            ssl_ports: ParsedConfigNodePorts {
                kv: ports.kv_ssl,
                mgmt: ports.mgmt_ssl,
                analytics: ports.cbas_ssl,
                query: ports.n1ql_ssl,
                search: ports.fts_ssl,
            },
        }
    }

    fn parse_vbucket_server_map(
        vbucket_server_map: Option<VBucketServerMap>,
    ) -> Result<Option<VbucketMap>> {
        if let Some(vbucket_server_map) = vbucket_server_map {
            if vbucket_server_map.vbucket_map.is_empty() {
                return Err(error::Error::from(ErrorKind::NoVbucketMap));
            }

            return Ok(Some(VbucketMap::new(
                vbucket_server_map.vbucket_map,
                vbucket_server_map.num_replicas,
            )?));
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use crate::cbconfig;
    use crate::configparser::ConfigParser;

    // A config delivered in a NotMyVbucket response can reference the node that sent it either
    // through $HOST or by omitting the hostname. Both must resolve to the source hostname.
    #[test]
    fn parse_terse_config_resolves_source_hostname() {
        let config = br#"{
            "rev": 1,
            "nodesExt": [
                {"services": {"kv": 11210}, "hostname": "$HOST"},
                {"services": {"kv": 11210}},
                {"services": {"kv": 11210}, "hostname": "10.0.0.2"}
            ],
            "clusterCapabilitiesVer": [],
            "clusterCapabilities": {}
        }"#;

        let config = cbconfig::parse::parse_terse_config(config, "10.0.0.1").unwrap();
        let parsed = ConfigParser::parse_terse_config(config, "10.0.0.1").unwrap();

        let hostnames: Vec<&str> = parsed
            .nodes
            .iter()
            .map(|node| node.addresses.hostname.as_str())
            .collect();

        assert_eq!(vec!["10.0.0.1", "10.0.0.1", "10.0.0.2"], hostnames);
        assert_eq!("10.0.0.1", parsed.source_hostname);
    }

    #[test]
    fn parse_terse_config_brackets_ipv6_hostnames_once() {
        let raw: &[u8] = br#"{
            "rev": 1,
            "nodesExt": [
                {"services": {"kv": 11210}, "hostname": "$HOST"},
                {"services": {"kv": 11210}},
                {"services": {"kv": 11210}, "hostname": "fd00::2"}
            ],
            "clusterCapabilitiesVer": [],
            "clusterCapabilities": {}
        }"#;

        let config = cbconfig::parse::parse_terse_config(raw, "[fd00::1]").unwrap();
        let parsed = ConfigParser::parse_terse_config(config, "[fd00::1]").unwrap();

        let hostnames: Vec<&str> = parsed
            .nodes
            .iter()
            .map(|node| node.addresses.hostname.as_str())
            .collect();

        assert_eq!(vec!["[fd00::1]", "[fd00::1]", "[fd00::2]"], hostnames);

        // KV bootstrap passes the seed's host unbracketed.
        let config = cbconfig::parse::parse_terse_config(raw, "fd00::1").unwrap();
        let parsed = ConfigParser::parse_terse_config(config, "fd00::1").unwrap();
        let hostnames: Vec<&str> = parsed
            .nodes
            .iter()
            .map(|node| node.addresses.hostname.as_str())
            .collect();
        assert_eq!(vec!["[fd00::1]", "[fd00::1]", "[fd00::2]"], hostnames);
    }

    #[test]
    fn parse_terse_config_node_uuids() {
        let config = br#"{
            "rev": 1,
            "nodesExt": [
                {"services": {"kv": 11210}, "hostname": "10.0.0.1", "nodeUUID": "uuid-a"},
                {"services": {"kv": 11210}, "hostname": "10.0.0.2", "nodeUUID": ""},
                {"services": {"kv": 11210}, "hostname": "10.0.0.3"}
            ],
            "clusterCapabilitiesVer": [],
            "clusterCapabilities": {}
        }"#;

        let config = cbconfig::parse::parse_terse_config(config, "10.0.0.1").unwrap();
        let parsed = ConfigParser::parse_terse_config(config, "10.0.0.1").unwrap();

        let node_uuids: Vec<Option<&str>> = parsed
            .nodes
            .iter()
            .map(|node| node.node_uuid.as_deref())
            .collect();

        assert_eq!(vec![Some("uuid-a"), None, None], node_uuids);
    }

    #[test]
    fn parse_terse_config_conversational_query_capability() {
        use crate::parsedconfig::ParsedConfigFeature;

        let parse = |caps: &str| {
            let config = format!(
                r#"{{
                    "rev": 1,
                    "nodesExt": [{{"services": {{"n1ql": 8093}}, "hostname": "10.0.0.1"}}],
                    "clusterCapabilitiesVer": [1, 0],
                    "clusterCapabilities": {caps}
                }}"#
            );
            let config =
                cbconfig::parse::parse_terse_config(config.as_bytes(), "10.0.0.1").unwrap();
            ConfigParser::parse_terse_config(config, "10.0.0.1")
                .unwrap()
                .features
                .contains(&ParsedConfigFeature::QueryConversationalQuery)
        };

        assert!(parse(
            r#"{"n1ql": ["enhancedPreparedStatements", "conversationalQuery"]}"#
        ));
        assert!(!parse(r#"{"n1ql": ["enhancedPreparedStatements"]}"#));
        assert!(!parse(r#"{"search": ["conversationalQuery"]}"#));
        assert!(!parse("{}"));
    }

    mod received {
        use crate::config_topology::tests::bucket_config;
        use crate::config_topology::{ConfigMechanism, ConfigScope, ConfigSource};
        use crate::configparser::ConfigParser;
        use crate::log_redaction::tests::ScopedLogRedaction;
        use crate::test_support::{at_level, capture_logs};

        fn source() -> ConfigSource {
            ConfigSource::new("10.0.0.1:11210", ConfigMechanism::Poll)
        }

        #[test]
        fn keeps_the_raw_config_source_and_topology() {
            let raw = serde_json::to_vec(&bucket_config()).unwrap();
            let parsed = ConfigParser::parse_received_config(
                &raw,
                "10.0.0.1",
                source(),
                &ConfigScope::default(),
            )
            .unwrap();

            assert_eq!(parsed.raw, raw);
            assert_ne!(parsed.raw.as_ptr(), raw.as_ptr());
            assert_eq!(parsed.source, Some(source()));
            assert_eq!(parsed.rev_id, 10);
            assert_ne!(*parsed.topology, Default::default());
        }

        #[test]
        fn a_config_that_cannot_be_parsed_is_a_warning() {
            let _redaction = ScopedLogRedaction::new(false);
            let scope = ConfigScope::new(Some("travel-sample".to_string()));
            for raw in [
                // Not JSON.
                &b"{\"rev\":1,"[..],
                // JSON, but not a config.
                &b"{\"rev\":\"one\"}"[..],
            ] {
                let (result, lines) = capture_logs(|| {
                    ConfigParser::parse_received_config(raw, "10.0.0.1", source(), &scope)
                });
                assert!(result.is_err());
                let warn = at_level(&lines, "WARN");
                assert_eq!(warn.len(), 1, "{lines:?}");
                assert!(
                    warn[0].contains(
                        "Ignored config for bucket [travel-sample] from 10.0.0.1:11210 (poll), \
                         as it could not be parsed ("
                    ),
                    "{}",
                    warn[0]
                );
                // The config as received follows; the captured line ends at its first newline.
                let first_line = std::str::from_utf8(raw).unwrap().lines().next().unwrap();
                assert!(
                    warn[0].ends_with(&format!("): {first_line}")),
                    "{}",
                    warn[0]
                );
            }
        }

        #[test]
        fn a_config_that_cannot_be_used_yet_is_debug() {
            let _redaction = ScopedLogRedaction::new(false);
            let scope = ConfigScope::new(Some("travel-sample".to_string()));
            // A bucket still warming up: its partition map is empty, on every poll until ready.
            let raw = br#"{"rev":1,"name":"b","nodeLocator":"vbucket","nodesExt":[],"vBucketServerMap":{"hashAlgorithm":"CRC","numReplicas":0,"serverList":[],"vBucketMap":[]},"clusterCapabilitiesVer":[],"clusterCapabilities":{}}"#;
            let (result, lines) = capture_logs(|| {
                ConfigParser::parse_received_config(raw, "10.0.0.1", source(), &scope)
            });
            assert!(result.is_err());
            assert!(at_level(&lines, "WARN").is_empty(), "{lines:?}");
            let debug = at_level(&lines, "DEBUG");
            assert_eq!(debug.len(), 1, "{lines:?}");
            assert!(
                debug[0].starts_with(
                    "DEBUG Ignored config for bucket [travel-sample] from 10.0.0.1:11210 (poll), \
                     as it cannot be used ("
                ),
                "{}",
                debug[0]
            );
        }
    }
}
