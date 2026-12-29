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

use crate::log_redaction::{metadata, not_sensitive, system_data, system_data_list};
use crate::logging::config::ConfigScope;
use crate::parsedconfig::{ParsedConfig, ParsedConfigNodeAddresses};
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};
use tracing::{info, warn};

const DEFAULT_NETWORK: &str = "default";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NetworkReason {
    Matched { address: String },
    Fallback { all_external: bool },
    Explicit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NetworkSelection {
    pub network: String,
    pub setting: Option<String>,
    pub reason: NetworkReason,
    pub available: Vec<String>,
    pub nodes_with_network: usize,
    pub node_count: usize,
}

impl NetworkSelection {
    pub(crate) fn select(
        config: &ParsedConfig,
        network: Option<&str>,
        source_host_port: &str,
    ) -> Self {
        let available = available_networks(config);
        let (network, setting, reason) = match network {
            Some(name) if !name.is_empty() && name != "auto" => (
                name.to_string(),
                Some(name.to_string()),
                NetworkReason::Explicit,
            ),
            _ => {
                let (name, reason) = NetworkTypeHeuristic::identify(config, source_host_port);
                (name, None, reason)
            }
        };
        let nodes_with_network = config
            .nodes
            .iter()
            .filter(|node| network == DEFAULT_NETWORK || node.alt_addresses.contains_key(&network))
            .count();
        Self {
            network,
            setting,
            reason,
            available,
            nodes_with_network,
            node_count: config.nodes.len(),
        }
    }

    pub(crate) fn is_partial(&self) -> bool {
        self.reason == NetworkReason::Explicit
            && self.nodes_with_network > 0
            && self.nodes_with_network < self.node_count
    }

    pub(crate) fn is_missing(&self) -> bool {
        self.reason == NetworkReason::Explicit && !self.available.iter().any(|n| n == &self.network)
    }

    pub(crate) fn log(&self, scope: &ConfigScope) {
        let line = SelectionLine {
            selection: self,
            scope,
        };
        if self.is_missing() || self.is_partial() {
            warn!("{}", not_sensitive(&line));
        } else {
            info!("{}", not_sensitive(&line));
        }
    }
}

fn available_networks(config: &ParsedConfig) -> Vec<String> {
    let alternates: BTreeSet<&String> = config
        .nodes
        .iter()
        .flat_map(|node| node.alt_addresses.keys())
        .filter(|name| name.as_str() != DEFAULT_NETWORK)
        .collect();
    std::iter::once(DEFAULT_NETWORK.to_string())
        .chain(alternates.into_iter().cloned())
        .collect()
}

struct SelectionLine<'a> {
    selection: &'a NetworkSelection,
    scope: &'a ConfigScope,
}

impl Display for SelectionLine<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let s = self.selection;
        write!(
            f,
            "Using the cluster's \"{}\" addresses to connect",
            system_data(&s.network)
        )?;
        if let Some(bucket) = &self.scope.bucket_name {
            write!(f, " to bucket [{}]", metadata(bucket))?;
        }
        match &s.setting {
            Some(setting) => write!(f, " (network={}): ", system_data(setting))?,
            None => f.write_str(" (network=auto): ")?,
        }
        if s.is_missing() {
            write!(
                f,
                "no addresses named \"{}\" are in the config.",
                system_data(&s.network)
            )?;
        } else {
            match &s.reason {
                NetworkReason::Matched { address } => write!(
                    f,
                    "a seed node ({}) matched one of them.",
                    system_data(address)
                )?,
                NetworkReason::Fallback { all_external: true } if s.node_count == 0 => f
                    .write_str(
                        "no seed node matched any address and the config lists no nodes, so using \"external\".",
                    )?,
                NetworkReason::Fallback { all_external: true } => f.write_str(
                    "no seed node matched any address, and every node has \"external\" addresses, so using those.",
                )?,
                NetworkReason::Fallback { all_external: false } => {
                    f.write_str("no seed node matched any address, so using the default.")?
                }
                NetworkReason::Explicit if s.is_partial() => write!(
                    f,
                    "as set in the network option, but only {} of {} nodes have addresses named \"{}\", so the others won't be used.",
                    not_sensitive(&s.nodes_with_network),
                    not_sensitive(&s.node_count),
                    system_data(&s.network)
                )?,
                NetworkReason::Explicit => f.write_str("as set in the network option.")?,
            }
        }
        write!(
            f,
            "  Available: {}",
            system_data_list(&s.available).quoted()
        )
    }
}

pub(crate) struct NetworkTypeHeuristic {}

impl NetworkTypeHeuristic {
    fn node_contains_address(node: &ParsedConfigNodeAddresses, addr: &str) -> bool {
        [
            node.non_ssl_ports.kv,
            node.non_ssl_ports.mgmt,
            node.ssl_ports.kv,
            node.ssl_ports.mgmt,
        ]
        .into_iter()
        .flatten()
        .any(|p| format!("{}:{}", node.hostname, p) == addr)
    }

    pub fn identify(config: &ParsedConfig, host_port: &str) -> (String, NetworkReason) {
        let matched = |name: &str| {
            (
                name.to_string(),
                NetworkReason::Matched {
                    address: host_port.to_string(),
                },
            )
        };

        for node in &config.nodes {
            if Self::node_contains_address(&node.addresses, host_port) {
                return matched(DEFAULT_NETWORK);
            }
        }

        for node in &config.nodes {
            for (network_type, alt_addrs) in &node.alt_addresses {
                if Self::node_contains_address(alt_addrs, host_port) {
                    return matched(network_type);
                }
            }
        }

        let nodes_with_external = config
            .nodes
            .iter()
            .filter(|node| node.alt_addresses.contains_key("external"))
            .count();

        // An empty node list counts as every node having external addresses, as it always has.
        let all_external = config.nodes.len() == nodes_with_external;
        let name = if all_external {
            "external"
        } else {
            DEFAULT_NETWORK
        };
        (name.to_string(), NetworkReason::Fallback { all_external })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_redaction::tests::ScopedLogRedaction;
    use crate::parsedconfig::{ParsedConfigNode, ParsedConfigNodePorts};
    use crate::test_support::{at_level, capture_logs};
    use std::collections::HashMap;

    fn addrs(hostname: &str, kv: u16, mgmt: u16) -> ParsedConfigNodeAddresses {
        ParsedConfigNodeAddresses {
            hostname: hostname.to_string(),
            non_ssl_ports: ParsedConfigNodePorts {
                kv: Some(kv),
                mgmt: Some(mgmt),
                ..Default::default()
            },
            ssl_ports: ParsedConfigNodePorts {
                kv: Some(11207),
                mgmt: Some(18091),
                ..Default::default()
            },
        }
    }

    fn config(nodes: &[&[&str]]) -> ParsedConfig {
        let nodes = nodes
            .iter()
            .enumerate()
            .map(|(i, alts)| ParsedConfigNode {
                addresses: addrs(&format!("10.0.0.{i}"), 11210, 8091),
                alt_addresses: alts
                    .iter()
                    .map(|n| {
                        (
                            n.to_string(),
                            addrs(&format!("{n}-{i}.example.com"), 31210, 38091),
                        )
                    })
                    .collect::<HashMap<_, _>>(),
                ..Default::default()
            })
            .collect();
        ParsedConfig {
            nodes,
            ..Default::default()
        }
    }

    fn matched(address: &str) -> NetworkReason {
        NetworkReason::Matched {
            address: address.to_string(),
        }
    }

    #[test]
    fn identify_matches_default_address() {
        let cfg = config(&[&["external"], &["external"]]);
        assert_eq!(
            NetworkTypeHeuristic::identify(&cfg, "10.0.0.1:11210"),
            ("default".to_string(), matched("10.0.0.1:11210"))
        );

        for addr in ["10.0.0.0:8091", "10.0.0.0:11207", "10.0.0.0:18091"] {
            assert_eq!(
                NetworkTypeHeuristic::identify(&cfg, addr),
                ("default".to_string(), matched(addr))
            );
        }
    }

    #[test]
    fn identify_matches_alternate_address() {
        let cfg = config(&[&["external", "custom"], &["external", "custom"]]);
        assert_eq!(
            NetworkTypeHeuristic::identify(&cfg, "custom-1.example.com:31210"),
            ("custom".to_string(), matched("custom-1.example.com:31210"))
        );
    }

    #[test]
    fn identify_falls_back_to_external_when_every_node_has_it() {
        let cfg = config(&[&["external"], &["external"]]);
        assert_eq!(
            NetworkTypeHeuristic::identify(&cfg, "lb.example.com:11210"),
            (
                "external".to_string(),
                NetworkReason::Fallback { all_external: true }
            )
        );
    }

    #[test]
    fn identify_falls_back_to_default() {
        let cfg = config(&[&["external"], &[]]);
        assert_eq!(
            NetworkTypeHeuristic::identify(&cfg, "lb.example.com:11210"),
            (
                "default".to_string(),
                NetworkReason::Fallback {
                    all_external: false
                }
            )
        );
    }

    #[test]
    fn select_uses_heuristic_for_auto_and_empty() {
        let cfg = config(&[&["external"]]);
        for setting in [None, Some(""), Some("auto")] {
            let sel = NetworkSelection::select(&cfg, setting, "external-0.example.com:38091");
            assert_eq!(sel.network, "external");
            assert_eq!(sel.setting, None);
            assert_eq!(sel.reason, matched("external-0.example.com:38091"));
            assert!(!sel.is_missing());
        }
    }

    #[test]
    fn select_explicit_present() {
        let cfg = config(&[&["external"], &["external"]]);
        let sel = NetworkSelection::select(&cfg, Some("external"), "10.0.0.0:11210");
        assert_eq!(sel.network, "external");
        assert_eq!(sel.setting.as_deref(), Some("external"));
        assert_eq!(sel.reason, NetworkReason::Explicit);
        assert!(!sel.is_missing());

        let sel = NetworkSelection::select(&cfg, Some("default"), "lb:11210");
        assert!(!sel.is_missing());
    }

    #[test]
    fn select_explicit_absent() {
        let cfg = config(&[&["external"]]);
        let sel = NetworkSelection::select(&cfg, Some("custom1"), "10.0.0.0:11210");
        assert_eq!(sel.network, "custom1");
        assert_eq!(sel.reason, NetworkReason::Explicit);
        assert!(sel.is_missing());
    }

    #[test]
    fn available_networks_is_default_then_union_of_alternates() {
        let cfg = config(&[&["external", "zeta"], &["alpha", "external"], &[]]);
        assert_eq!(
            available_networks(&cfg),
            vec!["default", "alpha", "external", "zeta"]
        );
        assert_eq!(available_networks(&config(&[&[]])), vec!["default"]);
        assert_eq!(
            available_networks(&ParsedConfig::default()),
            vec!["default"]
        );
    }

    fn log_lines(sel: &NetworkSelection, bucket: Option<&str>) -> Vec<String> {
        let scope = ConfigScope::new(bucket.map(str::to_string));
        capture_logs(|| sel.log(&scope)).1
    }

    #[test]
    fn warns_when_explicit_network_is_absent() {
        let _r = ScopedLogRedaction::new(false);
        let cfg = config(&[&["external"]]);
        let sel = NetworkSelection::select(&cfg, Some("custom1"), "10.0.0.0:11210");
        let lines = log_lines(&sel, None);
        assert!(at_level(&lines, "INFO").is_empty(), "{lines:?}");
        assert_eq!(
            at_level(&lines, "WARN"),
            vec!["WARN Using the cluster's \"custom1\" addresses to connect (network=custom1): no addresses named \"custom1\" are in the config.  Available: \"default\", \"external\""]
        );
    }

    #[test]
    fn warns_when_explicit_network_is_on_some_nodes() {
        let _r = ScopedLogRedaction::new(false);
        let cfg = config(&[&["external"], &[], &["external"]]);
        let sel = NetworkSelection::select(&cfg, Some("external"), "10.0.0.0:11210");
        assert!(sel.is_partial());
        assert!(!sel.is_missing());
        let lines = log_lines(&sel, None);
        assert!(at_level(&lines, "INFO").is_empty(), "{lines:?}");
        assert_eq!(
            at_level(&lines, "WARN"),
            vec!["WARN Using the cluster's \"external\" addresses to connect (network=external): as set in the network option, but only 2 of 3 nodes have addresses named \"external\", so the others won't be used.  Available: \"default\", \"external\""]
        );

        let sel = NetworkSelection::select(&cfg, Some("default"), "lb:11210");
        assert!(!sel.is_partial());
        assert_eq!(at_level(&log_lines(&sel, None), "INFO").len(), 1);
    }

    #[test]
    fn empty_node_config_fallback_does_not_claim_every_node_has_external() {
        let _r = ScopedLogRedaction::new(false);
        let sel = NetworkSelection::select(&ParsedConfig::default(), None, "lb:11210");
        assert_eq!(sel.network, "external");
        assert_eq!(
            log_lines(&sel, None),
            vec!["INFO Using the cluster's \"external\" addresses to connect (network=auto): no seed node matched any address and the config lists no nodes, so using \"external\".  Available: \"default\""]
        );
    }
}
