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
use crate::clients::agent_provider::{
    cluster_drop_signal, ClusterDropGuard, ClusterDropSignal, CouchbaseAgentProvider,
};
use crate::clients::bucket_client::{
    BucketClient, BucketClientBackend, Couchbase2BucketClient, CouchbaseBucketClient,
};
use crate::clients::bucket_mgmt_client::{
    BucketMgmtClient, BucketMgmtClientBackend, CouchbaseBucketMgmtClient,
};
use crate::clients::conversational_query_client::{
    ConversationalQueryClient, ConversationalQueryClientBackend, CouchbaseConversationalQueryClient,
};
use crate::clients::diagnostics_client::{
    CouchbaseDiagnosticsClient, DiagnosticsClient, DiagnosticsClientBackend,
};
use crate::clients::query_client::{CouchbaseQueryClient, QueryClient, QueryClientBackend};
use crate::clients::search_client::{CouchbaseSearchClient, SearchClient, SearchClientBackend};
use crate::clients::user_mgmt_client::{
    CouchbaseUserMgmtClient, UserMgmtClient, UserMgmtClientBackend,
};
use crate::dns_srv_log::log_srv_resolution;
use crate::effective_config::{effective_config, DnsSnapshot, TlsSnapshot};
use crate::error;
use crate::open_clusters::{
    register_open_cluster, warn_if_over_limit, OpenClusterGuard, DEFAULT_MAX_ALLOWED_INSTANCES,
};
use crate::options::cluster_options::{ClusterOptions, TlsOptions};
use crate::retry::RetryStrategy;
use crate::risky_config::{warn_risky_config, SecuritySettings};
use crate::startup::{log_startup, loggable_connection_string, Platform, SdkStartup};
use couchbase_connstr::{parse, resolve_detailed, Address};
use couchbase_core::address;
use couchbase_core::client_ids::InstanceId;
use couchbase_core::ondemand_agentmanager::OnDemandAgentManager;
use couchbase_core::options::agent::{CompressionConfig, ReconfigureAgentOptions, SeedConfig};
use couchbase_core::options::ondemand_agentmanager::OnDemandAgentManagerOptions;
use couchbase_core::options::orphan_reporter::OrphanReporterConfig;
use couchbase_core::orphan_reporter::OrphanReporter;
use couchbase_core::retrybesteffort::BestEffortRetryStrategy;
use couchbase_core::stats::{
    PeriodicStatsConfig, PeriodicStatsHandle, PeriodicStatsMode, StatsCollector,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::authenticator::{log_credentials_updated, Authenticator};
use crate::clients::tracing_client::{CouchbaseTracingClient, TracingClient, TracingClientBackend};

struct ConnStrAsGiven {
    rendered: String,
    hosts: Vec<String>,
}

pub(crate) struct ClusterClient {
    backend: ClusterClientBackend,
}

enum ClusterClientBackend {
    CouchbaseClusterBackend(CouchbaseClusterBackend),
    Couchbase2ClusterBackend(Couchbase2ClusterBackend),
}

impl ClusterClient {
    pub async fn connect(
        conn_str: impl AsRef<str>,
        opts: ClusterOptions,
    ) -> error::Result<ClusterClient> {
        let conn_spec = parse(conn_str.as_ref())?;
        // Before any DNS SRV lookup, so invalid options fail fast.
        opts.periodic_stats_options.validate()?;
        let as_given = ConnStrAsGiven {
            rendered: loggable_connection_string(conn_str.as_ref(), &conn_spec),
            hosts: conn_spec
                .hosts()
                .iter()
                .map(|h| h.host().to_string())
                .collect(),
        };

        // When the dns-srv feature is enabled, DnsOptions lives on ClusterOptions and must be
        // extracted here before conn_spec is consumed by resolve. The field and setter are both
        // gated behind dns-srv, so this block is compiled out when the feature is disabled.
        #[cfg(feature = "dns-srv")]
        let resolution = {
            let dns_options = opts
                .dns_options
                .clone()
                .map(couchbase_connstr::DnsConfig::from);
            resolve_detailed(conn_spec, dns_options).await?
        };
        #[cfg(not(feature = "dns-srv"))]
        let resolution = resolve_detailed(conn_spec).await?;

        log_srv_resolution(&resolution.srv);
        let resolved_conn_spec = resolution.spec;

        let backend = if let Some(host) = resolved_conn_spec.couchbase2_host {
            ClusterClientBackend::Couchbase2ClusterBackend(
                Couchbase2ClusterBackend::connect(host, opts, resolved_conn_spec.options).await?,
            )
        } else {
            ClusterClientBackend::CouchbaseClusterBackend(
                CouchbaseClusterBackend::connect(
                    resolved_conn_spec.memd_hosts,
                    resolved_conn_spec.http_hosts,
                    resolved_conn_spec.use_ssl,
                    opts,
                    resolved_conn_spec.options,
                    as_given,
                )
                .await?,
            )
        };

        Ok(ClusterClient { backend })
    }

    pub fn tracing_client(&self) -> TracingClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                let tracing_client = backend.tracing_client();

                TracingClient::new(TracingClientBackend::CouchbaseTracingClientBackend(
                    tracing_client,
                ))
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_) => {
                unimplemented!()
            }
        }
    }

    pub fn bucket_client(&self, name: String) -> BucketClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                let bucket_client = backend.bucket(name);

                BucketClient::new(BucketClientBackend::CouchbaseBucketBackend(bucket_client))
            }
            ClusterClientBackend::Couchbase2ClusterBackend(backend) => {
                let bucket_client = backend.bucket(name);

                BucketClient::new(BucketClientBackend::Couchbase2BucketBackend(bucket_client))
            }
        }
    }

    pub fn buckets_client(&self) -> BucketMgmtClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                let bucket_client = backend.buckets();

                BucketMgmtClient::new(BucketMgmtClientBackend::CouchbaseBucketMgmtClientBackend(
                    bucket_client,
                ))
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_backend) => {
                unimplemented!()
            }
        }
    }

    pub fn users_client(&self) -> UserMgmtClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                let user_client = backend.users();

                UserMgmtClient::new(UserMgmtClientBackend::CouchbaseUserMgmtClientBackend(
                    user_client,
                ))
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_backend) => {
                unimplemented!()
            }
        }
    }

    pub fn query_client(&self) -> QueryClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                let query_client = backend.query_client();

                QueryClient::new(QueryClientBackend::CouchbaseQueryClientBackend(
                    query_client,
                ))
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_) => {
                unimplemented!()
            }
        }
    }

    pub fn conversational_query_client(&self) -> ConversationalQueryClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                ConversationalQueryClient::new(
                    ConversationalQueryClientBackend::CouchbaseConversationalQueryClientBackend(
                        backend.conversational_query_client(),
                    ),
                )
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_) => {
                unimplemented!()
            }
        }
    }

    pub fn search_client(&self) -> SearchClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                let search_client = backend.search_client();

                SearchClient::new(SearchClientBackend::CouchbaseSearchClientBackend(
                    search_client,
                ))
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_) => {
                unimplemented!()
            }
        }
    }

    pub fn diagnostics_client(&self) -> DiagnosticsClient {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                let diagnostics_client = backend.diagnostics_client();

                DiagnosticsClient::new(DiagnosticsClientBackend::CouchbaseDiagnosticsClientBackend(
                    diagnostics_client,
                ))
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_) => {
                unimplemented!()
            }
        }
    }

    pub async fn set_authenticator(&self, authenticator: Authenticator) -> error::Result<()> {
        match &self.backend {
            ClusterClientBackend::CouchbaseClusterBackend(backend) => {
                backend.set_authenticator(authenticator).await
            }
            ClusterClientBackend::Couchbase2ClusterBackend(_backend) => {
                unimplemented!()
            }
        }
    }
}

struct CouchbaseClusterBackend {
    // First, so it drops first: the moment the last `Cluster` handle goes,
    // every handle derived from it fails with ClusterDropped, and any bucket
    // agent bootstrap still in flight stops and releases the agent manager.
    _drop_guard: ClusterDropGuard,
    // Dropping it delivers the final, partial interval. It holds the collector weakly, so it
    // must drop before `agent_manager`, the collector's owner.
    _stats_reporter: Option<PeriodicStatsHandle>,
    _open_cluster: OpenClusterGuard,
    drop_signal: ClusterDropSignal,
    agent_manager: Arc<OnDemandAgentManager>,
    default_retry_strategy: Arc<dyn RetryStrategy>,
    // We keep a reference to these for calls to set_authenticator.
    use_tls: bool,
    original_tls_options: Option<TlsOptions>,
    original_authenticator: Authenticator,
}

struct PreparedOptions {
    core_opts: OnDemandAgentManagerOptions,
    max_allowed_instances: usize,
    effective_config: String,
    tls: Option<TlsSnapshot>,
    periodic_stats: PeriodicStatsConfig,
    default_retry_strategy: Arc<dyn RetryStrategy>,
    original_tls_options: Option<TlsOptions>,
    original_authenticator: Authenticator,
}

impl CouchbaseClusterBackend {
    pub async fn connect(
        memd_hosts: Vec<Address>,
        http_hosts: Vec<Address>,
        use_ssl: bool,
        opts: ClusterOptions,
        extra_opts: HashMap<String, Vec<String>>,
        conn_str: ConnStrAsGiven,
    ) -> error::Result<CouchbaseClusterBackend> {
        let PreparedOptions {
            core_opts,
            max_allowed_instances,
            effective_config,
            tls,
            periodic_stats,
            default_retry_strategy,
            original_tls_options,
            original_authenticator,
        } = Self::prepare_options(memd_hosts, http_hosts, use_ssl, opts, extra_opts)?;

        let open_cluster = register_open_cluster();
        log_startup(&SdkStartup {
            platform: Platform::current(),
            instance_id: core_opts.instance_id,
            connection_string: &conn_str.rendered,
            clusters_open: open_cluster.open_at_registration(),
            effective_config: &effective_config,
        });
        warn_if_over_limit(open_cluster.open_at_registration(), max_allowed_instances);
        warn_risky_config(&SecuritySettings {
            tls: tls.as_ref(),
            tls_scheme: use_ssl,
            hosts: &conn_str.hosts,
        });

        // Started before bootstrap, so the first interval covers its connects and attempts.
        let stats_reporter = PeriodicStatsHandle::start(periodic_stats, &core_opts.stats);
        let mgr = OnDemandAgentManager::new(core_opts).await?;

        let (drop_guard, drop_signal) = cluster_drop_signal();
        Ok(Self {
            _drop_guard: drop_guard,
            _stats_reporter: stats_reporter,
            _open_cluster: open_cluster,
            drop_signal,
            agent_manager: Arc::new(mgr),
            default_retry_strategy,
            use_tls: use_ssl,
            original_tls_options,
            original_authenticator,
        })
    }

    fn prepare_options(
        memd_hosts: Vec<Address>,
        http_hosts: Vec<Address>,
        use_ssl: bool,
        opts: ClusterOptions,
        extra_opts: HashMap<String, Vec<String>>,
    ) -> error::Result<PreparedOptions> {
        let max_allowed_instances = opts
            .max_allowed_instances
            .unwrap_or(DEFAULT_MAX_ALLOWED_INSTANCES);
        let default_retry_strategy = opts
            .default_retry_strategy
            .unwrap_or_else(|| Arc::new(BestEffortRetryStrategy::default()));

        let instance_id = InstanceId::new_random();
        let periodic_stats = opts.periodic_stats_options.into_config(instance_id)?;

        let tls_snapshot = match &opts.tls_options {
            Some(tls_options) => Some(TlsSnapshot::new(tls_options)),
            None if use_ssl => Some(TlsSnapshot::new(&TlsOptions::new())),
            None => None,
        };

        #[cfg(feature = "dns-srv")]
        let dns_snapshot = Some(match &opts.dns_options {
            Some(dns) => DnsSnapshot::Server {
                nameserver: dns.namespace,
                timeout: dns.timeout,
            },
            None => DnsSnapshot::System,
        });
        #[cfg(not(feature = "dns-srv"))]
        let dns_snapshot = None;

        let tls_config = if let Some(tls_options) = opts.tls_options.clone() {
            let tls_config = tls_options.try_into_tls_config(&opts.authenticator)?;

            Some(tls_config)
        } else if use_ssl {
            let tls_config = TlsOptions::new().try_into_tls_config(&opts.authenticator)?;

            Some(tls_config)
        } else {
            None
        };

        let seed_config = SeedConfig::new()
            .memd_addrs(
                memd_hosts
                    .into_iter()
                    .map(|a| address::Address {
                        host: a.host,
                        port: a.port,
                    })
                    .collect(),
            )
            .http_addrs(
                http_hosts
                    .into_iter()
                    .map(|a| address::Address {
                        host: a.host,
                        port: a.port,
                    })
                    .collect(),
            );

        let mut compression_config = CompressionConfig::default();
        if let Some(cm) = opts.compression_mode {
            compression_config = compression_config.mode(cm.into());
        }

        if tls_config.is_some() && !use_ssl {
            return Err(error::Error::invalid_argument(
                "tls_config",
                "tls config provided but couchbase scheme used",
            ));
        }

        let orphan_reporter_config = if opts.orphan_reporter_options.enabled.unwrap_or(true) {
            Some(OrphanReporterConfig::from(opts.orphan_reporter_options))
        } else {
            None
        };
        let orphan_handler = orphan_reporter_config
            .clone()
            .map(|cfg| OrphanReporter::new(cfg).get_handle());

        let original_authenticator = opts.authenticator.clone();
        let mut core_opts =
            OnDemandAgentManagerOptions::new(seed_config, opts.authenticator.into())
                .tls_config(tls_config)
                .kv_config(opts.kv_options.into())
                .http_config(opts.http_options.into())
                .auth_mechanisms(vec![])
                .compression_config(compression_config)
                .config_poller_config(opts.poller_options.into())
                .tcp_keep_alive_time(
                    opts.tcp_keep_alive_time
                        .unwrap_or_else(|| Duration::from_secs(60)),
                )
                .orphan_reporter_handler(orphan_handler)
                .log_redaction(opts.log_redaction.unwrap_or(false))
                .instance_id(instance_id)
                .stats({
                    let stats =
                        StatsCollector::new(periodic_stats.mode != PeriodicStatsMode::Disabled);
                    stats.set_sample_every(periodic_stats.sample_every);
                    Arc::new(stats)
                });

        Self::merge_options(&mut core_opts, extra_opts)?;
        validate_tcp_keep_alive_time(core_opts.tcp_keep_alive_time)?;

        let tls = tls_snapshot.filter(|_| core_opts.tls_config.is_some());
        let effective_config = effective_config(
            &core_opts,
            tls.as_ref(),
            &original_authenticator,
            orphan_reporter_config.as_ref(),
            dns_snapshot.as_ref(),
            default_retry_strategy.as_ref(),
            max_allowed_instances,
            &periodic_stats,
        );

        Ok(PreparedOptions {
            core_opts,
            max_allowed_instances,
            effective_config,
            tls,
            periodic_stats,
            default_retry_strategy,
            original_tls_options: opts.tls_options,
            original_authenticator,
        })
    }

    fn bucket(&self, name: String) -> CouchbaseBucketClient {
        CouchbaseBucketClient::new(
            CouchbaseAgentProvider::with_bucket(
                self.agent_manager.clone(),
                name.clone(),
                self.drop_signal.clone(),
            ),
            name,
            self.default_retry_strategy.clone(),
        )
    }

    fn buckets(&self) -> CouchbaseBucketMgmtClient {
        let agent = self.agent_manager.get_cluster_agent();

        CouchbaseBucketMgmtClient::new(
            CouchbaseAgentProvider::with_agent(agent.clone(), self.drop_signal.clone()),
            self.default_retry_strategy.clone(),
        )
    }

    fn users(&self) -> CouchbaseUserMgmtClient {
        let agent = self.agent_manager.get_cluster_agent();

        CouchbaseUserMgmtClient::new(
            CouchbaseAgentProvider::with_agent(agent.clone(), self.drop_signal.clone()),
            self.default_retry_strategy.clone(),
        )
    }

    fn query_client(&self) -> CouchbaseQueryClient {
        let agent = self.agent_manager.get_cluster_agent();

        CouchbaseQueryClient::new(
            CouchbaseAgentProvider::with_agent(agent.clone(), self.drop_signal.clone()),
            self.default_retry_strategy.clone(),
        )
    }

    fn conversational_query_client(&self) -> CouchbaseConversationalQueryClient {
        let agent = self.agent_manager.get_cluster_agent();

        CouchbaseConversationalQueryClient::new(
            CouchbaseAgentProvider::with_agent(agent.clone(), self.drop_signal.clone()),
            self.default_retry_strategy.clone(),
        )
    }

    fn search_client(&self) -> CouchbaseSearchClient {
        let agent = self.agent_manager.get_cluster_agent();

        CouchbaseSearchClient::new(
            CouchbaseAgentProvider::with_agent(agent.clone(), self.drop_signal.clone()),
            self.default_retry_strategy.clone(),
        )
    }

    fn diagnostics_client(&self) -> CouchbaseDiagnosticsClient {
        let agent = self.agent_manager.get_cluster_agent();

        CouchbaseDiagnosticsClient::new(
            CouchbaseAgentProvider::with_agent(agent.clone(), self.drop_signal.clone()),
            self.default_retry_strategy.clone(),
        )
    }

    fn tracing_client(&self) -> CouchbaseTracingClient {
        let agent = self.agent_manager.get_cluster_agent();

        CouchbaseTracingClient::new(CouchbaseAgentProvider::with_agent(
            agent.clone(),
            self.drop_signal.clone(),
        ))
    }

    pub async fn set_authenticator(&self, authenticator: Authenticator) -> error::Result<()> {
        if authenticator.to_string() != self.original_authenticator.to_string() {
            return Err(error::Error::invalid_argument(
                "authenticator",
                "changing authenticator type is not supported",
            ));
        }

        let tls_config = if let Some(tls_options) = self.original_tls_options.clone() {
            let tls_config = tls_options.try_into_tls_config(&authenticator)?;

            Some(tls_config)
        } else if self.use_tls {
            let tls_config = TlsOptions::new().try_into_tls_config(&authenticator)?;

            Some(tls_config)
        } else {
            None
        };

        let identity = authenticator.identity();
        self.agent_manager
            .reconfigure_agents(
                ReconfigureAgentOptions::new(authenticator.into()).tls_config(tls_config),
            )
            .await;
        log_credentials_updated(&identity);

        Ok(())
    }

    fn merge_options(
        opts: &mut OnDemandAgentManagerOptions,
        extra_opts: HashMap<String, Vec<String>>,
    ) -> error::Result<()> {
        for (k, v) in extra_opts {
            match k.as_str() {
                "kv_connect_timeout" => {
                    opts.kv_config.connect_timeout = Duration::from_millis(
                        v[0].parse()
                            .map_err(|e| error::Error::other_failure(format!("{e:?}")))?,
                    )
                }
                "enable_tls" => {
                    let enabled: bool = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;

                    if !enabled {
                        opts.tls_config = None;
                    }

                    if enabled && opts.tls_config.is_none() {
                        return Err(error::Error::invalid_argument(
                            "enable_tls",
                            "enable_tls is true but no tls_config provided",
                        ));
                    }
                }
                "enable_mutation_tokens" => {
                    let enabled = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;
                    opts.kv_config.enable_mutation_tokens = enabled;
                }
                "enable_server_durations" => {
                    let enabled = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;
                    opts.kv_config.enable_server_durations = enabled;
                }
                "tcp_keep_alive_time" => {
                    let duration = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;
                    opts.tcp_keep_alive_time = Some(Duration::from_millis(duration));
                }
                "config_poll_interval" => {
                    let interval = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;
                    opts.config_poller_config.poll_interval = Duration::from_millis(interval);
                }
                "num_kv_connections" => {
                    let num_connections = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;
                    opts.kv_config.num_connections = num_connections;
                }
                "max_idle_http_connections_per_host" => {
                    let max_idle_http_connections = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;
                    opts.http_config.max_idle_connections_per_host =
                        Some(max_idle_http_connections);
                }
                "idle_http_connection_timeout" => {
                    let idle_http_connection_timeout = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;
                    opts.http_config.idle_connection_timeout =
                        Duration::from_millis(idle_http_connection_timeout);
                }
                "network" => {
                    let network = v[0]
                        .parse()
                        .map_err(|e| error::Error::other_failure(format!("{e:?}")))?;

                    opts.network = Some(network);
                }
                _ => (),
            }
        }

        Ok(())
    }
}

struct Couchbase2ClusterBackend {}

impl Couchbase2ClusterBackend {
    pub async fn connect(
        _host: Address,
        _opts: ClusterOptions,
        _extra_opts: HashMap<String, Vec<String>>,
    ) -> error::Result<Couchbase2ClusterBackend> {
        unimplemented!()
    }

    fn bucket(&self, name: String) -> Couchbase2BucketClient {
        Couchbase2BucketClient::new(name)
    }
}

/// The keepalive idle time is set on the socket in whole seconds, and Linux rejects zero.
fn validate_tcp_keep_alive_time(time: Option<Duration>) -> error::Result<()> {
    if time.is_some_and(|t| t < Duration::from_secs(1)) {
        return Err(error::Error::invalid_argument(
            "tcp_keep_alive_time",
            "must be at least 1 second",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authenticator::PasswordAuthenticator;
    use crate::options::cluster_options::{
        PeriodicStatsMode as PublicPeriodicStatsMode, PeriodicStatsOptions, PeriodicStatsReport,
    };
    use serde_json::Value;

    fn hosts() -> Vec<Address> {
        vec![Address {
            host: "localhost".to_string(),
            port: 11210,
        }]
    }

    fn options() -> ClusterOptions {
        ClusterOptions::new(Authenticator::PasswordAuthenticator(
            PasswordAuthenticator::new("app-user", "hunter2-secret"),
        ))
    }

    fn prepare(use_ssl: bool, opts: ClusterOptions, extra: &[(&str, &str)]) -> PreparedOptions {
        let extra = extra
            .iter()
            .map(|(k, v)| (k.to_string(), vec![v.to_string()]))
            .collect();
        CouchbaseClusterBackend::prepare_options(hosts(), vec![], use_ssl, opts, extra)
            .expect("options are valid")
    }

    fn effective(use_ssl: bool, opts: ClusterOptions, extra: &[(&str, &str)]) -> (String, Value) {
        let prepared = prepare(use_ssl, opts, extra);
        let json = serde_json::from_str(&prepared.effective_config).expect("renders as JSON");
        (prepared.effective_config, json)
    }

    #[tokio::test]
    async fn each_cluster_gets_its_own_enabled_stats_collector() {
        let a = prepare(false, options(), &[]).core_opts;
        let b = prepare(false, options(), &[]).core_opts;
        assert!(a.stats.is_enabled());
        assert!(!Arc::ptr_eq(&a.stats, &b.stats));
    }

    fn prepared_stats(stats: PeriodicStatsOptions) -> PreparedOptions {
        prepare(false, options().periodic_stats_options(stats), &[])
    }

    #[tokio::test]
    async fn the_mode_decides_recording_and_the_reporter() {
        for (mode, recording) in [
            (PublicPeriodicStatsMode::Log, true),
            (PublicPeriodicStatsMode::CollectOnly, true),
            (PublicPeriodicStatsMode::Disabled, false),
        ] {
            let prepared = prepared_stats(PeriodicStatsOptions::new().mode(mode).sample_every(20));
            assert_eq!(prepared.periodic_stats.mode, mode.into());
            assert_eq!(
                prepared.periodic_stats.instance_id,
                prepared.core_opts.instance_id
            );
            assert_eq!(prepared.core_opts.stats.is_enabled(), recording, "{mode}");
            assert_eq!(prepared.core_opts.stats.sample_every(), 20);
            let handle =
                PeriodicStatsHandle::start(prepared.periodic_stats, &prepared.core_opts.stats);
            assert_eq!(handle.is_some(), recording, "{mode}");
        }
    }

    #[tokio::test]
    async fn the_callback_receives_the_report_through_the_bridge() {
        let received = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let sink = received.clone();
        let prepared = prepared_stats(
            PeriodicStatsOptions::new()
                .mode(PublicPeriodicStatsMode::CollectOnly)
                .callback(move |report: &PeriodicStatsReport| {
                    sink.lock()
                        .unwrap()
                        .push((report.text().to_string(), report.json().to_string()));
                }),
        );
        let instance_id = prepared.core_opts.instance_id;
        let handle = PeriodicStatsHandle::start(prepared.periodic_stats, &prepared.core_opts.stats);
        drop(handle);

        let received = received.lock().unwrap();
        assert_eq!(received.len(), 1, "{received:?}");
        let (text, json) = &received[0];
        assert!(
            text.starts_with(&format!("Periodic stats for instance {instance_id}")),
            "{text}"
        );
        assert!(json.starts_with('{'), "{json}");
    }

    #[tokio::test]
    async fn an_invalid_periodic_stats_interval_fails_connect_with_invalid_argument() {
        let opts = options()
            .periodic_stats_options(PeriodicStatsOptions::new().interval(Duration::from_secs(1)));
        let err = ClusterClient::connect("couchbase://127.0.0.1", opts)
            .await
            .err()
            .expect("connect fails before connecting");
        assert!(matches!(err.kind(), error::ErrorKind::InvalidArgument(_)));
    }

    #[tokio::test]
    #[serial_test::serial(log_redaction)]
    async fn periodic_stats_settings_are_included() {
        let (rendered, json) = effective(false, options(), &[]);
        assert_eq!(json["periodic_stats"]["mode"], "log", "{rendered}");

        let opts = options().periodic_stats_options(
            PeriodicStatsOptions::new()
                .mode(PublicPeriodicStatsMode::CollectOnly)
                .interval(Duration::from_secs(60))
                .sub_windows(0)
                .sample_every(50)
                .breakdown_on_request_errors(0)
                .breakdown_on_request_cancellations(4)
                .breakdown_on_unexpected_disconnects(3)
                .breakdown_on_avg_process_cpu_percent(75)
                .breakdown_on_sdk_delay(Duration::from_micros(500))
                .callback(|_| {}),
        );
        let (_, json) = effective(false, opts, &[]);
        assert_eq!(
            json["periodic_stats"],
            serde_json::json!({
                "mode": "collect_only",
                "interval_ms": 60000,
                "sub_windows": 0,
                "sample_every": 50,
                "breakdown_on_request_errors": 0,
                "breakdown_on_request_cancellations": 4,
                "breakdown_on_unexpected_disconnects": 3,
                "breakdown_on_avg_process_cpu_percent": 75,
                "breakdown_on_sdk_delay_ms": 0.5,
                "callback": true,
            })
        );

        let opts = options().periodic_stats_options(
            PeriodicStatsOptions::new().mode(PublicPeriodicStatsMode::Disabled),
        );
        let (_, json) = effective(false, opts, &[]);
        assert_eq!(json["periodic_stats"]["mode"], "disabled");
    }

    #[tokio::test]
    #[serial_test::serial(log_redaction)]
    async fn defaults_are_resolved() {
        let (rendered, json) = effective(true, options(), &[]);

        assert_eq!(json["security"]["tls_enabled"], true);
        assert_eq!(json["security"]["ca_certificates"], 0);
        assert_eq!(json["security"]["danger_accept_invalid_certs"], false);
        assert_eq!(json["security"]["authenticator"], "password");
        assert_eq!(json["network"], "auto");
        assert_eq!(json["kv"]["connect_timeout_ms"], 10000);
        assert_eq!(json["kv"]["num_connections"], 1);
        assert_eq!(json["http"]["idle_connection_timeout_ms"], 1000);
        assert_eq!(json["poller"]["config_poll_interval_ms"], 2500);
        assert_eq!(json["compression"]["enabled"], true);
        assert_eq!(json["tcp_keep_alive_time_ms"], 60000);
        assert_eq!(json["orphan_reporter"]["enabled"], true);
        assert_eq!(json["orphan_reporter"]["reporter_interval_ms"], 10000);
        assert_eq!(json["retry_strategy"], "BestEffortRetryStrategy");
        assert_eq!(json["log_redaction"], false);
        assert_eq!(json["max_allowed_instances"], 1);
        #[cfg(feature = "dns-srv")]
        assert_eq!(json["dns"]["resolver"], "system");

        assert!(!rendered.contains(' '), "{rendered}");
        assert!(!rendered.contains("hunter2"), "{rendered}");
        assert!(!rendered.contains("app-user"), "{rendered}");
    }

    #[tokio::test]
    #[serial_test::serial(log_redaction)]
    async fn connection_string_overrides_are_included() {
        let (_, json) = effective(
            true,
            options(),
            &[
                ("kv_connect_timeout", "2500"),
                ("enable_tls", "false"),
                ("num_kv_connections", "4"),
                ("network", "external"),
            ],
        );

        assert_eq!(json["security"]["tls_enabled"], false);
        assert!(json["security"]["trust_source"].is_null());
        assert_eq!(json["kv"]["connect_timeout_ms"], 2500);
        assert_eq!(json["kv"]["num_connections"], 4);
        assert_eq!(json["network"], "external");

        let (_, json) = effective(false, options(), &[]);
        assert_eq!(json["security"]["tls_enabled"], false);
        assert!(json["security"]["trust_source"].is_null());
    }

    #[tokio::test]
    #[serial_test::serial(log_redaction)]
    async fn explicit_options_are_included() {
        let mut opts = options();
        opts.tls_options = Some(TlsOptions::new().danger_accept_invalid_certs(true));
        opts.orphan_reporter_options.enabled = Some(false);
        opts.kv_options.connect_timeout = Some(Duration::from_millis(1234));
        opts.max_allowed_instances = Some(3);
        let (_, json) = effective(true, opts, &[]);

        assert_eq!(json["max_allowed_instances"], 3);
        assert_eq!(json["security"]["danger_accept_invalid_certs"], true);
        assert_eq!(json["orphan_reporter"]["enabled"], false);
        assert_eq!(json["kv"]["connect_timeout_ms"], 1234);
    }

    fn risky_config_warnings(
        use_ssl: bool,
        opts: ClusterOptions,
        extra: &[(&str, &str)],
        host: &str,
    ) -> Vec<String> {
        let prepared = prepare(use_ssl, opts, extra);
        let hosts = vec![host.to_string()];
        let (_, lines) = crate::test_support::capture_logs(|| {
            warn_risky_config(&SecuritySettings {
                tls: prepared.tls.as_ref(),
                tls_scheme: use_ssl,
                hosts: &hosts,
            })
        });
        lines
    }

    #[tokio::test]
    async fn enable_tls_false_is_seen_by_the_capella_check() {
        let capella = "cb.abc123.cloud.couchbase.com";
        assert!(risky_config_warnings(true, options(), &[], capella).is_empty());

        let lines = risky_config_warnings(true, options(), &[("enable_tls", "false")], capella);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("TLS is not enabled"), "{}", lines[0]);
        assert!(lines[0].contains("enable_tls=false"), "{}", lines[0]);
    }

    #[tokio::test]
    async fn enable_tls_false_silences_the_certificate_warning() {
        let mut opts = options();
        opts.tls_options = Some(TlsOptions::new().danger_accept_invalid_certs(true));
        let lines = risky_config_warnings(true, opts.clone(), &[], "cb.example.com");
        assert_eq!(lines.len(), 1, "{lines:?}");

        let lines = risky_config_warnings(true, opts, &[("enable_tls", "false")], "cb.example.com");
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn a_tcp_keep_alive_time_under_a_second_is_rejected() {
        for time in [Duration::ZERO, Duration::from_millis(500)] {
            let err = validate_tcp_keep_alive_time(Some(time)).unwrap_err();
            assert!(matches!(err.kind(), error::ErrorKind::InvalidArgument(_)));
        }
        assert!(validate_tcp_keep_alive_time(Some(Duration::from_secs(1))).is_ok());
        assert!(validate_tcp_keep_alive_time(None).is_ok());
    }

    // Rejected before any connection is made, so no server is needed.
    #[tokio::test]
    async fn connect_rejects_a_tcp_keep_alive_time_under_a_second() {
        use crate::authenticator::PasswordAuthenticator;
        use crate::cluster::Cluster;

        let opts = || ClusterOptions::new(PasswordAuthenticator::new("user", "pass").into());
        for (conn_str, opts) in [
            (
                "couchbase://127.0.0.1",
                opts().tcp_keep_alive_time(Duration::from_millis(500)),
            ),
            // The connection string overrides a valid builder value.
            (
                "couchbase://127.0.0.1?tcp_keep_alive_time=500",
                opts().tcp_keep_alive_time(Duration::from_secs(30)),
            ),
        ] {
            let err = Cluster::connect(conn_str, opts)
                .await
                .err()
                .expect(conn_str);
            assert!(
                matches!(err.kind(), error::ErrorKind::InvalidArgument(_))
                    && err.to_string().contains("tcp_keep_alive_time"),
                "{conn_str}: {err}"
            );
        }
    }
}
