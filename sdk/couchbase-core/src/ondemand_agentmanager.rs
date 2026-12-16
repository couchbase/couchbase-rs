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

use crate::log_redaction::metadata;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use arc_swap::ArcSwap;
use futures::executor::block_on;
use tokio::sync::{Mutex, Notify};
use tracing::{debug, info};

use crate::agent::Agent;
use crate::auth_mechanism::AuthMechanism;
use crate::authenticator::Authenticator;
use crate::error;
use crate::error::ErrorKind;
use crate::options::agent::{
    AgentOptions, CompressionConfig, ConfigPollerConfig, HttpConfig, KvConfig,
    ReconfigureAgentOptions, SeedConfig,
};
use crate::options::ondemand_agentmanager::OnDemandAgentManagerOptions;
use crate::stats::StatsCollector;
use crate::tls_config::TlsConfig;
use tokio_util::sync::CancellationToken;

pub struct OnDemandAgentManager {
    opts: OnDemandAgentManagerOptions,
    // This is Arc so that we can provide a consistent API for handing out agents.
    cluster_agent: Arc<Agent>,
    fast_map: ArcSwap<HashMap<String, Weak<Agent>>>,
    slow_map: Mutex<HashMap<String, Arc<Agent>>>,
    notif_map: Mutex<HashMap<String, Arc<Notify>>>,
    /// Cancelled on drop. Every agent's shutdown follows it, even one an operation still holds.
    sdk_shutdown: CancellationToken,
}

fn cluster_agent_options(
    opts: &OnDemandAgentManagerOptions,
    sdk_shutdown: &CancellationToken,
) -> AgentOptions {
    let mut agent_opts: AgentOptions = opts.clone().into();
    agent_opts.sdk_shutdown = Some(sdk_shutdown.clone());
    agent_opts
}

fn bucket_agent_options(
    opts: &OnDemandAgentManagerOptions,
    sdk_shutdown: &CancellationToken,
    bucket_name: &str,
) -> AgentOptions {
    let mut opts = cluster_agent_options(opts, sdk_shutdown);
    opts.bucket_name = Some(bucket_name.to_string());
    opts
}

impl OnDemandAgentManager {
    pub async fn new(opts: OnDemandAgentManagerOptions) -> error::Result<Self> {
        let sdk_shutdown = CancellationToken::new();
        let cluster_agent =
            Arc::new(Agent::new(cluster_agent_options(&opts, &sdk_shutdown)).await?);

        Ok(Self {
            opts,
            cluster_agent,
            fast_map: Default::default(),
            slow_map: Default::default(),
            notif_map: Default::default(),
            sdk_shutdown,
        })
    }

    pub fn get_cluster_agent(&self) -> Weak<Agent> {
        Arc::downgrade(&self.cluster_agent)
    }

    pub fn stats(&self) -> &Arc<StatsCollector> {
        &self.opts.stats
    }

    pub async fn get_bucket_agent(
        &self,
        bucket_name: impl Into<String>,
    ) -> error::Result<Weak<Agent>> {
        let bucket_name = bucket_name.into();
        loop {
            let fast_map = self.fast_map.load();
            if let Some(agent) = fast_map.get(&bucket_name) {
                return Ok(agent.clone());
            }

            self.load_bucket_agent_slow(&bucket_name).await?;

            let slow_map = self.slow_map.lock().await;
            let mut fast_map = HashMap::with_capacity(slow_map.len());
            for (name, agent) in slow_map.iter() {
                fast_map.insert(name.clone(), Arc::downgrade(agent));
            }

            self.fast_map.store(Arc::new(fast_map));
        }
    }

    pub async fn reconfigure_agents(&self, opts: ReconfigureAgentOptions) {
        self.cluster_agent.reconfigure(opts.clone()).await;

        let slow_map = self.slow_map.lock().await;
        for (bucket_name, agent) in slow_map.iter() {
            debug!("Reconfiguring agent for bucket {}", metadata(bucket_name));
            agent.reconfigure(opts.clone()).await;
        }
    }

    async fn load_bucket_agent_slow(&self, bucket_name: impl Into<String>) -> error::Result<()> {
        let bucket_name = bucket_name.into();
        let notif = {
            let mut slow_map = self.slow_map.lock().await;
            if slow_map.contains_key(&bucket_name) {
                return Ok(());
            }

            debug!(
                "Bucket {} not in slow map, checking notif map",
                metadata(&bucket_name)
            );
            // If we don't have an agent then check the notif map to see if someone else is getting
            // an agent already. Note that we're still inside the slow_map lock here.
            let mut notif_map = self.notif_map.lock().await;
            if let Some(notif) = notif_map.get(&bucket_name) {
                let notif = notif.clone();
                drop(slow_map);
                drop(notif_map);

                debug!(
                    "Bucket {} in notif map, awaiting notification",
                    metadata(&bucket_name)
                );
                notif.notified().await;
                debug!("Bucket {} received notification", metadata(&bucket_name));
                return Ok(());
            };

            debug!(
                "Bucket {} not in any map, creating new",
                metadata(&bucket_name)
            );
            let notif = Arc::new(Notify::new());
            notif_map.insert(bucket_name.clone(), notif.clone());

            notif
        };

        let opts = bucket_agent_options(&self.opts, &self.sdk_shutdown, &bucket_name);

        let agent = Arc::new(Agent::new(opts).await?);

        let mut slow_map = self.slow_map.lock().await;
        slow_map.insert(bucket_name.clone(), agent);

        {
            // We remove the entry from the notif map, whilst still under the slow_map lock.
            let mut notif_map = self.notif_map.lock().await;
            notif_map.remove(&bucket_name);
        }

        notif.notify_waiters();

        Ok(())
    }
}

impl Drop for OnDemandAgentManager {
    fn drop(&mut self) {
        // Before any agent or connection is dropped.
        self.sdk_shutdown.cancel();
        info!("Dropping OnDemandAgentManager");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authenticator::PasswordAuthenticator;
    use crate::stats::StatsCollector;

    #[test]
    fn cluster_and_bucket_agents_get_the_managers_stats_collector() {
        let stats = Arc::new(StatsCollector::new(true));
        let opts = OnDemandAgentManagerOptions::new(
            SeedConfig::new(),
            Authenticator::PasswordAuthenticator(PasswordAuthenticator {
                username: "user".to_string(),
                password: "pass".to_string(),
            }),
        )
        .stats(stats.clone());

        let cluster = cluster_agent_options(&opts, &CancellationToken::new());
        assert!(Arc::ptr_eq(&cluster.stats, &stats));
        assert_eq!(cluster.bucket_name, None);

        let bucket = bucket_agent_options(&opts, &CancellationToken::new(), "default");
        assert!(Arc::ptr_eq(&bucket.stats, &stats));
        assert_eq!(bucket.bucket_name.as_deref(), Some("default"));
        assert_eq!(bucket.instance_id, opts.instance_id);
    }
}
