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

use crate::error;
use crate::error::ErrorKind;
use couchbase_core::agent::Agent;
use couchbase_core::log_redaction::{metadata, user_data};
use couchbase_core::ondemand_agentmanager::OnDemandAgentManager;
use couchbase_core::stats::{wait_timed, Phase, RequestTimings, Sampler, StatsCollector};
use std::future::Future;
use std::sync::{Arc, RwLock, Weak};
use tokio::sync::{watch, Notify};

/// Held by the cluster backend for as long as it lives; dropping it is what
/// tells every [`ClusterDropSignal`] that the cluster has been dropped.
///
/// It is the only sender on a channel that never carries a value: the
/// channel closing when the sender drops is the whole message. That makes the
/// signal synchronous with the drop of the last `Cluster` handle, where an
/// agent's own teardown, which handles otherwise observe through a failed
/// `Weak` upgrade, runs later and on another thread.
pub(crate) struct ClusterDropGuard {
    _sender: watch::Sender<()>,
}

/// Says whether the cluster an agent provider came from has been dropped.
#[derive(Clone)]
pub(crate) struct ClusterDropSignal {
    receiver: watch::Receiver<()>,
}

/// A guard for the cluster backend to hold, and the signal it controls.
pub(crate) fn cluster_drop_signal() -> (ClusterDropGuard, ClusterDropSignal) {
    let (sender, receiver) = watch::channel(());
    (
        ClusterDropGuard { _sender: sender },
        ClusterDropSignal { receiver },
    )
}

impl ClusterDropSignal {
    fn is_dropped(&self) -> bool {
        // `has_changed` errs once the only sender, the guard, is gone.
        self.receiver.has_changed().is_err()
    }

    async fn dropped(&self) {
        let mut receiver = self.receiver.clone();
        // No value is ever sent, so this only returns once the guard drops.
        while receiver.changed().await.is_ok() {}
    }
}

#[derive(Clone)]
pub(crate) struct CouchbaseAgentProvider {
    inner: Arc<CouchbaseAgentProviderInner>,
    agent_create_handle: Option<Arc<tokio::task::JoinHandle<()>>>,
}

struct CouchbaseAgentProviderInner {
    agent: RwLock<Option<Weak<Agent>>>,
    waiter: Notify,
    dropped: ClusterDropSignal,
    /// Weak, like the agent, so a handle does not keep it alive after the cluster is dropped.
    stats: Weak<StatsCollector>,
    // Both fixed for the cluster's life, so operations needn't upgrade the collector.
    stats_enabled: bool,
    sampler: Sampler,
}

impl CouchbaseAgentProviderInner {
    fn new(
        agent: Option<Weak<Agent>>,
        dropped: ClusterDropSignal,
        stats: Weak<StatsCollector>,
    ) -> Self {
        let collector = stats.upgrade();
        Self {
            agent: RwLock::new(agent),
            waiter: Notify::new(),
            dropped,
            stats_enabled: collector.as_ref().is_some_and(|s| s.is_enabled()),
            sampler: collector.map_or(Sampler::EVERY_REQUEST, |s| s.sampler()),
            stats,
        }
    }
}

impl CouchbaseAgentProvider {
    pub fn with_agent(agent: Weak<Agent>, dropped: ClusterDropSignal) -> Self {
        let stats = agent
            .upgrade()
            .map(|agent| Arc::downgrade(agent.stats()))
            .unwrap_or_default();
        Self {
            inner: Arc::new(CouchbaseAgentProviderInner::new(
                Some(agent),
                dropped,
                stats,
            )),
            agent_create_handle: None,
        }
    }

    pub fn with_bucket(
        agent_manager: Arc<OnDemandAgentManager>,
        bucket_name: String,
        dropped: ClusterDropSignal,
    ) -> Self {
        let stats = Arc::downgrade(agent_manager.stats());
        Self::with_resolver(dropped, stats, move |inner| async move {
            Self::create_bucket_agent(&inner, agent_manager, bucket_name).await
        })
    }

    /// Spawns `resolve` to fill in the agent, and cancels it, dropping
    /// everything it holds, as soon as the cluster is dropped.
    fn with_resolver<F, Fut>(
        dropped: ClusterDropSignal,
        stats: Weak<StatsCollector>,
        resolve: F,
    ) -> Self
    where
        F: FnOnce(Arc<CouchbaseAgentProviderInner>) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let inner = Arc::new(CouchbaseAgentProviderInner::new(None, dropped, stats));

        let resolving = resolve(inner.clone());
        let dropped = inner.dropped.clone();
        let handle = tokio::spawn(async move {
            // Give up as soon as the cluster is dropped: there is no one left
            // to hand the agent to, and holding the manager would keep the
            // cluster's agents and connections alive until bootstrap ended,
            // which for a bucket that never becomes available is never.
            tokio::select! {
                () = dropped.dropped() => {}
                () = resolving => {}
            }
        });

        Self {
            inner,
            agent_create_handle: Some(Arc::new(handle)),
        }
    }

    async fn create_bucket_agent(
        inner: &CouchbaseAgentProviderInner,
        agent_manager: Arc<OnDemandAgentManager>,
        bucket_name: String,
    ) {
        loop {
            let agent = match agent_manager.get_bucket_agent(bucket_name.clone()).await {
                Ok(agent) => agent,
                Err(e) => {
                    tracing::error!(
                        "failed to get agent for bucket {}: {}",
                        metadata(&bucket_name),
                        user_data(&e)
                    );
                    continue;
                }
            };
            {
                let mut guard = inner.agent.write().unwrap();
                *guard = Some(agent);
            }
            inner.waiter.notify_waiters();
            return;
        }
    }

    /// Returns the agent if it is already available, otherwise waits until it
    /// is. Once the cluster has been dropped it returns a reference that no
    /// longer upgrades, so [`Self::upgrade_agent`] fails with `ClusterDropped`
    /// at once, rather than after the agent's teardown has caught up.
    pub async fn get_agent(&self) -> Weak<Agent> {
        loop {
            if self.inner.dropped.is_dropped() {
                return Weak::new();
            }

            // Registered before the agent is read, so a notification sent
            // between the read and the wait is not lost.
            let notified = self.inner.waiter.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let guard = self.inner.agent.read().unwrap();
                if let Some(agent) = guard.as_ref() {
                    return agent.clone();
                }
            }

            tokio::select! {
                () = notified => {}
                () = self.inner.dropped.dropped() => return Weak::new(),
            }
        }
    }

    /// As [`get_agent`](Self::get_agent), timing the wait for a bucket's bootstrap as the
    /// `conn` phase. The clock is read only if the agent isn't there yet.
    pub async fn get_agent_timed(&self, timings: Option<&RequestTimings>) -> Weak<Agent> {
        wait_timed(timings, Phase::Conn, self.get_agent()).await
    }

    /// A provider whose agent is already gone, so it never waits.
    #[cfg(test)]
    pub(crate) fn with_stats_for_test(stats: Weak<StatsCollector>) -> Self {
        let (guard, dropped) = cluster_drop_signal();
        // The signal must stay up, or get_agent and stats users see a dropped cluster.
        std::mem::forget(guard);
        Self {
            inner: Arc::new(CouchbaseAgentProviderInner::new(
                Some(Weak::new()),
                dropped,
                stats,
            )),
            agent_create_handle: None,
        }
    }

    pub(crate) fn stats(&self) -> &Weak<StatsCollector> {
        &self.inner.stats
    }

    pub(crate) fn stats_enabled(&self) -> bool {
        self.inner.stats_enabled
    }

    pub(crate) fn stats_sampler(&self) -> Sampler {
        self.inner.sampler
    }

    pub(crate) fn upgrade_agent(agent: Weak<Agent>) -> error::Result<Arc<Agent>> {
        match agent.upgrade() {
            Some(agent) => Ok(agent),
            None => Err(error::Error::new(ErrorKind::ClusterDropped)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn pending(dropped: ClusterDropSignal) -> CouchbaseAgentProvider {
        CouchbaseAgentProvider {
            inner: Arc::new(CouchbaseAgentProviderInner::new(None, dropped, Weak::new())),
            agent_create_handle: None,
        }
    }

    #[tokio::test]
    async fn waiting_for_the_agent_is_the_conn_phase() {
        use couchbase_core::stats::StatsService;

        let (_guard, dropped) = cluster_drop_signal();
        let delay = Duration::from_millis(100);
        let provider =
            CouchbaseAgentProvider::with_resolver(dropped, Weak::new(), move |inner| async move {
                tokio::time::sleep(delay).await;
                *inner.agent.write().unwrap() = Some(Weak::new());
                inner.waiter.notify_waiters();
            });

        let timings = RequestTimings::new();
        provider.get_agent_timed(Some(&timings)).await;
        let collector = StatsCollector::new(true);
        collector.record_request_phases(StatsService::Kv, &timings, true);
        let phases = collector.rotate().service(StatsService::Kv).phases;
        let conn = timings.get(Phase::Conn);
        assert!(conn >= delay, "{timings:?}");
        // The wait is not left in sdk.
        assert!(phases.get(Phase::Sdk).unwrap() < delay, "{phases:?}");

        // Once there, no wait.
        let ready = RequestTimings::new();
        provider.get_agent_timed(Some(&ready)).await;
        assert_eq!(ready.get(Phase::Conn), Duration::ZERO);
    }

    #[test]
    fn the_signal_is_raised_by_dropping_the_guard_and_not_before() {
        let (guard, signal) = cluster_drop_signal();
        assert!(!signal.is_dropped());
        drop(guard);
        assert!(signal.is_dropped());
    }

    /// A handle used after the drop fails on its first use: no teardown has
    /// to catch up first.
    #[tokio::test]
    async fn a_handle_used_after_the_drop_fails_at_once() {
        let (guard, signal) = cluster_drop_signal();
        let provider = pending(signal);
        drop(guard);

        let agent = provider.get_agent().await;
        match CouchbaseAgentProvider::upgrade_agent(agent) {
            Ok(_) => panic!("a handle used after the drop still reached an agent"),
            Err(e) => assert_eq!(e.kind(), &ErrorKind::ClusterDropped),
        }
    }

    /// An operation waiting for a bucket's agent when the cluster is dropped
    /// fails, rather than waiting for a bootstrap that will never hand it one.
    #[tokio::test]
    async fn a_wait_for_the_agent_ends_when_the_cluster_is_dropped() {
        let (guard, signal) = cluster_drop_signal();
        let provider = pending(signal);

        let waiting = tokio::spawn(async move { provider.get_agent().await });
        tokio::task::yield_now().await;
        drop(guard);

        let agent = tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the wait did not end when the cluster was dropped")
            .unwrap();
        assert!(agent.upgrade().is_none());
    }

    /// RSCBC-332: a bucket whose bootstrap never completes must not keep the
    /// agent manager alive once the cluster is dropped, even while the bucket
    /// handle itself is still alive.
    #[tokio::test]
    async fn dropping_the_cluster_cancels_a_pending_bucket_resolver() {
        let (guard, signal) = cluster_drop_signal();
        // Stands in for the `Arc<OnDemandAgentManager>` the resolver owns.
        let manager = Arc::new(());
        let manager_ref = Arc::downgrade(&manager);

        let provider =
            CouchbaseAgentProvider::with_resolver(signal, Weak::new(), move |_inner| async move {
                let _manager = manager;
                // A bootstrap that never completes, like one for a bucket that
                // does not exist.
                std::future::pending::<()>().await;
            });
        let handle = provider.agent_create_handle.clone().unwrap();

        tokio::task::yield_now().await;
        assert!(
            manager_ref.upgrade().is_some(),
            "the resolver released the manager before the cluster was dropped"
        );
        assert!(!handle.is_finished());

        drop(guard);

        tokio::time::timeout(Duration::from_secs(10), async {
            while manager_ref.upgrade().is_some() || !handle.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the resolver kept the manager alive after the cluster was dropped");

        // The bucket handle outlives the cluster and now fails at once.
        let agent = provider.get_agent().await;
        assert!(CouchbaseAgentProvider::upgrade_agent(agent).is_err());
    }
}
