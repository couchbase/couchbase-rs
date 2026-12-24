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

use crate::agent::AgentInner;
use crate::cbconfig::TerseConfig;
use crate::config_topology::{
    diff, log_config_change, log_older_config, ConfigMechanism, ConfigScope,
};
use crate::configfetcher::{ConfigFetcherMemd, ConfigFetcherMemdOptions};
use crate::configparser::ConfigParser;
use crate::configwatcher::{ConfigWatcherMemd, ConfigWatcherMemdConfig, ConfigWatcherMemdOptions};
use crate::kvendpointclientmanager::KvEndpointClientManager;
use crate::log_redaction::{metadata, not_sensitive, system_data, user_data};
use crate::nmvbhandler::ConfigUpdater;
use crate::parsedconfig::{ParsedConfig, ParsedConfigBucket};
use std::cmp::Ordering;
use std::future::Future;
use std::ops::Deref;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{watch, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

fn bucket_type_changed(a: &Option<ParsedConfigBucket>, b: &Option<ParsedConfigBucket>) -> bool {
    match (a, b) {
        (None, None) => false,
        (Some(_), None) | (None, Some(_)) => true,
        (Some(a_bucket), Some(b_bucket)) => a_bucket.bucket_type != b_bucket.bucket_type,
    }
}

/// Makes `parsed_config` the latest config if it is newer, and returns it. Logs once the lock is
/// released.
fn handle_config(
    mut latest_config: MutexGuard<ParsedConfig>,
    parsed_config: ParsedConfig,
    latest_version_tx: &watch::Sender<ConfigVersion>,
    scope: &ConfigScope,
) -> Option<ParsedConfig> {
    // A changed bucket type (a bucket takeover) replaces the config whatever its revision.
    let ordering = if bucket_type_changed(&parsed_config.bucket, &latest_config.bucket) {
        Some(Ordering::Greater)
    } else {
        parsed_config.partial_cmp(latest_config.deref())
    };
    match ordering {
        Some(Ordering::Greater) => {
            let changes = diff(&latest_config.topology, &parsed_config.topology);
            let old_revision = latest_config.revision();
            *latest_config = parsed_config.clone();
            drop(latest_config);

            log_config_change(
                scope,
                old_revision,
                parsed_config.revision(),
                &changes,
                parsed_config.source.as_ref(),
                &parsed_config.raw,
            );

            if let Err(e) = latest_version_tx.send(ConfigVersion {
                rev_epoch: parsed_config.rev_epoch,
                rev_id: parsed_config.rev_id,
            }) {
                warn!(
                    "Failed to update config watcher with latest version: {}",
                    user_data(&e)
                );
            }

            Some(parsed_config)
        }
        Some(Ordering::Less) => {
            let current = latest_config.revision();
            drop(latest_config);
            log_older_config(
                scope,
                current,
                parsed_config.revision(),
                parsed_config.source.as_ref(),
            );
            None
        }
        // Every node sends the same config, so these are constant noise.
        _ => None,
    }
}

pub(crate) trait ConfigManager: Sized + Send + Sync {
    fn watch(&self) -> watch::Receiver<ParsedConfig>;
    fn reconfigure(&self, config: ConfigManagerMemdConfig) -> crate::error::Result<()>;
    fn out_of_band_version(
        &self,
        rev_id: i64,
        rev_epoch: i64,
        endpoint_id: String,
    ) -> impl Future<Output = Option<ParsedConfig>> + Send;
    fn out_of_band_config(&self, config: ParsedConfig) -> Option<ParsedConfig>;
}

#[derive(Debug, Clone)]
pub(crate) struct ConfigVersion {
    pub rev_epoch: i64,
    pub rev_id: i64,
}

pub(crate) struct ConfigManagerMemdConfig {
    pub endpoints: Vec<String>,
}

pub(crate) struct ConfigManagerMemdOptions<M: KvEndpointClientManager> {
    pub polling_period: Duration,
    pub first_config: ParsedConfig,
    pub kv_client_manager: Arc<M>,
    pub fetch_timeout: Duration,
    pub bucket_name: Option<String>,
}

pub(crate) struct ConfigManagerMemd<M: KvEndpointClientManager> {
    inner: Arc<ConfigManagerMemdInner<M>>,
}

pub(crate) struct ConfigManagerMemdInner<M: KvEndpointClientManager> {
    fetcher: Arc<ConfigFetcherMemd<M>>,
    watcher: Arc<ConfigWatcherMemd<M>>,

    out_of_band_notify: Notify,
    performing_out_of_band_fetch: AtomicBool,

    latest_config: Arc<Mutex<ParsedConfig>>,
    latest_version_tx: watch::Sender<ConfigVersion>,
    bucket: Mutex<Option<ParsedConfigBucket>>,

    on_new_config_tx: watch::Sender<ParsedConfig>,

    scope: ConfigScope,

    // When this gets dropped it cancels the wrapped CancellationToken.
    watcher_shutdown_guard: tokio_util::sync::DropGuard,
}

impl<M: KvEndpointClientManager + 'static> ConfigManagerMemdInner<M> {
    pub fn watch(&self) -> watch::Receiver<ParsedConfig> {
        self.on_new_config_tx.subscribe()
    }

    pub fn reconfigure(&self, config: ConfigManagerMemdConfig) -> crate::error::Result<()> {
        self.watcher.reconfigure(ConfigWatcherMemdConfig {
            endpoints: config.endpoints,
        })
    }

    async fn perform_out_of_band_fetch(
        &self,
        rev_id: i64,
        rev_epoch: i64,
        endpoint_id: String,
    ) -> Option<ParsedConfig> {
        loop {
            let (latest_rev_epoch, latest_rev_id) = {
                let latest_config = self.latest_config.lock().unwrap();
                (latest_config.rev_epoch, latest_config.rev_id)
            };

            if rev_epoch < latest_rev_epoch
                || (rev_epoch == latest_rev_epoch && rev_id <= latest_rev_id)
            {
                debug!(
                    "Skipping out-of-band fetch, already have newer or same version: new: \
                    rev_epoch={rev_epoch}, rev_id={rev_id}, old: rev_epoch={latest_rev_epoch}, \
                    rev_id={latest_rev_id}"
                );
                // No need to poll, we already have a newer version.
                return None;
            }

            if self.performing_out_of_band_fetch.compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            ) == Ok(true)
            {
                // Right now we don't reach here because unsolicited packets are sent on a channel
                // so read serially.
                self.out_of_band_notify.notified().await;
                continue;
            } else {
                let parsed_config = match self
                    .fetcher
                    .poll_one(
                        &endpoint_id,
                        latest_rev_id,
                        latest_rev_epoch,
                        ConfigMechanism::Push,
                        |_c| false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        debug!(
                            "Out-of-band fetch from {} failed: {}",
                            system_data(&endpoint_id),
                            user_data(&e)
                        );
                        return None;
                    }
                };

                if let Some(parsed_config) = parsed_config {
                    if let Some(cfg) = handle_config(
                        self.latest_config.lock().unwrap(),
                        parsed_config,
                        &self.latest_version_tx,
                        &self.scope,
                    ) {
                        self.performing_out_of_band_fetch
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        self.out_of_band_notify.notify_waiters();

                        return Some(cfg);
                    };
                }

                debug!("No newer config found during out-of-band fetch");

                self.performing_out_of_band_fetch
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                self.out_of_band_notify.notify_waiters();

                return None;
            }
        }
    }

    pub async fn out_of_band_version(
        &self,
        rev_id: i64,
        rev_epoch: i64,
        endpoint_id: String,
    ) -> Option<ParsedConfig> {
        self.perform_out_of_band_fetch(rev_id, rev_epoch, endpoint_id)
            .await
    }

    pub fn out_of_band_config(&self, parsed_config: ParsedConfig) -> Option<ParsedConfig> {
        handle_config(
            self.latest_config.lock().unwrap(),
            parsed_config,
            &self.latest_version_tx,
            &self.scope,
        )
    }

    pub fn start_watcher(&self, watcher_shutdown: CancellationToken) {
        let mut rx = self.watcher.watch(watcher_shutdown);
        let latest_version_tx = self.latest_version_tx.clone();
        let guard = self.latest_config.clone();
        let new_config_tx = self.on_new_config_tx.clone();
        let scope = self.scope.clone();

        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(cfg) => {
                        if let Some(new_cfg) =
                            handle_config(guard.lock().unwrap(), cfg, &latest_version_tx, &scope)
                        {
                            new_config_tx.send_replace(new_cfg);
                        }
                    }
                    Err(e) => {
                        if e == RecvError::Closed {
                            debug!("Config watcher exited");
                            return;
                        } else {
                            // A channel error renders as a fixed message, never its payload.
                            warn!("Config watcher channel error: {}", not_sensitive(&e));
                        }
                    }
                }
            }
        });
    }
}

impl<M: KvEndpointClientManager + 'static> ConfigManagerMemd<M> {
    pub fn new(
        config: ConfigManagerMemdConfig,
        opts: ConfigManagerMemdOptions<M>,
    ) -> ConfigManagerMemd<M> {
        let latest_version = ConfigVersion {
            rev_epoch: opts.first_config.rev_epoch,
            rev_id: opts.first_config.rev_id,
        };

        let (latest_version_tx, latest_version_rx) = watch::channel(latest_version.clone());

        let scope = ConfigScope::new(opts.bucket_name);
        let fetcher = Arc::new(ConfigFetcherMemd::new(ConfigFetcherMemdOptions {
            kv_client_manager: opts.kv_client_manager,
            fetch_timeout: opts.fetch_timeout,
            scope: scope.clone(),
        }));
        let watcher = Arc::new(ConfigWatcherMemd::new(
            ConfigWatcherMemdConfig {
                endpoints: config.endpoints,
            },
            ConfigWatcherMemdOptions {
                polling_period: opts.polling_period,
                config_fetcher: fetcher.clone(),
                latest_version_rx,
            },
        ));

        let watcher_shutdown = CancellationToken::new();
        let watcher_shutdown_guard = watcher_shutdown.clone().drop_guard();
        let bucket = opts.first_config.bucket.clone();

        let (on_new_config_tx, _on_new_config_rx) =
            watch::channel::<ParsedConfig>(opts.first_config.clone());

        let inner = Arc::new(ConfigManagerMemdInner {
            fetcher,
            watcher: watcher.clone(),

            out_of_band_notify: Notify::new(),
            performing_out_of_band_fetch: AtomicBool::new(false),

            latest_config: Arc::new(Mutex::new(opts.first_config)),
            latest_version_tx,
            bucket: Mutex::new(bucket),

            on_new_config_tx,

            scope,

            watcher_shutdown_guard,
        });

        inner.start_watcher(watcher_shutdown);

        ConfigManagerMemd { inner }
    }
}

impl<M: KvEndpointClientManager + 'static> ConfigManager for ConfigManagerMemd<M> {
    fn watch(&self) -> watch::Receiver<ParsedConfig> {
        self.inner.watch()
    }

    fn reconfigure(&self, config: ConfigManagerMemdConfig) -> crate::error::Result<()> {
        self.inner.reconfigure(config)
    }

    async fn out_of_band_version(
        &self,
        rev_id: i64,
        rev_epoch: i64,
        endpoint_id: String,
    ) -> Option<ParsedConfig> {
        let inner = self.inner.clone();
        inner
            .out_of_band_version(rev_id, rev_epoch, endpoint_id)
            .await
    }

    fn out_of_band_config(&self, config: ParsedConfig) -> Option<ParsedConfig> {
        self.inner.out_of_band_config(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_topology::tests::bucket_config;
    use crate::config_topology::ConfigSource;
    use crate::configparser::ConfigParser;
    use crate::log_redaction::tests::ScopedLogRedaction;
    use crate::test_support::{at_level, capture_logs};
    use serde_json::{json, Value};

    fn config(edit: impl FnOnce(&mut Value)) -> ParsedConfig {
        let mut value = bucket_config();
        edit(&mut value);
        ConfigParser::parse_received_config(
            &serde_json::to_vec(&value).unwrap(),
            "10.0.0.1",
            ConfigSource::new("10.0.0.2:11210", ConfigMechanism::Push),
            &ConfigScope::default(),
        )
        .unwrap()
    }

    /// Hands `received` to `handle_config` with `latest` as the latest config, and returns what
    /// it accepted, the revision it left as the latest, and the lines it logged.
    fn handle(
        latest: ParsedConfig,
        received: ParsedConfig,
    ) -> (Option<ParsedConfig>, i64, Vec<String>) {
        let latest = Mutex::new(latest);
        let (tx, _rx) = watch::channel(ConfigVersion {
            rev_epoch: 0,
            rev_id: 0,
        });
        let scope = ConfigScope::new(Some("travel-sample".to_string()));
        let (accepted, lines) =
            capture_logs(|| handle_config(latest.lock().unwrap(), received, &tx, &scope));
        let rev = latest.lock().unwrap().rev_id;
        (accepted, rev, lines)
    }

    #[test]
    fn a_newer_config_with_a_meaningful_change_is_info() {
        let _redaction = ScopedLogRedaction::new(false);
        let (accepted, rev, lines) = handle(
            config(|_| {}),
            config(|c| {
                c["rev"] = json!(11);
                c["vBucketServerMap"]["vBucketMapForward"] = json!([[1, 0], [0, 1]]);
            }),
        );

        assert_eq!(accepted.map(|c| c.rev_id), Some(11));
        assert_eq!(rev, 11);
        let info = at_level(&lines, "INFO");
        assert_eq!(info.len(), 1, "{lines:?}");
        assert!(
            info[0].contains(
                "Change to config for bucket [travel-sample] (revision 1.10 -> 1.11) \
                 [FAST_FORWARD_MAP] from 10.0.0.2:11210 (push): {"
            ),
            "{}",
            info[0]
        );
    }

    #[test]
    fn a_partition_map_only_change_is_debug() {
        let (accepted, _, lines) = handle(
            config(|_| {}),
            config(|c| {
                c["rev"] = json!(11);
                c["vBucketServerMap"]["vBucketMap"] = json!([[1, 0], [0, 1]]);
            }),
        );

        assert!(accepted.is_some());
        assert!(at_level(&lines, "INFO").is_empty(), "{lines:?}");
        let debug = at_level(&lines, "DEBUG");
        assert_eq!(debug.len(), 1, "{lines:?}");
        assert!(debug[0].contains("[PARTITION_MAP]"), "{}", debug[0]);
    }

    #[test]
    fn the_same_revision_is_ignored_silently() {
        let (accepted, rev, lines) = handle(config(|_| {}), config(|_| {}));
        assert!(accepted.is_none());
        assert_eq!(rev, 10);
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn an_older_revision_is_ignored_at_debug() {
        let _redaction = ScopedLogRedaction::new(false);
        let (accepted, rev, lines) = handle(config(|_| {}), config(|c| c["rev"] = json!(9)));
        assert!(accepted.is_none());
        assert_eq!(rev, 10);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            at_level(&lines, "DEBUG")[0].ends_with(
                "Ignored config for bucket [travel-sample] from 10.0.0.2:11210: revision 1.9 \
                 is older than current 1.10"
            ),
            "{lines:?}"
        );
    }

    #[test]
    fn a_bucket_takeover_is_accepted_and_logged() {
        // The new config is a cluster-level one at an older revision: the bucket type changed.
        let (accepted, _, lines) = handle(
            config(|_| {}),
            config(|c| {
                c["rev"] = json!(9);
                let obj = c.as_object_mut().unwrap();
                obj.remove("name");
                obj.remove("nodeLocator");
            }),
        );
        assert!(accepted.is_some());
        let info = at_level(&lines, "INFO");
        assert_eq!(info.len(), 1, "{lines:?}");
        assert!(info[0].contains("LOCATOR"), "{}", info[0]);
    }

    #[test]
    fn the_lock_is_released_before_logging() {
        // A subscriber that takes the lock while logging would deadlock if it were still held.
        let latest = Arc::new(Mutex::new(config(|_| {})));
        let (tx, _rx) = watch::channel(ConfigVersion {
            rev_epoch: 0,
            rev_id: 0,
        });
        let probe = latest.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || {
                assert!(
                    probe.try_lock().is_ok(),
                    "logged while holding the config lock"
                );
                std::io::sink()
            })
            .finish();
        let newer = config(|c| c["rev"] = json!(11));
        let older = config(|c| c["rev"] = json!(5));
        tracing::subscriber::with_default(subscriber, || {
            handle_config(latest.lock().unwrap(), newer, &tx, &ConfigScope::default());
            handle_config(latest.lock().unwrap(), older, &tx, &ConfigScope::default());
        });
    }
}
