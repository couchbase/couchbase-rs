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

use crate::log_redaction::not_sensitive;
use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;

use crate::collectionresolver::{orchestrate_memd_collection_id, CollectionResolver};
use crate::compressionmanager::{CompressionManager, Compressor};
use crate::error;
use crate::error::{Error, MemdxError, Result};
use crate::kv_orchestration::{
    orchestrate_endpoint_kv_client, orchestrate_kv_client, KvClientManagerClientType,
};
use crate::kvclient::KvClient;
use crate::kvclient_ops::KvClientOps;
use crate::kvendpointclientmanager::KvEndpointClientManager;
use crate::memdx::datatype::DataTypeFlag;
use crate::memdx::error::ServerErrorKind;
use crate::memdx::hello_feature::HelloFeature;
use crate::memdx::request::{
    AddRequest, AppendRequest, DecrementRequest, DeleteRequest, GetAndLockRequest,
    GetAndTouchRequest, GetCollectionIdRequest, GetMetaRequest, GetReplicaRequest, GetRequest,
    IncrementRequest, LookupInRequest, MutateInRequest, PrependRequest, ReplaceRequest, SetRequest,
    TouchRequest, UnlockRequest,
};
use crate::memdx::response::{LookupInResponse, MutateInResponse};
use crate::mutationtoken::MutationToken;
use crate::nmvbhandler::NotMyVbucketConfigHandler;
use crate::options::crud::{
    AddOptions, AppendOptions, DecrementOptions, DeleteOptions, GetAndLockOptions,
    GetAndTouchOptions, GetCollectionIdOptions, GetMetaOptions, GetOptions, GetReplicaOptions,
    GetReplicaStrategy, IncrementOptions, LookupInOptions, MutateInOptions, PrependOptions,
    ReplaceOptions, TouchOptions, UnlockOptions, UpsertOptions,
};
use crate::replica_helpers::next_replica_index_to_try;
use crate::results::kv::{
    AddResult, AppendResult, DecrementResult, DeleteResult, GetAndLockResult, GetAndTouchResult,
    GetCollectionIdResult, GetMetaResult, GetReplicaResult, GetResult, IncrementResult,
    LookupInResult, MutateInResult, PrependResult, ReplaceResult, SubDocResult, TouchResult,
    UnlockResult, UpsertResult,
};
use crate::retry::{
    error_to_retry_reason, orchestrate_retries, orchestrate_retries_timed, RetryManager,
    RetryRequest, RetryStrategy,
};
use crate::stats::phases::PhaseRecorder;
use crate::stats::{time_phase, Phase, RequestTimings, StatsService};
use crate::vbucketrouter::{orchestrate_memd_routing, VbucketRouter};
use futures::{FutureExt, TryFutureExt};
use tracing::debug;

pub(crate) struct CrudComponent<
    M: KvEndpointClientManager,
    V: VbucketRouter,
    Nmvb: NotMyVbucketConfigHandler,
    C: CollectionResolver,
    Comp: Compressor,
> {
    conn_manager: Arc<M>,
    router: Arc<V>,
    nmvb_handler: Arc<Nmvb>,
    collections: Arc<C>,
    retry_manager: Arc<RetryManager>,
    compression_manager: Arc<CompressionManager<Comp>>,
}

// TODO: So much clone.
impl<
        M: KvEndpointClientManager,
        V: VbucketRouter,
        Nmvb: NotMyVbucketConfigHandler,
        C: CollectionResolver,
        Comp: Compressor,
    > CrudComponent<M, V, Nmvb, C, Comp>
{
    pub(crate) fn new(
        nmvb_handler: Arc<Nmvb>,
        router: Arc<V>,
        conn_manager: Arc<M>,
        collections: Arc<C>,
        retry_manager: Arc<RetryManager>,
        compression_manager: Arc<CompressionManager<Comp>>,
    ) -> Self {
        CrudComponent {
            conn_manager,
            router,
            nmvb_handler,
            collections,
            retry_manager,
            compression_manager,
        }
    }

    pub(crate) async fn upsert(&self, opts: UpsertOptions<'_>) -> Result<UpsertResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("upsert", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                let mut compressor = self.compression_manager.compressor();
                let (value, datatype) = time_phase(opts.request_timings, Phase::Compress, || {
                    compressor.compress(
                        client.has_feature(HelloFeature::Snappy),
                        opts.datatype,
                        opts.value,
                    )
                })?;

                client
                    .set(
                        SetRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            flags: opts.flags,
                            value,
                            datatype,
                            expiry: opts.expiry,
                            preserve_expiry: opts.preserve_expiry,
                            cas: opts.cas,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        UpsertResult {
                            cas: resp.cas,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub(crate) async fn get(&self, opts: GetOptions<'_>) -> Result<GetResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("get", true),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .get(
                        GetRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            on_behalf_of: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| GetResult {
                        value: resp.value.to_vec(),
                        datatype: resp.datatype,
                        cas: resp.cas,
                        flags: resp.flags,
                    })
                    .await
            },
        )
        .await
    }

    pub(crate) async fn get_replica(
        &self,
        opts: GetReplicaOptions<'_>,
    ) -> Result<GetReplicaResult> {
        match opts.strategy {
            GetReplicaStrategy::FromIndex {
                replica_index,
                wrap,
            } => {
                self.get_replica_from_index(
                    opts.key,
                    opts.scope_name,
                    opts.collection_name,
                    opts.retry_strategy,
                    replica_index,
                    wrap,
                    opts.request_timings,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_replica_from_index(
        &self,
        key: &[u8],
        scope_name: &str,
        collection_name: &str,
        retry_strategy: Arc<dyn RetryStrategy>,
        requested_index: u32,
        wrap: bool,
        timings: Option<&RequestTimings>,
    ) -> Result<GetReplicaResult> {
        let phases = PhaseRecorder::new(self.retry_manager.stats(), StatsService::Kv, timings);
        let result = orchestrate_retries_timed(
            self.retry_manager.clone(),
            retry_strategy,
            RetryRequest::new("get_replica", true),
            timings,
            async || {
                self.get_replica_attempt(
                    key,
                    scope_name,
                    collection_name,
                    requested_index,
                    wrap,
                    timings,
                )
                .await
            },
        )
        .await;
        phases.complete();
        result
    }

    async fn get_replica_attempt(
        &self,
        key: &[u8],
        scope_name: &str,
        collection_name: &str,
        requested_index: u32,
        wrap: bool,
        timings: Option<&RequestTimings>,
    ) -> Result<GetReplicaResult> {
        let mut replica_index = requested_index;
        let mut hops_left: Option<u32> = None;

        loop {
            let result = orchestrate_memd_collection_id(
                self.collections.clone(),
                scope_name,
                collection_name,
                timings,
                async |collection_id: u32| {
                    orchestrate_memd_routing(
                        self.router.clone(),
                        self.nmvb_handler.clone(),
                        key,
                        replica_index,
                        async |endpoint: Arc<str>, vb_id: u16| {
                            orchestrate_endpoint_kv_client(
                                self.conn_manager.clone(),
                                &endpoint,
                                timings,
                                async |client: Arc<KvClientManagerClientType<M>>| {
                                    client
                                        .get_replica(
                                            GetReplicaRequest {
                                                collection_id,
                                                key,
                                                vbucket_id: vb_id,
                                                on_behalf_of: None,
                                            },
                                            timings,
                                        )
                                        .map_err(|e| {
                                            let e = Self::update_memdx_err(
                                                client.clone(),
                                                e,
                                                key.to_vec(),
                                                scope_name,
                                                collection_name,
                                            )
                                            .set_is_replica(replica_index != 0);

                                            Error::new_contextual_memdx_error(e)
                                        })
                                        .map_ok(|resp| GetReplicaResult {
                                            value: resp.value.to_vec(),
                                            datatype: resp.datatype,
                                            cas: resp.cas,
                                            flags: resp.flags,
                                            is_replica: replica_index != 0,
                                        })
                                        .await
                                },
                            )
                            .await
                        },
                    )
                    .await
                },
            )
            .await;

            let err = match result {
                Ok(r) => return Ok(r),
                Err(e) => e,
            };

            if wrap {
                if let Some(next) = next_replica_index_to_try(&err, replica_index, &mut hops_left) {
                    replica_index = next;
                    continue;
                }
            }

            return Err(err);
        }
    }

    pub(crate) async fn get_meta(&self, opts: GetMetaOptions<'_>) -> Result<GetMetaResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("get_meta", true),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .get_meta(
                        GetMetaRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            on_behalf_of: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| GetMetaResult {
                        value: resp.value.to_vec(),
                        datatype: resp.datatype,
                        server_duration: resp.server_duration,
                        expiry: resp.expiry,
                        seq_no: resp.seq_no,
                        cas: resp.cas,
                        flags: resp.flags,
                        deleted: resp.deleted,
                    })
                    .await
            },
        )
        .await
    }

    pub async fn delete(&self, opts: DeleteOptions<'_>) -> Result<DeleteResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("delete", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .delete(
                        DeleteRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            cas: opts.cas,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        DeleteResult {
                            cas: resp.cas,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub async fn get_and_lock(&self, opts: GetAndLockOptions<'_>) -> Result<GetAndLockResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("get_and_lock", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .get_and_lock(
                        GetAndLockRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            lock_time: opts.lock_time,
                            on_behalf_of: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| GetAndLockResult {
                        value: resp.value.to_vec(),
                        datatype: resp.datatype,
                        cas: resp.cas,
                        flags: resp.flags,
                    })
                    .await
            },
        )
        .await
    }

    pub async fn get_and_touch(&self, opts: GetAndTouchOptions<'_>) -> Result<GetAndTouchResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("get_and_touch", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .get_and_touch(
                        GetAndTouchRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            expiry: opts.expiry,
                            on_behalf_of: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| GetAndTouchResult {
                        value: resp.value.to_vec(),
                        datatype: resp.datatype,
                        cas: resp.cas,
                        flags: resp.flags,
                    })
                    .await
            },
        )
        .await
    }

    pub async fn unlock(&self, opts: UnlockOptions<'_>) -> Result<UnlockResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("unlock", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .unlock(
                        UnlockRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            cas: opts.cas,
                            on_behalf_of: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| UnlockResult {
                        // mutation token?
                    })
                    .await
            },
        )
        .await
    }

    pub async fn touch(&self, opts: TouchOptions<'_>) -> Result<TouchResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("touch", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .touch(
                        TouchRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            expiry: opts.expiry,
                            on_behalf_of: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| TouchResult { cas: resp.cas })
                    .await
            },
        )
        .await
    }

    pub async fn add(&self, opts: AddOptions<'_>) -> Result<AddResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("add", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                let mut compressor = self.compression_manager.compressor();
                let (value, datatype) = time_phase(opts.request_timings, Phase::Compress, || {
                    compressor.compress(
                        client.has_feature(HelloFeature::Snappy),
                        opts.datatype,
                        opts.value,
                    )
                })?;

                client
                    .add(
                        AddRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            flags: opts.flags,
                            value,
                            datatype,
                            expiry: opts.expiry,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        AddResult {
                            cas: resp.cas,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub async fn replace(&self, opts: ReplaceOptions<'_>) -> Result<ReplaceResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("replace", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                let mut compressor = self.compression_manager.compressor();
                let (value, datatype) = time_phase(opts.request_timings, Phase::Compress, || {
                    compressor.compress(
                        client.has_feature(HelloFeature::Snappy),
                        opts.datatype,
                        opts.value,
                    )
                })?;

                client
                    .replace(
                        ReplaceRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            flags: opts.flags,
                            value,
                            datatype,
                            expiry: opts.expiry,
                            preserve_expiry: opts.preserve_expiry,
                            cas: opts.cas,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        ReplaceResult {
                            cas: resp.cas,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub async fn append(&self, opts: AppendOptions<'_>) -> Result<AppendResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("append", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                let mut compressor = self.compression_manager.compressor();
                let (value, datatype) = time_phase(opts.request_timings, Phase::Compress, || {
                    compressor.compress(
                        client.has_feature(HelloFeature::Snappy),
                        DataTypeFlag::None,
                        opts.value,
                    )
                })?;

                client
                    .append(
                        AppendRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            value,
                            datatype,
                            cas: opts.cas,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        AppendResult {
                            cas: resp.cas,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub async fn prepend(&self, opts: PrependOptions<'_>) -> Result<PrependResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("prepend", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                let mut compressor = self.compression_manager.compressor();
                let (value, datatype) = time_phase(opts.request_timings, Phase::Compress, || {
                    compressor.compress(
                        client.has_feature(HelloFeature::Snappy),
                        DataTypeFlag::None,
                        opts.value,
                    )
                })?;

                client
                    .prepend(
                        PrependRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            value,
                            datatype,
                            cas: opts.cas,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        PrependResult {
                            cas: resp.cas,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub async fn increment(&self, opts: IncrementOptions<'_>) -> Result<IncrementResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("increment", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .increment(
                        IncrementRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            initial: opts.initial,
                            delta: opts.delta,
                            expiry: opts.expiry,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        IncrementResult {
                            cas: resp.cas,
                            value: resp.value,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub async fn decrement(&self, opts: DecrementOptions<'_>) -> Result<DecrementResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("decrement", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .decrement(
                        DecrementRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            initial: opts.initial,
                            delta: opts.delta,
                            expiry: opts.expiry,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        DecrementResult {
                            cas: resp.cas,
                            value: resp.value,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub async fn lookup_in(&self, opts: LookupInOptions<'_>) -> Result<LookupInResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("lookup_in", true),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .lookup_in(
                        LookupInRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            flags: opts.flags,
                            ops: opts.ops,
                            on_behalf_of: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp: LookupInResponse| LookupInResult {
                        value: resp
                            .ops
                            .into_iter()
                            .map(|o| {
                                let err = o.err.map(|e| {
                                    MemdxError::new(e)
                                        .set_doc_id(opts.key.to_vec())
                                        .set_bucket_name(client.bucket_name().unwrap_or_default())
                                        .set_collection_name(opts.collection_name.to_string())
                                        .set_scope_name(opts.scope_name.to_string())
                                });

                                SubDocResult {
                                    err,
                                    value: o.value,
                                }
                            })
                            .collect(),
                        cas: resp.cas,
                        doc_is_deleted: resp.doc_is_deleted,
                    })
                    .await
            },
        )
        .await
    }

    pub async fn mutate_in(&self, opts: MutateInOptions<'_>) -> Result<MutateInResult> {
        self.orchestrate_simple_crud(
            opts.key,
            opts.retry_strategy,
            RetryRequest::new("mutate_in", false),
            opts.request_timings,
            opts.scope_name,
            opts.collection_name,
            async |collection_id, vbucket_id, client| {
                client
                    .mutate_in(
                        MutateInRequest {
                            collection_id,
                            key: opts.key,
                            vbucket_id,
                            flags: opts.flags,
                            ops: opts.ops,
                            expiry: opts.expiry,
                            preserve_expiry: opts.preserve_expiry,
                            cas: opts.cas,
                            on_behalf_of: None,
                            durability_level: opts.durability_level,
                            durability_level_timeout: None,
                        },
                        opts.request_timings,
                    )
                    .map_err(|e| {
                        let e = Self::update_memdx_err(
                            client.clone(),
                            e,
                            opts.key.to_vec(),
                            opts.scope_name,
                            opts.collection_name,
                        );

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp: MutateInResponse| {
                        let mutation_token = resp.mutation_token.map(|t| MutationToken {
                            vbid: vbucket_id,
                            vbuuid: t.vbuuid,
                            seqno: t.seqno,
                        });

                        MutateInResult {
                            value: resp
                                .ops
                                .into_iter()
                                .map(|o| {
                                    let err = o.err.map(|e| {
                                        MemdxError::new(e)
                                            .set_doc_id(opts.key.to_vec())
                                            .set_bucket_name(
                                                client.bucket_name().unwrap_or_default(),
                                            )
                                            .set_collection_name(opts.collection_name.to_string())
                                            .set_scope_name(opts.scope_name.to_string())
                                    });

                                    SubDocResult {
                                        err,
                                        value: o.value,
                                    }
                                })
                                .collect(),
                            cas: resp.cas,
                            mutation_token,
                        }
                    })
                    .await
            },
        )
        .await
    }

    pub(crate) async fn get_collection_id(
        &self,
        opts: GetCollectionIdOptions<'_>,
    ) -> Result<GetCollectionIdResult> {
        let mut retry_info = RetryRequest::new("get_collection_id", true);

        loop {
            let mut err = match orchestrate_kv_client(self.conn_manager.clone(), async |client| {
                client
                    .get_collection_id(GetCollectionIdRequest {
                        scope_name: opts.scope_name,
                        collection_name: opts.collection_name,
                    })
                    .map_err(|e| {
                        let e = e
                            .set_bucket_name(client.bucket_name().unwrap_or_default())
                            .set_collection_name(opts.collection_name.to_string())
                            .set_scope_name(opts.scope_name.to_string());

                        Error::new_contextual_memdx_error(e)
                    })
                    .map_ok(|resp| GetCollectionIdResult {
                        collection_id: resp.collection_id,
                        manifest_rev: resp.manifest_rev,
                    })
                    .await
            })
            .await
            {
                Ok(r) => {
                    return Ok(r);
                }
                Err(e) => e,
            };

            if let Some(memdx_err) = err.is_memdx_error() {
                if memdx_err.is_server_error_kind(ServerErrorKind::UnknownCollectionName)
                    || memdx_err.is_server_error_kind(ServerErrorKind::UnknownScopeName)
                {
                    return Err(err);
                }
            }

            if let Some(reason) = error_to_retry_reason(&self.retry_manager, &mut retry_info, &err)
            {
                if let Some(duration) = self
                    .retry_manager
                    .maybe_retry(opts.retry_strategy.clone(), &mut retry_info, reason)
                    .await
                {
                    debug!(
                        "Retrying {} after {:?} due to {}",
                        &retry_info,
                        duration,
                        not_sensitive(&reason)
                    );
                    self.retry_manager.backoff(duration).await;
                    continue;
                }
            }

            if retry_info.retry_attempts > 0 {
                // If we aren't retrying then attach any retry info that we have.
                err.set_retry_info(retry_info);
            }

            return Err(err);
        }
    }

    /// With `timings`, the operation's phases are recorded when it ends.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn orchestrate_simple_crud<Fut, Resp>(
        &self,
        key: &[u8],
        retry_strategy: Arc<dyn RetryStrategy>,
        retry_info: RetryRequest,
        timings: Option<&RequestTimings>,
        scope_name: &str,
        collection_name: &str,
        operation: impl Fn(u32, u16, Arc<KvClientManagerClientType<M>>) -> Fut + Send + Sync,
    ) -> Result<Resp>
    where
        Fut: Future<Output = Result<Resp>> + Send,
        Resp: Send,
    {
        let phases = PhaseRecorder::new(self.retry_manager.stats(), StatsService::Kv, timings);
        let result = orchestrate_retries_timed(
            self.retry_manager.clone(),
            retry_strategy,
            retry_info,
            timings,
            async || {
                orchestrate_memd_collection_id(
                    self.collections.clone(),
                    scope_name,
                    collection_name,
                    timings,
                    async |collection_id: u32| {
                        orchestrate_memd_routing(
                            self.router.clone(),
                            self.nmvb_handler.clone(),
                            key,
                            0,
                            async |endpoint: Arc<str>, vb_id: u16| {
                                orchestrate_endpoint_kv_client(
                                    self.conn_manager.clone(),
                                    &endpoint,
                                    timings,
                                    async |client: Arc<KvClientManagerClientType<M>>| {
                                        operation(collection_id, vb_id, client).await
                                    },
                                )
                                .await
                            },
                        )
                        .await
                    },
                )
                .await
            },
        )
        .await;
        phases.complete();
        result
    }

    fn update_memdx_err(
        client: Arc<KvClientManagerClientType<M>>,
        e: MemdxError,
        key: Vec<u8>,
        scope_name: impl Into<String>,
        collection_name: impl Into<String>,
    ) -> MemdxError {
        e.set_doc_id(key)
            .set_bucket_name(client.bucket_name().unwrap_or_default())
            .set_collection_name(collection_name.into())
            .set_scope_name(scope_name.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errmapcomponent::ErrMapComponent;
    use crate::kv_orchestration::tests::{manager, Manager};
    use crate::kvclient::tests::FakeMemcached;
    use crate::options::agent::CompressionConfig;
    use crate::stats::StatsCollector;
    use std::time::Duration;

    /// Routes every key to the test manager's one endpoint, vbucket 0.
    struct OneEndpoint;

    impl VbucketRouter for OneEndpoint {
        fn update_vbucket_info(&self, _info: crate::vbucketrouter::VbucketRoutingInfo) {}

        fn dispatch_by_key(&self, _key: &[u8], _idx: u32) -> Result<(Arc<str>, u16)> {
            Ok((Arc::from("endpoint"), 0))
        }

        fn dispatch_to_vbucket(&self, _vb_id: u16) -> Result<Arc<str>> {
            Ok(Arc::from("endpoint"))
        }
    }

    struct NoNmvb;

    impl NotMyVbucketConfigHandler for NoNmvb {
        async fn not_my_vbucket_config(&self, _: &[u8], _: &str, _: Option<&str>) {}
    }

    /// Resolves every collection to ID 8, after `delay` (as a cache miss would wait).
    struct DefaultCollection {
        delay: Duration,
    }

    impl CollectionResolver for DefaultCollection {
        async fn resolve_collection_id(&self, _: &str, _: &str) -> Result<(u32, u64)> {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok((8, 0))
        }

        async fn invalidate_collection_id(&self, _: &str, _: &str) {}
    }

    const COMPRESS_TIME: Duration = Duration::from_millis(20);

    /// Takes a while and leaves the value as it is.
    #[derive(Debug)]
    struct SlowCompressor;

    impl Compressor for SlowCompressor {
        fn new(_: &CompressionConfig) -> Self {
            Self
        }

        fn compress<'a>(
            &'a mut self,
            _snappy: bool,
            datatype: DataTypeFlag,
            input: &'a [u8],
        ) -> Result<(&'a [u8], u8)> {
            std::thread::sleep(COMPRESS_TIME);
            Ok((input, u8::from(datatype)))
        }
    }

    type Crud = CrudComponent<Manager, OneEndpoint, NoNmvb, DefaultCollection, SlowCompressor>;

    async fn crud(server: &FakeMemcached, stats: &Arc<StatsCollector>) -> Crud {
        crud_resolving_in(server, stats, Duration::ZERO).await
    }

    async fn crud_resolving_in(
        server: &FakeMemcached,
        stats: &Arc<StatsCollector>,
        delay: Duration,
    ) -> Crud {
        CrudComponent::new(
            Arc::new(NoNmvb),
            Arc::new(OneEndpoint),
            manager(server.port, stats).await,
            Arc::new(DefaultCollection { delay }),
            Arc::new(RetryManager::new(
                Arc::new(ErrMapComponent::new()),
                stats.clone(),
            )),
            Arc::new(CompressionManager::new(CompressionConfig::default())),
        )
    }

    #[tokio::test]
    async fn a_timed_operation_records_its_phases_when_it_ends() {
        let server = FakeMemcached::start().await;
        let stats = Arc::new(StatsCollector::new(true));
        let crud = crud(&server, &stats).await;
        stats.rotate();

        let timings = RequestTimings::new();
        crud.upsert(
            UpsertOptions::new(b"key", "_default", "_default", b"value")
                .request_timings(Some(&timings)),
        )
        .await
        .unwrap();
        let elapsed = timings.started().elapsed();

        assert!(timings.get(Phase::Compress) >= COMPRESS_TIME, "{timings:?}");
        assert!(timings.get(Phase::Out) > Duration::ZERO, "{timings:?}");

        let phases = stats.rotate().service(StatsService::Kv).phases;
        assert_eq!(
            phases.get(Phase::Compress),
            Some(timings.get(Phase::Compress))
        );
        assert_eq!(phases.get(Phase::Out), Some(timings.get(Phase::Out)));
        assert_eq!(phases.get(Phase::Retry), Some(Duration::ZERO));
        assert_eq!(phases.get(Phase::Srv), None);
        let measured: Duration = Phase::ALL.iter().filter_map(|p| phases.get(*p)).sum();
        assert!(measured <= elapsed, "{phases:?} over {elapsed:?}");
        // The compressor's time went to `compress`, not `sdk`.
        assert!(
            phases.get(Phase::Sdk).unwrap() < COMPRESS_TIME,
            "{phases:?}"
        );

        // A get reports the server duration.
        let timings = RequestTimings::new();
        crud.get(GetOptions::new(b"key", "_default", "_default").request_timings(Some(&timings)))
            .await
            .unwrap();
        let phases = stats.rotate().service(StatsService::Kv).phases;
        assert!(phases.get(Phase::Srv).is_some(), "{phases:?}");
        assert_eq!(phases.get(Phase::Compress), Some(Duration::ZERO));
    }

    #[tokio::test]
    async fn a_timed_replica_read_records_its_phases() {
        let server = FakeMemcached::start().await;
        let stats = Arc::new(StatsCollector::new(true));
        let crud = crud(&server, &stats).await;
        stats.rotate();

        let timings = RequestTimings::new();
        let result = crud
            .get_replica(
                GetReplicaOptions::new(
                    b"key",
                    "_default",
                    "_default",
                    GetReplicaStrategy::FromIndex {
                        replica_index: 0,
                        wrap: false,
                    },
                )
                .request_timings(Some(&timings)),
            )
            .await
            .unwrap();
        assert_eq!(result.value, b"v");
        assert!(timings.get(Phase::Out) > Duration::ZERO, "{timings:?}");

        let kv = stats.rotate();
        let kv = kv.service(StatsService::Kv);
        assert_eq!(kv.attempts, 1);
        assert_eq!(kv.phases.get(Phase::Out), Some(timings.get(Phase::Out)));
        assert!(kv.phases.get(Phase::Srv).is_some(), "{:?}", kv.phases);
        assert!(kv.phases.get(Phase::Sdk).is_some(), "{:?}", kv.phases);
    }

    #[tokio::test]
    async fn waiting_for_the_collection_id_is_the_conn_phase() {
        let server = FakeMemcached::start().await;
        let stats = Arc::new(StatsCollector::new(true));
        let delay = Duration::from_millis(100);
        let crud = crud_resolving_in(&server, &stats, delay).await;
        // Connected first, so only the resolution waits.
        crud.get(GetOptions::new(b"key", "_default", "_default"))
            .await
            .unwrap();
        stats.rotate();

        let timings = RequestTimings::new();
        // Fails after resolving (the fake server has no collections); phases are still recorded.
        let result = crud
            .get(GetOptions::new(b"key", "scope", "collection").request_timings(Some(&timings)))
            .await;
        assert!(result.is_err());
        let phases = stats.rotate().service(StatsService::Kv).phases;
        assert!(phases.get(Phase::Conn).unwrap() >= delay, "{phases:?}");
        assert!(phases.get(Phase::Sdk).unwrap() < delay, "{phases:?}");
    }

    #[tokio::test]
    async fn a_dropped_operation_records_its_phases_without_sdk() {
        let server = FakeMemcached::start().await;
        let stats = Arc::new(StatsCollector::new(true));
        let crud = crud(&server, &stats).await;
        stats.rotate();

        let timings = RequestTimings::new();
        let timeout = Duration::from_millis(50);
        let result = tokio::time::timeout(
            timeout,
            crud.get(
                GetOptions::new(b"hold", "_default", "_default").request_timings(Some(&timings)),
            ),
        )
        .await;
        assert!(result.is_err(), "the server holds the response");
        server.hold_release.notify_one();

        let phases = stats.rotate().service(StatsService::Kv).phases;
        assert_eq!(phases.get(Phase::Sdk), None);
        // The attempt dropped before the recorder, so its time waiting is in.
        assert!(phases.get(Phase::Net).unwrap() >= timeout / 2, "{phases:?}");
    }

    #[tokio::test]
    async fn an_untimed_operation_records_no_phases() {
        let server = FakeMemcached::start().await;
        let stats = Arc::new(StatsCollector::new(true));
        let crud = crud(&server, &stats).await;
        stats.rotate();

        crud.get(GetOptions::new(b"key", "_default", "_default"))
            .await
            .unwrap();
        let kv = stats.rotate().service(StatsService::Kv).clone();
        assert_eq!(kv.attempts, 1);
        assert!(kv.phases.is_empty());
    }
}
