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

use crate::authenticator::Authenticator;
use crate::connection_outcome::CloseReason;
use crate::credential_identity::CredentialIdentity;
use crate::error::Error;
use crate::error::MemdxError;
use crate::kvclient::{reauth_failed, KvClient, StdKvClient};
use crate::log_redaction::not_sensitive;
use crate::memdx;
use crate::memdx::dispatcher::Dispatcher;
use crate::memdx::hello_feature::HelloFeature;
use crate::memdx::op_auth_saslauto::Credentials;
use crate::memdx::op_auth_saslbyname::{OpsSASLAuthByName, SASLAuthByNameOptions};
use crate::memdx::op_auth_sasloauthbearer::{OpsSASLOAuthBearer, SASLOAuthBearerOptions};
use crate::memdx::op_bootstrap::{
    BootstrapError, BootstrapOptions, OpBootstrap, OpBootstrapEncoder,
};
use crate::memdx::ops_core::OpsCore;
use crate::memdx::ops_crud::OpsCrud;
use crate::memdx::ops_util::OpsUtil;
use crate::memdx::pendingop::{StandardPendingOp, WireTimes};
use crate::memdx::request::{
    AddRequest, AppendRequest, DecrementRequest, DeleteRequest, GetAndLockRequest,
    GetAndTouchRequest, GetClusterConfigRequest, GetCollectionIdRequest, GetMetaRequest,
    GetReplicaRequest, GetRequest, IncrementRequest, LookupInRequest, MutateInRequest, PingRequest,
    PrependRequest, ReplaceRequest, SelectBucketRequest, SetRequest, TouchRequest, UnlockRequest,
};
use crate::memdx::response::TryFromClientResponse;
use crate::memdx::response::{
    AddResponse, AppendResponse, BootstrapResult, DecrementResponse, DeleteResponse,
    GetAndLockResponse, GetAndTouchResponse, GetClusterConfigResponse, GetCollectionIdResponse,
    GetMetaResponse, GetReplicaResponse, GetResponse, IncrementResponse, LookupInResponse,
    MutateInResponse, PingResponse, PrependResponse, ReplaceResponse, SelectBucketResponse,
    SetResponse, TouchResponse, TraceAttributes, UnlockResponse,
};
use crate::stats::{request_scope, Phase, RequestTimings, StatsCollector, StatsService};
use crate::tracingcomponent::{BeginDispatchFields, EndDispatchFields, OperationId};
use chrono::Utc;
use std::future::Future;
use std::ops::Add;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::Instant;
use tracing::{debug, info};

#[derive(Debug, Clone)]
pub(crate) struct ReconfigureAuthenticatorRequest {
    pub credentials: Credentials,
}

pub(crate) type KvResult<T> = Result<T, MemdxError>;

pub(crate) trait KvClientOps: Sized + Send + Sync {
    fn bucket_name(&self) -> Option<String>;
    fn set(
        &self,
        req: SetRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<SetResponse>> + Send;
    fn get(
        &self,
        req: GetRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<GetResponse>> + Send;
    fn get_replica(
        &self,
        req: GetReplicaRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<GetReplicaResponse>> + Send;
    fn get_meta(
        &self,
        req: GetMetaRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<GetMetaResponse>> + Send;
    fn delete(
        &self,
        req: DeleteRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<DeleteResponse>> + Send;
    fn get_and_lock(
        &self,
        req: GetAndLockRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<GetAndLockResponse>> + Send;
    fn get_and_touch(
        &self,
        req: GetAndTouchRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<GetAndTouchResponse>> + Send;
    fn unlock(
        &self,
        req: UnlockRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<UnlockResponse>> + Send;
    fn touch(
        &self,
        req: TouchRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<TouchResponse>> + Send;
    fn add(
        &self,
        req: AddRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<AddResponse>> + Send;
    fn replace(
        &self,
        req: ReplaceRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<ReplaceResponse>> + Send;
    fn append(
        &self,
        req: AppendRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<AppendResponse>> + Send;
    fn prepend(
        &self,
        req: PrependRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<PrependResponse>> + Send;
    fn increment(
        &self,
        req: IncrementRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<IncrementResponse>> + Send;
    fn decrement(
        &self,
        req: DecrementRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<DecrementResponse>> + Send;

    fn lookup_in(
        &self,
        req: LookupInRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<LookupInResponse>> + Send;

    fn mutate_in(
        &self,
        req: MutateInRequest,
        timings: Option<&RequestTimings>,
    ) -> impl Future<Output = KvResult<MutateInResponse>> + Send;
    fn get_cluster_config(
        &self,
        req: GetClusterConfigRequest,
    ) -> impl Future<Output = KvResult<GetClusterConfigResponse>> + Send;
    fn get_collection_id(
        &self,
        req: GetCollectionIdRequest,
    ) -> impl Future<Output = KvResult<GetCollectionIdResponse>> + Send;
    fn ping(&self, req: PingRequest) -> impl Future<Output = KvResult<PingResponse>> + Send;
    fn reconfigure_authenticator(
        &self,
        req: ReconfigureAuthenticatorRequest,
    ) -> impl Future<Output = crate::error::Result<()>> + Send;
}

impl<D> KvClientOps for StdKvClient<D>
where
    D: Dispatcher,
{
    fn bucket_name(&self) -> Option<String> {
        self.selected_bucket.lock().unwrap().clone()
    }

    async fn set(
        &self,
        req: SetRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<SetResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().set(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn get(
        &self,
        req: GetRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<GetResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().get(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn get_replica(
        &self,
        req: GetReplicaRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<GetReplicaResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(
                self.ops_crud().get_replica(self.client(), req).await,
                attempt,
            )
            .await
        })
        .await
    }

    async fn get_meta(
        &self,
        req: GetMetaRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<GetMetaResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().get_meta(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn delete(
        &self,
        req: DeleteRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<DeleteResponse> {
        self.update_last_activity();

        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().delete(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn get_and_lock(
        &self,
        req: GetAndLockRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<GetAndLockResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(
                self.ops_crud().get_and_lock(self.client(), req).await,
                attempt,
            )
            .await
        })
        .await
    }

    async fn get_and_touch(
        &self,
        req: GetAndTouchRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<GetAndTouchResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(
                self.ops_crud().get_and_touch(self.client(), req).await,
                attempt,
            )
            .await
        })
        .await
    }

    async fn unlock(
        &self,
        req: UnlockRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<UnlockResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().unlock(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn touch(
        &self,
        req: TouchRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<TouchResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().touch(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn add(
        &self,
        req: AddRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<AddResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().add(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn replace(
        &self,
        req: ReplaceRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<ReplaceResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().replace(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn append(
        &self,
        req: AppendRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<AppendResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().append(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn prepend(
        &self,
        req: PrependRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<PrependResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().prepend(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn increment(
        &self,
        req: IncrementRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<IncrementResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().increment(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn decrement(
        &self,
        req: DecrementRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<DecrementResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().decrement(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn lookup_in(
        &self,
        req: LookupInRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<LookupInResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().lookup_in(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn mutate_in(
        &self,
        req: MutateInRequest<'_>,
        timings: Option<&RequestTimings>,
    ) -> KvResult<MutateInResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, timings, |req, attempt| async move {
            self.send_attempt(self.ops_crud().mutate_in(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn get_cluster_config(
        &self,
        req: GetClusterConfigRequest,
    ) -> KvResult<GetClusterConfigResponse> {
        self.update_last_activity();
        let mut op = self
            .handle_dispatch_side_result(OpsCore {}.get_cluster_config(self.client(), req).await)
            .await?;

        let res = self.handle_response_side_result(op.recv().await).await?;
        Ok(res)
    }

    async fn get_collection_id(
        &self,
        req: GetCollectionIdRequest<'_>,
    ) -> KvResult<GetCollectionIdResponse> {
        self.update_last_activity();
        let mut op = self
            .handle_dispatch_side_result(OpsUtil {}.get_collection_id(self.client(), req).await)
            .await?;

        let res = self.handle_response_side_result(op.recv().await).await?;
        Ok(res)
    }

    async fn ping(&self, req: PingRequest<'_>) -> KvResult<PingResponse> {
        self.update_last_activity();
        self.with_dispatch_span(req, None, |req, attempt| async move {
            self.send_attempt(OpsUtil {}.ping(self.client(), req).await, attempt)
                .await
        })
        .await
    }

    async fn reconfigure_authenticator(
        &self,
        req: ReconfigureAuthenticatorRequest,
    ) -> crate::error::Result<()> {
        let token = match req.credentials {
            Credentials::UserPass { .. } => {
                unreachable!("UserPass should not be used with reconfigure_authenticator")
            }
            Credentials::JwtToken(token) => token,
        };
        let identity = CredentialIdentity::jwt(&token);

        // Held until a failure is recorded as the close reason, see `reauth_lock`.
        let _reauth = self.reauth_lock.lock().await;
        self.update_last_activity();
        let result = OpsSASLOAuthBearer {}
            .sasl_auth_oauth_bearer(
                &OpsCore {},
                self.client(),
                SASLOAuthBearerOptions {
                    token,
                    deadline: Instant::now().add(Duration::from_millis(2500)),
                },
            )
            .await;

        match result {
            Ok(()) => Ok(()),
            Err(e) => {
                let error = Error::new_contextual_memdx_error(MemdxError::new(e));
                self.record_close_reason(reauth_failed(identity, error.clone()));
                Err(error)
            }
        }
    }
}

impl<D> StdKvClient<D>
where
    D: Dispatcher,
{
    /// Runs one operation: traced as a dispatch span, and counted as one attempt in the stats.
    /// Housekeeping (bootstrap, cluster config, collection ID) does not come through here.
    async fn with_dispatch_span<'s, Req, Resp, F, Fut>(
        &'s self,
        req: Req,
        timings: Option<&'s RequestTimings>,
        op_fn: F,
    ) -> KvResult<Resp>
    where
        F: FnOnce(Req, KvAttempt<'s>) -> Fut + Send,
        Fut: Future<Output = KvResult<(Resp, u32)>> + Send,
        Resp: TraceAttributes,
    {
        let stats = &*self.stats;
        if !stats.is_enabled() {
            return self.traced_dispatch(op_fn(req, KvAttempt::inert())).await;
        }

        // Inside a request, the retry loop counts it in flight.
        let _in_flight = (!request_scope::in_request()).then(|| stats.in_flight());
        // Sampling follows the request; one without timings is sampled by its first attempt.
        let timed = match timings {
            Some(t) => t.is_sampled(),
            None => request_scope::sample(stats, StatsService::Kv),
        };
        let attempt = KvAttempt {
            active: Some((stats, timed.then(std::time::Instant::now))),
            timings: timings.filter(|t| t.is_sampled()),
            written: None,
            sent: false,
        };
        self.traced_dispatch(op_fn(req, attempt)).await
    }

    /// Sends a dispatched request's attempt and waits for its response. An operation that fails
    /// before it is sent (to dispatch, which kv_orchestration retries, or to encode) is not an
    /// attempt.
    async fn send_attempt<T>(
        &self,
        dispatched: memdx::error::Result<StandardPendingOp<T>>,
        mut attempt: KvAttempt<'_>,
    ) -> KvResult<(T, u32)>
    where
        T: TryFromClientResponse + TraceAttributes,
    {
        let mut op = self.handle_dispatch_side_result(dispatched).await?;
        attempt.sent(&op);
        let opaque = op.opaque();

        let res = op.recv().await;
        attempt.complete(&res, &op);
        let res = self.handle_response_side_result(res).await?;
        Ok((res, opaque))
    }

    async fn traced_dispatch<Resp, Fut>(&self, operation: Fut) -> KvResult<Resp>
    where
        Fut: Future<Output = KvResult<(Resp, u32)>> + Send,
        Resp: TraceAttributes,
    {
        let result = self
            .tracing
            .orchestrate_dispatch_span(
                BeginDispatchFields::new(
                    (&self.remote_ip_str, &self.remote_port_str),
                    (&self.canonical_addr().host, &self.canonical_port_str),
                    Some(&self.connection_id),
                ),
                operation,
                |res| match res {
                    Ok((resp, opaque)) => EndDispatchFields::new(
                        resp.server_duration(),
                        Some(OperationId::from_u32(*opaque)),
                    ),
                    Err(e) => EndDispatchFields::new(
                        e.server_duration(),
                        e.has_opaque().map(OperationId::from_u32),
                    ),
                },
            )
            .await;

        result.map(|(resp, _)| resp)
    }

    fn update_last_activity(&self) {
        self.last_activity_timestamp_micros
            .store(Utc::now().timestamp_micros(), Ordering::SeqCst);
    }

    async fn handle_dispatch_side_result<T>(&self, result: memdx::error::Result<T>) -> KvResult<T> {
        match result {
            Ok(v) => Ok(v),
            Err(e) => {
                if let memdx::error::ErrorKind::Dispatch { .. } = e.kind() {
                    debug!(
                        "Client {} closing due to dispatch error",
                        not_sensitive(&self.connection_id)
                    );
                    let _ = self.close(CloseReason::from_dispatch_error(&e)).await;
                }

                Err(MemdxError::new(e)
                    .with_dispatched_to(self.remote_addr().to_string())
                    .with_dispatched_to_hostname(self.remote_hostname())
                    .with_dispatched_from(self.local_addr().to_string()))
            }
        }
    }

    async fn handle_response_side_result<T>(&self, result: memdx::error::Result<T>) -> KvResult<T> {
        match result {
            Ok(v) => Ok(v),
            Err(e) => {
                if let memdx::error::ErrorKind::Server(se) = e.kind() {
                    if se.kind() == &memdx::error::ServerErrorKind::AuthStale {
                        debug!(
                            "Client {} closing due to auth stale status",
                            not_sensitive(&self.connection_id)
                        );
                        let _ = self.close(CloseReason::AuthStale).await;
                    }
                }
                Err(MemdxError::new(e)
                    .with_dispatched_to(self.remote_addr().to_string())
                    .with_dispatched_to_hostname(self.remote_hostname())
                    .with_dispatched_from(self.local_addr().to_string()))
            }
        }
    }

    pub async fn bootstrap(
        &self,
        opts: BootstrapOptions,
    ) -> std::result::Result<BootstrapResult, BootstrapError> {
        OpBootstrap::bootstrap(OpsCore {}, self.client(), opts).await
    }

    pub async fn select_bucket(&self, req: SelectBucketRequest) -> KvResult<SelectBucketResponse> {
        self.update_last_activity();
        let mut op = self
            .handle_dispatch_side_result(OpsCore {}.select_bucket(self.client(), req).await)
            .await?;

        let res = self.handle_response_side_result(op.recv().await).await?;
        Ok(res)
    }

    fn ops_crud(&self) -> OpsCrud {
        OpsCrud {
            collections_enabled: self.has_feature(HelloFeature::Collections),
            durability_enabled: self.has_feature(HelloFeature::SyncReplication),
            preserve_expiry_enabled: self.has_feature(HelloFeature::PreserveExpiry),
            ext_frames_enabled: self.has_feature(HelloFeature::AltRequests),
        }
    }
}

/// One KV attempt, for the periodic stats. Inert when the stats are disabled.
///
/// Counted once [`sent`](Self::sent): on [`complete`](Self::complete), or on drop (a timeout or
/// cancellation) with the latency so far. Its latency runs from the request being written
/// (SDK-RFC 87: "from the request being sent"); waiting for the writer is the `out` phase.
///
/// With request timings, it adds its wire phases: `out` (waiting for the writer and writing),
/// `net` (written to read, less `srv`), `srv`, `compress` (decompressing the response) and
/// `wake` (handed over to the task resuming). A dropped attempt adds `out`, and the time since
/// it was written as `net`.
pub(crate) struct KvAttempt<'s> {
    /// The collector, and when the attempt started if it is timed.
    active: Option<(&'s StatsCollector, Option<std::time::Instant>)>,
    timings: Option<&'s RequestTimings>,
    /// When it was dispatched and when it was written, once sent.
    written: Option<(std::time::Instant, std::time::Instant)>,
    sent: bool,
}

impl KvAttempt<'_> {
    fn inert() -> Self {
        Self {
            active: None,
            timings: None,
            written: None,
            sent: false,
        }
    }

    #[inline]
    pub(crate) fn sent<T: TryFromClientResponse>(&mut self, op: &StandardPendingOp<T>) {
        self.sent = true;
        self.written = op.wire_times().written;
    }

    /// The attempt's latency up to `now`: from when it was written, or, if the time it was
    /// written is unknown, from when it started.
    fn latency(&self, started: std::time::Instant, now: std::time::Instant) -> std::time::Duration {
        let from = self.written.map_or(started, |(_, written)| written);
        now.saturating_duration_since(from)
    }

    /// Records the attempt; returns when it ended if it is timed or has request timings.
    fn record(
        &mut self,
        server_duration: impl FnOnce() -> Option<std::time::Duration>,
    ) -> Option<(std::time::Instant, Option<std::time::Duration>)> {
        let (stats, started) = self.active.take()?;
        if started.is_none() && self.timings.is_none() {
            stats.record_unsampled_attempt(StatsService::Kv);
            return None;
        }
        let server_duration = server_duration();
        let now = std::time::Instant::now();
        match started {
            Some(started) => stats.record_attempt_at(
                StatsService::Kv,
                self.latency(started, now),
                server_duration,
                now,
            ),
            None => stats.record_unsampled_attempt(StatsService::Kv),
        }
        Some((now, server_duration))
    }

    #[inline]
    pub(crate) fn complete<T: TraceAttributes, R: TryFromClientResponse>(
        &mut self,
        res: &memdx::error::Result<T>,
        op: &StandardPendingOp<R>,
    ) {
        // An error response carries the server duration too.
        let ended = self.record(|| match res {
            Ok(resp) => resp.server_duration(),
            Err(e) => e.server_duration(),
        });
        if let (Some((now, server_duration)), Some(timings)) = (ended, self.timings) {
            add_wire_phases(timings, op.wire_times(), server_duration, now);
        }
    }
}

/// Adds one completed attempt's wire phases, as described on [`KvAttempt`].
fn add_wire_phases(
    timings: &RequestTimings,
    wire: WireTimes,
    server_duration: Option<std::time::Duration>,
    now: std::time::Instant,
) {
    let Some((started, written)) = wire.written else {
        return;
    };
    timings.add(Phase::Out, written - started);
    let Some(received) = wire.received else {
        return;
    };
    let round_trip = received.read.saturating_duration_since(written);
    match server_duration {
        Some(srv) => {
            // The server's duration is lossily encoded, and can exceed what the SDK saw:
            // clamped, so srv + net never exceeds the wire time.
            let srv = srv.min(round_trip);
            timings.add(Phase::Net, round_trip - srv);
            timings.add_srv(srv);
        }
        None => timings.add(Phase::Net, round_trip),
    }
    timings.add(Phase::Compress, received.handed_over - received.read);
    timings.add(
        Phase::Wake,
        now.saturating_duration_since(received.handed_over),
    );
}

impl Drop for KvAttempt<'_> {
    fn drop(&mut self) {
        if !self.sent {
            return;
        }
        let ended = self.record(|| None);
        if let (Some((now, _)), Some(timings), Some((dispatched, written))) =
            (ended, self.timings, self.written)
        {
            timings.add(Phase::Out, written - dispatched);
            timings.add(Phase::Net, now.saturating_duration_since(written));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memdx::client_response::ReceivedAt;
    use std::time::{Duration, Instant};

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn attempt_latency_runs_from_the_write() {
        let started = Instant::now();
        let mut attempt = KvAttempt::inert();
        // Before it is known to be written, from the start.
        assert_eq!(attempt.latency(started, started + ms(10)), ms(10));
        // Encoding it and waiting 4ms for the writer are not part of it.
        attempt.written = Some((started, started + ms(4)));
        assert_eq!(attempt.latency(started, started + ms(10)), ms(6));
    }

    #[test]
    fn wire_phases_split_an_attempt_between_its_timestamps() {
        let started = Instant::now();
        let wire = WireTimes {
            written: Some((started, started + ms(1))),
            received: Some(ReceivedAt {
                read: started + ms(11),
                handed_over: started + ms(12),
            }),
        };
        let timings = RequestTimings::started_at(started);
        add_wire_phases(&timings, wire, Some(ms(3)), started + ms(15));
        assert_eq!(timings.get(Phase::Out), ms(1));
        // Written to read is 10ms, of which the server reported 3.
        assert_eq!(timings.get(Phase::Net), ms(7));
        assert_eq!(timings.get(Phase::Srv), ms(3));
        assert_eq!(timings.get(Phase::Compress), ms(1));
        assert_eq!(timings.get(Phase::Wake), ms(3));

        // A server duration longer than the round trip is clamped to it.
        let clamped = RequestTimings::started_at(started);
        add_wire_phases(&clamped, wire, Some(ms(30)), started + ms(15));
        assert_eq!(clamped.get(Phase::Srv), ms(10));
        assert_eq!(clamped.get(Phase::Net), Duration::ZERO);

        // Without a server duration, all of it is net; a second attempt adds to the first.
        add_wire_phases(&timings, wire, None, started + ms(15));
        assert_eq!(timings.get(Phase::Net), ms(17));
        assert_eq!(timings.get(Phase::Srv), ms(3));
        assert_eq!(timings.get(Phase::Out), ms(2));

        // An untimed attempt adds nothing.
        let untimed = RequestTimings::started_at(started);
        add_wire_phases(
            &untimed,
            WireTimes::default(),
            Some(ms(3)),
            started + ms(15),
        );
        assert!(!untimed.srv_reported());
        assert_eq!(untimed.get(Phase::Out), Duration::ZERO);
    }
}
