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
use std::collections::HashSet;
use std::fmt::{Debug, Display};
use std::future::Future;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use crate::errmapcomponent::ErrMapComponent;
use crate::error::{Error, ErrorKind};
use crate::memdx::error::ErrorKind::{Cancelled, Dispatch, Resource, Server};
use crate::memdx::error::{CancellationErrorKind, ServerError, ServerErrorKind};
use crate::retryfailfast::FailFastRetryStrategy;
use crate::stats::{request_scope, Phase, RequestTimings, StatsCollector};
use crate::tracingcomponent::SPAN_ATTRIB_RETRIES;
use crate::{analyticsx, error, httpx, mgmtx, queryx, searchx};
use async_trait::async_trait;
use tokio::time::sleep;
use tracing::{debug, info};

pub(crate) static DEFAULT_RETRY_STRATEGY: LazyLock<Arc<dyn RetryStrategy>> =
    LazyLock::new(|| Arc::new(FailFastRetryStrategy::default()));

/// The reason an operation is being retried.
///
/// Each variant identifies a specific transient failure condition that triggered
/// a retry. The SDK passes this to [`RetryStrategy::retry_after`] so the strategy
/// can decide whether (and how long) to wait before retrying.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RetryReason {
    /// The server indicated the vBucket is not owned by this node.
    KvNotMyVbucket,
    /// The vBucket map is invalid and must be refreshed.
    KvInvalidVbucketMap,
    /// A temporary failure occurred on the KV engine.
    KvTemporaryFailure,
    /// The collection ID is outdated and must be re-resolved.
    KvCollectionOutdated,
    /// The server error map indicated the operation should be retried.
    KvErrorMapRetryIndicated,
    /// The document is locked by another operation.
    KvLocked,
    /// A sync-write (durable operation) is already in progress on this key.
    KvSyncWriteInProgress,
    /// A sync-write recommit is in progress on this key.
    KvSyncWriteRecommitInProgress,
    /// The required service is temporarily unavailable.
    ServiceNotAvailable,
    /// The connection was closed while the request was in flight.
    SocketClosedWhileInFlight,
    /// No connection is currently available.
    SocketNotAvailable,
    /// A prepared statement for the query was invalidated.
    QueryPreparedStatementFailure,
    /// The query index was not found (may still be building).
    QueryIndexNotFound,
    /// The operation is retryable as indicated by the query engine.
    QueryErrorRetryable,
    /// The search service is rejecting requests due to rate limiting.
    SearchTooManyRequests,
    /// An HTTP request failed before any of it was written to the server.
    HttpSendRequestFailed,
    /// An HTTP request failed without a response being received.
    ///
    /// The server may have already processed the request, so this reason only
    /// permits retrying idempotent operations.
    HttpResponseNotReceived,
    /// An HTTP connection failed to be established.
    HttpConnectFailed,
    /// The SDK is not yet ready to perform the operation.
    NotReady,
}

impl RetryReason {
    /// Returns `true` if this reason allows retrying non-idempotent operations.
    ///
    /// Most retry reasons are safe for non-idempotent retries because the
    /// server never processed the original request.
    pub fn allows_non_idempotent_retry(&self) -> bool {
        matches!(
            self,
            RetryReason::KvInvalidVbucketMap
                | RetryReason::KvNotMyVbucket
                | RetryReason::KvTemporaryFailure
                | RetryReason::KvCollectionOutdated
                | RetryReason::KvErrorMapRetryIndicated
                | RetryReason::KvLocked
                | RetryReason::ServiceNotAvailable
                | RetryReason::SocketNotAvailable
                | RetryReason::KvSyncWriteInProgress
                | RetryReason::KvSyncWriteRecommitInProgress
                | RetryReason::QueryPreparedStatementFailure
                | RetryReason::QueryIndexNotFound
                | RetryReason::QueryErrorRetryable
                | RetryReason::SearchTooManyRequests
                | RetryReason::HttpSendRequestFailed
                | RetryReason::HttpConnectFailed
                | RetryReason::NotReady
        )
    }

    /// Returns `true` if the SDK should always retry for this reason,
    /// regardless of the retry strategy's decision.
    pub fn always_retry(&self) -> bool {
        matches!(
            self,
            RetryReason::KvInvalidVbucketMap
                | RetryReason::KvNotMyVbucket
                | RetryReason::KvCollectionOutdated
        )
    }
}

impl Display for RetryReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RetryReason::KvNotMyVbucket => write!(f, "KV_NOT_MY_VBUCKET"),
            RetryReason::KvInvalidVbucketMap => write!(f, "KV_INVALID_VBUCKET_MAP"),
            RetryReason::KvTemporaryFailure => write!(f, "KV_TEMPORARY_FAILURE"),
            RetryReason::KvCollectionOutdated => write!(f, "KV_COLLECTION_OUTDATED"),
            RetryReason::KvErrorMapRetryIndicated => write!(f, "KV_ERROR_MAP_RETRY_INDICATED"),
            RetryReason::KvLocked => write!(f, "KV_LOCKED"),
            RetryReason::ServiceNotAvailable => write!(f, "SERVICE_NOT_AVAILABLE"),
            RetryReason::SocketClosedWhileInFlight => write!(f, "SOCKET_CLOSED_WHILE_IN_FLIGHT"),
            RetryReason::SocketNotAvailable => write!(f, "SOCKET_NOT_AVAILABLE"),
            RetryReason::KvSyncWriteInProgress => write!(f, "KV_SYNC_WRITE_IN_PROGRESS"),
            RetryReason::KvSyncWriteRecommitInProgress => {
                write!(f, "KV_SYNC_WRITE_RECOMMIT_IN_PROGRESS")
            }
            RetryReason::QueryPreparedStatementFailure => {
                write!(f, "QUERY_PREPARED_STATEMENT_FAILURE")
            }
            RetryReason::QueryIndexNotFound => write!(f, "QUERY_INDEX_NOT_FOUND"),
            RetryReason::QueryErrorRetryable => write!(f, "QUERY_ERROR_RETRYABLE"),
            RetryReason::SearchTooManyRequests => write!(f, "SEARCH_TOO_MANY_REQUESTS"),
            RetryReason::NotReady => write!(f, "NOT_READY"),
            RetryReason::HttpSendRequestFailed => write!(f, "HTTP_SEND_REQUEST_FAILED"),
            RetryReason::HttpResponseNotReceived => write!(f, "HTTP_RESPONSE_NOT_RECEIVED"),
            RetryReason::HttpConnectFailed => write!(f, "HTTP_CONNECT_FAILED"),
        }
    }
}

/// The action a [`RetryStrategy`] returns to indicate when to retry.
///
/// Contains the [`Duration`] to wait before the next retry attempt.
#[derive(Clone, Debug)]
pub struct RetryAction {
    /// How long to wait before retrying.
    pub duration: Duration,
}

impl RetryAction {
    /// Creates a new `RetryAction` with the given backoff duration.
    pub fn new(duration: Duration) -> Self {
        Self { duration }
    }
}

/// A strategy that decides whether and when to retry a failed operation.
///
/// Implement this trait to provide custom retry behavior. The SDK calls
/// [`retry_after`](RetryStrategy::retry_after) each time a retryable failure
/// occurs, passing the request metadata and the reason for the failure.
///
/// Return `Some(RetryAction)` to retry after the specified duration,
/// or `None` to stop retrying and propagate the error.
///
/// # Example
///
/// ```rust
/// use couchbase_core::retry::{RetryStrategy, RetryAction, RetryRequest, RetryReason};
/// use std::fmt::Debug;
/// use std::time::Duration;
///
/// #[derive(Debug)]
/// struct FixedDelayRetry(Duration);
///
/// impl RetryStrategy for FixedDelayRetry {
///     fn retry_after(&self, request: &RetryRequest, reason: &RetryReason) -> Option<RetryAction> {
///         if request.retry_attempts < 3 {
///             Some(RetryAction::new(self.0))
///         } else {
///             None // give up after 3 attempts
///         }
///     }
/// }
/// ```
pub trait RetryStrategy: Debug + Send + Sync {
    /// Decides whether to retry an operation and how long to wait.
    ///
    /// * `request` — Metadata about the in-flight request (attempt count, idempotency, etc.).
    /// * `reason` — Why the operation failed.
    ///
    /// Return `Some(RetryAction)` to retry, or `None` to stop.
    fn retry_after(&self, request: &RetryRequest, reason: &RetryReason) -> Option<RetryAction>;
}

/// Metadata about a request that is being considered for retry.
#[derive(Clone, Debug)]
pub struct RetryRequest {
    pub(crate) operation: &'static str,
    /// Whether the operation is idempotent (safe to retry without side effects).
    pub is_idempotent: bool,
    /// The number of retry attempts that have already been made.
    pub retry_attempts: u32,
    /// The set of reasons this request has been retried so far.
    pub retry_reasons: HashSet<RetryReason>,
    pub(crate) unique_id: Option<String>,
}

impl RetryRequest {
    pub(crate) fn new(operation: &'static str, is_idempotent: bool) -> Self {
        Self {
            operation,
            is_idempotent,
            retry_attempts: 0,
            retry_reasons: Default::default(),
            unique_id: None,
        }
    }

    pub(crate) fn add_retry_attempt(&mut self, reason: RetryReason, stats: &StatsCollector) {
        stats.record_retry(reason);
        self.retry_attempts += 1;
        tracing::Span::current().record(SPAN_ATTRIB_RETRIES, self.retry_attempts);
        self.retry_reasons.insert(reason);
    }

    pub fn is_idempotent(&self) -> bool {
        self.is_idempotent
    }

    pub fn retry_attempts(&self) -> u32 {
        self.retry_attempts
    }

    pub fn retry_reasons(&self) -> &HashSet<RetryReason> {
        &self.retry_reasons
    }
}

impl Display for RetryRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ operation: {}, id: {}, is_idempotent: {}, retry_attempts: {}, retry_reasons: {} }}",
            self.operation,
            self.unique_id.as_ref().unwrap_or(&"".to_string()),
            self.is_idempotent,
            self.retry_attempts,
            self.retry_reasons
                .iter()
                .map(|r| r.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

pub struct RetryManager {
    err_map_component: Arc<ErrMapComponent>,
    stats: Arc<StatsCollector>,
}

impl RetryManager {
    pub fn new(err_map_component: Arc<ErrMapComponent>, stats: Arc<StatsCollector>) -> Self {
        Self {
            err_map_component,
            stats,
        }
    }

    /// Sleeps, counted as waiting on retry in the periodic stats.
    pub(crate) async fn backoff(&self, duration: Duration) {
        let _waiting = self.stats.retry_wait();
        sleep(duration).await;
    }

    pub(crate) fn stats(&self) -> &StatsCollector {
        &self.stats
    }

    pub async fn maybe_retry(
        &self,
        strategy: Arc<dyn RetryStrategy>,
        request: &mut RetryRequest,
        reason: RetryReason,
    ) -> Option<Duration> {
        if reason.always_retry() {
            request.add_retry_attempt(reason, &self.stats);
            let backoff = controlled_backoff(request.retry_attempts);

            return Some(backoff);
        }

        let action = strategy.retry_after(request, &reason);

        if let Some(a) = action {
            request.add_retry_attempt(reason, &self.stats);

            return Some(a.duration);
        }

        None
    }
}

pub(crate) async fn retry_after_error(
    rs: &Arc<RetryManager>,
    strategy: &Arc<dyn RetryStrategy>,
    retry_info: &mut RetryRequest,
    err: &mut Error,
) -> Option<Duration> {
    if let Some(reason) = error_to_retry_reason(rs, retry_info, err) {
        if let Some(duration) = rs.maybe_retry(strategy.clone(), retry_info, reason).await {
            debug!(
                "Retrying {} after {:?} due to {}",
                retry_info,
                duration,
                not_sensitive(&reason)
            );
            return Some(duration);
        }
    }

    if retry_info.retry_attempts > 0 {
        // If we aren't retrying then attach any retry info that we have.
        err.set_retry_info(retry_info.clone());
    }

    None
}

/// An HTTP request's retry loop: one request for the periodic stats, its phases timed by the
/// request scope.
pub(crate) async fn orchestrate_retries<Fut, Resp>(
    rs: Arc<RetryManager>,
    strategy: Arc<dyn RetryStrategy>,
    retry_info: RetryRequest,
    operation: impl Fn() -> Fut + Send + Sync,
) -> error::Result<Resp>
where
    Fut: Future<Output = error::Result<Resp>> + Send,
    Resp: Send,
{
    orchestrate(rs, strategy, retry_info, None, true, operation).await
}

/// A KV request's retry loop: backoffs go to `timings`' `retry` phase, the rest is the
/// caller's to time.
pub(crate) async fn orchestrate_retries_timed<Fut, Resp>(
    rs: Arc<RetryManager>,
    strategy: Arc<dyn RetryStrategy>,
    retry_info: RetryRequest,
    timings: Option<&RequestTimings>,
    operation: impl Fn() -> Fut + Send + Sync,
) -> error::Result<Resp>
where
    Fut: Future<Output = error::Result<Resp>> + Send,
    Resp: Send,
{
    orchestrate(rs, strategy, retry_info, timings, false, operation).await
}

async fn orchestrate<Fut, Resp>(
    rs: Arc<RetryManager>,
    strategy: Arc<dyn RetryStrategy>,
    mut retry_info: RetryRequest,
    timings: Option<&RequestTimings>,
    http: bool,
    operation: impl Fn() -> Fut + Send + Sync,
) -> error::Result<Resp>
where
    Fut: Future<Output = error::Result<Resp>> + Send,
    Resp: Send,
{
    // One request across its retries: in flight throughout, sampled once.
    let stats = rs.stats.clone();
    let request = async {
        loop {
            request_scope::next_attempt();
            let mut err = match operation().await {
                Ok(r) => {
                    return Ok(r);
                }
                Err(e) => e,
            };

            if let Some(duration) =
                retry_after_error(&rs, &strategy, &mut retry_info, &mut err).await
            {
                // In flight while it waits, even if a response (now read) had taken its count.
                request_scope::next_attempt();
                match timings {
                    Some(timings) => {
                        let start = std::time::Instant::now();
                        rs.backoff(duration).await;
                        timings.add(Phase::Retry, start.elapsed());
                    }
                    None => request_scope::retry_wait(rs.backoff(duration)).await,
                }
                continue;
            }

            return Err(err);
        }
    };
    if http {
        request_scope::http_scope(&stats, request).await
    } else {
        request_scope::scope(&stats, request).await
    }
}

pub(crate) fn error_to_retry_reason(
    rs: &Arc<RetryManager>,
    retry_info: &mut RetryRequest,
    err: &Error,
) -> Option<RetryReason> {
    match err.kind() {
        ErrorKind::Memdx(err) => {
            retry_info.unique_id = err.has_opaque().map(|o| o.to_string());

            match err.kind() {
                Server(e) => return server_error_to_retry_reason(rs, e),
                Resource(e) => return server_error_to_retry_reason(rs, e.cause()),
                Cancelled(e) if e == &CancellationErrorKind::ClosedInFlight => {
                    return Some(RetryReason::SocketClosedWhileInFlight);
                }
                Dispatch { .. } => return Some(RetryReason::SocketNotAvailable),
                _ => {}
            }
        }
        ErrorKind::NoVbucketMap => {
            return Some(RetryReason::KvInvalidVbucketMap);
        }
        ErrorKind::ServiceNotAvailable { .. } => {
            return Some(RetryReason::ServiceNotAvailable);
        }
        ErrorKind::Query(e) => match e.kind() {
            queryx::error::ErrorKind::Server(e) => match e.kind() {
                queryx::error::ServerErrorKind::PreparedStatementFailure => {
                    return Some(RetryReason::QueryPreparedStatementFailure);
                }
                queryx::error::ServerErrorKind::IndexNotFound => {
                    return Some(RetryReason::QueryIndexNotFound);
                }
                _ => {
                    if e.retry() {
                        return Some(RetryReason::QueryErrorRetryable);
                    }
                }
            },
            queryx::error::ErrorKind::Http { error, .. } => match error.kind() {
                httpx::error::ErrorKind::SendRequest(_) => {
                    return Some(RetryReason::HttpSendRequestFailed);
                }
                httpx::error::ErrorKind::ResponseNotReceived(_) => {
                    return Some(RetryReason::HttpResponseNotReceived);
                }
                httpx::error::ErrorKind::Connect { .. } => {
                    return Some(RetryReason::HttpConnectFailed);
                }
                _ => {}
            },
            _ => {}
        },
        ErrorKind::Search(e) => match e.kind() {
            searchx::error::ErrorKind::Server(e) if e.status_code() == 429 => {
                return Some(RetryReason::SearchTooManyRequests);
            }
            searchx::error::ErrorKind::Http { error, .. } => match error.kind() {
                httpx::error::ErrorKind::SendRequest(_) => {
                    return Some(RetryReason::HttpSendRequestFailed);
                }
                httpx::error::ErrorKind::ResponseNotReceived(_) => {
                    return Some(RetryReason::HttpResponseNotReceived);
                }
                httpx::error::ErrorKind::Connect { .. } => {
                    return Some(RetryReason::HttpConnectFailed);
                }
                _ => {}
            },
            _ => {}
        },
        ErrorKind::Analytics(e) => {
            if let analyticsx::error::ErrorKind::Http { error, .. } = e.kind() {
                match error.kind() {
                    httpx::error::ErrorKind::SendRequest(_) => {
                        return Some(RetryReason::HttpSendRequestFailed);
                    }
                    httpx::error::ErrorKind::ResponseNotReceived(_) => {
                        return Some(RetryReason::HttpResponseNotReceived);
                    }
                    httpx::error::ErrorKind::Connect { .. } => {
                        return Some(RetryReason::HttpConnectFailed);
                    }
                    _ => {}
                }
            }
        }
        ErrorKind::Mgmt(e) => {
            if let mgmtx::error::ErrorKind::Http(error) = e.kind() {
                match error.kind() {
                    httpx::error::ErrorKind::SendRequest(_) => {
                        return Some(RetryReason::HttpSendRequestFailed);
                    }
                    httpx::error::ErrorKind::ResponseNotReceived(_) => {
                        return Some(RetryReason::HttpResponseNotReceived);
                    }
                    httpx::error::ErrorKind::Connect { .. } => {
                        return Some(RetryReason::HttpConnectFailed);
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }

    None
}

fn server_error_to_retry_reason(rs: &Arc<RetryManager>, e: &ServerError) -> Option<RetryReason> {
    match e.kind() {
        ServerErrorKind::NotMyVbucket => {
            return Some(RetryReason::KvNotMyVbucket);
        }
        ServerErrorKind::TmpFail => {
            return Some(RetryReason::KvTemporaryFailure);
        }
        ServerErrorKind::UnknownCollectionID => {
            return Some(RetryReason::KvCollectionOutdated);
        }
        ServerErrorKind::UnknownCollectionName => {
            return Some(RetryReason::KvCollectionOutdated);
        }
        ServerErrorKind::UnknownScopeName => {
            return Some(RetryReason::KvCollectionOutdated);
        }
        ServerErrorKind::Locked => {
            return Some(RetryReason::KvLocked);
        }
        ServerErrorKind::SyncWriteInProgress => {
            return Some(RetryReason::KvSyncWriteInProgress);
        }
        ServerErrorKind::SyncWriteRecommitInProgress => {
            return Some(RetryReason::KvSyncWriteRecommitInProgress);
        }
        ServerErrorKind::UnknownStatus { status } if rs.err_map_component.should_retry(status) => {
            return Some(RetryReason::KvErrorMapRetryIndicated);
        }
        _ => {}
    }

    None
}

pub(crate) fn controlled_backoff(retry_attempts: u32) -> Duration {
    match retry_attempts {
        0 => Duration::from_millis(1),
        1 => Duration::from_millis(10),
        2 => Duration::from_millis(50),
        3 => Duration::from_millis(100),
        4 => Duration::from_millis(500),
        _ => Duration::from_millis(1000),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queryx;
    use http::StatusCode;

    fn make_retry_manager() -> Arc<RetryManager> {
        Arc::new(RetryManager::new(
            Arc::new(ErrMapComponent::default()),
            Default::default(),
        ))
    }

    fn make_query_server_error(kind: queryx::error::ServerErrorKind, retry: bool) -> Error {
        let server_error = queryx::error::ServerError::new(
            kind,
            "localhost:8093",
            StatusCode::INTERNAL_SERVER_ERROR,
            12345,
            retry,
            "test error",
        );
        queryx::error::Error::new_server_error(server_error).into()
    }

    #[test]
    fn test_query_error_retryable_when_retry_true() {
        let rs = make_retry_manager();
        let mut retry_info = RetryRequest::new("query", false);
        let err = make_query_server_error(queryx::error::ServerErrorKind::Unknown, true);

        let reason = error_to_retry_reason(&rs, &mut retry_info, &err);
        assert_eq!(reason, Some(RetryReason::QueryErrorRetryable));
    }

    #[test]
    fn test_query_error_not_retryable_when_retry_false() {
        let rs = make_retry_manager();
        let mut retry_info = RetryRequest::new("query", false);
        let err = make_query_server_error(queryx::error::ServerErrorKind::Unknown, false);

        let reason = error_to_retry_reason(&rs, &mut retry_info, &err);
        assert_eq!(reason, None);
    }

    #[test]
    fn test_query_prepared_statement_failure_ignores_retry_flag() {
        let rs = make_retry_manager();
        let mut retry_info = RetryRequest::new("query", false);
        let err = make_query_server_error(
            queryx::error::ServerErrorKind::PreparedStatementFailure,
            false,
        );

        let reason = error_to_retry_reason(&rs, &mut retry_info, &err);
        assert_eq!(reason, Some(RetryReason::QueryPreparedStatementFailure));
    }

    #[test]
    fn test_query_index_not_found_ignores_retry_flag() {
        let rs = make_retry_manager();
        let mut retry_info = RetryRequest::new("query", false);
        let err = make_query_server_error(queryx::error::ServerErrorKind::IndexNotFound, false);

        let reason = error_to_retry_reason(&rs, &mut retry_info, &err);
        assert_eq!(reason, Some(RetryReason::QueryIndexNotFound));
    }

    #[test]
    fn test_query_error_retryable_allows_non_idempotent_retry() {
        assert!(RetryReason::QueryErrorRetryable.allows_non_idempotent_retry());
    }

    #[test]
    fn test_query_error_retryable_does_not_always_retry() {
        assert!(!RetryReason::QueryErrorRetryable.always_retry());
    }

    #[test]
    fn test_http_send_request_failed_allows_non_idempotent_retry() {
        assert!(RetryReason::HttpSendRequestFailed.allows_non_idempotent_retry());
    }

    #[test]
    fn test_http_response_not_received_disallows_non_idempotent_retry() {
        assert!(!RetryReason::HttpResponseNotReceived.allows_non_idempotent_retry());
    }

    #[test]
    fn test_http_connect_failed_allows_non_idempotent_retry() {
        assert!(RetryReason::HttpConnectFailed.allows_non_idempotent_retry());
    }

    mod stats {
        use super::*;
        use crate::retrybesteffort::BestEffortRetryStrategy;

        fn manager(stats: &Arc<StatsCollector>) -> RetryManager {
            RetryManager::new(Arc::new(ErrMapComponent::default()), stats.clone())
        }

        #[tokio::test]
        async fn retries_are_counted_by_reason() {
            let stats = Arc::new(StatsCollector::new(true));
            let rm = manager(&stats);
            let best_effort: Arc<dyn RetryStrategy> = Arc::new(BestEffortRetryStrategy::default());
            let fail_fast: Arc<dyn RetryStrategy> = Arc::new(FailFastRetryStrategy::default());
            let mut request = RetryRequest::new("get", true);

            // Always retried, whatever the strategy.
            for _ in 0..2 {
                assert!(rm
                    .maybe_retry(fail_fast.clone(), &mut request, RetryReason::KvNotMyVbucket)
                    .await
                    .is_some());
            }
            // Retried because the strategy says so.
            assert!(rm
                .maybe_retry(best_effort, &mut request, RetryReason::KvLocked)
                .await
                .is_some());
            // Not retried, so not counted.
            assert!(rm
                .maybe_retry(fail_fast, &mut request, RetryReason::KvTemporaryFailure)
                .await
                .is_none());

            assert_eq!(request.retry_attempts, 3);
            assert_eq!(
                stats.rotate().net.retries,
                vec![(RetryReason::KvNotMyVbucket, 2), (RetryReason::KvLocked, 1)]
            );
        }

        #[tokio::test]
        async fn the_backoff_is_counted_as_waiting_on_retry_and_returns_to_zero() {
            let stats = Arc::new(StatsCollector::new(true));
            let rm = manager(&stats);
            stats.rotate();

            let mut backoff = Box::pin(rm.backoff(Duration::from_secs(1)));
            assert!(futures::poll!(backoff.as_mut()).is_pending());
            assert_eq!(stats.rotate().net.retry_wait_peak, 1);
            drop(backoff);
            assert_eq!(stats.rotate().net.retry_wait_peak, 1);
            assert_eq!(stats.rotate().net.retry_wait_peak, 0);

            // A backoff that runs to its end releases the gauge too.
            rm.backoff(Duration::from_millis(1)).await;
            assert_eq!(stats.rotate().net.retry_wait_peak, 1);
            assert_eq!(stats.rotate().net.retry_wait_peak, 0);
        }

        #[tokio::test]
        async fn orchestrated_retries_are_counted_and_wait_on_retry() {
            let stats = Arc::new(StatsCollector::new(true));
            let rm = Arc::new(manager(&stats));
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let result = orchestrate_retries(
                rm,
                Arc::new(BestEffortRetryStrategy::default()),
                RetryRequest::new("query", true),
                async || {
                    if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                        Err(make_query_server_error(
                            queryx::error::ServerErrorKind::IndexNotFound,
                            false,
                        ))
                    } else {
                        Ok(())
                    }
                },
            )
            .await;
            assert!(result.is_ok());

            let net = stats.rotate().net;
            assert_eq!(net.retries, vec![(RetryReason::QueryIndexNotFound, 1)]);
            assert_eq!(net.retry_wait_peak, 1);
        }

        /// A request that never sent still records its phases, backoffs from before its
        /// service was named included.
        #[tokio::test]
        async fn an_http_requests_backoffs_are_its_retry_phase() {
            use crate::stats::{request_scope, Phase, StatsService};

            let stats = Arc::new(StatsCollector::new(true));
            let rm = Arc::new(manager(&stats));
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let result: error::Result<()> = orchestrate_retries(
                rm,
                Arc::new(BestEffortRetryStrategy::default()),
                RetryRequest::new("query", true),
                async || {
                    // The first pass fails before its component names the service.
                    if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                        request_scope::http_service(StatsService::Query);
                    }
                    // No query node twice (retried), then a failure that isn't retried.
                    if calls.load(std::sync::atomic::Ordering::SeqCst) < 3 {
                        Err(ErrorKind::ServiceNotAvailable {
                            service: crate::service_type::ServiceType::QUERY,
                        }
                        .into())
                    } else {
                        Err(make_query_server_error(
                            queryx::error::ServerErrorKind::ParsingFailure,
                            false,
                        ))
                    }
                },
            )
            .await;
            assert!(result.is_err());

            let snap = stats.rotate();
            let p = snap.service(StatsService::Query).phases;
            assert_eq!(snap.service(StatsService::Query).attempts, 0);
            let retry = p.get(Phase::Retry).unwrap();
            assert!(retry > Duration::ZERO, "{p:?}");
            // Nothing was sent, so all but the backoffs is SDK time.
            assert_eq!(p.get(Phase::Net), Some(Duration::ZERO));
            assert!(p.get(Phase::Sdk).is_some());
        }

        #[tokio::test]
        async fn a_kv_retry_loop_records_no_http_phases() {
            use crate::stats::{request_scope, StatsService};

            let stats = Arc::new(StatsCollector::new(true));
            let rm = Arc::new(manager(&stats));
            orchestrate_retries_timed(
                rm,
                Arc::new(BestEffortRetryStrategy::default()),
                RetryRequest::new("get", true),
                None,
                async || {
                    request_scope::http_service(StatsService::Query);
                    Ok(())
                },
            )
            .await
            .unwrap();
            let snap = stats.rotate();
            assert!(StatsService::ALL
                .iter()
                .all(|s| snap.service(*s).phases.is_empty()));
        }

        #[tokio::test]
        async fn a_request_is_in_flight_and_sampled_once_across_its_attempts() {
            use crate::stats::{request_scope, StatsService};

            let stats = Arc::new(StatsCollector::new(true));
            stats.set_sample_every(2);
            let rm = Arc::new(manager(&stats));
            let mut requests = Vec::new();
            for _ in 0..2 {
                let calls = std::sync::atomic::AtomicUsize::new(0);
                let decisions = std::sync::Mutex::new(Vec::new());
                orchestrate_retries(
                    rm.clone(),
                    Arc::new(BestEffortRetryStrategy::default()),
                    RetryRequest::new("query", true),
                    async || {
                        assert!(request_scope::in_request());
                        decisions
                            .lock()
                            .unwrap()
                            .push(request_scope::sample(&stats, StatsService::Query));
                        // A retry loop inside the request is part of it.
                        orchestrate_retries(
                            rm.clone(),
                            Arc::new(BestEffortRetryStrategy::default()),
                            RetryRequest::new("inner", true),
                            async || Ok(()),
                        )
                        .await?;
                        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                            Err(make_query_server_error(
                                queryx::error::ServerErrorKind::IndexNotFound,
                                false,
                            ))
                        } else {
                            Ok(())
                        }
                    },
                )
                .await
                .unwrap();
                requests.push(decisions.into_inner().unwrap());
            }
            assert!(!request_scope::in_request());

            // Every attempt follows its request's decision, and the requests alternate.
            assert_eq!(requests, [vec![false; 3], vec![true; 3]]);
            let net = stats.rotate().net;
            assert_eq!(net.in_flight_peak, 1);
            assert_eq!(net.retry_wait_peak, 1);
            assert_eq!(stats.rotate().net.in_flight_peak, 0);
        }

        #[tokio::test]
        async fn backoffs_are_the_retry_phase() {
            use crate::stats::{Phase, RequestTimings};

            let stats = Arc::new(StatsCollector::new(true));
            let rm = Arc::new(manager(&stats));
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let timings = RequestTimings::new();
            let started = std::time::Instant::now();
            orchestrate_retries_timed(
                rm,
                Arc::new(BestEffortRetryStrategy::default()),
                RetryRequest::new("query", true),
                Some(&timings),
                async || {
                    if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                        Err(make_query_server_error(
                            queryx::error::ServerErrorKind::IndexNotFound,
                            false,
                        ))
                    } else {
                        Ok(())
                    }
                },
            )
            .await
            .unwrap();

            let retry = timings.get(Phase::Retry);
            assert!(retry > Duration::ZERO, "{timings:?}");
            assert!(retry <= started.elapsed(), "{timings:?}");
        }

        #[tokio::test]
        async fn disabled_records_nothing() {
            let stats = Arc::new(StatsCollector::new(false));
            let rm = manager(&stats);
            let mut request = RetryRequest::new("get", true);
            rm.maybe_retry(
                Arc::new(FailFastRetryStrategy::default()),
                &mut request,
                RetryReason::KvNotMyVbucket,
            )
            .await;
            rm.backoff(Duration::from_millis(1)).await;

            stats.set_enabled(true);
            let net = stats.rotate().net;
            assert!(net.retries.is_empty());
            assert_eq!(net.retry_wait_peak, 0);
        }
    }
}
