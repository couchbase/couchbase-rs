use crate::clients::agent_provider::CouchbaseAgentProvider;
use crate::durability_level::DurabilityLevel;
use crate::error;
use crate::error::ErrorKind;
use crate::tracing::{
    Keyspace, SpanBuilder, SPAN_ATTRIB_CLUSTER_NAME_KEY, SPAN_ATTRIB_CLUSTER_UUID_KEY,
    SPAN_ATTRIB_DB_DURABILITY, SPAN_ATTRIB_DB_SYSTEM_VALUE, SPAN_ATTRIB_OPERATION_KEY,
    SPAN_ATTRIB_OTEL_KIND_CLIENT_VALUE, SPAN_NAME_REQUEST_ENCODING,
};
use couchbase_core::clusterlabels::ClusterLabels;
use couchbase_core::stats::{
    time_phase, Phase, RequestTimings, Sampler, StatsCollector, StatsService,
};
use couchbase_core::tracingcomponent::{
    record_metrics, MetricsName, SERVICE_VALUE_ANALYTICS, SERVICE_VALUE_EVENTING, SERVICE_VALUE_KV,
    SERVICE_VALUE_MANAGEMENT, SERVICE_VALUE_QUERY, SERVICE_VALUE_SEARCH,
};
use std::sync::Weak;
use std::time::Instant;
use tracing::{trace_span, Instrument, Level, Span};

pub(crate) struct OperationContext<'a> {
    span: Span,
    operation_name: &'static str,
    service: Option<&'static str>,
    cluster_labels: Option<ClusterLabels>,
    keyspace: Keyspace<'a>,
    start: Instant,
    completed: bool,
    /// `None` when failures are not counted: no service (core counts failed pings itself), or a
    /// compound operation whose inner operations count their own.
    stats: Option<OperationStats>,
    timings: Option<RequestTimings>,
}

/// An operation counts at most one error: from [`OperationContext::end_operation`] if it
/// failed, or as a cancellation if its future was dropped first.
#[derive(Clone)]
struct OperationStats {
    collector: Weak<StatsCollector>,
    service: StatsService,
}

impl OperationStats {
    fn new(collector: &Weak<StatsCollector>, service: Option<StatsService>) -> Option<Self> {
        service.map(|service| Self {
            collector: collector.clone(),
            service,
        })
    }

    fn record(&self, kind: &ErrorKind) {
        let Some(name) = operation_error_name(self.service, kind) else {
            return;
        };
        if let Some(collector) = self.collector.upgrade() {
            collector.record_error(self.service, name);
        }
    }

    fn record_cancellation(&self) {
        if let Some(collector) = self.collector.upgrade() {
            collector.record_cancellation(self.service);
        }
    }
}

/// An error deserializing a row into the application's type is the application's, so is not
/// counted.
pub(crate) struct StreamErrorCounter(OperationStats);

impl StreamErrorCounter {
    pub(crate) fn record(counter: &mut Option<Self>, err: &crate::error::Error) {
        if let Some(counter) = counter.take() {
            counter.0.record(err.kind());
        }
    }
}

fn stats_service(service: &'static str) -> Option<StatsService> {
    Some(match service {
        SERVICE_VALUE_KV => StatsService::Kv,
        SERVICE_VALUE_QUERY => StatsService::Query,
        SERVICE_VALUE_SEARCH => StatsService::Search,
        SERVICE_VALUE_ANALYTICS => StatsService::Analytics,
        SERVICE_VALUE_MANAGEMENT => StatsService::Management,
        SERVICE_VALUE_EVENTING => StatsService::Eventing,
        _ => return None,
    })
}

/// Sampling is decided here, once per request: unsampled timings record nothing.
fn request_timings(
    stats_enabled: bool,
    sampler: Sampler,
    service: Option<StatsService>,
    start: Instant,
) -> Option<RequestTimings> {
    (stats_enabled && service == Some(StatsService::Kv)).then(|| {
        if sampler.sample(StatsService::Kv) {
            RequestTimings::started_at(start)
        } else {
            RequestTimings::unsampled_at(start)
        }
    })
}

/// `None` for an expected KV outcome, which applications can use as control flow. Every
/// error from an HTTP service counts.
fn operation_error_name(service: StatsService, kind: &ErrorKind) -> Option<&'static str> {
    if service == StatsService::Kv
        && matches!(
            kind,
            ErrorKind::DocumentNotFound
                | ErrorKind::DocumentNotFoundOnReplica
                | ErrorKind::DocumentUnretrievable
                | ErrorKind::DocumentExists
                | ErrorKind::CasMismatch
                | ErrorKind::DocumentLocked
                | ErrorKind::PathNotFound
                | ErrorKind::PathExists
                | ErrorKind::PathMismatch
        )
    {
        return None;
    }

    Some(match kind.metrics_name() {
        "_OTHER" => "OtherFailure",
        name => name,
    })
}

impl OperationContext<'_> {
    pub fn span(&self) -> &Span {
        &self.span
    }

    /// For an operation built from other public operations, which count their own failures.
    pub fn without_stats(mut self) -> Self {
        self.stats = None;
        self.timings = None;
        self
    }

    pub(crate) fn stream_errors(&self) -> Option<StreamErrorCounter> {
        self.stats.clone().map(StreamErrorCounter)
    }

    pub fn request_timings(&self) -> Option<&RequestTimings> {
        self.timings.as_ref()
    }

    pub fn encode<T>(&self, f: impl FnOnce() -> T) -> T {
        time_phase(self.timings.as_ref(), Phase::Encode, f)
    }

    pub fn end_operation(mut self, err: Option<&crate::error::Error>) {
        self.completed = true;
        if let (Some(stats), Some(err)) = (&self.stats, err) {
            stats.record(err.kind());
        }
        self.span.record(
            "otel.status_code",
            if err.is_some() { "error" } else { "ok" },
        );

        record_metrics(
            self.operation_name,
            self.service,
            &self.keyspace,
            &self.cluster_labels,
            self.start,
            err,
        );
    }
}

impl Drop for OperationContext<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }

        self.span.record("otel.status_code", "error");

        if let Some(stats) = &self.stats {
            stats.record_cancellation();
        }

        record_metrics(
            self.operation_name,
            self.service,
            &self.keyspace,
            &self.cluster_labels,
            self.start,
            Some(&error::Error::new(ErrorKind::RequestCanceled)),
        );
    }
}

#[derive(Clone)]
pub(crate) struct TracingClient {
    backend: TracingClientBackend,
}

impl TracingClient {
    pub fn new(backend: TracingClientBackend) -> Self {
        Self { backend }
    }

    pub async fn begin_operation<'a>(
        &self,
        service: Option<&'static str>,
        keyspace: Keyspace<'a>,
        span: SpanBuilder,
    ) -> OperationContext<'a> {
        match &self.backend {
            TracingClientBackend::CouchbaseTracingClientBackend(client) => {
                client.begin_operation(service, keyspace, span).await
            }
            TracingClientBackend::Couchbase2TracingClientBackend(_) => unimplemented!(),
        }
    }

    pub async fn with_request_encoding_span<T>(
        &self,
        f: impl FnOnce() -> crate::error::Result<T>,
    ) -> crate::error::Result<T> {
        match &self.backend {
            TracingClientBackend::CouchbaseTracingClientBackend(client) => {
                client.with_request_encoding_span(f).await
            }
            TracingClientBackend::Couchbase2TracingClientBackend(_) => unimplemented!(),
        }
    }
}

#[derive(Clone)]
pub(crate) enum TracingClientBackend {
    CouchbaseTracingClientBackend(CouchbaseTracingClient),
    Couchbase2TracingClientBackend(Couchbase2TracingClient),
}

#[derive(Clone)]
pub(crate) struct CouchbaseTracingClient {
    agent_provider: CouchbaseAgentProvider,
}

impl CouchbaseTracingClient {
    pub fn new(agent_provider: CouchbaseAgentProvider) -> Self {
        Self { agent_provider }
    }

    async fn get_cluster_labels(&self) -> error::Result<Option<ClusterLabels>> {
        let agent = self.agent_provider.get_agent().await;

        Ok(CouchbaseAgentProvider::upgrade_agent(agent)?.cluster_labels())
    }

    async fn with_request_encoding_span<T>(
        &self,
        f: impl FnOnce() -> crate::error::Result<T>,
    ) -> crate::error::Result<T> {
        // Fast path: skip tracing overhead when no subscriber is listening
        if !tracing::span_enabled!(Level::TRACE) {
            return f();
        }

        let span = trace_span!(
            target: "couchbase::tracing",
            SPAN_NAME_REQUEST_ENCODING,
            otel.kind = SPAN_ATTRIB_OTEL_KIND_CLIENT_VALUE,
            db.system.name = SPAN_ATTRIB_DB_SYSTEM_VALUE,
            couchbase.cluster.uuid = tracing::field::Empty,
            couchbase.cluster.name = tracing::field::Empty,
        );
        let cluster_labels = self.get_cluster_labels().await.unwrap_or_default();
        let span = SpanBuilder::new(SPAN_NAME_REQUEST_ENCODING, span)
            .with_cluster_labels(&cluster_labels)
            .build();

        span.in_scope(f)
    }

    async fn begin_operation<'a>(
        &self,
        service: Option<&'static str>,
        keyspace: Keyspace<'a>,
        mut span: SpanBuilder,
    ) -> OperationContext<'a> {
        let operation_name = span.name();

        // Fast path: skip tracing overhead when no subscriber is listening
        let tracing_enabled = tracing::span_enabled!(Level::TRACE);

        let cluster_labels: Option<ClusterLabels> = if tracing_enabled {
            self.get_cluster_labels().await.unwrap_or_default()
        } else {
            None
        };

        let built_span = span
            .with_cluster_labels(&cluster_labels)
            .with_service(service)
            .with_keyspace(&keyspace)
            .build();

        let start = Instant::now();
        let stats_service = service.and_then(stats_service);
        let timings = request_timings(
            self.agent_provider.stats_enabled(),
            self.agent_provider.stats_sampler(),
            stats_service,
            start,
        );
        OperationContext {
            span: built_span,
            operation_name,
            service,
            cluster_labels,
            keyspace,
            start,
            completed: false,
            stats: OperationStats::new(self.agent_provider.stats(), stats_service),
            timings,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Couchbase2TracingClient {}

impl Couchbase2TracingClient {
    pub fn new() -> Self {
        unimplemented!()
    }

    async fn get_cluster_labels(&self) -> Option<ClusterLabels> {
        unimplemented!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service_type::ServiceType;
    use std::sync::Arc;

    fn context(
        collector: &Arc<StatsCollector>,
        service: Option<&'static str>,
    ) -> OperationContext<'static> {
        OperationContext {
            span: Span::none(),
            operation_name: "test_op",
            service,
            cluster_labels: None,
            keyspace: Keyspace::Cluster,
            start: Instant::now(),
            completed: false,
            stats: OperationStats::new(&Arc::downgrade(collector), service.and_then(stats_service)),
            timings: None,
        }
    }

    #[test]
    fn sampling_times_one_kv_request_in_n() {
        let collector = StatsCollector::new(true);
        collector.set_sample_every(3);
        let sampler = collector.sampler();
        let start = Instant::now();
        let timings: Vec<_> = (0..30)
            .map(|_| request_timings(true, sampler, Some(StatsService::Kv), start).unwrap())
            .collect();
        assert_eq!(timings.iter().filter(|t| t.is_sampled()).count(), 10);
    }

    #[test]
    fn encoding_is_timed_as_the_encode_phase() {
        let collector = Arc::new(StatsCollector::new(true));
        let mut ctx = context(&collector, Some(SERVICE_VALUE_KV));
        assert_eq!(ctx.encode(|| 1), 1);

        let start = Instant::now();
        ctx.timings = request_timings(true, Sampler::EVERY_REQUEST, Some(StatsService::Kv), start);
        let pause = std::time::Duration::from_millis(2);
        ctx.encode(|| std::thread::sleep(pause));
        assert!(ctx.request_timings().unwrap().get(Phase::Encode) >= pause);
        assert!(ctx.without_stats().request_timings().is_none());
    }

    fn errors(collector: &StatsCollector, service: StatsService) -> Vec<(&'static str, u64)> {
        collector.rotate().service(service).errors.clone()
    }

    fn fail(collector: &Arc<StatsCollector>, service: &'static str, kind: ErrorKind) {
        context(collector, Some(service)).end_operation(Some(&error::Error::new(kind)));
    }

    fn excluded_kinds() -> Vec<ErrorKind> {
        vec![
            ErrorKind::DocumentNotFound,
            ErrorKind::DocumentNotFoundOnReplica,
            ErrorKind::DocumentUnretrievable,
            ErrorKind::DocumentExists,
            ErrorKind::CasMismatch,
            ErrorKind::DocumentLocked,
            ErrorKind::PathNotFound,
            ErrorKind::PathExists,
            ErrorKind::PathMismatch,
        ]
    }

    #[test]
    fn expected_kv_outcomes_are_counted_only_for_http_services() {
        let collector = Arc::new(StatsCollector::new(true));
        for kind in excluded_kinds() {
            fail(&collector, SERVICE_VALUE_KV, kind.clone());
            fail(&collector, SERVICE_VALUE_QUERY, kind);
        }
        fail(&collector, SERVICE_VALUE_QUERY, ErrorKind::ParsingFailure);

        let snapshot = collector.rotate();
        assert!(snapshot.service(StatsService::Kv).errors.is_empty());
        let query = &snapshot.service(StatsService::Query).errors;
        assert_eq!(query.len(), excluded_kinds().len() + 1);
        assert!(query.iter().all(|(_, n)| *n == 1));
        assert!(query.contains(&("DocumentExists", 1)));
        assert!(query.contains(&("ParsingFailure", 1)));
    }

    #[test]
    fn a_row_stream_error_counts_once_against_the_service() {
        let collector = Arc::new(StatsCollector::new(true));
        let ctx = context(&collector, Some(SERVICE_VALUE_QUERY));
        let mut counter = ctx.stream_errors();
        ctx.end_operation(None);
        let failure = error::Error::new(ErrorKind::InternalServerFailure);
        StreamErrorCounter::record(&mut counter, &failure);
        StreamErrorCounter::record(&mut counter, &failure);
        assert_eq!(
            errors(&collector, StatsService::Query),
            vec![("InternalServerFailure", 1)]
        );

        let mut counter = context(&collector, Some(SERVICE_VALUE_QUERY))
            .without_stats()
            .stream_errors();
        StreamErrorCounter::record(&mut counter, &error::Error::new(ErrorKind::ParsingFailure));
        assert_eq!(errors(&collector, StatsService::Query), vec![]);
    }

    #[test]
    fn only_a_dropped_operation_is_a_cancellation() {
        let collector = Arc::new(StatsCollector::new(true));
        context(&collector, Some(SERVICE_VALUE_KV))
            .end_operation(Some(&error::Error::new(ErrorKind::RequestCanceled)));
        let snapshot = collector.rotate();
        let kv = snapshot.service(StatsService::Kv);
        assert_eq!(kv.errors, vec![("RequestCanceled", 1)]);
        assert_eq!(kv.cancellations, 0);

        drop(context(&collector, Some(SERVICE_VALUE_KV)));
        let snapshot = collector.rotate();
        let kv = snapshot.service(StatsService::Kv);
        assert_eq!(kv.errors, vec![("RequestCanceled", 1)]);
        assert_eq!(kv.cancellations, 1);
    }

    #[test]
    fn operations_without_a_service_or_compound_are_not_counted() {
        let collector = Arc::new(StatsCollector::new(true));
        let failure = || error::Error::new(ErrorKind::TemporaryFailure);
        context(&collector, None).end_operation(Some(&failure()));
        drop(context(&collector, None));
        drop(context(&collector, Some("unknown")));
        context(&collector, Some(SERVICE_VALUE_KV))
            .without_stats()
            .end_operation(Some(&failure()));
        drop(context(&collector, Some(SERVICE_VALUE_KV)).without_stats());

        let snapshot = collector.rotate();
        assert!(snapshot.services.iter().all(|s| s.errors.is_empty()));
    }

    #[test]
    fn an_operation_does_not_keep_the_collector_alive() {
        let collector = Arc::new(StatsCollector::new(true));
        let weak = Arc::downgrade(&collector);
        let ctx = context(&collector, Some(SERVICE_VALUE_KV));
        drop(collector);
        assert!(
            weak.upgrade().is_none(),
            "the context kept the collector alive"
        );

        ctx.end_operation(Some(&error::Error::new(ErrorKind::TemporaryFailure)));
        assert!(weak.upgrade().is_none());
    }

    fn provider_backed_client(collector: &Arc<StatsCollector>) -> TracingClient {
        TracingClient::new(TracingClientBackend::CouchbaseTracingClientBackend(
            CouchbaseTracingClient::new(CouchbaseAgentProvider::with_stats_for_test(
                Arc::downgrade(collector),
            )),
        ))
    }

    #[tokio::test]
    async fn begin_operation_counts_and_times_with_the_providers_collector() {
        for enabled in [true, false] {
            let collector = Arc::new(StatsCollector::new(enabled));
            let client = provider_backed_client(&collector);
            let begin = |service| {
                client.begin_operation(
                    Some(service),
                    Keyspace::Cluster,
                    SpanBuilder::new("op", Span::none()),
                )
            };
            let kv = begin(SERVICE_VALUE_KV).await;
            assert_eq!(kv.request_timings().is_some(), enabled);
            let query = begin(SERVICE_VALUE_QUERY).await;
            assert!(query.request_timings().is_none());
            drop(kv);
            query.end_operation(Some(&error::Error::new(ErrorKind::ParsingFailure)));

            if enabled {
                let snapshot = collector.rotate();
                assert_eq!(
                    snapshot.service(StatsService::Query).errors,
                    vec![("ParsingFailure", 1)]
                );
                assert_eq!(snapshot.service(StatsService::Kv).cancellations, 1);
            } else {
                assert!(collector.rotate().active_services().next().is_none());
            }
        }
    }

    #[test]
    fn errors_are_named_by_kind() {
        let name = |kind| operation_error_name(StatsService::Kv, &kind);
        assert_eq!(
            name(ErrorKind::ServiceNotAvailable(ServiceType::KV)),
            Some("ServiceNotAvailable")
        );
        assert_eq!(name(ErrorKind::RateLimitedFailure), Some("RateLimited"));
        assert_eq!(
            name(ErrorKind::OtherFailure("boom".into())),
            Some("OtherFailure")
        );
    }
}
