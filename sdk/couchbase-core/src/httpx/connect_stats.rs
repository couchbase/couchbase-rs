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

//! Counts each new HTTP connection as a connect success in the periodic stats.
//!
//! reqwest's connector sees only the destination, so the request's service is set in a
//! task-local around `send`. hyper starts the connect in the request's task, so the layer reads
//! it there; the connect may finish in a background task (if a pooled connection came free
//! first) and still counts. Connect failures are counted by `report_request_error`.

use crate::stats::{ConnectionEvent, StatsCollector, StatsService};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tower_layer::Layer;
use tower_service::Service;

tokio::task_local! {
    static CONNECT_SERVICE: Option<StatsService>;
}

pub(crate) async fn with_connect_service<F: Future>(
    service: Option<StatsService>,
    send: F,
) -> F::Output {
    CONNECT_SERVICE.scope(service, send).await
}

#[derive(Clone)]
pub(crate) struct ConnectStatsLayer {
    stats: Arc<StatsCollector>,
}

impl ConnectStatsLayer {
    pub(crate) fn new(stats: Arc<StatsCollector>) -> Self {
        Self { stats }
    }
}

impl<S> Layer<S> for ConnectStatsLayer {
    type Service = ConnectStats<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ConnectStats {
            inner,
            stats: self.stats.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ConnectStats<S> {
    inner: S,
    stats: Arc<StatsCollector>,
}

impl<S, Req> Service<Req> for ConnectStats<S>
where
    S: Service<Req>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        let service = CONNECT_SERVICE.try_with(|s| *s).ok().flatten();
        let stats = service
            .filter(|_| self.stats.is_enabled())
            .map(|service| (self.stats.clone(), service));
        let connecting = self.inner.call(req);
        Box::pin(async move {
            let conn = connecting.await?;
            if let Some((stats, service)) = stats {
                stats.record_connection_event(service, ConnectionEvent::Connected);
            }
            Ok(conn)
        })
    }
}
