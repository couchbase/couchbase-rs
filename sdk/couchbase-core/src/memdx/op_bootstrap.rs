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

use crate::connection_outcome::{ConnectProgress, ConnectStage, StageTimings};
use crate::log_redaction::user_data;
use std::sync::Arc;
use tokio::select;
use tokio::time::{sleep, Instant};
use tracing::warn;

use crate::memdx::dispatcher::Dispatcher;
use crate::memdx::error::CancellationErrorKind;
use crate::memdx::error::{Error, ErrorKind, Result, ServerError};
use crate::memdx::op_auth_saslauto::{
    OpSASLAutoEncoder, OpsSASLAuthAuto, SASLAttempt, SASLAuthAutoOptions,
};
use crate::memdx::op_auth_saslplain::OpSASLPlainEncoder;
use crate::memdx::pendingop::{run_op_future_with_deadline, StandardPendingOp};
use crate::memdx::request::{
    GetClusterConfigRequest, GetErrorMapRequest, HelloRequest, SASLAuthRequest,
    SASLListMechsRequest, SASLStepRequest, SelectBucketRequest,
};
use crate::memdx::response::{
    BootstrapResult, GetClusterConfigResponse, GetErrorMapResponse, HelloResponse,
    SASLAuthResponse, SASLListMechsResponse, SASLStepResponse, SelectBucketResponse,
};
use std::error::Error as _;

pub trait OpBootstrapEncoder {
    fn hello<D>(
        &self,
        dispatcher: &D,
        request: HelloRequest,
    ) -> impl std::future::Future<Output = Result<StandardPendingOp<HelloResponse>>>
    where
        D: Dispatcher;

    fn get_error_map<D>(
        &self,
        dispatcher: &D,
        request: GetErrorMapRequest,
    ) -> impl std::future::Future<Output = Result<StandardPendingOp<GetErrorMapResponse>>>
    where
        D: Dispatcher;

    fn select_bucket<D>(
        &self,
        dispatcher: &D,
        request: SelectBucketRequest,
    ) -> impl std::future::Future<Output = Result<StandardPendingOp<SelectBucketResponse>>>
    where
        D: Dispatcher;

    fn get_cluster_config<D>(
        &self,
        dispatcher: &D,
        request: GetClusterConfigRequest,
    ) -> impl std::future::Future<Output = Result<StandardPendingOp<GetClusterConfigResponse>>>
    where
        D: Dispatcher;
}

pub struct OpBootstrap {}

#[derive(Debug)]
pub struct BootstrapError {
    pub stage: ConnectStage,
    /// The stages that completed.
    pub timings: StageTimings,
    pub error: Error,
    /// Only for a failure at stage auth.
    pub sasl: Option<Box<SASLAttempt>>,
}

#[derive(Clone, Debug)]
pub struct BootstrapOptions {
    pub hello: Option<HelloRequest>,
    pub get_error_map: Option<GetErrorMapRequest>,
    pub auth: Option<SASLAuthAutoOptions>,
    pub select_bucket: Option<SelectBucketRequest>,
    pub deadline: Instant,
    pub get_cluster_config: Option<GetClusterConfigRequest>,
    /// For a caller that times the attempt out itself.
    pub progress: Option<Arc<ConnectProgress>>,
}

impl OpBootstrap {
    // bootstrap is currently not pipelined. SCRAM, and the general retry behaviour within sasl auto,
    // make pipelining complex. It's a bit of a niche optimization so we can improve later.
    pub async fn bootstrap<E, D>(
        encoder: E,
        dispatcher: &D,
        opts: BootstrapOptions,
    ) -> std::result::Result<BootstrapResult, BootstrapError>
    where
        E: OpBootstrapEncoder + OpSASLAutoEncoder,
        D: Dispatcher,
    {
        let mut result = BootstrapResult {
            hello: None,
            error_map: None,
            cluster_config: None,
            timings: StageTimings::default(),
        };

        let fail = |stage: ConnectStage, timings: StageTimings, error: Error| BootstrapError {
            stage,
            timings,
            error,
            sasl: None,
        };

        // HELLO and the error map make up the hello stage.
        let has_hello_stage = opts.hello.is_some() || opts.get_error_map.is_some();
        let enter = |stage| {
            if let Some(p) = &opts.progress {
                p.enter(stage);
            }
        };
        if has_hello_stage {
            enter(ConnectStage::Hello);
        }
        let hello_start = Instant::now();
        if let Some(req) = opts.hello {
            // RFC 0048: a failed HELLO fails the connection.
            let hello = run_op_future_with_deadline(opts.deadline, encoder.hello(dispatcher, req))
                .await
                .map_err(|e| fail(ConnectStage::Hello, result.timings, e))?;
            result.hello = Some(hello);
        };

        if let Some(req) = opts.get_error_map {
            match run_op_future_with_deadline(opts.deadline, encoder.get_error_map(dispatcher, req))
                .await
            {
                Ok(r) => result.error_map = Some(r),
                Err(e) if is_server_response(&e) => {
                    warn!(
                        "Get error map failed, continuing without one {}",
                        user_data(&e)
                    );
                }
                Err(e) => return Err(fail(ConnectStage::Hello, result.timings, e)),
            };
        };
        if has_hello_stage {
            result
                .timings
                .set(ConnectStage::Hello, hello_start.elapsed());
        }

        if let Some(req) = opts.auth {
            enter(ConnectStage::Auth);
            let auth_start = Instant::now();
            OpsSASLAuthAuto {}
                .sasl_auth_auto(&encoder, dispatcher, opts.deadline, req)
                .await
                .map_err(|e| BootstrapError {
                    sasl: Some(Box::new(e.attempt)),
                    ..fail(ConnectStage::Auth, result.timings, e.error)
                })?;
            result.timings.set(ConnectStage::Auth, auth_start.elapsed());
        }

        if let Some(req) = opts.select_bucket {
            enter(ConnectStage::SelectBucket);
            let select_start = Instant::now();
            run_op_future_with_deadline(opts.deadline, encoder.select_bucket(dispatcher, req))
                .await
                .map_err(|e| fail(ConnectStage::SelectBucket, result.timings, e))?;
            result
                .timings
                .set(ConnectStage::SelectBucket, select_start.elapsed());
        }

        if let Some(req) = opts.get_cluster_config {
            result.cluster_config = match run_op_future_with_deadline(
                opts.deadline,
                encoder.get_cluster_config(dispatcher, req),
            )
            .await
            {
                Ok(r) => Some(r),
                Err(e) => {
                    warn!("Get cluster config failed {}", user_data(&e));
                    None
                }
            }
        };

        Ok(result)
    }
}

/// Whether the server answered with an error status, rather than the request failing at the
/// connection level. RFC 0048 tolerates the former for GET_ERROR_MAP.
pub(crate) fn is_server_response(e: &Error) -> bool {
    match e.kind() {
        ErrorKind::Server(_) | ErrorKind::Resource(_) => true,
        // decode_error reports an InvalidArgs status this way, with the server error as source.
        ErrorKind::InvalidArgument { .. } => e
            .source()
            .is_some_and(|s| s.downcast_ref::<ServerError>().is_some()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memdx::client::ResponseContext;
    use crate::memdx::connection::ConnectionType;
    use crate::memdx::dispatcher::DispatcherOptions;
    use crate::memdx::error::ServerErrorKind;
    use crate::memdx::op_auth_saslbyname::OpSASLAuthByNameEncoder;
    use crate::memdx::op_auth_saslscram::OpSASLScramEncoder;
    use crate::memdx::opcode::OpCode;
    use crate::memdx::packet::RequestPacket;
    use crate::memdx::pendingop::ClientPendingOp;
    use crate::memdx::request::GetClusterConfigRequest;
    use crate::memdx::status::Status;
    use async_trait::async_trait;
    use std::time::Duration;

    // Every request fails when encoded, so these tests only cover failure paths, which never need
    // a response packet.
    struct FailingDispatcher;

    #[async_trait]
    impl Dispatcher for FailingDispatcher {
        fn new(_conn: ConnectionType, _opts: DispatcherOptions) -> Self {
            FailingDispatcher
        }

        async fn dispatch<'a>(
            &self,
            _packet: RequestPacket<'a>,
            _is_persistent: bool,
            _response_context: Option<ResponseContext>,
        ) -> Result<ClientPendingOp> {
            unreachable!("the encoder never dispatches")
        }

        async fn close(&self) -> Result<()> {
            Ok(())
        }
    }

    struct FailingEncoder {
        error_map_error: fn() -> Error,
    }

    fn failed(step: &str) -> Error {
        Error::new_protocol_error(format!("{step} failed"))
    }

    fn encoder() -> FailingEncoder {
        FailingEncoder {
            error_map_error: || failed("error map"),
        }
    }

    fn server_error(kind: ServerErrorKind, status: Status) -> ServerError {
        ServerError::new(kind, OpCode::GetErrorMap, status, 1)
    }

    impl OpBootstrapEncoder for FailingEncoder {
        async fn hello<D: Dispatcher>(
            &self,
            _: &D,
            _: HelloRequest,
        ) -> Result<StandardPendingOp<HelloResponse>> {
            Err(failed("hello"))
        }

        async fn get_error_map<D: Dispatcher>(
            &self,
            _: &D,
            _: GetErrorMapRequest,
        ) -> Result<StandardPendingOp<GetErrorMapResponse>> {
            Err((self.error_map_error)())
        }

        async fn select_bucket<D: Dispatcher>(
            &self,
            _: &D,
            _: SelectBucketRequest,
        ) -> Result<StandardPendingOp<SelectBucketResponse>> {
            // Tests that fail an earlier step check for that step's error, so this one
            // surfacing instead would fail them.
            Err(failed("select bucket"))
        }

        async fn get_cluster_config<D: Dispatcher>(
            &self,
            _: &D,
            _: GetClusterConfigRequest,
        ) -> Result<StandardPendingOp<GetClusterConfigResponse>> {
            Err(failed("cluster config"))
        }
    }

    impl OpSASLPlainEncoder for FailingEncoder {
        async fn sasl_auth<D: Dispatcher>(
            &self,
            _: &D,
            _: SASLAuthRequest,
        ) -> Result<StandardPendingOp<SASLAuthResponse>> {
            panic!("auth must not run after an earlier step failed")
        }
    }

    impl OpSASLScramEncoder for FailingEncoder {
        async fn sasl_step<D: Dispatcher>(
            &self,
            _: &D,
            _: SASLStepRequest,
        ) -> Result<StandardPendingOp<SASLStepResponse>> {
            panic!("auth must not run after an earlier step failed")
        }
    }

    impl OpSASLAuthByNameEncoder for FailingEncoder {}

    impl OpSASLAutoEncoder for FailingEncoder {
        async fn sasl_list_mechs<D: Dispatcher>(
            &self,
            _: &D,
            _: SASLListMechsRequest,
        ) -> Result<StandardPendingOp<SASLListMechsResponse>> {
            panic!("auth must not run after an earlier step failed")
        }
    }

    fn opts() -> BootstrapOptions {
        BootstrapOptions {
            hello: None,
            get_error_map: None,
            auth: None,
            select_bucket: None,
            deadline: Instant::now() + Duration::from_secs(5),
            get_cluster_config: None,
            progress: None,
        }
    }

    fn select_bucket() -> Option<SelectBucketRequest> {
        Some(SelectBucketRequest {
            bucket_name: "default".to_string(),
        })
    }

    #[tokio::test]
    async fn hello_failure_fails_bootstrap() {
        let opts = BootstrapOptions {
            hello: Some(HelloRequest::new(b"test".to_vec(), vec![])),
            select_bucket: select_bucket(),
            ..opts()
        };

        let err = OpBootstrap::bootstrap(encoder(), &FailingDispatcher, opts)
            .await
            .expect_err("bootstrap should fail when HELLO fails");
        assert!(err.error.to_string().contains("hello failed"), "{err:?}");
        assert_eq!(err.stage, ConnectStage::Hello);
        assert_eq!(err.timings, StageTimings::default());
    }

    #[tokio::test]
    async fn error_map_connection_failure_fails_bootstrap() {
        let errors: [fn() -> Error; 4] = [
            || Error::new_cancelled_error(CancellationErrorKind::ClosedInFlight),
            || Error::new_cancelled_error(CancellationErrorKind::Timeout),
            || failed("error map"),
            // Raised locally, not by the server.
            || Error::new_invalid_argument_error("bad request", None),
        ];

        for error_map_error in errors {
            let opts = BootstrapOptions {
                get_error_map: Some(GetErrorMapRequest::new(2)),
                select_bucket: select_bucket(),
                ..opts()
            };

            let expected = error_map_error().to_string();
            let err = OpBootstrap::bootstrap(
                FailingEncoder { error_map_error },
                &FailingDispatcher,
                opts,
            )
            .await
            .expect_err("a connection-level error map failure should fail bootstrap");
            assert_eq!(err.error.to_string(), expected);
            // Fetching the error map counts as the hello stage.
            assert_eq!(err.stage, ConnectStage::Hello);
        }
    }

    #[tokio::test]
    async fn error_map_server_error_is_tolerated() {
        let errors: [fn() -> Error; 2] = [
            || {
                server_error(
                    ServerErrorKind::UnknownStatus {
                        status: Status::CommandUnknown,
                    },
                    Status::CommandUnknown,
                )
                .into()
            },
            // How decode_error reports an InvalidArgs status.
            || {
                Error::new_invalid_argument_error("invalid args", None).with(server_error(
                    ServerErrorKind::InvalidArgs,
                    Status::InvalidArgs,
                ))
            },
        ];

        for error_map_error in errors {
            let opts = BootstrapOptions {
                get_error_map: Some(GetErrorMapRequest::new(2)),
                get_cluster_config: Some(GetClusterConfigRequest::new()),
                ..opts()
            };

            let res = OpBootstrap::bootstrap(
                FailingEncoder { error_map_error },
                &FailingDispatcher,
                opts,
            )
            .await
            .expect("an error map error response should not fail bootstrap");
            assert!(res.error_map.is_none());
            assert!(res.timings.hello.is_some());
        }
    }

    #[tokio::test]
    async fn cluster_config_failure_does_not_fail_bootstrap() {
        let opts = BootstrapOptions {
            get_cluster_config: Some(GetClusterConfigRequest::new()),
            ..opts()
        };

        let res = OpBootstrap::bootstrap(encoder(), &FailingDispatcher, opts)
            .await
            .expect("a cluster config fetch failure is not a connect failure");
        assert!(res.cluster_config.is_none());
    }

    #[tokio::test]
    async fn select_bucket_failure_reports_its_stage_and_earlier_timings() {
        let progress = Arc::new(ConnectProgress::default());
        let opts = BootstrapOptions {
            get_error_map: Some(GetErrorMapRequest::new(2)),
            select_bucket: select_bucket(),
            progress: Some(progress.clone()),
            ..opts()
        };

        let err = OpBootstrap::bootstrap(
            FailingEncoder {
                error_map_error: || {
                    server_error(ServerErrorKind::InternalError, Status::InternalError).into()
                },
            },
            &FailingDispatcher,
            opts,
        )
        .await
        .expect_err("select bucket fails");
        assert_eq!(err.stage, ConnectStage::SelectBucket);
        assert!(err.timings.hello.is_some());
        assert!(err.timings.auth.is_none());
        assert!(err.timings.select_bucket.is_none());
        // The progress shared with the caller reached the same stage.
        assert_eq!(progress.stage(), Some(ConnectStage::SelectBucket));
    }
}
