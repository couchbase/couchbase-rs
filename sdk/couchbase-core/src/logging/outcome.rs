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

use crate::logging::credential_identity::CredentialIdentity;
use crate::memdx;
use crate::memdx::auth_mechanism::AuthMechanism;
use crate::memdx::error::{CancellationErrorKind, ErrorKind, ServerErrorKind};
use std::error::Error as StdError;
use std::fmt::{Display, Formatter};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConnectStage {
    Tcp,
    Tls,
    Hello,
    Auth,
    SelectBucket,
}

impl Display for ConnectStage {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ConnectStage::Tcp => "tcp",
            ConnectStage::Tls => "tls",
            ConnectStage::Hello => "hello",
            ConnectStage::Auth => "auth",
            ConnectStage::SelectBucket => "select_bucket",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConnectFailureCategory {
    ConnectTimeout,
    ConnectionRefused,
    TlsFailure,
    AuthenticationFailure,
    BucketNotAccessible,
    BucketNotOnNode,
    Other,
}

impl Display for ConnectFailureCategory {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ConnectFailureCategory::ConnectTimeout => "ConnectTimeout",
            ConnectFailureCategory::ConnectionRefused => "ConnectionRefused",
            ConnectFailureCategory::TlsFailure => "TlsFailure",
            ConnectFailureCategory::AuthenticationFailure => "AuthenticationFailure",
            ConnectFailureCategory::BucketNotAccessible => "BucketNotAccessible",
            ConnectFailureCategory::BucketNotOnNode => "BucketNotOnNode",
            ConnectFailureCategory::Other => "Other",
        })
    }
}

impl ConnectFailureCategory {
    pub(crate) fn classify(
        stage: ConnectStage,
        error: &memdx::error::Error,
        read_loop_error: Option<&memdx::error::Error>,
    ) -> Self {
        if matches!(
            error.kind(),
            ErrorKind::Cancelled(CancellationErrorKind::Timeout)
        ) {
            return Self::ConnectTimeout;
        }

        match error.kind() {
            ErrorKind::Server(e) => match e.kind() {
                ServerErrorKind::Auth => return Self::AuthenticationFailure,
                ServerErrorKind::UnknownBucketName => return Self::BucketNotAccessible,
                ServerErrorKind::BucketNotOnNode => return Self::BucketNotOnNode,
                _ => {}
            },
            ErrorKind::Resource(e) if e.cause().kind() == &ServerErrorKind::Auth => {
                return Self::AuthenticationFailure;
            }
            _ => {}
        }

        let chain = ErrorChain::of(error);
        if chain.timed_out {
            return Self::ConnectTimeout;
        }
        if chain.refused {
            return Self::ConnectionRefused;
        }
        if chain.tls || stage == ConnectStage::Tls {
            return Self::TlsFailure;
        }

        // A TLS 1.3 alert rejecting the client certificate only arrives at HELLO, as a closed
        // connection: the read loop's error says why.
        if error.is_dispatch_error()
            || matches!(
                error.kind(),
                ErrorKind::Cancelled(CancellationErrorKind::ClosedInFlight)
            )
        {
            if let Some(read_err) = read_loop_error {
                let chain = ErrorChain::of(read_err);
                if chain.tls {
                    return Self::TlsFailure;
                }
                if chain.timed_out {
                    return Self::ConnectTimeout;
                }
            }
        }

        Self::Other
    }
}

#[derive(Default)]
pub(crate) struct ErrorChain {
    pub(crate) timed_out: bool,
    pub(crate) refused: bool,
    pub(crate) tls: bool,
}

impl ErrorChain {
    pub(crate) fn of(error: &(dyn StdError + 'static)) -> Self {
        let mut chain = ErrorChain::default();
        for_each_in_chain(error, |e| {
            if is_tls_error(e) {
                chain.tls = true;
            }
            if let Some(io_err) = e.downcast_ref::<io::Error>() {
                match io_err.kind() {
                    io::ErrorKind::TimedOut => chain.timed_out = true,
                    io::ErrorKind::ConnectionRefused => chain.refused = true,
                    _ => {}
                }
            }
        });
        chain
    }
}

/// `io::Error::source` skips the error an `io::Error` wraps, which is where reqwest and the TLS
/// libraries put the TLS error, so this steps into it.
pub(crate) fn for_each_in_chain(
    error: &(dyn StdError + 'static),
    mut f: impl FnMut(&(dyn StdError + 'static)),
) {
    // A cap in case some error's source() leads back to itself.
    const MAX_DEPTH: usize = 32;
    let mut next: Option<&(dyn StdError + 'static)> = Some(error);
    let mut depth = 0;
    while let Some(e) = next {
        if depth == MAX_DEPTH {
            break;
        }
        depth += 1;
        f(e);
        next = match e.downcast_ref::<io::Error>() {
            Some(io_err) => match io_err.get_ref() {
                Some(inner) => Some(inner),
                None => e.source(),
            },
            None => e.source(),
        };
    }
}

/// Under native-tls, errors after the handshake are plain `io::Error`s, so are not found here.
fn is_tls_error(e: &(dyn StdError + 'static)) -> bool {
    #[cfg(all(feature = "rustls-tls", not(feature = "native-tls")))]
    if e.downcast_ref::<tokio_rustls::rustls::Error>().is_some() {
        return true;
    }
    #[cfg(feature = "native-tls")]
    if e.downcast_ref::<tokio_native_tls::native_tls::Error>()
        .is_some()
    {
        return true;
    }
    let _ = e;
    false
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StageTimings {
    pub tcp: Option<Duration>,
    pub tls: Option<Duration>,
    pub hello: Option<Duration>,
    pub auth: Option<Duration>,
    pub select_bucket: Option<Duration>,
}

impl StageTimings {
    pub(crate) fn set(&mut self, stage: ConnectStage, took: Duration) {
        let slot = match stage {
            ConnectStage::Tcp => &mut self.tcp,
            ConnectStage::Tls => &mut self.tls,
            ConnectStage::Hello => &mut self.hello,
            ConnectStage::Auth => &mut self.auth,
            ConnectStage::SelectBucket => &mut self.select_bucket,
        };
        *slot = Some(took);
    }
}

impl Display for StageTimings {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let stages = [
            (ConnectStage::Tcp, self.tcp),
            (ConnectStage::Tls, self.tls),
            (ConnectStage::Hello, self.hello),
            (ConnectStage::Auth, self.auth),
            (ConnectStage::SelectBucket, self.select_bucket),
        ];
        let mut first = true;
        for (stage, took) in stages {
            if let Some(took) = took {
                if !first {
                    f.write_str(", ")?;
                }
                first = false;
                write!(f, "{stage} {}", CompactDuration(took))?;
            }
        }
        Ok(())
    }
}

pub(crate) struct CompactDuration(pub Duration);

impl Display for CompactDuration {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let ms = self.0.as_secs_f64() * 1000.0;
        if ms < 10.0 {
            write!(f, "{ms:.1}ms")
        } else {
            write!(f, "{}ms", self.0.as_millis())
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsInfo {
    pub version: String,
    pub cipher_suite: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct KvConnectFailure {
    pub stage: ConnectStage,
    pub category: ConnectFailureCategory,
    pub timings: StageTimings,
    pub elapsed: Duration,
    pub local_addr: Option<SocketAddr>,
    pub connection_id: Option<String>,
    pub read_loop_error: Option<Arc<memdx::error::Error>>,
    pub auth: Option<KvAuthAttempt>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvAuthAttempt {
    pub identity: CredentialIdentity,
    pub mechanism: Option<AuthMechanism>,
    pub server_mechanisms: Option<Vec<AuthMechanism>>,
    pub reauth: bool,
}

#[derive(Clone, Debug)]
pub struct KvConnectInfo {
    pub timings: StageTimings,
    pub elapsed: Duration,
    pub tls: Option<TlsInfo>,
}

#[derive(Clone, Debug)]
pub enum CloseReason {
    Shutdown,
    FirstConfigFetched,
    FirstConfigFailed(crate::error::Error),
    NodeRemoved {
        rev_epoch: i64,
        rev_id: i64,
    },
    AuthStale,
    ReauthFailed {
        attempt: Box<KvAuthAttempt>,
        error: crate::error::Error,
    },
    ReauthAborted(crate::error::Error),
    ServerClosed,
    Network(Arc<memdx::error::Error>),
    ProtocolError(Arc<memdx::error::Error>),
}

impl CloseReason {
    pub fn is_unexpected(&self) -> bool {
        !matches!(
            self,
            CloseReason::Shutdown
                | CloseReason::FirstConfigFetched
                | CloseReason::NodeRemoved { .. }
        )
    }

    pub(crate) fn from_read_loop(reason: &memdx::dispatcher::ReadLoopCloseReason) -> Self {
        use memdx::dispatcher::ReadLoopCloseReason;
        match reason {
            // Closed by the SDK with no recorded reason: only dropping the client does that.
            ReadLoopCloseReason::Local => CloseReason::Shutdown,
            ReadLoopCloseReason::RemoteClosed => CloseReason::ServerClosed,
            ReadLoopCloseReason::Error(e) => {
                if matches!(e.kind(), ErrorKind::Io) || ErrorChain::of(e.as_ref()).tls {
                    CloseReason::Network(e.clone())
                } else {
                    CloseReason::ProtocolError(e.clone())
                }
            }
        }
    }

    pub(crate) fn from_dispatch_error(e: &memdx::error::Error) -> Self {
        CloseReason::Network(Arc::new(memdx::error::Error::new_message_error(format!(
            "write failed: {e}"
        ))))
    }
}

impl Display for CloseReason {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseReason::Shutdown => f.write_str("SDK shutting down"),
            CloseReason::FirstConfigFetched => f.write_str("only needed for the first config"),
            CloseReason::FirstConfigFailed(error) => {
                write!(f, "fetching the first config failed: {error}")
            }
            CloseReason::NodeRemoved { rev_epoch, rev_id } => {
                write!(f, "node removed in revision {rev_epoch}.{rev_id}")
            }
            CloseReason::AuthStale => f.write_str("server reported stale authentication"),
            CloseReason::ReauthFailed { error, .. } => {
                write!(f, "reauthentication failed: {error}")
            }
            CloseReason::ReauthAborted(error) => {
                write!(f, "reauthentication did not complete: {error}")
            }
            CloseReason::ServerClosed => f.write_str("server closed the connection"),
            CloseReason::Network(e) => write!(f, "network error: {e}"),
            CloseReason::ProtocolError(e) => write!(f, "protocol error: {e}"),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct KvClientClosed {
    pub reason: CloseReason,
    pub in_flight: usize,
    pub uptime: Option<Duration>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memdx::error::{Error, ServerError};
    use crate::memdx::opcode::OpCode;
    use crate::memdx::status::Status;

    fn server(kind: ServerErrorKind, op: OpCode, status: Status) -> Error {
        ServerError::new(kind, op, status, 1).into()
    }

    fn conn_failed(kind: io::ErrorKind) -> Error {
        Error::new_connection_failed_error("failed", Box::new(io::Error::new(kind, "x")))
    }

    use ConnectFailureCategory as C;
    use ConnectStage as S;

    #[cfg(all(feature = "rustls-tls", not(feature = "native-tls")))]
    #[test]
    fn tls_error_under_nested_io_errors_is_found() {
        use tokio_rustls::rustls;
        let tls = rustls::Error::InvalidMessage(rustls::InvalidMessage::InvalidContentType);
        let inner = io::Error::new(io::ErrorKind::InvalidData, tls);
        let outer = io::Error::other(inner);
        let chain = ErrorChain::of(&outer);
        assert!(chain.tls);
        assert!(!chain.timed_out && !chain.refused);

        let error = Error::new_connection_failed_error("failed", Box::new(outer));
        assert_eq!(C::classify(S::Hello, &error, None), C::TlsFailure);
    }

    #[test]
    fn tcp_failures() {
        assert_eq!(
            C::classify(S::Tcp, &conn_failed(io::ErrorKind::ConnectionRefused), None),
            C::ConnectionRefused
        );
        assert_eq!(
            C::classify(S::Tcp, &conn_failed(io::ErrorKind::TimedOut), None),
            C::ConnectTimeout
        );
        assert_eq!(
            C::classify(S::Tcp, &conn_failed(io::ErrorKind::HostUnreachable), None),
            C::Other
        );
    }

    #[test]
    fn tls_stage_failures_are_tls_unless_timed_out() {
        assert_eq!(
            C::classify(S::Tls, &conn_failed(io::ErrorKind::InvalidData), None),
            C::TlsFailure
        );
        assert_eq!(
            C::classify(S::Tls, &conn_failed(io::ErrorKind::TimedOut), None),
            C::ConnectTimeout
        );
    }

    #[test]
    fn bootstrap_timeout_is_connect_timeout() {
        let e = Error::new_cancelled_error(CancellationErrorKind::Timeout);
        assert_eq!(C::classify(S::Auth, &e, None), C::ConnectTimeout);
    }

    #[test]
    fn server_statuses() {
        assert_eq!(
            C::classify(
                S::Auth,
                &server(ServerErrorKind::Auth, OpCode::SASLAuth, Status::AuthError),
                None
            ),
            C::AuthenticationFailure
        );
        assert_eq!(
            C::classify(
                S::SelectBucket,
                &server(
                    ServerErrorKind::UnknownBucketName,
                    OpCode::SelectBucket,
                    Status::AccessError
                ),
                None
            ),
            C::BucketNotAccessible
        );
        assert_eq!(
            C::classify(
                S::SelectBucket,
                &server(
                    ServerErrorKind::BucketNotOnNode,
                    OpCode::SelectBucket,
                    Status::KeyNotFound
                ),
                None
            ),
            C::BucketNotOnNode
        );
        assert_eq!(
            C::classify(
                S::Hello,
                &server(
                    ServerErrorKind::InternalError,
                    OpCode::Hello,
                    Status::InternalError
                ),
                None
            ),
            C::Other
        );
    }

    #[test]
    fn closed_in_flight_uses_the_read_loop_error() {
        let closed = Error::new_cancelled_error(CancellationErrorKind::ClosedInFlight);
        assert_eq!(C::classify(S::Hello, &closed, None), C::Other);
        let reset: Error = io::Error::new(io::ErrorKind::ConnectionReset, "reset").into();
        assert_eq!(C::classify(S::Hello, &closed, Some(&reset)), C::Other);
    }

    #[cfg(all(feature = "rustls-tls", not(feature = "native-tls")))]
    #[test]
    fn tls_alert_at_hello_is_tls_failure() {
        use tokio_rustls::rustls;
        let alert: Error = io::Error::new(
            io::ErrorKind::InvalidData,
            rustls::Error::AlertReceived(rustls::AlertDescription::CertificateRequired),
        )
        .into();
        let closed = Error::new_cancelled_error(CancellationErrorKind::ClosedInFlight);
        assert_eq!(C::classify(S::Hello, &closed, Some(&alert)), C::TlsFailure);
        let pipe: Error = io::Error::new(io::ErrorKind::BrokenPipe, "broken pipe").into();
        let unwritten = Error::new_dispatch_error(1, OpCode::Hello, Box::new(pipe));
        assert_eq!(C::classify(S::Hello, &unwritten, None), C::Other);
        assert_eq!(
            C::classify(S::Hello, &unwritten, Some(&alert)),
            C::TlsFailure
        );

        let reason = memdx::dispatcher::ReadLoopCloseReason::Error(Arc::new(alert));
        assert!(matches!(
            CloseReason::from_read_loop(&reason),
            CloseReason::Network(_)
        ));
    }

    #[test]
    fn close_reasons() {
        assert!(!CloseReason::Shutdown.is_unexpected());
        assert!(!CloseReason::NodeRemoved {
            rev_epoch: 1,
            rev_id: 4520
        }
        .is_unexpected());
        assert!(CloseReason::ServerClosed.is_unexpected());
        assert!(CloseReason::AuthStale.is_unexpected());

        use memdx::dispatcher::ReadLoopCloseReason as R;
        assert!(matches!(
            CloseReason::from_read_loop(&R::RemoteClosed),
            CloseReason::ServerClosed
        ));
        let reset: Error = io::Error::new(io::ErrorKind::ConnectionReset, "reset").into();
        assert!(matches!(
            CloseReason::from_read_loop(&R::Error(Arc::new(reset))),
            CloseReason::Network(_)
        ));
        let bad = Error::new_protocol_error("bad magic");
        assert!(matches!(
            CloseReason::from_read_loop(&R::Error(Arc::new(bad))),
            CloseReason::ProtocolError(_)
        ));
    }
}
