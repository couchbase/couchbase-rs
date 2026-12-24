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

//! How a KV connection attempt ended, and why a connected KV connection closed, as defined by
//! the KV connections section of SDK-RFC 87 (Enhanced Supportability).

use crate::credential_identity::CredentialIdentity;
use crate::memdx;
use crate::memdx::auth_mechanism::AuthMechanism;
use crate::memdx::error::{CancellationErrorKind, ErrorKind, ServerErrorKind};
use std::error::Error as StdError;
use std::fmt::{Display, Formatter};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;

/// The stage a KV connection attempt reached. Fetching the error map counts as `Hello`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ConnectStage {
    Tcp = 1,
    Tls,
    Hello,
    Auth,
    SelectBucket,
}

/// The stage a KV connection attempt has reached, shared with whoever awaits the attempt so
/// that a timeout imposed from outside it can still report the stage.
#[derive(Debug, Default)]
pub struct ConnectProgress(AtomicU8);

impl ConnectProgress {
    pub fn enter(&self, stage: ConnectStage) {
        self.0.store(stage as u8, Relaxed);
    }

    /// The last stage started, if any.
    pub fn stage(&self) -> Option<ConnectStage> {
        Some(match self.0.load(Relaxed) {
            1 => ConnectStage::Tcp,
            2 => ConnectStage::Tls,
            3 => ConnectStage::Hello,
            4 => ConnectStage::Auth,
            5 => ConnectStage::SelectBucket,
            _ => return None,
        })
    }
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

/// The SDK-RFC 87 connection failure categories, for the connect failed line and the stats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConnectFailureCategory {
    ConnectTimeout,
    ConnectionRefused,
    /// Includes a TLS alert arriving at HELLO under TLS 1.3.
    TlsFailure,
    AuthenticationFailure,
    /// Select bucket failed with `NO_ACCESS`.
    BucketNotAccessible,
    /// Select bucket failed with `NOT_FOUND`.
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
    /// `read_loop_error` is what ended the read loop, for a connection that closed mid-bootstrap.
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

        // Closed under the request, or before it could be written: the read loop's error says
        // why, e.g. a TLS 1.3 alert rejecting the client certificate, which arrives at HELLO.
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

/// What the source chain of an error says about how a connection failed.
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

/// Calls `f` on `error` and each error under it. `io::Error::source` skips the error an
/// `io::Error` wraps, so the walk steps into it instead: reqwest's connector errors nest
/// `io::Error`s around the TLS library's error.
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

/// Whether `e` is the TLS library's own error type. Under native-tls, errors after the handshake
/// (e.g. a TLS 1.3 alert at HELLO) are plain `io::Error`s, so such a failure is classed `Other`.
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

/// How long each stage of a connection attempt took; `None` if not reached or not applicable.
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

/// Compact, e.g. `tcp 12ms, tls 21ms, hello 1.1ms`.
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

/// Milliseconds, with one decimal place under 10ms: `0.4ms`, `3.1ms`, `38ms`.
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

/// The negotiated TLS version and cipher suite (rustls only; native-tls does not expose them).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsInfo {
    pub version: String,
    pub cipher_suite: String,
}

/// A KV connection attempt that failed. Carried on the error the attempt returns, see
/// [`Error::kv_connect_failure`](crate::error::Error::kv_connect_failure).
#[derive(Clone, Debug, PartialEq)]
pub struct KvConnectFailure {
    pub stage: ConnectStage,
    pub category: ConnectFailureCategory,
    /// The stages that completed.
    pub timings: StageTimings,
    pub elapsed: Duration,
    /// Only once TCP connected.
    pub local_addr: Option<SocketAddr>,
    /// Only once TCP connected.
    pub connection_id: Option<String>,
    /// What ended the read loop, when the connection closed under the bootstrap.
    pub read_loop_error: Option<Arc<memdx::error::Error>>,
    /// Only for a failure at stage auth.
    pub auth: Option<KvAuthAttempt>,
}

/// What a KV authentication or reauthentication tried, for the line reporting its failure.
/// Holds the identity, never the credential.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvAuthAttempt {
    pub identity: CredentialIdentity,
    /// The mechanism of the last attempt; `None` if no attempt was made.
    pub mechanism: Option<AuthMechanism>,
    /// The mechanisms the server offered, once known.
    pub server_mechanisms: Option<Vec<AuthMechanism>>,
    /// A reauthentication (JWT refresh) rather than the initial authentication.
    pub reauth: bool,
}

/// A KV connection that connected: ready for operations.
#[derive(Clone, Debug)]
pub struct KvConnectInfo {
    pub timings: StageTimings,
    pub elapsed: Duration,
    pub tls: Option<TlsInfo>,
}

/// Why a connected KV connection ended.
#[derive(Clone, Debug)]
pub enum CloseReason {
    /// The application dropped the Cluster (the Rust SDK has no separate bucket close).
    Shutdown,
    /// The connection was opened only to fetch the first config, which it has done.
    FirstConfigFetched,
    /// Fetching the first config failed: unexpected, as the SDK closed it after an error.
    FirstConfigFailed(crate::error::Error),
    /// The node, or its KV service, is not in the config with this revision.
    NodeRemoved {
        rev_epoch: i64,
        rev_id: i64,
    },
    AuthStale,
    /// The server rejected a reauthentication (JWT refresh).
    ReauthFailed {
        attempt: Box<KvAuthAttempt>,
        error: crate::error::Error,
    },
    /// A reauthentication got no answer (timed out, or the connection failed under it). Not an
    /// authentication failure.
    ReauthAborted(crate::error::Error),
    ServerClosed,
    /// A reset, a failed read or write, a TLS alert.
    Network(Arc<memdx::error::Error>),
    /// A malformed packet, or an internal error on the connection.
    ProtocolError(Arc<memdx::error::Error>),
}

impl CloseReason {
    /// Any end the SDK did not plan, whoever initiated it (SDK-RFC 87).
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

    /// A failed write leaves the connection unusable. The error itself goes back to the caller.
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

/// Sent by a KV connection when it ends.
#[derive(Clone, Debug)]
pub(crate) struct KvClientClosed {
    pub reason: CloseReason,
    pub in_flight: usize,
    /// `None` if it closed before it was ready: a connect failure, not a disconnect.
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
    fn walk_stops_at_the_depth_cap() {
        #[derive(Debug)]
        struct Loop;
        impl Display for Loop {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.write_str("loop")
            }
        }
        impl StdError for Loop {
            fn source(&self) -> Option<&(dyn StdError + 'static)> {
                Some(&Loop)
            }
        }
        let mut visited = 0;
        for_each_in_chain(&Loop, |_| visited += 1);
        assert_eq!(visited, 32);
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
        // The alert closed the connection before HELLO could be written.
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
    fn stage_timings_display_skips_missing_stages() {
        let mut t = StageTimings::default();
        assert_eq!(t.to_string(), "");
        t.set(S::Tcp, Duration::from_millis(12));
        t.set(S::Hello, Duration::from_micros(1100));
        t.set(S::SelectBucket, Duration::from_micros(600));
        assert_eq!(t.to_string(), "tcp 12ms, hello 1.1ms, select_bucket 0.6ms");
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
        assert_eq!(
            CloseReason::NodeRemoved {
                rev_epoch: 1,
                rev_id: 4520
            }
            .to_string(),
            "node removed in revision 1.4520"
        );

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
