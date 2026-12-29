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

use super::log_at;
use crate::address::Address;
use crate::error::Error;
use crate::log_redaction::{metadata, not_sensitive, system_data, user_data};
use crate::logging::outcome::{
    CloseReason, CompactDuration, ConnectFailureCategory, ConnectStage, KvAuthAttempt,
    KvConnectInfo, StageTimings,
};
use crate::memdx;
use crate::memdx::error::ServerError;
use crate::stats::{ConnectionEvent, StatsCollector, StatsService};
use std::fmt::{self, Display, Formatter};
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{info, Level};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OpenReason {
    FirstConfig,
    Bootstrap,
    NodeAdded { rev_epoch: i64, rev_id: i64 },
    Reconnect,
}

impl Display for OpenReason {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            OpenReason::FirstConfig => f.write_str("fetching the first config"),
            OpenReason::Bootstrap => f.write_str("initial bootstrap"),
            OpenReason::NodeAdded { rev_epoch, rev_id } => {
                write!(f, "node added in revision {rev_epoch}.{rev_id}")
            }
            OpenReason::Reconnect => f.write_str("replacing a connection that ended"),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ConnectionLogContext {
    /// Also cancelled on shutdown, so only a best guess that the node left the topology.
    pub node_departed: Option<CancellationToken>,
    pub reconnects: bool,
    /// Cancelled before any connection is closed, so a connection ending after it counts as closed.
    pub sdk_shutdown: Option<CancellationToken>,
    /// Set for a connection that became ready after the SDK had decided to close it, so it is
    /// logged as neither connected nor closed.
    pub abandoned: Arc<AtomicBool>,
}

fn is_cancelled(token: &Option<CancellationToken>) -> bool {
    token.as_ref().is_some_and(CancellationToken::is_cancelled)
}

impl ConnectionLogContext {
    pub(crate) fn sdk_shutting_down(&self) -> bool {
        is_cancelled(&self.sdk_shutdown)
    }

    pub(crate) fn next_after_disconnect(&self) -> NextStep {
        if is_cancelled(&self.node_departed) {
            NextStep::NodeLeftTopology
        } else if self.reconnects {
            NextStep::Reconnecting
        } else {
            NextStep::Unknown
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct KvEndpoint<'a> {
    pub remote: &'a Address,
    pub tls: bool,
    pub bucket: Option<&'a str>,
}

impl KvEndpoint<'_> {
    fn write(&self, f: &mut Formatter<'_>, tls: Option<&dyn Display>) -> fmt::Result {
        write!(f, "{}", system_data(self.remote))?;
        if let Some(tls) = tls {
            write!(f, " ({tls})")?;
        }
        if let Some(bucket) = self.bucket {
            write!(f, " for bucket [{}]", metadata(bucket))?;
        }
        Ok(())
    }

    fn tls_marker(&self) -> &'static str {
        if self.tls {
            "TLS"
        } else {
            "no TLS"
        }
    }
}

fn write_local_and_id(
    f: &mut Formatter<'_>,
    local: Option<SocketAddr>,
    connection_id: Option<&str>,
) -> fmt::Result {
    if let Some(local) = local {
        write!(f, ", local {}", system_data(&local))?;
    }
    if let Some(id) = connection_id {
        write!(f, ", id {id}")?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NextStep {
    Unknown,
    RetryIn(Duration),
    Reconnecting,
    NodeLeftTopology,
}

impl NextStep {
    fn write(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            NextStep::Unknown => Ok(()),
            NextStep::RetryIn(d) => write!(f, "; retrying in {}", CompactDuration(*d)),
            NextStep::Reconnecting => f.write_str("; reconnecting"),
            NextStep::NodeLeftTopology => f.write_str("; node is no longer in the topology"),
        }
    }
}

fn connect_failed_level(category: ConnectFailureCategory, node_left_topology: bool) -> Level {
    if category == ConnectFailureCategory::BucketNotOnNode {
        Level::DEBUG
    } else if node_left_topology {
        Level::INFO
    } else {
        Level::WARN
    }
}

fn disconnect_level(reason: &CloseReason, node_left_topology: bool) -> Level {
    if reason.is_unexpected() && !node_left_topology {
        Level::WARN
    } else {
        Level::INFO
    }
}

pub(crate) struct Connected<'a> {
    pub endpoint: KvEndpoint<'a>,
    pub local: SocketAddr,
    pub connection_id: &'a str,
    pub attempt: u32,
    pub info: &'a KvConnectInfo,
    pub reason: Option<OpenReason>,
}

impl Display for Connected<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("Connected to KV ")?;
        let tls = self
            .info
            .tls
            .as_ref()
            .map(|t| format!("{}, {}", t.version, t.cipher_suite));
        let tls: &dyn Display = match &tls {
            Some(details) => details,
            None => &self.endpoint.tls_marker(),
        };
        self.endpoint.write(f, Some(tls))?;
        write_local_and_id(f, Some(self.local), Some(self.connection_id))?;
        write!(
            f,
            ", attempt {} in {}",
            self.attempt,
            CompactDuration(self.info.elapsed)
        )?;
        let timings = self.info.timings.to_string();
        if !timings.is_empty() {
            write!(f, " ({timings})")?;
        }
        if let Some(reason) = self.reason {
            write!(f, "; {reason}")?;
        }
        Ok(())
    }
}

impl Connected<'_> {
    pub(crate) fn log(&self) {
        info!("{}", not_sensitive(self));
    }

    pub(crate) fn log_and_count(&self, stats: &StatsCollector) {
        stats.record_connection_event(StatsService::Kv, ConnectionEvent::Connected);
        self.log();
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum FailureCause<'a> {
    Error(&'a Error),
    TimedOut(Duration),
}

pub(crate) struct ConnectFailed<'a> {
    pub endpoint: KvEndpoint<'a>,
    pub attempt: u32,
    pub elapsed: Duration,
    pub timings: Option<&'a StageTimings>,
    pub stage: Option<ConnectStage>,
    pub category: ConnectFailureCategory,
    pub local: Option<SocketAddr>,
    pub connection_id: Option<&'a str>,
    pub cause: FailureCause<'a>,
    pub auth: Option<&'a KvAuthAttempt>,
    pub reason: Option<OpenReason>,
    pub next: NextStep,
}

impl<'a> ConnectFailed<'a> {
    pub(crate) fn from_error(
        endpoint: KvEndpoint<'a>,
        attempt: u32,
        error: &'a Error,
        elapsed: Duration,
    ) -> Self {
        let failure = error.kv_connect_failure();
        Self {
            endpoint,
            attempt,
            elapsed: failure.map_or(elapsed, |f| f.elapsed),
            timings: failure.map(|f| &f.timings),
            stage: failure.map(|f| f.stage),
            category: failure.map_or(ConnectFailureCategory::Other, |f| f.category),
            local: failure.and_then(|f| f.local_addr),
            connection_id: failure.and_then(|f| f.connection_id.as_deref()),
            cause: FailureCause::Error(error),
            auth: failure.and_then(|f| f.auth.as_ref()),
            reason: None,
            next: NextStep::Unknown,
        }
    }

    pub(crate) fn timed_out(
        endpoint: KvEndpoint<'a>,
        attempt: u32,
        timeout: Duration,
        elapsed: Duration,
    ) -> Self {
        Self {
            endpoint,
            attempt,
            elapsed,
            timings: None,
            stage: None,
            category: ConnectFailureCategory::ConnectTimeout,
            local: None,
            connection_id: None,
            cause: FailureCause::TimedOut(timeout),
            auth: None,
            reason: None,
            next: NextStep::Unknown,
        }
    }

    pub(crate) fn with_reason(mut self, reason: OpenReason) -> Self {
        self.reason = Some(reason);
        self
    }

    pub(crate) fn with_next(mut self, next: NextStep) -> Self {
        self.next = next;
        self
    }

    pub(crate) fn level(&self) -> Level {
        connect_failed_level(self.category, self.next == NextStep::NodeLeftTopology)
    }

    pub(crate) fn log(&self) {
        log_at(self.level(), self);
    }

    pub(crate) fn log_and_count(&self, stats: &StatsCollector) {
        stats.record_connection_event(
            StatsService::Kv,
            ConnectionEvent::ConnectFailed(self.category),
        );
        self.log();
    }

    fn write_detail(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.cause {
            FailureCause::Error(error) => {
                match self.auth {
                    Some(auth) if self.stage == Some(ConnectStage::Auth) => {
                        write_auth_failure(f, auth, error)?
                    }
                    _ => self.write_error(f, error)?,
                }
                if let Some(read_loop_error) = error
                    .kv_connect_failure()
                    .and_then(|failure| failure.read_loop_error.as_deref())
                {
                    write!(f, "; connection closed by {}", user_data(read_loop_error))?;
                }
                Ok(())
            }
            FailureCause::TimedOut(timeout) => {
                write!(
                    f,
                    "connect timeout of {} exceeded",
                    CompactDuration(timeout)
                )
            }
        }
    }

    fn write_error(&self, f: &mut Formatter<'_>, error: &Error) -> fmt::Result {
        match error.is_memdx_error() {
            Some(memdx_error) => write!(f, "{}", user_data(memdx_error)),
            None => write!(f, "{}", user_data(error)),
        }
    }
}

fn write_auth_failure(f: &mut Formatter<'_>, auth: &KvAuthAttempt, error: &Error) -> fmt::Result {
    f.write_str(if auth.reauth {
        "reauthentication failed for "
    } else {
        "initial authentication for "
    })?;
    write!(f, "{}", auth.identity.for_log())?;
    if let Some(mechanism) = &auth.mechanism {
        write!(f, " using {mechanism}")?;
    }
    if let Some(offered) = &auth.server_mechanisms {
        if auth.mechanism.as_ref().is_none_or(|m| !offered.contains(m)) {
            f.write_str(", server offers [")?;
            for (i, mechanism) in offered.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{mechanism}")?;
            }
            f.write_str("]")?;
        }
    }
    f.write_str(": ")?;
    match error.is_memdx_error() {
        Some(memdx_error) => match memdx_error.server_error() {
            Some(server_error) => write_server_response(f, server_error),
            None => write!(f, "{}", user_data(memdx_error)),
        },
        None => write!(f, "{}", user_data(error)),
    }
}

fn write_server_response(f: &mut Formatter<'_>, server_error: &ServerError) -> fmt::Result {
    let status = server_error.status();
    let code = u16::from(status);
    match status.protocol_name() {
        Some(name) => write!(f, "{name} (0x{code:02x})")?,
        None => write!(f, "status 0x{code:02x}")?,
    }
    if let Some(context) = server_error
        .context()
        .and_then(|c| ServerError::parse_context(c))
    {
        if let Some(error_ref) = &context.error_ref {
            write!(f, ", server ref {error_ref}")?;
        }
        if let Some(text) = &context.text {
            write!(f, ", context [{}]", user_data(text))?;
        }
    }
    Ok(())
}

impl Display for ConnectFailed<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("Failed to connect to KV ")?;
        self.endpoint.write(f, Some(&self.endpoint.tls_marker()))?;
        write_local_and_id(f, self.local, self.connection_id)?;
        write!(
            f,
            ", attempt {} after {}",
            self.attempt,
            CompactDuration(self.elapsed)
        )?;
        if let Some(timings) = self.timings.map(|t| t.to_string()) {
            if !timings.is_empty() {
                write!(f, " ({timings})")?;
            }
        }
        if let Some(stage) = self.stage {
            write!(f, ", at stage {stage}")?;
        }
        write!(f, ": {} (", self.category)?;
        self.write_detail(f)?;
        f.write_str(")")?;
        if let Some(reason) = self.reason {
            write!(f, "; {reason}")?;
        }
        self.next.write(f)
    }
}

pub(crate) struct Disconnected<'a> {
    pub endpoint: KvEndpoint<'a>,
    pub local: SocketAddr,
    pub connection_id: &'a str,
    pub uptime: Duration,
    pub in_flight: usize,
    pub reason: &'a CloseReason,
    pub next: NextStep,
}

impl Disconnected<'_> {
    pub(crate) fn level(&self) -> Level {
        disconnect_level(self.reason, self.next == NextStep::NodeLeftTopology)
    }

    pub(crate) fn log(&self) {
        log_at(self.level(), self);
    }

    pub(crate) fn log_and_count(&self, stats: &StatsCollector) {
        let event = if self.reason.is_unexpected() {
            ConnectionEvent::UnexpectedDisconnect
        } else {
            ConnectionEvent::Closed
        };
        stats.record_connection_event(StatsService::Kv, event);
        self.log();
    }
}

impl Display for Disconnected<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let unexpected = self.reason.is_unexpected();
        f.write_str(if unexpected {
            "KV connection to "
        } else {
            "Closed KV connection to "
        })?;
        let tls = matches!(self.reason, CloseReason::ReauthFailed { .. })
            .then(|| self.endpoint.tls_marker());
        self.endpoint
            .write(f, tls.as_ref().map(|t| t as &dyn Display))?;
        write_local_and_id(f, Some(self.local), Some(self.connection_id))?;
        if unexpected {
            f.write_str(", disconnected unexpectedly")?;
        } else {
            f.write_str(",")?;
        }
        write!(f, " after {}", Uptime(self.uptime))?;
        if self.in_flight > 0 {
            write!(f, " with {} in flight", self.in_flight)?;
        }
        f.write_str(": ")?;
        write_close_reason(f, self.reason)?;
        if unexpected {
            self.next.write(f)?;
        }
        Ok(())
    }
}

fn write_close_reason(f: &mut Formatter<'_>, reason: &CloseReason) -> fmt::Result {
    match reason {
        CloseReason::Shutdown => f.write_str("SDK shutting down"),
        CloseReason::FirstConfigFetched => f.write_str("only needed for the first config"),
        CloseReason::FirstConfigFailed(error) => {
            write!(f, "fetching the first config failed: {}", user_data(error))
        }
        CloseReason::NodeRemoved { rev_epoch, rev_id } => {
            write!(f, "node removed in revision {rev_epoch}.{rev_id}")
        }
        CloseReason::AuthStale => f.write_str("server reported stale authentication"),
        CloseReason::ReauthFailed { attempt, error } => write_auth_failure(f, attempt, error),
        CloseReason::ReauthAborted(error) => {
            write!(f, "reauthentication did not complete: {}", user_data(error))
        }
        CloseReason::ServerClosed => f.write_str("closed by server"),
        CloseReason::Network(e) => write!(f, "{}", user_data(e.as_ref())),
        CloseReason::ProtocolError(e) => write!(f, "protocol error: {}", user_data(e.as_ref())),
    }
}

struct Uptime(Duration);

impl Display for Uptime {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let secs = self.0.as_secs();
        if secs < 1 {
            write!(f, "{}", CompactDuration(self.0))
        } else if secs < 60 {
            write!(f, "{:.1}s", self.0.as_secs_f64())
        } else if secs < 3600 {
            write!(f, "{}m{:02}s", secs / 60, secs % 60)
        } else {
            write!(f, "{}h{:02}m", secs / 3600, (secs % 3600) / 60)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::MemdxError;
    use crate::log_redaction::tests::ScopedLogRedaction;
    use crate::logging::credential_identity::CredentialIdentity;
    use crate::logging::outcome::{KvConnectFailure, StageTimings, TlsInfo};
    use crate::memdx::auth_mechanism::AuthMechanism;
    use crate::memdx::error::{ServerError, ServerErrorKind};
    use crate::memdx::opcode::OpCode;
    use crate::memdx::status::Status;
    use crate::test_support::{at_level, capture_logs};

    const ID: &str = "00000F0C1A2B3C4D/000000000000A4F2";

    fn address() -> Address {
        Address {
            host: "10.0.0.12".to_string(),
            port: 11207,
        }
    }

    fn local() -> SocketAddr {
        "10.0.1.5:53122".parse().unwrap()
    }

    fn endpoint(remote: &Address) -> KvEndpoint<'_> {
        KvEndpoint {
            remote,
            tls: true,
            bucket: Some("travel-sample"),
        }
    }

    fn connect_info(tls: Option<TlsInfo>) -> KvConnectInfo {
        let mut timings = StageTimings::default();
        timings.set(ConnectStage::Tcp, Duration::from_millis(12));
        timings.set(ConnectStage::Tls, Duration::from_millis(21));
        timings.set(ConnectStage::Hello, Duration::from_micros(1100));
        timings.set(ConnectStage::Auth, Duration::from_micros(3100));
        timings.set(ConnectStage::SelectBucket, Duration::from_micros(600));
        KvConnectInfo {
            timings,
            elapsed: Duration::from_millis(38),
            tls,
        }
    }

    #[test]
    fn level_selection() {
        use ConnectFailureCategory as C;
        assert_eq!(
            connect_failed_level(C::ConnectionRefused, false),
            Level::WARN
        );
        assert_eq!(
            connect_failed_level(C::ConnectionRefused, true),
            Level::INFO
        );
        assert_eq!(
            connect_failed_level(C::AuthenticationFailure, false),
            Level::WARN
        );
        assert_eq!(
            connect_failed_level(C::BucketNotAccessible, false),
            Level::WARN
        );
        assert_eq!(
            connect_failed_level(C::BucketNotOnNode, false),
            Level::DEBUG
        );
        assert_eq!(connect_failed_level(C::BucketNotOnNode, true), Level::DEBUG);

        let removed = CloseReason::NodeRemoved {
            rev_epoch: 1,
            rev_id: 2,
        };
        assert_eq!(disconnect_level(&CloseReason::Shutdown, false), Level::INFO);
        assert_eq!(disconnect_level(&removed, false), Level::INFO);
        assert_eq!(
            disconnect_level(&CloseReason::ServerClosed, false),
            Level::WARN
        );
        assert_eq!(
            disconnect_level(&CloseReason::ServerClosed, true),
            Level::INFO
        );
        assert_eq!(
            disconnect_level(&CloseReason::AuthStale, false),
            Level::WARN
        );
    }

    #[test]
    fn connected_line() {
        let _r = ScopedLogRedaction::new(false);
        let remote = address();
        let info = connect_info(Some(TlsInfo {
            version: "TLSv1.3".to_string(),
            cipher_suite: "TLS_AES_256_GCM_SHA384".to_string(),
        }));
        let line = Connected {
            endpoint: endpoint(&remote),
            local: local(),
            connection_id: ID,
            attempt: 1,
            info: &info,
            reason: Some(OpenReason::NodeAdded {
                rev_epoch: 1,
                rev_id: 4520,
            }),
        };
        let ((), lines) = capture_logs(|| line.log());
        let info_lines = at_level(&lines, "INFO");
        assert_eq!(info_lines.len(), 1, "{lines:?}");
        assert_eq!(
            info_lines[0].as_str(),
            "INFO Connected to KV 10.0.0.12:11207 (TLSv1.3, TLS_AES_256_GCM_SHA384) for bucket \
             [travel-sample], local 10.0.1.5:53122, id 00000F0C1A2B3C4D/000000000000A4F2, \
             attempt 1 in 38ms (tcp 12ms, tls 21ms, hello 1.1ms, auth 3.1ms, select_bucket \
             0.6ms); node added in revision 1.4520"
        );
    }

    fn disconnected<'a>(
        remote: &'a Address,
        reason: &'a CloseReason,
        next: NextStep,
    ) -> Disconnected<'a> {
        Disconnected {
            endpoint: endpoint(remote),
            local: local(),
            connection_id: ID,
            uptime: Duration::from_secs(54 * 60 + 18),
            in_flight: 0,
            reason,
            next,
        }
    }

    #[test]
    fn disconnected_line() {
        let _r = ScopedLogRedaction::new(false);
        let remote = address();
        let reason = CloseReason::ServerClosed;
        let line = disconnected(&remote, &reason, NextStep::Reconnecting);
        let ((), lines) = capture_logs(|| line.log());
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert_eq!(
            warn_lines[0].as_str(),
            "WARN KV connection to 10.0.0.12:11207 for bucket [travel-sample], local \
             10.0.1.5:53122, id 00000F0C1A2B3C4D/000000000000A4F2, disconnected unexpectedly \
             after 54m18s: closed by server; reconnecting"
        );
    }

    const PASSWORD: &str = "S3cr3t-P4ssw0rd";
    const AUTH_REF: &str = "3b1f8e2a-6c4d-4b7e-9a51-2f0c7d8e6a14";

    fn jwt_token() -> String {
        crate::logging::credential_identity::tests::jwt(r#"{"sub":"svc-account","exp":1796292000}"#)
    }

    fn jwt_attempt(token: &str, reauth: bool) -> KvAuthAttempt {
        KvAuthAttempt {
            identity: CredentialIdentity::jwt(token),
            mechanism: Some(AuthMechanism::OAuthBearer),
            server_mechanisms: None,
            reauth,
        }
    }

    fn user_attempt() -> KvAuthAttempt {
        KvAuthAttempt {
            identity: CredentialIdentity::User("app-user".to_string()),
            mechanism: Some(AuthMechanism::Plain),
            server_mechanisms: Some(vec![AuthMechanism::Plain, AuthMechanism::ScramSha512]),
            reauth: false,
        }
    }

    fn auth_rejected(op_code: OpCode, context: Option<&str>) -> memdx::error::Error {
        let mut e = ServerError::new(ServerErrorKind::Auth, op_code, Status::AuthError, 7);
        if let Some(context) = context {
            e = e.with_context(context.as_bytes().to_vec());
        }
        e.into()
    }

    fn auth_failure(attempt: KvAuthAttempt, context: Option<&str>) -> Error {
        let failure = KvConnectFailure {
            stage: ConnectStage::Auth,
            category: ConnectFailureCategory::AuthenticationFailure,
            timings: StageTimings::default(),
            elapsed: Duration::from_millis(45),
            local_addr: Some(local()),
            connection_id: Some(ID.to_string()),
            read_loop_error: None,
            auth: Some(attempt),
        };
        Error::new_contextual_memdx_error(
            MemdxError::new(auth_rejected(OpCode::SASLAuth, context))
                .with_dispatched_to("10.0.0.12:11207")
                .with_connect_failure(failure),
        )
    }

    #[test]
    fn connect_failed_line() {
        let _r = ScopedLogRedaction::new(false);
        let remote = address();
        let context = format!(r#"{{"error":{{"ref":"{AUTH_REF}"}}}}"#);
        let error = auth_failure(user_attempt(), Some(&context));
        let line = ConnectFailed::from_error(endpoint(&remote), 1, &error, Duration::ZERO)
            .with_next(NextStep::RetryIn(Duration::from_millis(500)));
        let ((), lines) = capture_logs(|| line.log());
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert_eq!(
            warn_lines[0].as_str(),
            "WARN Failed to connect to KV 10.0.0.12:11207 (TLS) for bucket [travel-sample], \
             local 10.0.1.5:53122, id 00000F0C1A2B3C4D/000000000000A4F2, attempt 1 after 45ms, \
             at stage auth: AuthenticationFailure (initial authentication for user [app-user] \
             using PLAIN: AUTH_ERROR (0x20), server ref 3b1f8e2a-6c4d-4b7e-9a51-2f0c7d8e6a14); \
             retrying in 500ms"
        );
    }

    #[test]
    fn only_a_rejected_reauthentication_is_an_auth_failure() {
        let _r = ScopedLogRedaction::new(false);
        let identity = || CredentialIdentity::jwt(&jwt_token());
        let rejected = Error::new_contextual_memdx_error(MemdxError::new(auth_rejected(
            OpCode::SASLAuth,
            None,
        )));
        assert!(matches!(
            crate::kvclient::reauth_failed(identity(), rejected),
            CloseReason::ReauthFailed { .. }
        ));

        let timed_out = Error::new_contextual_memdx_error(MemdxError::new(
            memdx::error::Error::new_cancelled_error(memdx::error::CancellationErrorKind::Timeout),
        ));
        let reason = crate::kvclient::reauth_failed(identity(), timed_out);
        assert!(
            matches!(reason, CloseReason::ReauthAborted(_)),
            "{reason:?}"
        );
        assert!(reason.is_unexpected());
        let remote = address();
        let line = disconnected(&remote, &reason, NextStep::Reconnecting);
        let ((), lines) = capture_logs(|| line.log());
        let warn_lines = at_level(&lines, "WARN");
        assert_eq!(warn_lines.len(), 1, "{lines:?}");
        assert!(
            warn_lines[0].contains(": reauthentication did not complete: "),
            "{}",
            warn_lines[0]
        );
        assert!(!warn_lines[0].contains("(TLS)"), "{}", warn_lines[0]);
        assert!(!warn_lines[0].contains("OAUTHBEARER"), "{}", warn_lines[0]);
    }

    #[test]
    fn credentials_never_appear_in_auth_lines() {
        let redaction = ScopedLogRedaction::new(false);
        let remote = address();
        let token = jwt_token();
        let token_parts: Vec<&str> = token.split('.').collect();
        let user_error = auth_failure(user_attempt(), None);
        let jwt_error = auth_failure(jwt_attempt(&token, false), None);
        let reauth = CloseReason::ReauthFailed {
            attempt: Box::new(jwt_attempt(&token, true)),
            error: Error::new_contextual_memdx_error(MemdxError::new(auth_rejected(
                OpCode::SASLAuth,
                None,
            ))),
        };

        for redact in [false, true] {
            redaction.set(redact);
            let ((), lines) = capture_logs(|| {
                for error in [&user_error, &jwt_error] {
                    ConnectFailed::from_error(endpoint(&remote), 1, error, Duration::ZERO).log();
                }
                disconnected(&remote, &reauth, NextStep::Unknown).log();
            });
            assert_eq!(at_level(&lines, "WARN").len(), 3, "{lines:?}");
            let output = lines.join("\n");
            assert!(!output.contains(PASSWORD), "{output}");
            for part in &token_parts {
                assert!(!output.contains(part), "token part {part} in {output}");
            }
            let user = if redact {
                "[<ud>app-user</ud>]"
            } else {
                "[app-user]"
            };
            assert!(output.contains(&format!("user {user}")), "{output}");
        }
    }
}
