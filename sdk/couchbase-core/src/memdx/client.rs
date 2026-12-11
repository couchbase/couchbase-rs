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

use crate::log_redaction::{not_sensitive, user_data};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{SinkExt, TryFutureExt};
use snap::raw::Decoder;
use std::backtrace::Backtrace;
use std::cell::RefCell;
use std::collections::HashMap;
use std::io::empty;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::thread::spawn;
use std::{env, mem};
use tokio::io::{AsyncRead, AsyncWrite, Join, ReadHalf, WriteHalf};
use tokio::select;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::mpsc::{Receiver, Sender, UnboundedReceiver, UnboundedSender};
use tokio::sync::{mpsc, oneshot, Mutex, MutexGuard, RwLock};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_util::codec::{FramedRead, FramedWrite};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{debug, error, info, trace, warn};
use uuid::Uuid;

use crate::memdx::client_response::ClientResponse;
use crate::memdx::codec::KeyValueCodec;
use crate::memdx::connection::{ConnectionType, Stream};
use crate::memdx::datatype::DataTypeFlag;
use crate::memdx::dispatcher::{
    Dispatcher, DispatcherOptions, OnReadLoopCloseHandler, OrphanResponseHandler,
    UnsolicitedPacketHandler,
};
use crate::memdx::error;
use crate::memdx::error::{CancellationErrorKind, Error};
use crate::memdx::hello_feature::HelloFeature::DataType;
use crate::memdx::magic::Magic;
use crate::memdx::opcode::OpCode;
use crate::memdx::packet::{RequestPacket, ResponsePacket};
use crate::memdx::pendingop::ClientPendingOp;
use crate::memdx::subdoc::SubdocRequestInfo;
use crate::orphan_reporter::OrphanContext;

pub(crate) type OpaqueMap = HashMap<u32, SenderContext>;

#[derive(Debug)]
pub(crate) enum ResponseSender {
    // Used by ops which only ever receive a single response.
    Oneshot(oneshot::Sender<error::Result<ClientResponse>>),
    // Used by persistent ops, which can receive many responses.
    Stream(Sender<error::Result<ClientResponse>>),
}

impl ResponseSender {
    /// Sends the response, failing if the receiver has been dropped.
    pub async fn send(self, resp: error::Result<ClientResponse>) -> std::result::Result<(), ()> {
        match self {
            ResponseSender::Oneshot(sender) => sender.send(resp).map_err(|_| ()),
            ResponseSender::Stream(sender) => sender.send(resp).await.map_err(|_| ()),
        }
    }
}

#[derive(Debug)]
pub(crate) enum ResponseReceiver {
    // A oneshot receiver is consumed once it resolves, at which point this becomes None.
    Oneshot(Option<oneshot::Receiver<error::Result<ClientResponse>>>),
    Stream(Receiver<error::Result<ClientResponse>>),
}

pub(crate) fn response_channel(is_persistent: bool) -> (ResponseSender, ResponseReceiver) {
    if is_persistent {
        let (tx, rx) = mpsc::channel(1);
        (ResponseSender::Stream(tx), ResponseReceiver::Stream(rx))
    } else {
        let (tx, rx) = oneshot::channel();
        (
            ResponseSender::Oneshot(tx),
            ResponseReceiver::Oneshot(Some(rx)),
        )
    }
}

#[derive(Debug, Clone)]
pub struct ResponseContext {
    pub cas: Option<u64>,
    pub subdoc_info: Option<SubdocRequestInfo>,
    pub scope_name: Option<String>,
    pub collection_name: Option<String>,
}

#[derive(Debug)]
pub(crate) struct SenderContext {
    pub sender: ResponseSender,
    pub context: Option<ResponseContext>,
}

struct ReadLoopOptions {
    pub client_id: String,
    pub unsolicited_packet_handler: UnsolicitedPacketHandler,
    pub orphan_handler: Option<OrphanResponseHandler>,
    pub on_read_close_handler: OnReadLoopCloseHandler,
    pub on_close_cancel: CancellationToken,
    pub disable_decompression: bool,
    pub local_addr: SocketAddr,
    pub peer_addr: SocketAddr,
    pub closed: Arc<AtomicBool>,
    pub read_loop_closed: Arc<AtomicBool>,
}

#[derive(Debug)]
struct ClientReadHandle {
    read_handle: JoinHandle<()>,
}

impl ClientReadHandle {
    pub async fn await_completion(&mut self) {
        (&mut self.read_handle).await.unwrap_or_default()
    }
}

#[derive(Debug)]
pub struct Client {
    current_opaque: AtomicU32,
    opaque_map: Arc<std::sync::Mutex<OpaqueMap>>,

    client_id: String,

    writer: Mutex<FramedWrite<WriteHalf<Box<dyn Stream>>, KeyValueCodec>>,
    on_close_cancel: DropGuard,

    local_addr: SocketAddr,
    peer_addr: SocketAddr,

    closed: Arc<AtomicBool>,
    // Set once the read loop has exited, before the opaque map is drained. Any op registered
    // after that point would never be resolved, so dispatch checks this flag and fails fast.
    read_loop_closed: Arc<AtomicBool>,
}

impl Client {
    fn register_handler(&self, response_context: SenderContext) -> u32 {
        let mut map = self.opaque_map.lock().unwrap();

        let opaque = self.current_opaque.fetch_add(1, Ordering::SeqCst);

        map.insert(opaque, response_context);

        opaque
    }

    async fn drain_opaque_map(opaque_map: Arc<std::sync::Mutex<OpaqueMap>>) {
        let mut senders = vec![];
        {
            let mut guard = opaque_map.lock().unwrap();
            guard.drain().for_each(|(_, v)| {
                senders.push(v);
            });
        }

        for sender in senders {
            sender
                .sender
                .send(Err(Error::new_cancelled_error(
                    CancellationErrorKind::ClosedInFlight,
                )))
                .await
                .unwrap_or_default();
        }
    }

    async fn on_read_loop_close(
        client_id: &str,
        stream: FramedRead<ReadHalf<Box<dyn Stream>>, KeyValueCodec>,
        opaque_map: Arc<std::sync::Mutex<OpaqueMap>>,
        read_loop_closed: Arc<AtomicBool>,
        on_read_loop_close: OnReadLoopCloseHandler,
        graceful: bool,
    ) {
        drop(stream);

        // This must be set before draining: dispatch registers its handler and then checks this
        // flag, so every op is either drained here or rejected by dispatch.
        read_loop_closed.store(true, Ordering::SeqCst);
        Self::drain_opaque_map(opaque_map).await;

        // If the client is being shut down, the receiver may have already been dropped
        // (e.g. the owning kvclient is tearing down too), which is expected and not an error.
        if on_read_loop_close.send(()).is_err() && !graceful {
            warn!("{} failed to notify read loop closure", &client_id);
        }

        debug!("{client_id} read loop shut down");
    }

    async fn read_loop(
        mut stream: FramedRead<ReadHalf<Box<dyn Stream>>, KeyValueCodec>,
        opaque_map: Arc<std::sync::Mutex<OpaqueMap>>,
        mut opts: ReadLoopOptions,
    ) {
        loop {
            select! {
                (_) = opts.on_close_cancel.cancelled() => {
                    Self::on_read_loop_close(&opts.client_id, stream, opaque_map, opts.read_loop_closed, opts.on_read_close_handler, true).await;
                    return;
                },
                (next) = stream.next() => {
                    match next {
                        Some(input) => {
                            match input {
                                Ok(mut packet) => {
                                    if packet.magic == Magic::ServerReq {

                                        trace!(
                                            "Handling server request on {}. Opcode={}",
                                            opts.client_id,
                                            packet.op_code,
                                        );

                                        (opts.unsolicited_packet_handler)(packet).await;
                                        continue;
                                    }

                                    trace!(
                                        "Resolving response on {}. Opcode={}. Opaque={}. Status={}",
                                        opts.client_id,
                                        packet.op_code,
                                        packet.opaque,
                                        packet.status,
                                    );

                                    let opaque = packet.opaque;

                                    let requests: Arc<std::sync::Mutex<OpaqueMap>> = Arc::clone(&opaque_map);
                                    let context = {
                                        let mut map = requests.lock().unwrap();
                                        map.remove(&opaque)
                                    };

                                    if let Some(context) = context {
                                        if let Some(value) = &packet.value {
                                            if !opts.disable_decompression && (packet.datatype & u8::from(DataTypeFlag::Compressed) != 0) {
                                                let mut decoder = Decoder::new();
                                                let new_value = match decoder
                                                    .decompress_vec(value)
                                                     {
                                                        Ok(v) => v,
                                                        Err(e) => {
                                                            if context.sender.send(Err(Error::new_decompression_error().with(e))).await.is_err() {
                                                                debug!("Sending response to caller failed: receiver dropped");
                                                            };
                                                         continue;
                                                        }
                                                    };

                                                packet.datatype &= !u8::from(DataTypeFlag::Compressed);
                                                packet.value = Some(Bytes::from(new_value));
                                            }
                                        }

                                        // Persistent ops can receive further responses, so must stay registered.
                                        if let ResponseSender::Stream(sender) = &context.sender {
                                            let mut map = requests.lock().unwrap();
                                            map.insert(opaque, SenderContext {
                                                sender: ResponseSender::Stream(sender.clone()),
                                                context: context.context.clone(),
                                            });
                                        }

                                        let resp = ClientResponse::new(packet, context.context);
                                        match context.sender.send(Ok(resp)).await {
                                            Ok(_) => {}
                                            Err(_) => {
                                                debug!("Sending response to caller failed: receiver dropped");
                                                let graceful = opts.closed.load(Ordering::SeqCst) || opts.on_close_cancel.is_cancelled();
                                                Self::on_read_loop_close(&opts.client_id, stream, opaque_map, opts.read_loop_closed, opts.on_read_close_handler, graceful).await;
                                                return;
                                            }
                                        };
                                    } else if let Some(ref orphan_handler) = opts.orphan_handler {
                                        orphan_handler(
                                            packet,
                                            OrphanContext {
                                                client_id: opts.client_id.clone(),
                                                local_addr: opts.local_addr,
                                                peer_addr: opts.peer_addr,
                                            },
                                        );
                                    }
                                    drop(requests);
                                }
                                Err(e) => {
                                    warn!("{} failed to read frame {}", opts.client_id, user_data(&e));
                                    let graceful = opts.closed.load(Ordering::SeqCst) || opts.on_close_cancel.is_cancelled();
                                    Self::on_read_loop_close(&opts.client_id, stream, opaque_map, opts.read_loop_closed, opts.on_read_close_handler, graceful).await;
                                    return;
                                }
                            }
                        }
                        None => {
                            let graceful = opts.closed.load(Ordering::SeqCst) || opts.on_close_cancel.is_cancelled();
                            Self::on_read_loop_close(&opts.client_id, stream, opaque_map, opts.read_loop_closed, opts.on_read_close_handler, graceful).await;
                            return;
                        }
                    }
                }
            }
        }
    }

    fn split_stream<StreamType: AsyncRead + AsyncWrite + Send + Unpin>(
        stream: StreamType,
    ) -> (ReadHalf<StreamType>, WriteHalf<StreamType>) {
        tokio::io::split(stream)
    }
}

/// A guard that removes an opaque entry from the map when dropped, unless disarmed.
/// This prevents opaque map leaks if the dispatch future is cancelled/dropped at an
/// `.await` point before a `ClientPendingOp` is created to take over cleanup.
struct DispatchOpaqueGuard {
    opaque: u32,
    opaque_map: Option<Arc<std::sync::Mutex<OpaqueMap>>>,
}

impl DispatchOpaqueGuard {
    fn new(opaque: u32, opaque_map: Arc<std::sync::Mutex<OpaqueMap>>) -> Self {
        Self {
            opaque,
            opaque_map: Some(opaque_map),
        }
    }

    /// Disarm the guard so that dropping it will not remove the opaque entry.
    fn disarm(&mut self) {
        self.opaque_map = None;
    }
}

impl Drop for DispatchOpaqueGuard {
    fn drop(&mut self) {
        if let Some(opaque_map) = self.opaque_map.take() {
            let mut map = opaque_map.lock().unwrap();
            map.remove(&self.opaque);
        }
    }
}

#[async_trait]
impl Dispatcher for Client {
    fn new(conn: ConnectionType, opts: DispatcherOptions) -> Self {
        let local_addr = *conn.local_addr();
        let peer_addr = *conn.peer_addr();

        let (r, w) = tokio::io::split(conn.into_inner());

        let codec = KeyValueCodec::default();
        let reader = FramedRead::new(r, codec);
        let writer = FramedWrite::new(w, codec);

        let cancel_token = CancellationToken::new();
        let cancel_child = cancel_token.child_token();
        let cancel_guard = cancel_token.drop_guard();

        let opaque_map = Arc::new(std::sync::Mutex::new(OpaqueMap::default()));

        let read_opaque_map = Arc::clone(&opaque_map);
        let read_uuid = opts.id.clone();

        let closed = Arc::new(AtomicBool::new(false));
        let read_closed = Arc::clone(&closed);

        let read_loop_closed = Arc::new(AtomicBool::new(false));
        let read_read_loop_closed = Arc::clone(&read_loop_closed);

        tokio::spawn(async move {
            Client::read_loop(
                reader,
                read_opaque_map,
                ReadLoopOptions {
                    client_id: read_uuid,
                    unsolicited_packet_handler: opts.unsolicited_packet_handler,
                    orphan_handler: opts.orphan_handler,
                    on_read_close_handler: opts.on_read_close_tx,
                    on_close_cancel: cancel_child,
                    disable_decompression: opts.disable_decompression,
                    local_addr,
                    peer_addr,
                    closed: read_closed,
                    read_loop_closed: read_read_loop_closed,
                },
            )
            .await;
        });

        Self {
            current_opaque: AtomicU32::new(1),
            opaque_map,
            client_id: opts.id,

            on_close_cancel: cancel_guard,

            writer: Mutex::new(writer),

            local_addr,
            peer_addr,

            closed,
            read_loop_closed,
        }
    }

    async fn dispatch<'a>(
        &self,
        mut packet: RequestPacket<'a>,
        is_persistent: bool,
        response_context: Option<ResponseContext>,
    ) -> error::Result<ClientPendingOp> {
        let (response_tx, response_rx) = response_channel(is_persistent);

        let opaque = self.register_handler(SenderContext {
            sender: response_tx,
            context: response_context,
        });
        packet.opaque = Some(opaque);
        let op_code = packet.op_code;

        // Create a guard that will remove the opaque entry from the map if the future is
        // dropped before we successfully construct a ClientPendingOp (which takes over
        // cleanup responsibility via its own Drop impl).
        let mut opaque_guard = DispatchOpaqueGuard::new(opaque, self.opaque_map.clone());

        // If the connection has already been closed then the opaque map has been (or is being)
        // drained, and nothing would ever resolve this op. A write could still succeed (e.g. when
        // the peer has only half-closed the socket), so we must not rely on it failing.
        // This check must come after register_handler, see on_read_loop_close.
        if self.read_loop_closed.load(Ordering::SeqCst) || self.closed.load(Ordering::SeqCst) {
            debug!(
                "{} not writing packet {} {}: connection closed",
                self.client_id, opaque, op_code
            );

            // opaque_guard will remove the entry from the opaque map when dropped.
            return Err(Error::new_dispatch_error(
                opaque,
                op_code,
                Box::new(Error::new_message_error("connection closed")),
            ));
        }

        trace!(
            "Writing request on {}. Opcode={}. Opaque={}",
            &self.client_id,
            packet.op_code,
            opaque,
        );

        let mut writer = self.writer.lock().await;
        match writer.send(packet).await {
            Ok(_) => {
                // Disarm the guard — the ClientPendingOp now owns cleanup responsibility.
                opaque_guard.disarm();
                Ok(ClientPendingOp::new(
                    opaque,
                    self.opaque_map.clone(),
                    response_rx,
                    is_persistent,
                ))
            }
            Err(e) => {
                debug!(
                    "{} failed to write packet {} {} {}",
                    self.client_id,
                    opaque,
                    op_code,
                    user_data(&e)
                );

                // opaque_guard will remove the entry from the opaque map when dropped.

                Err(Error::new_dispatch_error(opaque, op_code, Box::new(e)))
            }
        }
    }

    async fn close(&self) -> error::Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }

        info!("Closing client {}", self.client_id);

        let mut close_err = None;
        let mut writer = self.writer.lock().await;
        match writer.close().await {
            Ok(_) => {}
            Err(e) => {
                close_err = Some(e);
            }
        };

        Self::drain_opaque_map(self.opaque_map.clone()).await;

        if let Some(e) = close_err {
            return Err(Error::new_close_error(e.to_string(), Box::new(e)));
        }

        Ok(())
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        info!("Dropping client {}", self.client_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address::Address;
    use crate::memdx::auth_mechanism::AuthMechanism;
    use crate::memdx::connection::{ConnectOptions, TcpConnection};
    use crate::memdx::op_auth_saslauto::{Credentials, SASLAuthAutoOptions};
    use crate::memdx::op_bootstrap::{BootstrapOptions, OpBootstrap};
    use crate::memdx::ops_core::OpsCore;
    use crate::memdx::request::{GetErrorMapRequest, HelloRequest};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::{timeout, Instant};

    #[derive(Clone, Copy)]
    enum PeerBehaviour {
        // Closes its write half (sends FIN) but keeps the socket open and keeps reading,
        // so writes from the client keep succeeding. This is what a proxy that turns a
        // RST into a FIN looks like to the client.
        HalfClose,
        // Reads everything and never responds.
        Silent,
    }

    async fn start_peer(behaviour: PeerBehaviour) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            if let PeerBehaviour::HalfClose = behaviour {
                sock.shutdown().await.unwrap();
            }

            let mut buf = [0u8; 1024];
            while let Ok(n) = sock.read(&mut buf).await {
                if n == 0 {
                    break;
                }
            }
        });

        port
    }

    async fn connect(port: u16) -> (Client, oneshot::Receiver<()>) {
        let conn = TcpConnection::connect(
            Address {
                host: "127.0.0.1".to_string(),
                port,
            },
            ConnectOptions {
                deadline: Instant::now() + Duration::from_secs(5),
                tcp_keep_alive_time: Duration::from_secs(60),
            },
        )
        .await
        .unwrap();

        let (close_tx, close_rx) = oneshot::channel();
        let client = Client::new(
            ConnectionType::Tcp(conn),
            DispatcherOptions {
                unsolicited_packet_handler: Arc::new(|_| Box::pin(async {})),
                orphan_handler: None,
                on_read_close_tx: close_tx,
                disable_decompression: false,
                id: Uuid::new_v4().to_string(),
            },
        );

        (client, close_rx)
    }

    fn bootstrap_opts(deadline: Instant) -> BootstrapOptions {
        BootstrapOptions {
            hello: Some(HelloRequest {
                client_name: b"test".to_vec(),
                requested_features: vec![],
            }),
            get_error_map: Some(GetErrorMapRequest { version: 2 }),
            auth: Some(SASLAuthAutoOptions {
                credentials: Credentials::UserPass {
                    username: "user".to_string(),
                    password: "pass".to_string(),
                },
                enabled_mechs: vec![AuthMechanism::ScramSha512],
            }),
            select_bucket: None,
            deadline,
            get_cluster_config: None,
        }
    }

    #[tokio::test]
    async fn dispatch_after_read_loop_closed_fails_fast() {
        let port = start_peer(PeerBehaviour::HalfClose).await;
        let (client, close_rx) = connect(port).await;

        timeout(Duration::from_secs(5), close_rx)
            .await
            .expect("read loop should close after peer FIN")
            .unwrap();

        let res = timeout(
            Duration::from_secs(5),
            client.dispatch(RequestPacket::new(Magic::Req, OpCode::Noop, 0), false, None),
        )
        .await
        .expect("dispatch should not block");

        let Err(err) = res else {
            panic!("dispatch on a closed client must fail");
        };
        assert!(err.is_dispatch_error(), "unexpected error: {err}");
        assert!(
            client.opaque_map.lock().unwrap().is_empty(),
            "rejected op must not leak its opaque map entry"
        );
    }

    #[tokio::test]
    async fn bootstrap_against_half_closed_peer_fails_before_deadline() {
        let port = start_peer(PeerBehaviour::HalfClose).await;
        let (client, _close_rx) = connect(port).await;

        let deadline = Instant::now() + Duration::from_secs(2);
        let res = timeout(
            Duration::from_secs(10),
            OpBootstrap::bootstrap(OpsCore {}, &client, bootstrap_opts(deadline)),
        )
        .await
        .expect("bootstrap must not hang on a half-closed connection");

        assert!(res.is_err());
    }

    #[tokio::test]
    async fn sasl_list_mechs_respects_bootstrap_deadline() {
        let port = start_peer(PeerBehaviour::Silent).await;
        let (client, _close_rx) = connect(port).await;

        let mut opts = bootstrap_opts(Instant::now() + Duration::from_millis(500));
        opts.hello = None;
        opts.get_error_map = None;

        let res = timeout(
            Duration::from_secs(10),
            OpBootstrap::bootstrap(OpsCore {}, &client, opts),
        )
        .await
        .expect("SASL list mechs must be bound by the bootstrap deadline");

        let Err(err) = res else {
            panic!("bootstrap against a silent peer must fail");
        };
        assert!(err.is_cancellation_error(), "unexpected error: {err}");
    }
}
