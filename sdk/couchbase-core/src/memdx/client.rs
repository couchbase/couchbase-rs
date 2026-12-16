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
use std::sync::{Arc, OnceLock};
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

use crate::memdx::client_response::{ClientResponse, ReceivedAt};
use crate::memdx::codec::KeyValueCodec;
use crate::memdx::connection::{ConnectionType, Stream};
use crate::memdx::datatype::DataTypeFlag;
use crate::memdx::dispatcher::{
    Dispatcher, DispatcherOptions, OnReadLoopCloseHandler, OrphanResponseHandler,
    ReadLoopCloseReason, ReadLoopClosed, UnsolicitedPacketHandler,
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
use crate::stats::StatsCollector;
use std::time::Instant;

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
    /// Whether the read loop timestamps the response.
    pub timed: bool,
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
    pub close_state: Arc<CloseState>,
}

/// How the connection ended. Each value is set once, by the read loop or `close`, whichever is
/// first.
#[derive(Debug, Default)]
struct CloseState {
    reason: OnceLock<ReadLoopCloseReason>,
    in_flight: OnceLock<usize>,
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
    close_state: Arc<CloseState>,

    stats: Arc<StatsCollector>,
}

impl Client {
    /// As if each caller's future dropped just after the read loop took its entry. Returns the
    /// original senders, so the callers keep waiting until they are dropped.
    #[cfg(test)]
    pub(crate) fn abandon_pending_responses(&self) -> Vec<ResponseSender> {
        self.opaque_map
            .lock()
            .unwrap()
            .values_mut()
            .map(|context| {
                let (sender, _) = oneshot::channel();
                std::mem::replace(&mut context.sender, ResponseSender::Oneshot(sender))
            })
            .collect()
    }

    fn register_handler(&self, response_context: SenderContext) -> u32 {
        let mut map = self.opaque_map.lock().unwrap();

        let opaque = self.current_opaque.fetch_add(1, Ordering::SeqCst);

        map.insert(opaque, response_context);

        opaque
    }

    async fn drain_opaque_map(
        opaque_map: Arc<std::sync::Mutex<OpaqueMap>>,
        close_state: &CloseState,
    ) {
        let mut senders = vec![];
        {
            let mut guard = opaque_map.lock().unwrap();
            guard.drain().for_each(|(_, v)| {
                senders.push(v);
            });
            // Under the lock, so a second drain, which finds the map empty, cannot record 0 first.
            close_state.in_flight.get_or_init(|| senders.len());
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
        opts: ReadLoopOptions,
        stream: FramedRead<ReadHalf<Box<dyn Stream>>, KeyValueCodec>,
        opaque_map: Arc<std::sync::Mutex<OpaqueMap>>,
        reason: ReadLoopCloseReason,
    ) {
        drop(stream);

        let graceful = opts.closed.load(Ordering::SeqCst) || opts.on_close_cancel.is_cancelled();
        let reason = if graceful {
            ReadLoopCloseReason::Local
        } else {
            reason
        };
        // Set before draining, so a request failing as closed in flight can find the reason.
        let reason = opts.close_state.reason.get_or_init(|| reason).clone();

        Self::drain_opaque_map(opaque_map, &opts.close_state).await;

        let closed = ReadLoopClosed {
            reason,
            in_flight: opts
                .close_state
                .in_flight
                .get()
                .copied()
                .unwrap_or_default(),
        };

        let client_id = &opts.client_id;
        // If the client is being shut down, the receiver may have already been dropped
        // (e.g. the owning kvclient is tearing down too), which is expected and not an error.
        if opts.on_read_close_handler.send(closed).is_err() && !graceful {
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
                    Self::on_read_loop_close(opts, stream, opaque_map, ReadLoopCloseReason::Local).await;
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
                                        let read_at = context.timed.then(Instant::now);
                                        let mut decompressed = false;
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
                                                decompressed = true;
                                            }
                                        }

                                        // Persistent ops can receive further responses, so must stay registered.
                                        if let ResponseSender::Stream(sender) = &context.sender {
                                            let mut map = requests.lock().unwrap();
                                            map.insert(opaque, SenderContext {
                                                sender: ResponseSender::Stream(sender.clone()),
                                                context: context.context.clone(),
                                                timed: context.timed,
                                            });
                                        }

                                        // Without decompression, the clock is read once.
                                        let received = read_at.map(|read| ReceivedAt {
                                            read,
                                            handed_over: if decompressed { Instant::now() } else { read },
                                        });
                                        let resp = ClientResponse::new(packet, context.context)
                                            .with_received(received);
                                        if context.sender.send(Ok(resp)).await.is_err() {
                                            // A persistent op re-registered above would otherwise stay registered.
                                            requests.lock().unwrap().remove(&opaque);
                                            debug!("Response for opaque {} arrived after its caller stopped waiting", not_sensitive(&opaque));
                                        }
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
                                    debug!("{} failed to read frame {}", opts.client_id, user_data(&e));
                                    Self::on_read_loop_close(opts, stream, opaque_map, ReadLoopCloseReason::Error(Arc::new(e))).await;
                                    return;
                                }
                            }
                        }
                        None => {
                            Self::on_read_loop_close(opts, stream, opaque_map, ReadLoopCloseReason::RemoteClosed).await;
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
        let close_state = Arc::new(CloseState::default());
        let read_close_state = Arc::clone(&close_state);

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
                    close_state: read_close_state,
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
            close_state,

            stats: opts.stats,
        }
    }

    async fn dispatch<'a>(
        &self,
        mut packet: RequestPacket<'a>,
        is_persistent: bool,
        response_context: Option<ResponseContext>,
    ) -> error::Result<ClientPendingOp> {
        let (response_tx, response_rx) = response_channel(is_persistent);
        let timed = self.stats.is_enabled();

        let opaque = self.register_handler(SenderContext {
            sender: response_tx,
            context: response_context,
            timed,
        });
        packet.opaque = Some(opaque);
        let op_code = packet.op_code;

        // Create a guard that will remove the opaque entry from the map if the future is
        // dropped before we successfully construct a ClientPendingOp (which takes over
        // cleanup responsibility via its own Drop impl).
        let mut opaque_guard = DispatchOpaqueGuard::new(opaque, self.opaque_map.clone());

        trace!(
            "Writing request on {}. Opcode={}. Opaque={}",
            &self.client_id,
            packet.op_code,
            opaque,
        );

        // Waiting for the writer and writing: the `out` phase.
        let _write_buf = self.stats.write_buf(packet.encoded_len());
        let started = timed.then(Instant::now);
        let mut writer = self.writer.lock().await;
        match writer.send(packet).await {
            Ok(_) => {
                let written = started.map(|started| (started, Instant::now()));
                // Disarm the guard — the ClientPendingOp now owns cleanup responsibility.
                opaque_guard.disarm();
                Ok(ClientPendingOp::new(
                    opaque,
                    self.opaque_map.clone(),
                    response_rx,
                    is_persistent,
                )
                .with_written(written))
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

        debug!("Closing client {}", self.client_id);

        let mut close_err = None;
        let mut writer = self.writer.lock().await;
        match writer.close().await {
            Ok(_) => {}
            Err(e) => {
                close_err = Some(e);
            }
        };

        Self::drain_opaque_map(self.opaque_map.clone(), &self.close_state).await;

        if let Some(e) = close_err {
            return Err(Error::new_close_error(e.to_string(), Box::new(e)));
        }

        Ok(())
    }

    fn read_loop_close_reason(&self) -> Option<ReadLoopCloseReason> {
        self.close_state.reason.get().cloned()
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        debug!("Dropping client {}", self.client_id);
    }
}
