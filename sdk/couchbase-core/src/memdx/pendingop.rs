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

use std::future::Future;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::{timeout_at, Instant};

use crate::memdx::client::{OpaqueMap, ResponseReceiver, SenderContext};
use crate::memdx::client_response::{ClientResponse, ReceivedAt};
use crate::memdx::error::CancellationErrorKind;
use crate::memdx::error::{Error, Result};
use crate::memdx::extframe::decode_res_ext_frames;
use crate::memdx::packet::ResponsePacket;
use crate::memdx::response::TryFromClientResponse;
use crate::memdx::status::Status;
use std::time::Duration;

pub struct ClientPendingOp {
    opaque: u32,
    response_receiver: ResponseReceiver,
    opaque_map: Arc<Mutex<OpaqueMap>>,

    is_persistent: bool,
    completed: AtomicBool,

    wire: WireTimes,
}

/// When a timed request went over the wire.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WireTimes {
    /// When dispatch started (before waiting for the writer), and when it was written.
    pub(crate) written: Option<(std::time::Instant, std::time::Instant)>,
    pub(crate) received: Option<ReceivedAt>,
}

impl ClientPendingOp {
    pub(crate) fn new(
        opaque: u32,
        opaque_map: Arc<Mutex<OpaqueMap>>,
        response_receiver: ResponseReceiver,
        is_persistent: bool,
    ) -> Self {
        ClientPendingOp {
            opaque,
            opaque_map,
            response_receiver,
            is_persistent,
            completed: AtomicBool::new(false),
            wire: WireTimes::default(),
        }
    }

    pub(crate) fn with_written(
        mut self,
        written: Option<(std::time::Instant, std::time::Instant)>,
    ) -> Self {
        self.wire.written = written;
        self
    }

    pub(crate) fn wire_times(&self) -> WireTimes {
        self.wire
    }

    pub async fn recv(&mut self) -> Result<ClientResponse> {
        let resp = match &mut self.response_receiver {
            ResponseReceiver::Oneshot(receiver) => match receiver {
                Some(rx) => {
                    let resp = rx.await.ok();
                    *receiver = None;
                    resp
                }
                None => None,
            },
            ResponseReceiver::Stream(rx) => rx.recv().await,
        };

        match resp {
            Some(r) => {
                if let Ok(resp) = &r {
                    self.wire.received = resp.received();
                }
                if !self.is_persistent {
                    self.completed.store(true, Ordering::SeqCst);
                }

                r
            }
            None => Err(Error::new_cancelled_error(
                CancellationErrorKind::RequestCancelled,
            )),
        }
    }

    pub async fn cancel(&mut self, e: CancellationErrorKind) -> bool {
        let context = self.cancel_op();

        if let Some(context) = context {
            let _ = context
                .sender
                .send(Err(Error::new_cancelled_error(e)))
                .await;

            true
        } else {
            false
        }
    }

    fn cancel_op(&mut self) -> Option<SenderContext> {
        if self.completed.load(Ordering::SeqCst) {
            return None;
        }

        let requests: Arc<Mutex<OpaqueMap>> = Arc::clone(&self.opaque_map);
        let mut map = requests.lock().unwrap();

        map.remove(&self.opaque)
    }
}

impl Drop for ClientPendingOp {
    fn drop(&mut self) {
        // We don't need to send a cancellation error on the sender here, we own the receiver
        // and if we've been dropped then the receiver is gone with us.
        self.cancel_op();
    }
}

pub struct StandardPendingOp<TryFromClientResponse> {
    wrapped: ClientPendingOp,
    _target: PhantomData<TryFromClientResponse>,
}

impl<T: TryFromClientResponse> StandardPendingOp<T> {
    pub(crate) fn new(op: ClientPendingOp) -> Self {
        Self {
            wrapped: op,
            _target: PhantomData,
        }
    }

    pub(crate) fn opaque(&self) -> u32 {
        self.wrapped.opaque
    }

    pub(crate) fn wire_times(&self) -> WireTimes {
        self.wrapped.wire_times()
    }
}

impl<T: TryFromClientResponse> StandardPendingOp<T> {
    pub async fn recv(&mut self) -> Result<T> {
        let resp = self.wrapped.recv().await?;

        // Response types decode the server duration only on success; keep it on errors too.
        let server_duration = error_response_server_duration(resp.packet_ref());

        T::try_from(resp).map_err(|e| match server_duration {
            Some(duration) => e.with_server_duration(duration),
            None => e,
        })
    }

    pub async fn cancel(&mut self, e: CancellationErrorKind) -> bool {
        self.wrapped.cancel(e).await
    }
}

fn error_response_server_duration(packet: &ResponsePacket) -> Option<Duration> {
    if packet.status == Status::Success {
        return None;
    }

    // A malformed frame must not hide the server's error, so it is ignored here.
    decode_res_ext_frames(packet.framing_extras.as_ref()?)
        .ok()
        .flatten()
}

pub(super) async fn run_op_future_with_deadline<F, T>(deadline: Instant, fut: F) -> Result<T>
where
    F: Future<Output = Result<StandardPendingOp<T>>>,
    T: TryFromClientResponse,
{
    let mut op = match timeout_at(deadline, fut).await {
        Ok(op) => op?,
        Err(_e) => {
            return Err(Error::new_cancelled_error(CancellationErrorKind::Timeout));
        }
    };

    match timeout_at(deadline, op.recv()).await {
        Ok(res) => res,
        Err(_e) => {
            if op.cancel(CancellationErrorKind::Timeout).await {
                return Err(Error::new_cancelled_error(CancellationErrorKind::Timeout));
            };

            op.recv().await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::time::timeout;

    use crate::memdx::client::{response_channel, SenderContext};
    use crate::memdx::error::{CancellationErrorKind, ErrorKind};
    use crate::memdx::pendingop::ClientPendingOp;

    #[tokio::test]
    async fn cancel_after_timed_out_recv() {
        let (sender, receiver) = response_channel(false);

        let opaque_map = Arc::new(Mutex::new(HashMap::new()));
        opaque_map.lock().unwrap().insert(
            1,
            SenderContext {
                sender,
                context: None,
                timed: false,
            },
        );

        let mut op = ClientPendingOp::new(1, opaque_map.clone(), receiver, false);

        // Dropping a recv future part way through must not lose the receiver.
        assert!(timeout(Duration::from_millis(10), op.recv()).await.is_err());

        assert!(op.cancel(CancellationErrorKind::Timeout).await);
        assert!(opaque_map.lock().unwrap().is_empty());

        let err = op.recv().await.unwrap_err();
        assert!(matches!(
            err.kind(),
            ErrorKind::Cancelled(CancellationErrorKind::Timeout)
        ));
    }

    use crate::memdx::client_response::ClientResponse;
    use crate::memdx::error::{Error, ServerErrorKind};
    use crate::memdx::extframe::decode_res_ext_frames;
    use crate::memdx::magic::Magic;
    use crate::memdx::opcode::OpCode;
    use crate::memdx::packet::ResponsePacket;
    use crate::memdx::pendingop::StandardPendingOp;
    use crate::memdx::response::GetResponse;
    use crate::memdx::status::Status;
    use bytes::Bytes;

    // A server duration frame: code 0, length 2, then the encoded duration.
    const SERVER_DURATION_FRAME: [u8; 3] = [0x02, 0x01, 0x00];

    async fn recv_get(status: Status, framing_extras: Option<&[u8]>) -> Error {
        let (sender, receiver) = response_channel(false);
        let op = ClientPendingOp::new(1, Arc::new(Mutex::new(HashMap::new())), receiver, false);
        let mut op = StandardPendingOp::<GetResponse>::new(op);

        let mut packet = ResponsePacket::new(Magic::ResExt, OpCode::Get, 0, status, 1);
        packet.framing_extras = framing_extras.map(Bytes::copy_from_slice);
        sender
            .send(Ok(ClientResponse::new(packet, None)))
            .await
            .unwrap();

        op.recv().await.expect_err("an error status should fail")
    }

    fn expected_duration() -> Duration {
        decode_res_ext_frames(&SERVER_DURATION_FRAME)
            .unwrap()
            .expect("the frame holds a server duration")
    }

    #[tokio::test]
    async fn error_response_keeps_server_duration() {
        let err = recv_get(Status::KeyNotFound, Some(&SERVER_DURATION_FRAME)).await;

        assert!(err.is_server_error_kind(ServerErrorKind::KeyNotFound));
        assert_eq!(err.server_duration(), Some(expected_duration()));
    }

    #[tokio::test]
    async fn invalid_args_response_keeps_server_duration() {
        // An InvalidArgs status becomes an invalid argument error with the server error as its
        // source.
        let err = recv_get(Status::InvalidArgs, Some(&SERVER_DURATION_FRAME)).await;

        assert!(matches!(err.kind(), ErrorKind::InvalidArgument { .. }));
        assert_eq!(err.server_duration(), Some(expected_duration()));
    }

    #[tokio::test]
    async fn error_response_without_frames_has_no_server_duration() {
        let err = recv_get(Status::KeyNotFound, None).await;
        assert_eq!(err.server_duration(), None);
    }

    #[tokio::test]
    async fn malformed_frame_keeps_the_server_error() {
        let err = recv_get(Status::KeyNotFound, Some(&[0x02, 0x01])).await;

        assert!(err.is_server_error_kind(ServerErrorKind::KeyNotFound));
        assert_eq!(err.server_duration(), None);
    }
}
