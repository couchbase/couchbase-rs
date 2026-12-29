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

use hmac::digest::{Digest, KeyInit};
use hmac::Mac;
use tokio::time::Instant;

use crate::memdx::auth_mechanism::AuthMechanism;
use crate::memdx::dispatcher::Dispatcher;
use crate::memdx::error::Error;
use crate::memdx::error::Result;
use crate::memdx::op_auth_saslplain::OpSASLPlainEncoder;
use crate::memdx::pendingop::{run_op_future_with_deadline, StandardPendingOp};
use crate::memdx::request::{SASLAuthRequest, SASLStepRequest};
use crate::memdx::response::SASLStepResponse;
use crate::scram::Client;

pub trait OpSASLScramEncoder: OpSASLPlainEncoder {
    fn sasl_step<D>(
        &self,
        dispatcher: &D,
        request: SASLStepRequest,
    ) -> impl std::future::Future<Output = Result<StandardPendingOp<SASLStepResponse>>>
    where
        D: Dispatcher;
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct SASLAuthScramOptions {
    auth_mechanism: AuthMechanism,
    deadline: Instant,
}

impl SASLAuthScramOptions {
    /// `auth_mechanism` must match the client's hash.
    pub fn new(auth_mechanism: AuthMechanism, deadline: Instant) -> Self {
        Self {
            auth_mechanism,
            deadline,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct OpsSASLAuthScram {}

impl OpsSASLAuthScram {
    pub async fn sasl_auth_scram<E, D, Di, H>(
        &self,
        encoder: &E,
        dispatcher: &D,
        mut client: Client<Di, H>,
        opts: SASLAuthScramOptions,
    ) -> Result<()>
    where
        E: OpSASLScramEncoder,
        D: Dispatcher,
        Di: Mac + KeyInit,
        H: Digest,
    {
        // Perform the initial SASL step
        let payload = client.step1().map_err(|e| {
            Error::new_protocol_error("failed to perform initial sasl step").with(e)
        })?;

        let req = SASLAuthRequest {
            payload,
            auth_mechanism: opts.auth_mechanism.clone(),
        };

        let resp =
            run_op_future_with_deadline(opts.deadline, encoder.sasl_auth(dispatcher, req)).await?;

        if !resp.needs_more_steps {
            return Ok(());
        }

        let payload = client
            .step2(&resp.payload)
            .map_err(|e| Error::new_protocol_error("failed to perform second sasl step").with(e))?;

        let req = SASLStepRequest {
            payload,
            auth_mechanism: opts.auth_mechanism.clone(),
        };

        let resp =
            run_op_future_with_deadline(opts.deadline, encoder.sasl_step(dispatcher, req)).await?;

        if resp.needs_more_steps {
            return Err(Error::new_protocol_error(
                "server did not accept auth when the client expected",
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;

    use super::*;
    use crate::memdx::client::{response_channel, ResponseContext};
    use crate::memdx::client_response::ClientResponse;
    use crate::memdx::connection::ConnectionType;
    use crate::memdx::dispatcher::DispatcherOptions;
    use crate::memdx::magic::Magic;
    use crate::memdx::op_auth_saslauto::Credentials;
    use crate::memdx::op_auth_saslbyname::{OpsSASLAuthByName, SASLAuthByNameOptions};
    use crate::memdx::opcode::OpCode;
    use crate::memdx::ops_core::OpsCore;
    use crate::memdx::packet::RequestPacket;
    use crate::memdx::packet::ResponsePacket;
    use crate::memdx::pendingop::ClientPendingOp;
    use crate::memdx::status::Status;
    use bytes::Bytes;
    use std::sync::Arc;

    #[derive(Default)]
    struct RecordingDispatcher {
        keys: Mutex<Vec<Vec<u8>>>,
    }

    #[async_trait]
    impl Dispatcher for RecordingDispatcher {
        fn new(_conn: ConnectionType, _opts: DispatcherOptions) -> Self {
            unimplemented!()
        }

        async fn dispatch<'a>(
            &self,
            packet: RequestPacket<'a>,
            _is_persistent: bool,
            _response_context: Option<ResponseContext>,
        ) -> Result<ClientPendingOp> {
            self.keys
                .lock()
                .unwrap()
                .push(packet.key.unwrap_or_default().to_vec());
            if packet.op_code != OpCode::SASLAuth {
                return Err(Error::new_protocol_error("not sent"));
            }
            let client_first = std::str::from_utf8(packet.value.unwrap()).unwrap();
            let nonce = client_first.split(",r=").nth(1).unwrap();
            let mut response =
                ResponsePacket::new(Magic::Res, OpCode::SASLAuth, 0, Status::AuthContinue, 1);
            response.value = Some(Bytes::from(format!("r={nonce}server,s=c2FsdA==,i=4096")));
            let (sender, receiver) = response_channel(false);
            sender
                .send(Ok(ClientResponse::new(response, None)))
                .await
                .unwrap();
            Ok(ClientPendingOp::new(1, Arc::default(), receiver, false))
        }

        async fn close(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn scram_sends_the_selected_mechanism() {
        for mechanism in [
            AuthMechanism::ScramSha1,
            AuthMechanism::ScramSha256,
            AuthMechanism::ScramSha512,
        ] {
            let dispatcher = RecordingDispatcher::default();
            let _ = OpsSASLAuthByName {}
                .sasl_auth_by_name(
                    &OpsCore {},
                    &dispatcher,
                    SASLAuthByNameOptions {
                        credentials: Credentials::UserPass {
                            username: "user".to_string(),
                            password: "pass".to_string(),
                        },
                        auth_mechanism: mechanism.clone(),
                        deadline: Instant::now() + Duration::from_secs(1),
                    },
                )
                .await;

            let expected: Vec<u8> = mechanism.into();
            assert_eq!(
                *dispatcher.keys.lock().unwrap(),
                vec![expected.clone(), expected]
            );
        }
    }
}
