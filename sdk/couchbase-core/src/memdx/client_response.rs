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

use crate::memdx::client::ResponseContext;
use crate::memdx::packet::ResponsePacket;
use std::time::Instant;

#[derive(Debug)]
pub struct ClientResponse {
    packet: ResponsePacket,
    response_context: Option<ResponseContext>,
    received: Option<ReceivedAt>,
}

/// When the read loop read a response, and handed it over after any decompression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReceivedAt {
    pub(crate) read: Instant,
    pub(crate) handed_over: Instant,
}

impl ClientResponse {
    pub fn new(packet: ResponsePacket, response_context: Option<ResponseContext>) -> Self {
        Self {
            packet,
            response_context,
            received: None,
        }
    }

    pub(crate) fn with_received(mut self, received: Option<ReceivedAt>) -> Self {
        self.received = received;
        self
    }

    pub(crate) fn received(&self) -> Option<ReceivedAt> {
        self.received
    }

    pub fn packet(self) -> ResponsePacket {
        self.packet
    }

    pub(crate) fn packet_ref(&self) -> &ResponsePacket {
        &self.packet
    }

    pub fn response_context(&self) -> Option<&ResponseContext> {
        self.response_context.as_ref()
    }
}
