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

//! Client and connection IDs sent in KV HELLO (SDK-RFC 35).
//!
//! The HELLO key is `{"a":"<user agent>","i":"<instance id>/<connection id>"}`, each ID a random
//! `u64` as 16 uppercase hex characters. The server logs `i` verbatim, so SDK log lines carrying
//! it can be matched to the server's.

use std::fmt::{Debug, Display, Formatter};

pub(crate) const MAX_HELLO_USER_AGENT_LEN: usize = 200;

/// Identifies one SDK instance (one `Cluster` in the `couchbase` crate): the first half of each
/// KV connection ID.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstanceId(u64);

impl InstanceId {
    pub fn new_random() -> Self {
        Self(rand::random())
    }
}

impl Display for InstanceId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016X}", self.0)
    }
}

impl Debug for InstanceId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

pub(crate) fn new_connection_id() -> String {
    format!("{:016X}", rand::random::<u64>())
}

pub(crate) fn hello_connection_id(instance_id: InstanceId, connection_id: &str) -> String {
    format!("{instance_id}/{connection_id}")
}

/// Truncated on a character boundary.
pub(crate) fn short_user_agent(user_agent: &str) -> &str {
    if user_agent.len() <= MAX_HELLO_USER_AGENT_LEN {
        return user_agent;
    }

    let mut end = MAX_HELLO_USER_AGENT_LEN;
    while !user_agent.is_char_boundary(end) {
        end -= 1;
    }
    &user_agent[..end]
}

pub(crate) fn hello_key(user_agent: &str, connection_id: &str) -> Vec<u8> {
    // Serialising two strings cannot fail.
    serde_json::to_vec(&serde_json::json!({
        "a": short_user_agent(user_agent),
        "i": connection_id,
    }))
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_id(s: &str) -> bool {
        s.len() == 16
            && s.chars()
                .all(|c| c.is_ascii_digit() || ('A'..='F').contains(&c))
    }

    #[test]
    fn instance_id_is_16_uppercase_hex() {
        assert_eq!(InstanceId(0xF0C1A2B3C4D).to_string(), "00000F0C1A2B3C4D");
        assert_eq!(format!("{:?}", InstanceId(0xab)), "00000000000000AB");
        assert!(is_id(&InstanceId::new_random().to_string()));
    }

    #[test]
    fn connection_ids_are_16_uppercase_hex_and_distinct() {
        let a = new_connection_id();
        let b = new_connection_id();
        assert!(is_id(&a), "{a}");
        assert!(is_id(&b), "{b}");
        assert_ne!(a, b);
    }

    #[test]
    fn hello_connection_id_joins_with_slash() {
        assert_eq!(
            hello_connection_id(InstanceId(0xF0C1A2B3C4D), "000000000000A4F2"),
            "00000F0C1A2B3C4D/000000000000A4F2"
        );
    }

    #[test]
    fn hello_key_is_compact_json() {
        let key = hello_key(
            "rust/1.0.0 (macos aarch64)",
            "00000F0C1A2B3C4D/000000000000A4F2",
        );
        assert_eq!(
            std::str::from_utf8(&key).unwrap(),
            r#"{"a":"rust/1.0.0 (macos aarch64)","i":"00000F0C1A2B3C4D/000000000000A4F2"}"#
        );
    }

    #[test]
    fn hello_key_escapes_and_truncates_user_agent() {
        let ua = format!("rust \"quoted\" {}", "x".repeat(300));
        let key = hello_key(&ua, "A/B");
        let v: serde_json::Value = serde_json::from_slice(&key).unwrap();
        let a = v["a"].as_str().unwrap();
        assert_eq!(a.len(), MAX_HELLO_USER_AGENT_LEN);
        assert!(a.starts_with("rust \"quoted\" "));
        assert_eq!(v["i"], "A/B");
    }

    #[test]
    fn short_user_agent_keeps_char_boundaries() {
        let ua = "é".repeat(150); // 300 bytes
        let short = short_user_agent(&ua);
        assert!(short.len() <= MAX_HELLO_USER_AGENT_LEN);
        assert_eq!(short.len(), 200);
        assert_eq!(short_user_agent("short"), "short");
    }
}
