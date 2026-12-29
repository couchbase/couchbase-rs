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

use std::fmt::{Debug, Display, Formatter};

pub(crate) const MAX_HELLO_USER_AGENT_LEN: usize = 200;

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
    serde_json::to_vec(&serde_json::json!({
        "a": short_user_agent(user_agent),
        "i": connection_id,
    }))
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hello_key_truncates_the_user_agent_on_a_char_boundary() {
        let key = hello_key(
            "rust/1.0.0 (macos aarch64)",
            "00000F0C1A2B3C4D/000000000000A4F2",
        );
        assert_eq!(
            std::str::from_utf8(&key).unwrap(),
            r#"{"a":"rust/1.0.0 (macos aarch64)","i":"00000F0C1A2B3C4D/000000000000A4F2"}"#
        );

        let key = hello_key(&format!("x{}", "é".repeat(150)), "A/B");
        let v: serde_json::Value = serde_json::from_slice(&key).unwrap();
        assert_eq!(v["a"].as_str().unwrap().len(), MAX_HELLO_USER_AGENT_LEN - 1);
    }
}
