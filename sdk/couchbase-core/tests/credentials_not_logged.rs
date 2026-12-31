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

// These install a global subscriber, so they live in their own test binary and run serially.

use couchbase_core::agent::Agent;
use couchbase_core::auth_mechanism::AuthMechanism;
use couchbase_core::authenticator::{Authenticator, JwtAuthenticator, PasswordAuthenticator};
use serial_test::serial;
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::common::default_agent_options::create_default_options;
use crate::common::test_config::{setup_test, TestSetupConfig};

mod common;

const WRONG_PASSWORD: &str = "wrong-password-7f3a9c";
const BOGUS_TOKEN: &str = "eyJhbGciOiJIUzI1NiJ9.bogus-claims.bogus-signature";

#[derive(Clone, Default)]
struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

impl Write for CaptureWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureWriter {
    type Writer = Self;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl CaptureWriter {
    fn take(&self) -> String {
        let bytes = std::mem::take(&mut *self.0.lock().unwrap());
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

fn capture() -> &'static CaptureWriter {
    static WRITER: OnceLock<CaptureWriter> = OnceLock::new();
    WRITER.get_or_init(|| {
        let writer = CaptureWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .finish();
        tracing::subscriber::set_global_default(subscriber)
            .expect("no other global subscriber in this test binary");
        writer
    })
}

// The agent keeps retrying for a first config, so this never completes.
async fn fail_to_connect(
    config: TestSetupConfig,
    authenticator: Authenticator,
    mechanisms: Vec<AuthMechanism>,
) -> String {
    let writer = capture();
    writer.take();

    let opts = create_default_options(config)
        .await
        .authenticator(authenticator)
        .auth_mechanisms(mechanisms);
    let _ = tokio::time::timeout(Duration::from_secs(5), Agent::new(opts)).await;

    writer.take()
}

fn assert_no_secret(logs: &str, secret: &str) {
    assert!(
        // The server answered a SASL_AUTH, so a credential was sent. Its status is left out: a
        // server without OAUTHBEARER rejects the mechanism rather than the token.
        logs.lines()
            .any(|l| l.contains("Resolving response") && l.contains("Opcode=SASL auth.")),
        "no credential was ever sent, so the test proves nothing:\n{logs}"
    );
    assert!(!logs.contains(secret), "secret found in logs:\n{logs}");
    let bytes = format!("{:?}", secret.as_bytes());
    let bytes = bytes.trim_start_matches('[').trim_end_matches(']');
    assert!(!logs.contains(bytes), "secret bytes found in logs:\n{logs}");
    // SCRAM never sends the password, so the checks above can't see its proof.
    assert!(
        !logs.contains("payload: [") && !logs.contains("payload: b\""),
        "SASL payload found in logs:\n{logs}"
    );
    assert!(
        !logs
            .lines()
            .any(|l| (l.contains("SASLAuth") || l.contains("SASLStep"))
                && (l.contains("value: Some([") || l.contains("value: Some(b\""))),
        "SASL packet value found in logs:\n{logs}"
    );
}

#[serial]
#[test]
fn wrong_password_is_not_logged() {
    setup_test(async |config| {
        let username = config.username.clone();
        let logs = fail_to_connect(
            config,
            Authenticator::PasswordAuthenticator(PasswordAuthenticator {
                username,
                password: WRONG_PASSWORD.to_string(),
            }),
            vec![],
        )
        .await;

        assert_no_secret(&logs, WRONG_PASSWORD);
    });
}

#[serial]
#[test]
fn scram_proof_is_not_logged() {
    setup_test(async |config| {
        let username = config.username.clone();
        let logs = fail_to_connect(
            config,
            Authenticator::PasswordAuthenticator(PasswordAuthenticator {
                username,
                password: WRONG_PASSWORD.to_string(),
            }),
            vec![AuthMechanism::ScramSha512],
        )
        .await;

        assert!(
            logs.lines()
                .any(|l| l.contains("Resolving response") && l.contains("Opcode=SASL step.")),
            "no SCRAM proof was ever sent:\n{logs}"
        );
        assert_no_secret(&logs, WRONG_PASSWORD);
    });
}

#[serial]
#[test]
fn rejected_jwt_is_not_logged() {
    setup_test(async |config| {
        let logs = fail_to_connect(
            config,
            Authenticator::JwtAuthenticator(JwtAuthenticator {
                token: BOGUS_TOKEN.to_string(),
            }),
            vec![],
        )
        .await;

        assert_no_secret(&logs, BOGUS_TOKEN);
        assert!(!logs.contains("bogus-signature"), "{logs}");
    });
}
