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

use base64::engine::general_purpose;
use base64::Engine;
use hmac::digest::KeyInit;
use hmac::Mac;
use rand::Rng;
use sha2::Digest;
use std::error::Error;
use std::marker::PhantomData;
use std::str;
use std::{fmt, vec};

pub struct Client<D: Mac + KeyInit, H: Digest> {
    user: String,
    pass: String,
    client_nonce: Vec<u8>,
    server_nonce: Vec<u8>,
    salted_pass: Vec<u8>,
    auth_msg: Vec<u8>,
    hasher: PhantomData<H>,
    phantom: PhantomData<D>,
}

impl<D, H> Client<D, H>
where
    D: Mac + KeyInit,
    H: Digest,
{
    pub fn new(user: String, pass: String, client_nonce: impl Into<Option<Vec<u8>>>) -> Self {
        Client {
            user,
            pass,
            client_nonce: client_nonce.into().unwrap_or_default(),
            server_nonce: vec![],
            salted_pass: vec![],
            auth_msg: vec![],
            phantom: PhantomData,
            hasher: PhantomData,
        }
    }

    pub fn step1(&mut self) -> Result<Vec<u8>, ScramError> {
        if self.client_nonce.is_empty() {
            self.client_nonce = generate_nonce()?;
        }

        self.auth_msg.extend_from_slice(b"n=");
        self.auth_msg.extend_from_slice(self.user.as_bytes());
        self.auth_msg.extend_from_slice(b",r=");
        self.auth_msg.extend_from_slice(&self.client_nonce);

        let mut out = vec![];
        out.extend_from_slice(b"n,,");
        out.extend_from_slice(&self.auth_msg);

        Ok(out)
    }

    pub fn step2(&mut self, input: &[u8]) -> Result<Vec<u8>, ScramError> {
        self.auth_msg.push(b',');
        self.auth_msg.extend_from_slice(input);

        let fields: Vec<&[u8]> = input.split(|&b| b == b',').collect();
        if fields.len() != 3 {
            return Err(ScramError::new(format!(
                "Expected 3 fields in first SCRAM server message, got {}",
                fields.len()
            )));
        }
        if !fields[0].starts_with(b"r=") {
            return Err(ScramError::new("Server sent an invalid SCRAM nonce"));
        }
        if !fields[1].starts_with(b"s=") {
            return Err(ScramError::new("Server sent an invalid SCRAM salt"));
        }
        if !fields[2].starts_with(b"i=") {
            return Err(ScramError::new(
                "Server sent an invalid SCRAM iteration count",
            ));
        }

        fields[0][2..].clone_into(&mut self.server_nonce);
        if !self.server_nonce.starts_with(&self.client_nonce) {
            return Err(ScramError::new(
                "Server SCRAM nonce is not prefixed by client nonce",
            ));
        }

        // The decode error is dropped, as it quotes a byte of the salt.
        let salt = general_purpose::STANDARD
            .decode(&fields[1][2..])
            .map_err(|_| ScramError::new("cannot decode SCRAM salt sent by server"))?;

        let iter_count = str::from_utf8(&fields[2][2..])
            .map_err(|e| {
                ScramError::with_source("Server sent an invalid SCRAM iteration count", Box::new(e))
            })?
            .parse::<u32>()
            .map_err(|e| {
                ScramError::with_source("Server sent an invalid SCRAM iteration count", Box::new(e))
            })?;
        self.salt_password(&salt, iter_count)?;

        self.auth_msg.extend_from_slice(b",c=biws,r=");
        self.auth_msg
            .extend_from_slice(self.server_nonce.as_slice());

        let mut out = vec![];
        out.extend_from_slice(b"c=biws,r=");
        out.extend_from_slice(self.server_nonce.as_slice());
        out.extend_from_slice(b",p=");
        out.extend_from_slice(self.client_proof()?.as_slice());

        Ok(out)
    }

    pub fn step3(&mut self, input: &[u8]) -> Result<(), ScramError> {
        let fields: Vec<&[u8]> = input.split(|&b| b == b',').collect();
        let isv = fields.len() == 1 && fields[0].starts_with(b"v=");
        let ise = fields.len() == 1 && fields[0].starts_with(b"e=");
        if ise {
            return Err(ScramError::new(format!(
                "SCRAM authentication error: {}",
                server_error_value(&fields[0][2..])
            )));
        } else if !isv {
            return Err(ScramError::new(
                "Unsupported SCRAM final message from server",
            ));
        }

        let server_signature = self.server_signature()?;
        if server_signature != fields[0][2..] {
            return Err(ScramError::new(
                "cannot authenticate SCRAM server signature",
            ));
        }
        Ok(())
    }

    fn salt_password(&mut self, salt: &[u8], iter_count: u32) -> Result<(), ScramError> {
        let mut mac = <D as Mac>::new_from_slice(self.pass.as_bytes()).map_err(|e| {
            ScramError::with_source("failed to create mac from salted password", Box::new(e))
        })?;
        mac.update(salt);
        mac.update(&[0, 0, 0, 1]);
        let mut ui = mac.finalize().into_bytes().to_vec();
        let mut hi = ui.clone();

        for _ in 1..iter_count {
            let mut mac = <D as Mac>::new_from_slice(self.pass.as_bytes()).map_err(|e| {
                ScramError::with_source("failed to create mac from password", Box::new(e))
            })?;
            mac.update(&ui);
            ui.copy_from_slice(&mac.finalize().into_bytes());
            for (i, b) in ui.iter().enumerate() {
                hi[i] ^= b;
            }
        }
        self.salted_pass = hi;
        Ok(())
    }

    fn server_signature(&self) -> Result<Vec<u8>, ScramError> {
        let mut mac = <D as Mac>::new_from_slice(self.salted_pass.as_slice()).map_err(|e| {
            ScramError::with_source("failed to create mac from salted password", Box::new(e))
        })?;
        mac.update(b"Server Key");
        let server_key = mac.finalize().into_bytes().to_vec();
        mac = <D as Mac>::new_from_slice(&server_key).map_err(|e| {
            ScramError::with_source("failed to create mac from server key", Box::new(e))
        })?;
        mac.update(&self.auth_msg);
        let server_signature = mac.finalize().into_bytes().to_vec();
        let encoded = general_purpose::STANDARD.encode(server_signature);
        Ok(encoded.into_bytes())
    }

    fn client_proof(&self) -> Result<Vec<u8>, ScramError> {
        let mut mac = <D as Mac>::new_from_slice(self.salted_pass.as_ref()).map_err(|e| {
            ScramError::with_source("failed to create mac from salted password", Box::new(e))
        })?;
        mac.update(b"Client Key");
        let client_key = mac.finalize().into_bytes().to_vec();

        let mut hash = H::new();
        hash.update(&client_key);
        let stored_key = hash.finalize();

        mac = <D as Mac>::new_from_slice(&stored_key).map_err(|e| {
            ScramError::with_source("failed to create mac from stored key", Box::new(e))
        })?;
        mac.update(&self.auth_msg);

        let client_signature = mac.finalize().into_bytes().to_vec();

        let xor_result: Vec<u8> = client_key
            .iter()
            .zip(client_signature.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        let encoded = general_purpose::STANDARD.encode(xor_result);
        Ok(encoded.into_bytes())
    }
}

#[derive(Debug)]
pub struct ScramError {
    message: String,
    source: Option<Box<dyn Error + Sync + Send>>,
}

impl ScramError {
    fn new(message: impl Into<String>) -> Self {
        ScramError {
            message: message.into(),
            source: None,
        }
    }

    fn with_source(message: impl Into<String>, source: Box<dyn Error + Sync + Send>) -> Self {
        ScramError {
            message: message.into(),
            source: Some(source),
        }
    }
}

impl fmt::Display for ScramError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(source) = &self.source {
            write!(f, "{} - {}", self.message, source)
        } else {
            write!(f, "{}", self.message)
        }
    }
}

impl Error for ScramError {}

/// The server-error value of a SCRAM final message, only if it is one RFC 5802 defines, so
/// nothing else from the SASL payload can reach an error or a log.
fn server_error_value(value: &[u8]) -> &str {
    match value {
        b"invalid-encoding" => "invalid-encoding",
        b"extensions-not-supported" => "extensions-not-supported",
        b"invalid-proof" => "invalid-proof",
        b"channel-bindings-dont-match" => "channel-bindings-dont-match",
        b"server-does-support-channel-binding" => "server-does-support-channel-binding",
        b"channel-binding-not-supported" => "channel-binding-not-supported",
        b"unsupported-channel-binding-type" => "unsupported-channel-binding-type",
        b"unknown-user" => "unknown-user",
        b"invalid-username-encoding" => "invalid-username-encoding",
        b"no-resources" => "no-resources",
        b"other-error" => "other-error",
        _ => "<unrecognised>",
    }
}

fn generate_nonce() -> Result<Vec<u8>, ScramError> {
    const NONCE_LEN: usize = 6;
    let mut buf = vec![0u8; NONCE_LEN];
    rand::rng().fill_bytes(&mut buf);

    let mut target = vec![0; buf.len() * 4 / 3 + 4];

    let bytes_written = general_purpose::STANDARD
        .encode_slice(buf, &mut target)
        .map_err(|e| ScramError::new(e.to_string()))?;

    target.truncate(bytes_written);

    Ok(target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hmac::Hmac;
    use sha2::Sha512;

    type TestClient = Client<Hmac<Sha512>, Sha512>;

    const SECRET: &str = "S3CR3T-payload";

    fn client() -> TestClient {
        let mut client = TestClient::new(
            "user".to_string(),
            "password".to_string(),
            b"clientnonce".to_vec(),
        );
        client.step1().unwrap();
        client
    }

    fn assert_no_payload(err: ScramError) {
        let rendered = format!("{err} {err:?}");
        assert!(!rendered.contains(SECRET), "{rendered}");
        assert!(!rendered.contains("password"), "{rendered}");
        assert!(!rendered.contains("clientnonce"), "{rendered}");
    }

    #[test]
    fn step2_errors_do_not_contain_server_payload() {
        let inputs = [
            format!("r={SECRET}"),
            format!("x={SECRET},s=c2FsdA==,i=4096"),
            format!("r=clientnonce{SECRET},x={SECRET},i=4096"),
            format!("r=clientnonce{SECRET},s=c2FsdA==,x={SECRET}"),
            format!("r={SECRET},s=c2FsdA==,i=4096"),
            format!("r=clientnonce{SECRET},s=%%{SECRET},i=4096"),
            format!("r=clientnonce{SECRET},s=c2FsdA==,i={SECRET}"),
        ];

        for input in inputs {
            let err = client()
                .step2(input.as_bytes())
                .expect_err("malformed server message should fail");
            assert_no_payload(err);
        }
    }

    #[test]
    fn step3_errors_do_not_contain_server_payload() {
        let inputs = [
            format!("v={SECRET}"),
            format!("x={SECRET}"),
            format!("e={SECRET}"),
        ];

        for input in inputs {
            let err = client()
                .step3(input.as_bytes())
                .expect_err("unexpected server final message should fail");
            assert_no_payload(err);
        }
    }

    #[test]
    fn step3_keeps_the_server_error_name() {
        let err = client().step3(b"e=invalid-proof").unwrap_err();
        assert_eq!(err.to_string(), "SCRAM authentication error: invalid-proof");
    }

    #[test]
    fn step3_hides_a_server_error_rfc_5802_does_not_define() {
        let err = client().step3(b"e=hunter2-lowercase").unwrap_err();
        assert_eq!(
            err.to_string(),
            "SCRAM authentication error: <unrecognised>"
        );
    }

    #[test]
    fn step3_does_not_panic_on_invalid_utf8() {
        let err = client().step3(b"e=\xff\xfe").unwrap_err();
        assert_eq!(
            err.to_string(),
            "SCRAM authentication error: <unrecognised>"
        );
    }
}
