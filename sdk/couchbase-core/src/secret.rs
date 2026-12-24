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

//! Placeholders for secrets in `Debug` output.
//!
//! Passwords, tokens and SASL payloads must never reach a log at any level, and log redaction
//! only tags values, so it is not enough. Types that hold a secret implement `Debug` by hand and
//! print one of these in its place.

use std::fmt::{self, Debug, Formatter};

/// Stands in for a password, token or key.
pub(crate) struct Secret;

impl Debug for Secret {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// An optional secret: shows whether one is set, never its value.
pub(crate) fn optional<T>(value: &Option<T>) -> Option<Secret> {
    value.as_ref().map(|_| Secret)
}

#[cfg(test)]
mod tests {
    use crate::authenticator::UserPassPair;
    use crate::httpx::request::{BasicAuth, BearerAuth};
    use crate::memdx::auth_mechanism::AuthMechanism;
    use crate::memdx::op_auth_saslauto::{Credentials, SASLAuthAutoOptions};
    use crate::memdx::op_auth_saslbyname::SASLAuthByNameOptions;
    use crate::memdx::op_auth_sasloauthbearer::SASLOAuthBearerOptions;
    use crate::memdx::op_auth_saslplain::SASLAuthPlainOptions;
    use crate::memdx::op_bootstrap::BootstrapOptions;
    use crate::memdx::request::{SASLAuthRequest, SASLStepRequest};
    use crate::memdx::response::{SASLAuthResponse, SASLStepResponse};
    use crate::mgmtx;
    use crate::queryx::query_options::CredsJson;
    use bytes::Bytes;
    use std::fmt::Debug;
    use tokio::time::Instant;

    const SECRET: &str = "S3CR3T";

    fn assert_redacted(value: &impl Debug) {
        let rendered = format!("{value:?} {value:#?}");
        assert!(
            !rendered.contains(SECRET),
            "secret in Debug output: {rendered}"
        );
        // A payload printed as raw bytes shows as the secret's byte values.
        let as_bytes = format!("{:?}", SECRET.as_bytes()).replace(' ', "");
        assert!(
            !rendered
                .replace(char::is_whitespace, "")
                .contains(&as_bytes[1..as_bytes.len() - 1]),
            "payload bytes in Debug output: {rendered}"
        );
        assert!(rendered.contains("redacted"), "{rendered}");
    }

    fn user_pass() -> Credentials {
        Credentials::UserPass {
            username: "user".to_string(),
            password: SECRET.to_string(),
        }
    }

    #[test]
    fn credentials_and_their_containers() {
        assert_redacted(&user_pass());
        assert_redacted(&Credentials::JwtToken(SECRET.to_string()));

        let auto = SASLAuthAutoOptions {
            credentials: user_pass(),
            enabled_mechs: vec![AuthMechanism::ScramSha512],
        };
        assert_redacted(&auto);
        assert_redacted(&SASLAuthByNameOptions {
            credentials: user_pass(),
            auth_mechanism: AuthMechanism::Plain,
            deadline: Instant::now(),
        });
        assert_redacted(&BootstrapOptions {
            hello: None,
            get_error_map: None,
            auth: Some(auto),
            select_bucket: None,
            deadline: Instant::now(),
            get_cluster_config: None,
            progress: None,
        });
    }

    #[test]
    fn sasl_options() {
        assert_redacted(&SASLAuthPlainOptions::new(
            "user".to_string(),
            SECRET.to_string(),
            Instant::now(),
        ));
        assert_redacted(&SASLOAuthBearerOptions::new(
            SECRET.to_string(),
            Instant::now(),
        ));
    }

    #[test]
    fn sasl_payloads_in_both_directions() {
        let payload = SECRET.as_bytes().to_vec();
        assert_redacted(&SASLAuthRequest::new(AuthMechanism::Plain, payload.clone()));
        assert_redacted(&SASLStepRequest::new(
            AuthMechanism::ScramSha512,
            payload.clone(),
        ));
        assert_redacted(&SASLAuthResponse {
            needs_more_steps: true,
            payload: Bytes::from(payload.clone()),
        });
        assert_redacted(&SASLStepResponse {
            needs_more_steps: false,
            payload: Bytes::from(payload),
        });
    }

    #[test]
    fn http_and_query_credentials() {
        assert_redacted(&UserPassPair {
            username: "user".to_string(),
            password: SECRET.to_string(),
        });
        assert_redacted(&BasicAuth::new("user", SECRET));
        assert_redacted(&BearerAuth::new(SECRET));
        assert_redacted(&CredsJson::new("user", SECRET));
    }

    #[test]
    fn user_management_passwords() {
        let mut user = mgmtx::user::User::new("user", "User", vec![]);
        user.password = Some(SECRET.to_string());
        assert_redacted(&user);
        assert_redacted(&mgmtx::options::ChangePasswordOptions {
            on_behalf_of_info: None,
            new_password: SECRET,
        });
        assert_redacted(&crate::options::management::ChangePasswordOptions::new(
            SECRET,
        ));
    }

    #[test]
    fn on_behalf_of_passwords() {
        use crate::httpx::request::{Auth, OnBehalfOfInfo, Request};
        use crate::on_behalf_of;

        let obo = on_behalf_of::OnBehalfOfInfo::new("user").password_or_domain(
            on_behalf_of::OboPasswordOrDomain::Password(SECRET.to_string()),
        );
        assert_redacted(&obo);

        let http_obo = OnBehalfOfInfo::try_from(obo.clone()).unwrap();
        assert_redacted(&http_obo);
        assert_redacted(
            &crate::options::management::ChangePasswordOptions::new("x").on_behalf_of(&http_obo),
        );
        assert_redacted(&Request::new(http::Method::GET, "/").auth(Auth::OnBehalfOf(http_obo)));

        let domain = on_behalf_of::OboPasswordOrDomain::Domain("local".to_string());
        assert!(format!("{domain:?}").contains("local"));
    }

    #[test]
    fn http_request_bodies() {
        use crate::httpx::request::Request;

        let body = format!("name=User&password={SECRET}");
        assert_redacted(
            &Request::new(http::Method::PUT, "/settings/rbac/users/local/user")
                .body(Bytes::from(body)),
        );
    }

    #[test]
    fn sasl_packets_in_both_directions() {
        use crate::memdx::magic::Magic;
        use crate::memdx::opcode::OpCode;
        use crate::memdx::packet::{RequestPacket, ResponsePacket};
        use crate::memdx::status::Status;

        for op_code in [OpCode::SASLAuth, OpCode::SASLStep] {
            let mut req = RequestPacket::new(Magic::Req, op_code, 0);
            req.value = Some(SECRET.as_bytes());
            assert_redacted(&req);

            let mut resp = ResponsePacket::new(Magic::Res, op_code, 0, Status::Success, 1);
            resp.value = Some(Bytes::from_static(SECRET.as_bytes()));
            assert_redacted(&resp);
        }

        // Other packets keep their value, for debugging.
        let mut resp = ResponsePacket::new(Magic::Res, OpCode::Get, 0, Status::Success, 1);
        resp.value = Some(Bytes::from_static(b"doc"));
        assert!(format!("{resp:?}").contains("doc"));
    }

    #[test]
    fn usernames_are_kept() {
        assert!(format!("{:?}", user_pass()).contains("user"));
    }
}
