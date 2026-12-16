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

//! Who a set of credentials identifies, for the authentication lines of SDK-RFC 87 (Enhanced
//! Supportability): the username, or the kind of credential where there is none.
//!
//! The credential itself is never kept here. For a JWT only its decoded `sub` and `exp` claims
//! are, which are not secret: the RFC allows the decoded claims to be logged as user data, but
//! never the token, whole or in part.

use crate::log_redaction::user_data;
use crate::memdx::op_auth_saslauto::Credentials;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, SecondsFormat, Utc};
use std::fmt::{self, Display, Formatter};

#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CredentialIdentity {
    User(String),
    /// `None` if the token could not be decoded.
    Jwt(Option<JwtClaims>),
    ClientCertificate,
}

impl CredentialIdentity {
    /// Decoded without verifying it.
    pub fn jwt(token: &str) -> Self {
        CredentialIdentity::Jwt(JwtClaims::decode(token))
    }

    pub(crate) fn of_credentials(credentials: &Credentials) -> Self {
        match credentials {
            Credentials::UserPass { username, .. } => CredentialIdentity::User(username.clone()),
            Credentials::JwtToken(token) => CredentialIdentity::jwt(token),
        }
    }
}

impl CredentialIdentity {
    /// The `Display` with the username and JWT subject tagged as user data, for a log line.
    pub fn for_log(&self) -> impl Display + '_ {
        ForLog(self)
    }

    fn write(&self, f: &mut Formatter<'_>, tag: bool) -> fmt::Result {
        let name = |f: &mut Formatter<'_>, name: &str| {
            if tag {
                write!(f, "{}", user_data(&Escaped(name)))
            } else {
                write!(f, "{}", Escaped(name))
            }
        };
        match self {
            CredentialIdentity::User(username) => {
                f.write_str("user [")?;
                name(f, username)?;
                f.write_str("]")
            }
            CredentialIdentity::Jwt(Some(claims)) => {
                f.write_str("JWT")?;
                if let Some(subject) = &claims.subject {
                    f.write_str(" for subject [")?;
                    name(f, subject)?;
                    f.write_str("]")?;
                }
                write!(f, " ({})", claims.expiry)
            }
            CredentialIdentity::Jwt(None) => f.write_str("JWT (claims could not be decoded)"),
            CredentialIdentity::ClientCertificate => f.write_str("client certificate"),
        }
    }
}

struct ForLog<'a>(&'a CredentialIdentity);

impl Display for ForLog<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.write(f, true)
    }
}

/// `user [app-user]`, `JWT for subject [app-user] (expires 2026-12-03T10:00:00Z)`,
/// `JWT (expires 2026-12-03T10:00:00Z)`, `JWT (no expiry)`, `JWT (expiry not a valid time)`,
/// `JWT (claims could not be decoded)` or `client certificate`.
impl Display for CredentialIdentity {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.write(f, false)
    }
}

impl fmt::Debug for CredentialIdentity {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.write(f, false)
    }
}

/// A string with its control characters escaped, so a username or claim cannot split or forge
/// a log line.
struct Escaped<'a>(&'a str);

impl Display for Escaped<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for c in self.0.chars() {
            if c.is_control() {
                write!(f, "{}", c.escape_default())?;
            } else {
                write!(f, "{c}")?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct JwtClaims {
    /// The `sub` claim. It may identify a person, so it is user data.
    pub subject: Option<String>,
    pub expiry: JwtExpiry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum JwtExpiry {
    /// There is no `exp` claim.
    None,
    At(DateTime<Utc>),
    /// The `exp` claim is not a time in range, e.g. milliseconds given where seconds are meant.
    Invalid,
}

impl Display for JwtExpiry {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            JwtExpiry::None => f.write_str("no expiry"),
            JwtExpiry::At(at) => write!(
                f,
                "expires {}",
                at.to_rfc3339_opts(SecondsFormat::Secs, true)
            ),
            JwtExpiry::Invalid => f.write_str("expiry not a valid time"),
        }
    }
}

impl JwtClaims {
    /// Decodes the claims of a JWT, without verifying it. `None` if it is not a JWT with a JSON
    /// object as its payload: there is no error, so the token can never end up in one.
    pub fn decode(token: &str) -> Option<Self> {
        let mut parts = token.split('.');
        let _header = parts.next()?;
        let payload = parts.next()?;
        // A JWS has a signature part, possibly empty for an unsecured JWT, and nothing after it.
        parts.next()?;
        if parts.next().is_some() {
            return None;
        }

        let bytes = URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
        let serde_json::Value::Object(mut claims) = serde_json::from_slice(&bytes).ok()? else {
            return None;
        };

        let subject = match claims.remove("sub") {
            Some(serde_json::Value::String(s)) => Some(s),
            _ => None,
        };
        // NumericDate: seconds since the epoch, which may have a fractional part.
        let expiry = match claims.remove("exp") {
            None => JwtExpiry::None,
            Some(serde_json::Value::Number(n)) => n
                .as_i64()
                .or_else(|| {
                    n.as_f64()
                        .filter(|v| v.is_finite() && v.abs() < i64::MAX as f64)
                        .map(|v| v as i64)
                })
                .and_then(|secs| DateTime::from_timestamp(secs, 0))
                .map_or(JwtExpiry::Invalid, JwtExpiry::At),
            Some(_) => JwtExpiry::Invalid,
        };

        Some(Self { subject, expiry })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::log_redaction::tests::ScopedLogRedaction;

    /// An unsigned-looking JWT with these claims and a fake signature.
    pub(crate) fn jwt(claims: &str) -> String {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(claims);
        format!("{header}.{payload}.c2lnbmF0dXJlLXNlY3JldA")
    }

    #[test]
    fn decodes_subject_and_expiry() {
        let claims =
            JwtClaims::decode(&jwt(r#"{"sub":"app-user","exp":1796292000,"aud":"x"}"#)).unwrap();
        assert_eq!(claims.subject.as_deref(), Some("app-user"));
        assert_eq!(claims.expiry.to_string(), "expires 2026-12-03T10:00:00Z");
    }

    #[test]
    fn fractional_and_missing_claims() {
        let claims = JwtClaims::decode(&jwt(r#"{"exp":1796292000.75}"#)).unwrap();
        assert!(claims.subject.is_none());
        assert!(matches!(claims.expiry, JwtExpiry::At(_)));

        let claims = JwtClaims::decode(&jwt(r#"{"sub":42,"exp":"tomorrow"}"#)).unwrap();
        assert!(claims.subject.is_none());
        assert_eq!(claims.expiry, JwtExpiry::Invalid);

        let claims = JwtClaims::decode(&jwt(r#"{"aud":"x"}"#)).unwrap();
        assert_eq!(claims.expiry, JwtExpiry::None);
    }

    #[test]
    fn malformed_tokens_do_not_decode() {
        for token in [
            "",
            "not-a-jwt",
            "a.b",
            "a.%%%.c",
            &format!("a.{}.c", URL_SAFE_NO_PAD.encode("not json")),
            &format!("a.{}.c", URL_SAFE_NO_PAD.encode("[1,2]")),
            &jwt(r#"{"exp":1e400}"#),
            &format!("{}.extra", jwt(r#"{"sub":"someone"}"#)),
        ] {
            assert_eq!(JwtClaims::decode(token), None, "{token}");
        }
        // Out of range expiries decode, with the expiry marked invalid rather than missing:
        // e.g. milliseconds given where seconds are meant.
        for exp in [
            "9223372036854775807",
            "18446744073709551615",
            "1e300",
            "1796292000000000",
        ] {
            let claims = JwtClaims::decode(&jwt(&format!(r#"{{"exp":{exp}}}"#))).unwrap();
            assert_eq!(claims.expiry, JwtExpiry::Invalid, "{exp}");
        }
    }

    #[test]
    fn padded_payloads_decode() {
        let token = jwt(r#"{"sub":"a"}"#);
        let mut parts: Vec<String> = token.split('.').map(str::to_string).collect();
        while !parts[1].len().is_multiple_of(4) {
            parts[1].push('=');
        }
        let claims = JwtClaims::decode(&parts.join(".")).unwrap();
        assert_eq!(claims.subject.as_deref(), Some("a"));
    }

    #[test]
    fn display() {
        let _r = ScopedLogRedaction::new(false);
        assert_eq!(
            CredentialIdentity::User("app-user".to_string()).to_string(),
            "user [app-user]"
        );
        assert_eq!(
            CredentialIdentity::jwt(&jwt(r#"{"exp":1796292000}"#)).to_string(),
            "JWT (expires 2026-12-03T10:00:00Z)"
        );
        assert_eq!(
            CredentialIdentity::jwt(&jwt(r#"{"sub":"svc","exp":1796292000}"#)).to_string(),
            "JWT for subject [svc] (expires 2026-12-03T10:00:00Z)"
        );
        assert_eq!(
            CredentialIdentity::jwt(&jwt(r#"{"sub":"svc"}"#)).to_string(),
            "JWT for subject [svc] (no expiry)"
        );
        assert_eq!(
            CredentialIdentity::jwt(&jwt(r#"{"exp":1796292000000000}"#)).to_string(),
            "JWT (expiry not a valid time)"
        );
        assert_eq!(
            CredentialIdentity::jwt("garbage").to_string(),
            "JWT (claims could not be decoded)"
        );
        assert_eq!(
            CredentialIdentity::ClientCertificate.to_string(),
            "client certificate"
        );
    }

    #[test]
    fn usernames_and_subjects_are_user_data_in_logs_only() {
        let _r = ScopedLogRedaction::new(true);
        let user = CredentialIdentity::User("app-user".to_string());
        let jwt = CredentialIdentity::jwt(&jwt(r#"{"sub":"svc","exp":1796292000}"#));
        assert_eq!(user.for_log().to_string(), "user [<ud>app-user</ud>]");
        assert_eq!(
            jwt.for_log().to_string(),
            "JWT for subject [<ud>svc</ud>] (expires 2026-12-03T10:00:00Z)"
        );
        // Display and Debug reach errors an application formats, so they carry no tags.
        assert_eq!(user.to_string(), "user [app-user]");
        assert_eq!(format!("{user:?}"), "user [app-user]");
        assert!(!format!("{jwt:?}").contains("<ud>"));
        if let CredentialIdentity::Jwt(Some(claims)) = &jwt {
            assert!(!format!("{claims:?}").contains("<ud>"));
        }
    }

    #[test]
    fn control_characters_are_escaped() {
        let _r = ScopedLogRedaction::new(false);
        let forged = "app-user]\nWARN forged line\r";
        let rendered = CredentialIdentity::User(forged.to_string()).to_string();
        assert_eq!(rendered, "user [app-user]\\nWARN forged line\\r]");
        assert!(!rendered.contains('\n') && !rendered.contains('\r'));
        let token = jwt(r#"{"sub":"a\nb\u0007"}"#);
        let rendered = CredentialIdentity::jwt(&token).to_string();
        assert_eq!(rendered, "JWT for subject [a\\nb\\u{7}] (no expiry)");
    }
}
