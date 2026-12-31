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
    Jwt(Option<JwtClaims>),
    ClientCertificate,
}

impl CredentialIdentity {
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

/// Escapes control characters, so a username or claim can't forge a log line.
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
    pub subject: Option<String>,
    pub expiry: JwtExpiry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum JwtExpiry {
    None,
    At(DateTime<Utc>),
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
    /// Returns no error, so the token can never end up in one.
    pub fn decode(token: &str) -> Option<Self> {
        let mut parts = token.split('.');
        let _header = parts.next()?;
        let payload = parts.next()?;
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

        let claims = JwtClaims::decode(&jwt(r#"{"exp":1796292000.75}"#)).unwrap();
        assert!(claims.subject.is_none());
        assert!(matches!(claims.expiry, JwtExpiry::At(_)));

        let claims = JwtClaims::decode(&jwt(r#"{"sub":42,"exp":"tomorrow"}"#)).unwrap();
        assert!(claims.subject.is_none());
        assert_eq!(claims.expiry, JwtExpiry::Invalid);

        let claims = JwtClaims::decode(&jwt(r#"{"aud":"x"}"#)).unwrap();
        assert_eq!(claims.expiry, JwtExpiry::None);

        for exp in ["9223372036854775807", "1e300", "1796292000000000"] {
            let claims = JwtClaims::decode(&jwt(&format!(r#"{{"exp":{exp}}}"#))).unwrap();
            assert_eq!(claims.expiry, JwtExpiry::Invalid, "{exp}");
        }

        let token = jwt(r#"{"sub":"a"}"#);
        let mut parts: Vec<String> = token.split('.').map(str::to_string).collect();
        while !parts[1].len().is_multiple_of(4) {
            parts[1].push('=');
        }
        let claims = JwtClaims::decode(&parts.join(".")).unwrap();
        assert_eq!(claims.subject.as_deref(), Some("a"));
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
    }
}
