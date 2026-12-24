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

//! Authentication types for connecting to a Couchbase cluster.
//!
//! An [`Authenticator`] must be provided when creating
//! [`ClusterOptions`](crate::options::cluster_options::ClusterOptions). The most common
//! choice is [`PasswordAuthenticator`] for RBAC username/password credentials.
//! [`CertificateAuthenticator`] is available for client-certificate (mTLS) authentication.

use couchbase_core::credential_identity::CredentialIdentity;
use couchbase_core::log_redaction::not_sensitive;
use std::fmt::{Debug, Display};
use tracing::info;

const REDACTED: &str = "<redacted>";

#[cfg(feature = "native-tls")]
use tokio_native_tls::native_tls::Identity;

#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// Specifies the authentication method used to connect to a Couchbase cluster.
///
/// # Variants
///
/// - [`PasswordAuthenticator`] — RBAC username/password authentication (most common).
/// - [`CertificateAuthenticator`] — Client certificate (mTLS) authentication.
/// - [`JwtAuthenticator`] — JWT token authentication (**Uncommitted**).
///
/// # Example
///
/// ```rust
/// use couchbase::authenticator::{Authenticator, PasswordAuthenticator};
///
/// let auth: Authenticator = PasswordAuthenticator::new("user", "pass").into();
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub enum Authenticator {
    /// RBAC username/password authentication.
    PasswordAuthenticator(PasswordAuthenticator),
    /// Client certificate (mTLS) authentication.
    CertificateAuthenticator(CertificateAuthenticator),
    /// **Stability: Uncommitted** This API may change in the future.
    JwtAuthenticator(JwtAuthenticator),
}

impl Debug for Authenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Authenticator::PasswordAuthenticator(_) => {
                write!(f, "PasswordAuthenticator")
            }
            Authenticator::CertificateAuthenticator(_) => {
                write!(f, "CertificateAuthenticator")
            }
            Authenticator::JwtAuthenticator(_) => {
                write!(f, "JwtAuthenticator")
            }
        }
    }
}

impl Display for Authenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Authenticator::PasswordAuthenticator(_) => write!(f, "PasswordAuthenticator"),
            Authenticator::CertificateAuthenticator(_) => write!(f, "CertificateAuthenticator"),
            Authenticator::JwtAuthenticator(_) => write!(f, "JwtAuthenticator"),
        }
    }
}

impl Authenticator {
    /// Who these credentials identify, for logs. Never the credential itself.
    pub(crate) fn identity(&self) -> CredentialIdentity {
        match self {
            Authenticator::PasswordAuthenticator(a) => CredentialIdentity::User(a.username.clone()),
            Authenticator::CertificateAuthenticator(_) => CredentialIdentity::ClientCertificate,
            Authenticator::JwtAuthenticator(a) => CredentialIdentity::jwt(&a.token),
        }
    }
}

/// e.g. `Credentials updated: JWT (expires 2026-12-03T11:00:00Z)`.
pub(crate) fn log_credentials_updated(identity: &CredentialIdentity) {
    // Tags the username and JWT subject as user data itself.
    info!(
        "Credentials updated: {}",
        not_sensitive(&identity.for_log())
    );
}

/// Authenticates to Couchbase using RBAC username and password credentials.
///
/// This is the most common authentication method. It can be converted into an
/// [`Authenticator`] with `.into()`.
///
/// # Example
///
/// ```rust
/// use couchbase::authenticator::PasswordAuthenticator;
///
/// let auth = PasswordAuthenticator::new("Administrator", "password");
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct PasswordAuthenticator {
    /// The RBAC username.
    pub username: String,
    /// The RBAC password.
    pub password: String,
}

impl Debug for PasswordAuthenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PasswordAuthenticator")
            .field("username", &self.username)
            .field("password", &REDACTED)
            .finish()
    }
}

impl PasswordAuthenticator {
    /// Creates a new `PasswordAuthenticator` with the given username and password.
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
        }
    }
}

impl From<PasswordAuthenticator> for Authenticator {
    fn from(value: PasswordAuthenticator) -> Self {
        Authenticator::PasswordAuthenticator(value)
    }
}

impl From<Authenticator> for couchbase_core::authenticator::Authenticator {
    fn from(authenticator: Authenticator) -> Self {
        match authenticator {
            Authenticator::PasswordAuthenticator(pwd_auth) => {
                couchbase_core::authenticator::Authenticator::PasswordAuthenticator(
                    couchbase_core::authenticator::PasswordAuthenticator {
                        username: pwd_auth.username,
                        password: pwd_auth.password,
                    },
                )
            }
            Authenticator::CertificateAuthenticator(_) => {
                couchbase_core::authenticator::Authenticator::CertificateAuthenticator(
                    couchbase_core::authenticator::CertificateAuthenticator {},
                )
            }
            Authenticator::JwtAuthenticator(jwt_auth) => {
                couchbase_core::authenticator::Authenticator::JwtAuthenticator(
                    couchbase_core::authenticator::JwtAuthenticator {
                        token: jwt_auth.token,
                    },
                )
            }
        }
    }
}

/// Authenticates to Couchbase using a client TLS certificate (mTLS).
///
/// This variant is available when `rustls-tls` or `rustls-tls-no-roots` is enabled (and `native-tls` is not).
/// Provide a certificate chain and private key to establish mutual TLS with the cluster.
///
/// Can be converted into an [`Authenticator`] with `.into()`.
///
/// # Example
///
/// ```rust,no_run
/// use couchbase::authenticator::CertificateAuthenticator;
/// use std::fs;
/// use rustls_pki_types::{CertificateDer, PrivateKeyDer};
/// use rustls_pki_types::pem::PemObject;
///
/// // Load PEM-encoded certificate chain and private key from disk.
/// let cert_pem = fs::read("client.crt").expect("read cert");
/// let key_pem = fs::read("client.key").expect("read key");
///
/// let certs: Vec<_> = CertificateDer::pem_reader_iter(&mut &cert_pem[..])
///     .collect::<Result<_, _>>()
///     .expect("parse certs");
/// let key = PrivateKeyDer::from_pem_slice(&mut &key_pem[..])
///     .expect("parse key");
///
/// let auth = CertificateAuthenticator::new(certs, key);
/// ```
#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
#[derive(PartialEq, Eq)]
pub struct CertificateAuthenticator {
    /// The client certificate chain (leaf first).
    pub cert_chain: Vec<CertificateDer<'static>>,
    /// The client private key.
    pub private_key: PrivateKeyDer<'static>,
}

#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
impl Debug for CertificateAuthenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CertificateAuthenticator")
            .field("cert_chain_len", &self.cert_chain.len())
            .field("private_key", &REDACTED)
            .finish()
    }
}

#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
impl Clone for CertificateAuthenticator {
    fn clone(&self) -> Self {
        Self {
            cert_chain: self.cert_chain.clone(),
            private_key: self.private_key.clone_key(),
        }
    }
}

#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
impl CertificateAuthenticator {
    /// Creates a new `CertificateAuthenticator` from a certificate chain and private key.
    pub fn new(
        cert_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
    ) -> Self {
        Self {
            cert_chain,
            private_key,
        }
    }
}

#[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
impl From<CertificateAuthenticator> for Authenticator {
    fn from(value: CertificateAuthenticator) -> Self {
        Authenticator::CertificateAuthenticator(value)
    }
}

/// Authenticates to Couchbase using a client TLS certificate (mTLS).
///
/// This variant is available when the `native-tls` feature is enabled.
/// Provide a PKCS#12 [`Identity`] to establish mutual TLS with the cluster.
///
/// Can be converted into an [`Authenticator`] with `.into()`.
///
/// # Example
///
/// ```rust,no_run
/// use couchbase::authenticator::CertificateAuthenticator;
/// use tokio_native_tls::native_tls::Identity;
/// use std::fs;
///
/// // Load a PKCS#12 (.pfx / .p12) file containing both cert and key.
/// let pfx = fs::read("client.pfx").expect("read pfx");
/// let identity = Identity::from_pkcs12(&pfx, "password").expect("parse identity");
///
/// let auth = CertificateAuthenticator::new(identity);
/// ```
#[cfg(feature = "native-tls")]
#[derive(Clone)]
pub struct CertificateAuthenticator {
    /// The PKCS#12 client identity (certificate + private key).
    pub identity: Identity,
}

#[cfg(feature = "native-tls")]
impl CertificateAuthenticator {
    /// Creates a new `CertificateAuthenticator` from a PKCS#12 identity.
    pub fn new(identity: Identity) -> Self {
        Self { identity }
    }
}

#[cfg(feature = "native-tls")]
impl From<CertificateAuthenticator> for Authenticator {
    fn from(value: CertificateAuthenticator) -> Self {
        Authenticator::CertificateAuthenticator(value)
    }
}

/// JwtAuthenticator uses a JWT token to authenticate with the server **Uncommitted**.
///
/// **Stability: Uncommitted** — This API may change in the future.
///
/// # Example
///
/// ```rust
/// use couchbase::authenticator::JwtAuthenticator;
///
/// let auth = JwtAuthenticator::new("eyJhbGciOiJIUzI1NiIs...");
/// ```
#[derive(Clone, PartialEq, Hash)]
pub struct JwtAuthenticator {
    /// The JWT token string.
    pub token: String,
}

impl Debug for JwtAuthenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtAuthenticator")
            .field("token", &REDACTED)
            .finish()
    }
}

impl JwtAuthenticator {
    /// Creates a new `JwtAuthenticator` with the given token.
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
        }
    }
}

impl From<JwtAuthenticator> for Authenticator {
    fn from(value: JwtAuthenticator) -> Self {
        Authenticator::JwtAuthenticator(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "S3CR3T";

    fn assert_redacted(value: &impl Debug) {
        let rendered = format!("{value:?} {value:#?}");
        assert!(
            !rendered.contains(SECRET),
            "secret in Debug output: {rendered}"
        );
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    #[test]
    fn password_authenticator_debug_hides_password() {
        let auth = PasswordAuthenticator::new("user", SECRET);
        assert_redacted(&auth);
        assert!(format!("{auth:?}").contains("user"));
    }

    #[test]
    fn jwt_authenticator_debug_hides_token() {
        assert_redacted(&JwtAuthenticator::new(SECRET));
    }

    const HEADER: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
    const SIGNATURE: &str = "c2lnbmF0dXJlLXNlY3JldA";
    // {"exp":1796295600}
    const EXP_ONLY: &str = "eyJleHAiOjE3OTYyOTU2MDB9";
    // {"sub":"svc-account","exp":1796295600}
    const SUB_AND_EXP: &str = "eyJzdWIiOiJzdmMtYWNjb3VudCIsImV4cCI6MTc5NjI5NTYwMH0";

    fn credentials_updated(auth: &Authenticator) -> Vec<String> {
        let ((), lines) =
            crate::test_support::capture_logs(|| log_credentials_updated(&auth.identity()));
        lines
    }

    fn the_info_line(lines: &[String]) -> &str {
        let info = crate::test_support::at_level(lines, "INFO");
        assert_eq!(info.len(), 1, "{lines:?}");
        assert_eq!(lines.len(), 1, "{lines:?}");
        info[0]
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn credentials_updated_line() {
        couchbase_core::log_redaction::set_log_redaction(false);
        let password: Authenticator = PasswordAuthenticator::new("app-user", SECRET).into();
        let jwt: Authenticator =
            JwtAuthenticator::new(format!("{HEADER}.{EXP_ONLY}.{SIGNATURE}")).into();
        let jwt_with_subject: Authenticator =
            JwtAuthenticator::new(format!("{HEADER}.{SUB_AND_EXP}.{SIGNATURE}")).into();
        let malformed: Authenticator = JwtAuthenticator::new(format!("not-a-jwt-{SECRET}")).into();

        let cases = [
            (password, "INFO Credentials updated: user [app-user]"),
            (
                jwt,
                "INFO Credentials updated: JWT (expires 2026-12-03T11:00:00Z)",
            ),
            (
                jwt_with_subject,
                "INFO Credentials updated: JWT for subject [svc-account] (expires \
                 2026-12-03T11:00:00Z)",
            ),
            (
                malformed,
                "INFO Credentials updated: JWT (claims could not be decoded)",
            ),
        ];
        for (auth, expected) in cases {
            let lines = credentials_updated(&auth);
            assert_eq!(the_info_line(&lines), expected);
        }
    }

    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    #[test]
    fn credentials_updated_line_for_a_client_certificate() {
        use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;

        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(SECRET.as_bytes().to_vec()));
        let auth: Authenticator = CertificateAuthenticator::new(vec![], key).into();
        let lines = credentials_updated(&auth);
        assert_eq!(
            the_info_line(&lines),
            "INFO Credentials updated: client certificate"
        );
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn credentials_updated_line_never_has_the_credential() {
        let password: Authenticator = PasswordAuthenticator::new("app-user", SECRET).into();
        let token = format!("{HEADER}.{SUB_AND_EXP}.{SIGNATURE}");
        let jwt: Authenticator = JwtAuthenticator::new(token.clone()).into();
        let malformed: Authenticator = JwtAuthenticator::new(format!("x.{SECRET}.y")).into();

        for redact in [false, true] {
            couchbase_core::log_redaction::set_log_redaction(redact);
            let mut output = Vec::new();
            for auth in [&password, &jwt, &malformed] {
                output.extend(credentials_updated(auth));
            }
            couchbase_core::log_redaction::set_log_redaction(false);

            let output = output.join("\n");
            assert!(!output.contains(SECRET), "{output}");
            for part in token.split('.') {
                assert!(!output.contains(part), "{output}");
            }
            if redact {
                assert!(output.contains("user [<ud>app-user</ud>]"), "{output}");
                assert!(
                    output.contains("subject [<ud>svc-account</ud>]"),
                    "{output}"
                );
            }
        }
    }

    #[cfg(all(feature = "rustls-tls-no-roots", not(feature = "native-tls")))]
    #[test]
    fn certificate_authenticator_debug_hides_private_key() {
        use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;

        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(SECRET.as_bytes().to_vec()));
        let auth = CertificateAuthenticator {
            cert_chain: vec![],
            private_key: key,
        };
        let rendered = format!("{auth:?}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
        assert!(!rendered.contains("83, 51"), "{rendered}");
    }
}
