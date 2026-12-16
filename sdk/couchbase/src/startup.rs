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

//! The SDK startup log line: one INFO line per `Cluster`, naming the SDK build, the platform,
//! the instance ID and every setting in effect.

use crate::effective_config::EffectiveConfig;
use couchbase_core::client_ids::InstanceId;
use couchbase_core::log_redaction::{not_sensitive, system_data};
use std::fmt::{Display, Formatter};
use tracing::info;

/// What the SDK knows about its own build and the platform it runs on.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Platform {
    pub sdk_name: &'static str,
    pub sdk_version: &'static str,
    pub git_hash: Option<&'static str>,
    pub os: &'static str,
    pub arch: &'static str,
    pub rustc_version: Option<&'static str>,
    pub tokio_runtime: Option<String>,
    pub cpus: Option<usize>,
}

impl Platform {
    pub(crate) fn current() -> Self {
        Self {
            sdk_name: env!("CARGO_PKG_NAME"),
            sdk_version: env!("CARGO_PKG_VERSION"),
            git_hash: option_env!("COUCHBASE_BUILD_GIT_HASH"),
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            rustc_version: option_env!("COUCHBASE_BUILD_RUSTC_VERSION"),
            tokio_runtime: tokio::runtime::Handle::try_current()
                .ok()
                .map(|h| runtime_flavor_name(h.runtime_flavor())),
            cpus: std::thread::available_parallelism().ok().map(|n| n.get()),
        }
    }
}

fn runtime_flavor_name(flavor: tokio::runtime::RuntimeFlavor) -> String {
    match flavor {
        tokio::runtime::RuntimeFlavor::CurrentThread => "current_thread".to_string(),
        tokio::runtime::RuntimeFlavor::MultiThread => "multi_thread".to_string(),
        other => format!("{other:?}"),
    }
}

impl Display for Platform {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.sdk_name, self.sdk_version)?;
        if let Some(hash) = self.git_hash {
            write!(f, " (git {hash})")?;
        }
        write!(f, ", {} {}", self.os, self.arch)?;
        match self.rustc_version {
            Some(v) => write!(f, ", rustc {v}")?,
            None => write!(f, ", rustc unknown")?,
        }
        if let Some(rt) = &self.tokio_runtime {
            write!(f, ", tokio {rt}")?;
        }
        match self.cpus {
            Some(1) => write!(f, ", 1 CPU"),
            Some(n) => write!(f, ", {n} CPUs"),
            None => write!(f, ", CPUs unknown"),
        }
    }
}

/// The facts on the startup line. Redaction tags are applied as it renders, so render it when
/// logging.
pub(crate) struct SdkStartup<'a> {
    pub platform: Platform,
    pub instance_id: InstanceId,
    /// From [`loggable_connection_string`].
    pub connection_string: &'a str,
    pub clusters_open: usize,
    pub effective_config: &'a EffectiveConfig,
}

impl Display for SdkStartup<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}, instance {}, {}, {} Cluster object{} open including this one, config {}",
            self.platform,
            self.instance_id,
            system_data(self.connection_string),
            self.clusters_open,
            if self.clusters_open == 1 { "" } else { "s" },
            self.effective_config,
        )
    }
}

pub(crate) fn log_startup(startup: &SdkStartup<'_>) {
    // Tags its own sensitive values, and holds no credentials.
    info!("SDK started: {}", not_sensitive(startup));
}

/// The connection string as the startup lines show it: the parsed form re-rendered, which drops
/// any `user:password@`. A password holding `/` or `?` is instead parsed as a host and port
/// followed by a path or options (`couchbase://app:1234?pw@host`), so when an `@` follows the
/// host list, the string is not shown.
pub(crate) fn loggable_connection_string(
    raw: &str,
    parsed: &couchbase_connstr::ConnSpec,
) -> String {
    let after_scheme = raw.split_once("://").map_or(raw, |(_, rest)| rest);
    let host_list_end = after_scheme.find(['/', '?']).unwrap_or(after_scheme.len());
    if after_scheme[host_list_end..].contains('@') {
        return "connection string not shown: an '@' after the hosts may be part of a password"
            .to_string();
    }
    parsed.to_string()
}

/// Logs that `Cluster::connect` failed before the startup line, so the SDK build and platform
/// are still logged. `connection_string` is from [`loggable_connection_string`], `None` if it
/// didn't parse; the error is named by its kind only.
pub(crate) fn log_startup_failed(
    platform: &Platform,
    connection_string: Option<&str>,
    error: &crate::error::Error,
) {
    use couchbase_core::tracingcomponent::MetricsName;

    info!(
        "SDK not started: {}, {}, Cluster::connect failed before connecting with {}",
        not_sensitive(platform),
        system_data(connection_string.unwrap_or("connection string not parsed")),
        not_sensitive(error.metrics_name()),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{at_level, capture_logs};

    #[test]
    fn platform_renders_every_fact() {
        let platform = Platform {
            sdk_name: "couchbase",
            sdk_version: "1.2.3",
            git_hash: Some("1a2b3c4d5e6f"),
            os: "linux",
            arch: "x86_64",
            rustc_version: Some("1.88.0 (6b00bc388 2025-06-23)"),
            tokio_runtime: Some("multi_thread".to_string()),
            cpus: Some(8),
        };
        assert_eq!(
            platform.to_string(),
            "couchbase 1.2.3 (git 1a2b3c4d5e6f), linux x86_64, rustc 1.88.0 (6b00bc388 2025-06-23), \
             tokio multi_thread, 8 CPUs"
        );

        let bare = Platform {
            git_hash: None,
            rustc_version: None,
            tokio_runtime: None,
            cpus: None,
            ..platform
        };
        assert_eq!(
            bare.to_string(),
            "couchbase 1.2.3, linux x86_64, rustc unknown, CPUs unknown"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn current_platform_is_filled_in() {
        let platform = Platform::current();
        assert_eq!(platform.sdk_name, "couchbase");
        assert_eq!(platform.sdk_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(platform.os, std::env::consts::OS);
        assert_eq!(platform.tokio_runtime.as_deref(), Some("current_thread"));
        assert!(platform.cpus.unwrap_or(0) >= 1);
        assert!(platform.rustc_version.is_some());
    }

    fn startup_line(conn_str: &str, clusters_open: usize) -> Vec<String> {
        let (_, lines) = capture_logs(|| {
            let config = EffectiveConfig::sample();
            let instance_id = InstanceId::new_random();
            log_startup(&SdkStartup {
                platform: Platform::current(),
                instance_id,
                connection_string: conn_str,
                clusters_open,
                effective_config: &config,
            });
        });
        lines
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn logs_one_info_line_with_every_fact() {
        couchbase_core::log_redaction::set_log_redaction(false);
        let lines = startup_line("couchbases://cb.example.com?kv_connect_timeout=2500", 2);

        let info = at_level(&lines, "INFO");
        assert_eq!(info.len(), 1, "{lines:?}");
        let line = info[0];
        assert!(line.contains("SDK started: couchbase "), "{line}");
        assert!(line.contains(std::env::consts::OS), "{line}");
        assert!(line.contains(std::env::consts::ARCH), "{line}");
        assert!(line.contains("rustc "), "{line}");
        assert!(line.contains("CPU"), "{line}");
        assert!(
            line.contains(", couchbases://cb.example.com?kv_connect_timeout=2500,"),
            "{line}"
        );
        assert!(
            line.contains("2 Cluster objects open including this one"),
            "{line}"
        );
        assert!(line.contains(r#"config {"security":{"#), "{line}");

        // 16 uppercase hex characters, as in HELLO.
        let id = line
            .split("instance ")
            .nth(1)
            .and_then(|s| s.split(',').next())
            .unwrap();
        assert_eq!(id.len(), 16, "{line}");
        assert!(
            id.chars()
                .all(|c| c.is_ascii_digit() || ('A'..='F').contains(&c)),
            "{line}"
        );
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn connection_string_is_system_data() {
        couchbase_core::log_redaction::set_log_redaction(true);
        let lines = startup_line("couchbases://cb.example.com", 1);
        couchbase_core::log_redaction::set_log_redaction(false);

        let line = at_level(&lines, "INFO")[0];
        assert!(
            line.contains(", <sd>couchbases://cb.example.com</sd>,"),
            "{line}"
        );
        assert!(
            line.contains("1 Cluster object open including this one"),
            "{line}"
        );
    }

    #[test]
    #[serial_test::serial(log_redaction)]
    fn credentials_in_the_connection_string_are_not_logged() {
        couchbase_core::log_redaction::set_log_redaction(false);
        let raw = "couchbase://app-user:hun@ter2@cb.example.com/bucket";
        let spec = loggable_connection_string(raw, &couchbase_connstr::parse(raw).unwrap());
        let lines = startup_line(&spec, 1);

        let all = lines.join("\n");
        assert!(all.contains("couchbase://cb.example.com"), "{all}");
        assert!(!all.contains("hun"), "{all}");
        assert!(!all.contains("ter2"), "{all}");
        assert!(!all.contains("app-user"), "{all}");
    }

    #[test]
    fn a_password_with_a_slash_or_question_mark_is_not_shown() {
        for raw in [
            "couchbase://app:1234?abc@cb.example.com",
            "couchbase://app:1234/x@cb.example.com",
            "app:1234?abc@cb.example.com",
        ] {
            let parsed = couchbase_connstr::parse(raw).unwrap();
            let shown = loggable_connection_string(raw, &parsed);
            assert!(!shown.contains("1234"), "{raw} shown as {shown}");
            assert!(!shown.contains("abc"), "{raw} shown as {shown}");
        }
        let raw = "couchbases://u:p@cb.example.com/bucket?network=external";
        assert_eq!(
            loggable_connection_string(raw, &couchbase_connstr::parse(raw).unwrap()),
            "couchbases://cb.example.com?network=external"
        );
    }
}
