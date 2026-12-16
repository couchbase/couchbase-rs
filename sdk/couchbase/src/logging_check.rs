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

//! Warns on stderr, once per process, when the SDK's INFO logs are not collected, because
//! support can do little for an application without them.

use std::io::Write;
use std::sync::Once;
use tracing::Level;

/// Set to any value other than `0` or `false` to silence the warning.
pub(crate) const DISABLE_ENV_VAR: &str = "COUCHBASE_DISABLE_LOGGING_WARNING";

const NOT_ENABLED_WARNING: &str = "\
[couchbase] WARNING: logging is not enabled for the Couchbase Rust SDK.
[couchbase] Without SDK logs, Couchbase Support is limited in how much it can help diagnose issues.
[couchbase] The SDK logs through the `tracing` crate (and the `log` crate when no `tracing` subscriber
[couchbase] is installed). To enable it, install a subscriber that lets the `couchbase` targets through
[couchbase] at INFO before connecting, for example:
[couchbase]     tracing_subscriber::fmt().with_env_filter(\"info,couchbase=info\").init();";

const INFO_FILTERED_WARNING: &str = "\
[couchbase] WARNING: logging is enabled, but the Couchbase Rust SDK's INFO logs are filtered out.
[couchbase] The SDK logs its key events, such as connections and topology changes, at INFO. Without
[couchbase] them, Couchbase Support is limited in how much it can help diagnose issues.
[couchbase] Many setups default to ERROR or WARN, for example env_logger or EnvFilter without RUST_LOG.
[couchbase] Let INFO through for the `couchbase` targets before connecting, for example with
[couchbase] RUST_LOG=warn,couchbase=info, or:
[couchbase]     tracing_subscriber::fmt().with_env_filter(\"warn,couchbase=info\").init();";

const WARNING_FOOTER: &str = "\
[couchbase] See https://docs.rs/couchbase/latest/couchbase/#logging for details.
[couchbase] To silence this warning, set the COUCHBASE_DISABLE_LOGGING_WARNING=1 environment variable.";

/// Prints a warning to stderr the first time it is called in the process, unless the SDK's INFO
/// logs are enabled, or the warning is disabled through [`DISABLE_ENV_VAR`].
///
/// The check reflects the subscriber active on the calling thread at the time of the call.
pub(crate) fn warn_if_logging_disabled() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        if disabled_by_env(std::env::var(DISABLE_ENV_VAR).ok().as_deref()) {
            return;
        }

        let warning = match sdk_logging() {
            SdkLogging::Info => return,
            SdkLogging::InfoFiltered => INFO_FILTERED_WARNING,
            SdkLogging::NotEnabled => NOT_ENABLED_WARNING,
        };

        // Best-effort: `eprintln!` would panic on an unwritable stderr, failing the connect
        // and poisoning `ONCE`.
        let _ = writeln!(std::io::stderr(), "{warning}\n{WARNING_FOOTER}");
    });
}

fn disabled_by_env(value: Option<&str>) -> bool {
    match value.map(str::trim) {
        None | Some("") => false,
        Some(v) => !(v == "0" || v.eq_ignore_ascii_case("false")),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SdkLogging {
    /// Both SDK crates' INFO lines are recorded.
    Info,
    InfoFiltered,
    NotEnabled,
}

/// Whether a subscriber would record an event on `$target` at `$level`: through `tracing`, or
/// through `log`, which `tracing` forwards to only while no `tracing` subscriber has ever been set.
/// A macro, as `tracing` needs a constant target.
macro_rules! enabled {
    ($target:literal, $level:ident, $log_level:ident) => {
        tracing::event_enabled!(target: $target, Level::$level)
            || (!tracing::dispatcher::has_been_set()
                && log::log_enabled!(target: $target, log::Level::$log_level))
    };
}

/// The key events come from both crates, so INFO must reach both targets.
fn sdk_logging() -> SdkLogging {
    if enabled!("couchbase", INFO, Info) && enabled!("couchbase_core", INFO, Info) {
        SdkLogging::Info
    } else if enabled!("couchbase", ERROR, Error) || enabled!("couchbase_core", ERROR, Error) {
        SdkLogging::InfoFiltered
    } else {
        SdkLogging::NotEnabled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::subscriber::{with_default, NoSubscriber};
    use tracing_subscriber::filter::{filter_fn, Targets};
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::registry;

    fn with_targets<R>(targets: Targets, f: impl FnOnce() -> R) -> R {
        with_default(registry().with(targets), f)
    }

    #[test]
    fn no_subscriber_is_not_enabled() {
        with_default(NoSubscriber::default(), || {
            assert_eq!(sdk_logging(), SdkLogging::NotEnabled);
        });
    }

    #[test]
    fn app_only_filter_is_not_enabled() {
        let targets = Targets::new().with_target("myapp", Level::INFO);
        with_targets(targets, || {
            assert_eq!(sdk_logging(), SdkLogging::NotEnabled)
        });
    }

    #[test]
    fn spans_only_filter_is_not_enabled() {
        let spans_only = filter_fn(|m| m.is_span() && m.target().starts_with("couchbase"));
        with_default(registry().with(spans_only), || {
            assert_eq!(sdk_logging(), SdkLogging::NotEnabled)
        });
    }

    #[test]
    fn default_info_is_enough() {
        let targets = Targets::new().with_default(Level::INFO);
        with_targets(targets, || assert_eq!(sdk_logging(), SdkLogging::Info));
    }

    #[test]
    fn couchbase_target_covers_couchbase_core() {
        // The warnings suggest `couchbase=info`, which relies on targets matching by prefix.
        let targets = Targets::new()
            .with_default(Level::WARN)
            .with_target("couchbase", Level::INFO);
        with_targets(targets, || assert_eq!(sdk_logging(), SdkLogging::Info));
    }

    #[test]
    fn default_below_info_filters_info() {
        // As env_logger and EnvFilter give without RUST_LOG.
        for level in [Level::ERROR, Level::WARN] {
            let targets = Targets::new().with_default(level);
            with_targets(targets, || {
                assert_eq!(sdk_logging(), SdkLogging::InfoFiltered)
            });
        }
    }

    #[test]
    fn one_crate_at_info_filters_info() {
        let core_only = Targets::new().with_target("couchbase_core", Level::INFO);
        with_targets(core_only, || {
            assert_eq!(sdk_logging(), SdkLogging::InfoFiltered)
        });

        let core_lowered = Targets::new()
            .with_target("couchbase", Level::INFO)
            .with_target("couchbase_core", Level::WARN);
        with_targets(core_lowered, || {
            assert_eq!(sdk_logging(), SdkLogging::InfoFiltered)
        });
    }

    #[test]
    fn env_var_values() {
        assert!(!disabled_by_env(None));
        assert!(!disabled_by_env(Some("")));
        assert!(!disabled_by_env(Some("0")));
        assert!(!disabled_by_env(Some("false")));
        assert!(!disabled_by_env(Some(" FALSE ")));
        assert!(disabled_by_env(Some("1")));
        assert!(disabled_by_env(Some("true")));
        assert!(disabled_by_env(Some("yes")));
    }
}
