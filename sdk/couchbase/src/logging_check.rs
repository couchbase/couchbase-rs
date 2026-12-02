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

//! Warns on stderr, once per process, when the SDK's logs are not collected, because support
//! can do little for an application without them.

use std::io::Write;
use std::sync::Once;
use tracing::Level;

/// Set to any value other than `0` or `false` to silence the warning.
pub(crate) const DISABLE_ENV_VAR: &str = "COUCHBASE_DISABLE_LOGGING_WARNING";

const WARNING: &str = "\
[couchbase] WARNING: logging is not enabled for the Couchbase Rust SDK.
[couchbase] Without SDK logs, Couchbase Support is limited in how much it can help diagnose issues.
[couchbase] The SDK logs through the `tracing` crate (and the `log` crate when no `tracing` subscriber
[couchbase] is installed). To enable it, install a subscriber that lets the `couchbase` targets through
[couchbase] before connecting, for example:
[couchbase]     tracing_subscriber::fmt().with_env_filter(\"info,couchbase=info\").init();
[couchbase] See https://docs.rs/couchbase/latest/couchbase/#logging for details.
[couchbase] To silence this warning, set the COUCHBASE_DISABLE_LOGGING_WARNING=1 environment variable.";

/// Prints the warning to stderr the first time it is called in the process, unless the SDK's
/// logs are enabled, or the warning is disabled through [`DISABLE_ENV_VAR`].
///
/// The check reflects the subscriber active on the calling thread at the time of the call.
pub(crate) fn warn_if_logging_disabled() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        if !disabled_by_env(std::env::var(DISABLE_ENV_VAR).ok().as_deref())
            && !sdk_logging_enabled()
        {
            // Best-effort: `eprintln!` would panic on an unwritable stderr, failing the connect
            // and poisoning `ONCE`.
            let _ = writeln!(std::io::stderr(), "{WARNING}");
        }
    });
}

fn disabled_by_env(value: Option<&str>) -> bool {
    match value.map(str::trim) {
        None | Some("") => false,
        Some(v) => !(v == "0" || v.eq_ignore_ascii_case("false")),
    }
}

/// Whether a subscriber would record any of the SDK's logs, even only its errors: through
/// `tracing`, or through `log`, which `tracing` forwards to only while no `tracing` subscriber
/// has ever been set.
fn sdk_logging_enabled() -> bool {
    tracing::event_enabled!(target: "couchbase", Level::ERROR)
        || tracing::event_enabled!(target: "couchbase_core", Level::ERROR)
        || (!tracing::dispatcher::has_been_set()
            && (log::log_enabled!(target: "couchbase", log::Level::Error)
                || log::log_enabled!(target: "couchbase_core", log::Level::Error)))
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
            assert!(!sdk_logging_enabled());
        });
    }

    #[test]
    fn app_only_filter_is_not_enabled() {
        let targets = Targets::new().with_target("myapp", Level::INFO);
        with_targets(targets, || assert!(!sdk_logging_enabled()));
    }

    #[test]
    fn default_level_enables_logging() {
        let targets = Targets::new().with_default(Level::INFO);
        with_targets(targets, || assert!(sdk_logging_enabled()));
    }

    #[test]
    fn core_target_enables_logging() {
        let targets = Targets::new().with_target("couchbase_core", Level::WARN);
        with_targets(targets, || assert!(sdk_logging_enabled()));
    }

    #[test]
    fn sdk_target_enables_logging() {
        let targets = Targets::new().with_target("couchbase", Level::WARN);
        with_targets(targets, || assert!(sdk_logging_enabled()));
    }

    #[test]
    fn error_only_enables_logging() {
        let targets = Targets::new().with_target("couchbase", Level::ERROR);
        with_targets(targets, || assert!(sdk_logging_enabled()));
    }

    #[test]
    fn spans_only_filter_is_not_enabled() {
        let spans_only = filter_fn(|m| m.is_span() && m.target().starts_with("couchbase"));
        with_default(registry().with(spans_only), || {
            assert!(!sdk_logging_enabled())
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
