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

//! Counts the `Cluster` objects open in the process, and warns when there are more than the
//! application allows.
//!
//! A `Cluster` counts from the start of its connect until its last clone is dropped, or until
//! the connect fails or is cancelled. Counting from the start keeps the count exact for
//! concurrent connects, so the startup line and the warning agree.

use couchbase_core::log_redaction::not_sensitive;
use std::sync::atomic::{AtomicUsize, Ordering};
use tracing::warn;

pub(crate) const DEFAULT_MAX_ALLOWED_INSTANCES: usize = 1;

static OPEN_CLUSTERS: AtomicUsize = AtomicUsize::new(0);

/// Counts a `Cluster` that is starting to connect, until the returned guard drops.
pub(crate) fn register_open_cluster() -> OpenClusterGuard {
    register(&OPEN_CLUSTERS)
}

pub(crate) fn warn_if_over_limit(open: usize, limit: usize) {
    if open > limit {
        warn!(
            "{} SDK Cluster objects are now open at once, above the warning limit of {}. This \
             may be a resource leak: reuse a single Cluster object (its clones share one set \
             of connections), and drop every clone of a Cluster when it is no longer needed. \
             If this many is intended, raise the limit with \
             ClusterOptions::max_allowed_instances.",
            not_sensitive(&open),
            not_sensitive(&limit),
        );
    }
}

fn register(counter: &'static AtomicUsize) -> OpenClusterGuard {
    let open = counter.fetch_add(1, Ordering::Relaxed) + 1;
    OpenClusterGuard {
        counter,
        open_at_registration: open,
    }
}

pub(crate) struct OpenClusterGuard {
    counter: &'static AtomicUsize,
    open_at_registration: usize,
}

impl OpenClusterGuard {
    /// The Cluster objects open when this one was counted, including itself.
    pub(crate) fn open_at_registration(&self) -> usize {
        self.open_at_registration
    }
}

impl Drop for OpenClusterGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{at_level, capture_logs};

    #[test]
    fn counts_until_the_guard_drops() {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let open = || COUNTER.load(Ordering::Relaxed);

        let first = register(&COUNTER);
        let second = register(&COUNTER);
        assert_eq!(first.open_at_registration(), 1);
        assert_eq!(second.open_at_registration(), 2);
        assert_eq!(open(), 2);
        drop(first);
        assert_eq!(open(), 1);
        let third = register(&COUNTER);
        assert_eq!(third.open_at_registration(), 2);
        drop((second, third));
        assert_eq!(open(), 0);
    }

    fn warnings(open: usize, limit: usize) -> Vec<String> {
        let ((), lines) = capture_logs(|| warn_if_over_limit(open, limit));
        lines
    }

    #[test]
    fn warns_only_above_the_default_limit() {
        assert!(warnings(1, DEFAULT_MAX_ALLOWED_INSTANCES).is_empty());

        let lines = warnings(2, DEFAULT_MAX_ALLOWED_INSTANCES);
        let warns = at_level(&lines, "WARN");
        assert_eq!(warns.len(), 1, "{lines:?}");
        let line = warns[0];
        assert!(
            line.contains("2 SDK Cluster objects are now open at once"),
            "{line}"
        );
        assert!(line.contains("warning limit of 1"), "{line}");
        assert!(line.contains("reuse a single Cluster object"), "{line}");
        assert!(line.contains("drop every clone"), "{line}");
        assert!(
            line.contains("ClusterOptions::max_allowed_instances"),
            "{line}"
        );
    }

    #[test]
    fn a_raised_limit_is_respected() {
        assert!(warnings(3, 3).is_empty());

        let lines = warnings(4, 3);
        let warns = at_level(&lines, "WARN");
        assert_eq!(warns.len(), 1, "{lines:?}");
        assert!(warns[0].contains("4 SDK Cluster objects"), "{}", warns[0]);
        assert!(warns[0].contains("warning limit of 3"), "{}", warns[0]);
    }
}
