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
//! Linux: the cgroup v2 memory limit (`memory.max`), read from files. sysinfo reads only the
//! limit at the cgroup mount's root; this also finds one set on an ancestor cgroup, such as a
//! systemd slice, when the process has no cgroup namespace of its own.
//!
//! The parsers are pure functions over the file contents, so they are tested on every platform.

/// Finds this process's cgroup v2 path in `/proc/self/cgroup` (the `0::<path>` line).
pub(crate) fn parse_cgroup_v2_path(content: &str) -> Option<&str> {
    content
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .map(str::trim_end)
}

/// The value of a cgroup v2 `memory.max`. `None` for `max` (no limit) or anything unparseable.
pub(crate) fn parse_memory_max(content: &str) -> Option<u64> {
    content.trim().parse().ok()
}

/// The effective cgroup v2 memory limit: the lowest `memory.max` from this process's cgroup up
/// to the root of the hierarchy mounted at `mount`.
///
/// `read` returns a file's contents, or `None` if it cannot be read. Inside a container with its
/// own cgroup namespace the path is `/`, so this reads `<mount>/memory.max`. Without one, the
/// path names a cgroup that may not be visible at `mount`; those levels are skipped and the root
/// still counts.
pub(crate) fn effective_memory_limit(
    mount: &str,
    cgroup_path: &str,
    read: impl Fn(&str) -> Option<String>,
) -> Option<u64> {
    let mut limit: Option<u64> = None;
    let mut path = cgroup_path.trim_end_matches('/');
    loop {
        if let Some(value) = read(&format!("{mount}{path}/memory.max"))
            .as_deref()
            .and_then(parse_memory_max)
        {
            limit = Some(limit.map_or(value, |l| l.min(value)));
        }
        if path.is_empty() {
            return limit;
        }
        path = &path[..path.rfind('/').unwrap_or(0)];
    }
}

/// The effective memory limit for this process, if any. Reads `/proc/self/cgroup` each time: it
/// is called once per sub-window, so a cgroup move is picked up.
#[cfg(target_os = "linux")]
pub(super) fn memory_limit_bytes() -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    let cgroups = read("/proc/self/cgroup")?;
    effective_memory_limit("/sys/fs/cgroup", parse_cgroup_v2_path(&cgroups)?, read)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn cgroup_v2_path() {
        assert_eq!(parse_cgroup_v2_path("0::/\n"), Some("/"));
        assert_eq!(
            parse_cgroup_v2_path("0::/system.slice/app.service\n"),
            Some("/system.slice/app.service")
        );
        // cgroup v1 only: no unified line.
        assert_eq!(
            parse_cgroup_v2_path("12:memory:/docker/abc\n11:cpu:/docker/abc\n"),
            None
        );
        // Hybrid: v1 controllers plus the unified line.
        assert_eq!(
            parse_cgroup_v2_path("1:name=systemd:/x\n0::/user.slice\n"),
            Some("/user.slice")
        );
    }

    #[test]
    fn memory_max() {
        assert_eq!(parse_memory_max("max\n"), None);
        assert_eq!(parse_memory_max("536870912\n"), Some(536870912));
        assert_eq!(parse_memory_max(""), None);
    }

    fn fs(files: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let files: HashMap<String, String> = files
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |p| files.get(p).cloned()
    }

    #[test]
    fn memory_limit_in_own_namespace() {
        let read = fs(&[("/sys/fs/cgroup/memory.max", "1073741824\n")]);
        assert_eq!(
            effective_memory_limit("/sys/fs/cgroup", "/", read),
            Some(1073741824)
        );
        let read = fs(&[("/sys/fs/cgroup/memory.max", "max\n")]);
        assert_eq!(effective_memory_limit("/sys/fs/cgroup", "/", read), None);
    }

    #[test]
    fn memory_limit_is_lowest_ancestor() {
        let read = fs(&[
            ("/sys/fs/cgroup/a/b/memory.max", "max\n"),
            ("/sys/fs/cgroup/a/memory.max", "2000\n"),
            ("/sys/fs/cgroup/memory.max", "3000\n"),
        ]);
        assert_eq!(
            effective_memory_limit("/sys/fs/cgroup", "/a/b", read),
            Some(2000)
        );
        let read = fs(&[
            ("/sys/fs/cgroup/a/b/memory.max", "1000\n"),
            ("/sys/fs/cgroup/a/memory.max", "2000\n"),
        ]);
        assert_eq!(
            effective_memory_limit("/sys/fs/cgroup", "/a/b/", read),
            Some(1000)
        );
    }

    #[test]
    fn memory_limit_without_namespace_falls_back_to_root() {
        // The host path is not visible inside the container's mount; its root is.
        let read = fs(&[("/sys/fs/cgroup/memory.max", "4096\n")]);
        assert_eq!(
            effective_memory_limit("/sys/fs/cgroup", "/docker/abc", read),
            Some(4096)
        );
        assert_eq!(
            effective_memory_limit("/sys/fs/cgroup", "/docker/abc", fs(&[])),
            None
        );
    }
}
