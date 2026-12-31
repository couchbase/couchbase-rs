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
pub(crate) fn parse_cgroup_v2_path(content: &str) -> Option<&str> {
    content
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .map(str::trim_end)
}

pub(crate) fn parse_memory_max(content: &str) -> Option<u64> {
    content.trim().parse().ok()
}

/// The lowest `memory.max` from this process's cgroup up to the root of the hierarchy mounted
/// at `mount`. sysinfo only reads the root's, missing a limit set on an ancestor such as a
/// systemd slice.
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

/// Reads `/proc/self/cgroup` each time, so a cgroup move is picked up.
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
            parse_cgroup_v2_path("1:name=systemd:/x\n0::/system.slice/app.service\n"),
            Some("/system.slice/app.service")
        );
        assert_eq!(parse_cgroup_v2_path("12:memory:/docker/abc\n"), None);
    }

    #[test]
    fn memory_max() {
        assert_eq!(parse_memory_max("max\n"), None);
        assert_eq!(parse_memory_max("536870912\n"), Some(536870912));
        assert_eq!(parse_memory_max(""), None);
    }

    #[test]
    fn memory_limit_is_the_lowest_up_to_the_root() {
        let limit = |cgroup: &str, files: &[(&str, &str)]| {
            let files: HashMap<_, _> = files
                .iter()
                .map(|(k, v)| (format!("/sys/fs/cgroup{k}"), v.to_string()))
                .collect();
            effective_memory_limit("/sys/fs/cgroup", cgroup, |p| files.get(p).cloned())
        };
        assert_eq!(
            limit("/", &[("/memory.max", "1073741824\n")]),
            Some(1073741824)
        );
        assert_eq!(limit("/", &[("/memory.max", "max\n")]), None);
        let tree = [
            ("/a/b/memory.max", "max\n"),
            ("/a/memory.max", "2000\n"),
            ("/memory.max", "3000\n"),
        ];
        assert_eq!(limit("/a/b", &tree), Some(2000));
        let tree = [("/a/b/memory.max", "1000\n"), ("/a/memory.max", "2000\n")];
        assert_eq!(limit("/a/b/", &tree), Some(1000));
        // Inside a container the host's path is not visible, but the root is.
        assert_eq!(
            limit("/docker/abc", &[("/memory.max", "4096\n")]),
            Some(4096)
        );
        assert_eq!(limit("/docker/abc", &[]), None);
    }
}
