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

use std::process::Command;
use std::{env, fs};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    // Only in a crate packaged by cargo, so never an application's own commit.
    if let Some(hash) = fs::read_to_string(".cargo_vcs_info.json")
        .ok()
        .and_then(|s| sha1(&s))
    {
        println!("cargo:rustc-env=COUCHBASE_BUILD_GIT_HASH={hash}");
    }
    if let Some(version) = rustc_version() {
        println!("cargo:rustc-env=COUCHBASE_BUILD_RUSTC_VERSION={version}");
    }
}

/// From `{"git":{"sha1":"<hash>"},...}`, without a JSON parser.
fn sha1(vcs_info: &str) -> Option<String> {
    let rest = &vcs_info[vcs_info.find("\"sha1\"")? + "\"sha1\"".len()..];
    let rest = &rest[rest.find('"')? + 1..];
    let hash = &rest[..rest.find('"')?];
    hash.chars()
        .all(|c| c.is_ascii_hexdigit())
        .then(|| hash.chars().take(12).collect())
}

fn rustc_version() -> Option<String> {
    let rustc = env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let output = Command::new(rustc).arg("--version").output().ok()?;
    let version = String::from_utf8(output.stdout).ok()?;
    let version = version.trim().strip_prefix("rustc ")?;
    (output.status.success() && !version.is_empty()).then(|| version.to_string())
}
