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

//! Records the git commit and rustc version the SDK was built from, for the startup log line.
//! Both are best effort: when either can't be found the variable is left unset.
//!
//! The commit comes from `.cargo_vcs_info.json`, which `cargo package` writes into published
//! crates, or else from git, but only when this crate is the checkout's own `sdk/couchbase`, so
//! a crate vendored into an application's repository doesn't report the application's commit.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap_or_default());

    if let Some(hash) = git_hash(&manifest_dir) {
        println!("cargo:rustc-env=COUCHBASE_BUILD_GIT_HASH={hash}");
    }
    if let Some(version) = rustc_version() {
        println!("cargo:rustc-env=COUCHBASE_BUILD_RUSTC_VERSION={version}");
    }
}

const SHORT_HASH_LEN: usize = 12;

fn short(hash: &str) -> Option<String> {
    let hash = hash.trim();
    if hash.len() < 7 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    Some(hash.chars().take(SHORT_HASH_LEN).collect())
}

fn git_hash(manifest_dir: &Path) -> Option<String> {
    let vcs_info = manifest_dir.join(".cargo_vcs_info.json");
    if vcs_info.exists() {
        println!("cargo:rerun-if-changed={}", vcs_info.display());
        return fs::read_to_string(&vcs_info)
            .ok()
            .and_then(|s| sha1_from_vcs_info(&s));
    }

    let toplevel = git(manifest_dir, &["rev-parse", "--show-toplevel"])?;
    let expected = fs::canonicalize(Path::new(&toplevel).join("sdk").join("couchbase")).ok()?;
    if fs::canonicalize(manifest_dir).ok()? != expected {
        return None;
    }

    // Rebuild when the checked-out commit moves (HEAD's reflog changes even when the branch ref
    // is packed). Only existing paths are named: a missing one makes cargo rerun every build.
    for path in [
        git(manifest_dir, &["rev-parse", "--git-path", "HEAD"]),
        git(manifest_dir, &["rev-parse", "--git-path", "logs/HEAD"]),
        git(manifest_dir, &["rev-parse", "--git-path", "packed-refs"]),
        git(manifest_dir, &["symbolic-ref", "-q", "HEAD"])
            .and_then(|r| git(manifest_dir, &["rev-parse", "--git-path", &r])),
    ]
    .into_iter()
    .flatten()
    {
        let path = manifest_dir.join(path);
        if path.exists() {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }

    short(&git(manifest_dir, &["rev-parse", "HEAD"])?)
}

/// The `"sha1"` value of `.cargo_vcs_info.json`, read without a JSON parser:
/// `{"git":{"sha1":"<hash>"},"path_in_vcs":"sdk/couchbase"}`.
fn sha1_from_vcs_info(contents: &str) -> Option<String> {
    let after_key = &contents[contents.find("\"sha1\"")? + "\"sha1\"".len()..];
    let after_colon = after_key.trim_start().strip_prefix(':')?.trim_start();
    let value = after_colon.strip_prefix('"')?;
    short(&value[..value.find('"')?])
}

fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let out = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (!out.is_empty()).then_some(out)
}

/// `rustc 1.88.0 (6b00bc388 2025-06-23)` gives `1.88.0 (6b00bc388 2025-06-23)`.
fn rustc_version() -> Option<String> {
    let rustc = env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let output = Command::new(rustc).arg("--version").output().ok()?;
    if !output.status.success() {
        return None;
    }
    let version = String::from_utf8(output.stdout).ok()?;
    let version = version.trim();
    let version = version.strip_prefix("rustc ").unwrap_or(version);
    (!version.is_empty()).then(|| version.to_string())
}
