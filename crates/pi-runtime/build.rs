// SPDX-License-Identifier: Apache-2.0
//! Stamp the built executable, never the repository it happens to run in.
use std::{env, path::Path, process::Command};

fn git(root: &Path, args: &[&str]) -> Option<Vec<u8>> {
    let output = Command::new("git")
        .current_dir(root)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .arg("--no-optional-locks")
        .args(args)
        .output()
        .ok()?;
    output.status.success().then_some(output.stdout)
}

fn identity(root: &Path) -> Option<(String, bool)> {
    // A source archive can sit inside a host project's unrelated checkout.
    if !root.join(".git").exists() {
        return None;
    }
    let head = git(root, &["rev-parse", "--verify", "HEAD^{commit}"])?;
    let commit = std::str::from_utf8(&head).ok()?.trim();
    if !matches!(commit.len(), 40 | 64) || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let status = git(
        root,
        &["status", "--porcelain=v1", "-z", "--untracked-files=normal"],
    )?;
    Some((commit.to_owned(), !status.is_empty()))
}

fn main() {
    // A new untracked path anywhere in the worktree can change the answer.
    // Watch an intentionally absent file to recheck on every Cargo invocation
    // without recursively watching the build output inside the workspace.
    if let Some(out) = env::var_os("OUT_DIR") {
        println!(
            "cargo:rerun-if-changed={}",
            Path::new(&out).join("always-check-git").display()
        );
    }
    let (commit, dirty) = match identity(Path::new("../..")) {
        Some((commit, dirty)) => (commit, dirty.to_string()),
        None => Default::default(),
    };
    println!("cargo:rustc-env=PI_RUNTIME_COMMIT={commit}");
    println!("cargo:rustc-env=PI_RUNTIME_DIRTY={dirty}");
    println!(
        "cargo:rustc-env=PI_RUNTIME_TARGET={}",
        env::var("TARGET").expect("Cargo must supply TARGET")
    );
}
