// SPDX-License-Identifier: Apache-2.0
//! Records the source commit for the `ready` frame.
use std::{collections::BTreeSet, path::Path, process::Command};

fn git(root: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .current_dir(root)
        // A build started from a git hook inherits the paths of that repository.
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .arg("--no-optional-locks")
        .args(args)
        .output()
        .ok()?;
    let text = output.status.success().then_some(output.stdout)?;
    Some(String::from_utf8(text).ok()?.trim_end().to_owned())
}

/// The commit, and whether the sources differ from it.
fn identity(root: &Path) -> Option<(String, bool)> {
    // An unpacked source archive can lie inside an unrelated repository.
    if !git(root, &["rev-parse", "--show-prefix"])?.is_empty() {
        return None;
    }
    let commit = git(root, &["rev-parse", "--verify", "HEAD"])?;
    let tracked = git(root, &["ls-files"])?;
    let changed = git(root, &["status", "--porcelain", "--untracked-files=no"])?;
    let new = git(
        root,
        &["ls-files", "--others", "--exclude-standard", "crates"],
    )?;

    // Everything the answers above depend on. A path that does not exist would
    // rebuild the crate every time.
    let mut watched: BTreeSet<_> = tracked
        .lines()
        .filter_map(|path| path.split('/').next())
        .map(|name| root.join(name))
        .collect();
    for name in ["HEAD", "index", "logs/HEAD"] {
        watched.insert(root.join(git(root, &["rev-parse", "--git-path", name])?));
    }
    for path in watched.iter().filter(|path| path.exists()) {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    Some((commit, !changed.is_empty() || !new.is_empty()))
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    // Cargo runs this in the package directory.
    let (commit, dirty) = match identity(Path::new("../..")) {
        Some((commit, dirty)) => (commit, dirty.to_string()),
        None => Default::default(),
    };
    // Always set, so that a variable of the caller cannot fill the gap.
    println!("cargo:rustc-env=PI_RUNTIME_COMMIT={commit}");
    println!("cargo:rustc-env=PI_RUNTIME_DIRTY={dirty}");
}
