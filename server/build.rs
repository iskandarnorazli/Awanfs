//! Build facts for `awanfs --version` (#649): the git commit and the target triple.
//!
//! The commit comes from `AWANFS_GIT_COMMIT` when set (CI and the Dockerfile pass it), else
//! from `git rev-parse --short=12 HEAD` plus `-dirty` when the tree differs, else `unknown`.
//! The build never fails for lack of git.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8(out.stdout).ok()?.trim().to_string())
}

fn main() {
    println!("cargo:rerun-if-env-changed=AWANFS_GIT_COMMIT");
    if let Some(top) = git(&["rev-parse", "--show-toplevel"]) {
        for f in ["HEAD", "index"] {
            if let Some(p) = git(&["rev-parse", "--git-path", f]) {
                let path = std::path::Path::new(&top).join(&p);
                let path = if std::path::Path::new(&p).is_absolute() { std::path::PathBuf::from(&p) } else { path };
                if path.exists() {
                    println!("cargo:rerun-if-changed={}", path.display());
                }
            }
        }
    }
    let commit = match std::env::var("AWANFS_GIT_COMMIT").ok().filter(|s| !s.is_empty()) {
        Some(c) => c,
        None => match git(&["rev-parse", "--short=12", "HEAD"]) {
            Some(head) => {
                let dirty = git(&["status", "--porcelain", "--untracked-files=no"]).is_some_and(|s| !s.is_empty());
                if dirty { format!("{}-dirty", head) } else { head }
            }
            None => "unknown".to_string(),
        },
    };
    println!("cargo:rustc-env=AWANFS_BUILD_COMMIT={}", commit);
    println!("cargo:rustc-env=AWANFS_BUILD_TARGET={}", std::env::var("TARGET").unwrap_or_default());
}
