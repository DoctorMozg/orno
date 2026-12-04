//! Runs the `git` binary for executors that manage worktrees: argv only,
//! never a shell, with the scrubbed environment and process-group
//! supervision commands get.

use std::path::Path;

use tokio::process::Command;

use super::child_guard::{ChildGuard, Finished};
use crate::error::WorktreeError;
use crate::node::shell::SAFE_ENV_VARS;

/// Enough for any git message these calls produce.
const CAPTURE_BYTES: usize = 1024 * 1024;

/// What a finished `git` invocation printed.
#[derive(Debug)]
pub(crate) struct GitOutput {
    pub(crate) success: bool,
    /// The exit status as the platform prints it, for error messages.
    pub(crate) status: String,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

/// Run `git -C <dir> <args…>` to completion.
///
/// A non-zero exit is not an error here; the caller decides what it means.
///
/// Errors: `std::io::Error` when `git` cannot be started or supervised.
pub(crate) async fn run(dir: &Path, args: &[&str]) -> std::io::Result<GitOutput> {
    let mut cmd = Command::new("git");
    // A relative `core.hooksPath` puts hooks inside the worktree an agent
    // writes, so orno's own commits and merges would run its code unsandboxed.
    cmd.arg("-C")
        .arg(dir)
        .args(["-c", "core.hooksPath=/dev/null"])
        .args(args)
        .env_clear();
    // `GIT_DIR` and friends from an outer hook would redirect `-C`, so the
    // environment is rebuilt from the same allowlist commands get.
    for name in SAFE_ENV_VARS {
        if let Ok(value) = std::env::var(name) {
            cmd.env(name, value);
        }
    }
    let finished = ChildGuard::spawn(&mut cmd, None)?
        .run_capped_within(CAPTURE_BYTES, None)
        .await?;
    let Finished::Exited(done) = finished else {
        return Err(std::io::Error::other("git was cut off by a time limit"));
    };
    Ok(GitOutput {
        success: done.status.success(),
        status: done.status.to_string(),
        stdout: String::from_utf8_lossy(&done.stdout.bytes).into_owned(),
        stderr: String::from_utf8_lossy(&done.stderr.bytes).into_owned(),
    })
}

/// [`run`] with a failure to start git as a [`WorktreeError`].
pub(crate) async fn attempt(dir: &Path, args: &[&str]) -> Result<GitOutput, WorktreeError> {
    run(dir, args).await.map_err(|source| WorktreeError::Io {
        context: format!("cannot run `git {}`", args.join(" ")),
        source,
    })
}

/// [`attempt`] that also turns a non-zero exit into an error and returns
/// trimmed stdout.
pub(crate) async fn checked(dir: &Path, args: &[&str]) -> Result<String, WorktreeError> {
    let out = attempt(dir, args).await?;
    if !out.success {
        return Err(WorktreeError::Git {
            args: args.join(" "),
            status: out.status,
            stderr: out.stderr.trim().to_string(),
        });
    }
    Ok(out.stdout.trim().to_string())
}

/// A scratch repository with one commit, for tests that run real git.
#[cfg(test)]
pub(crate) mod test_repo {
    use std::path::Path;
    use std::process::Command;

    use tempfile::TempDir;

    /// `git init` with a local identity and one commit on `main`.
    pub(crate) fn init() -> TempDir {
        let dir = TempDir::new().expect("tempdir");
        git(dir.path(), &["init", "-q", "-b", "main"]);
        git(dir.path(), &["config", "user.name", "orno test"]);
        git(
            dir.path(),
            &["config", "user.email", "orno@example.invalid"],
        );
        git(dir.path(), &["config", "commit.gpgsign", "false"]);
        std::fs::write(dir.path().join("a.txt"), "one\n").expect("write");
        git(dir.path(), &["add", "a.txt"]);
        git(dir.path(), &["commit", "-q", "-m", "first"]);
        dir
    }

    /// Run git in `dir` and return trimmed stdout; panics on failure.
    pub(crate) fn git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .expect("git runs");
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::test_repo;

    #[tokio::test]
    async fn hooks_from_the_work_tree_never_run() {
        let repo = test_repo::init();
        let marker = repo.path().join("hook-ran");
        let hooks = repo.path().join(".hooks");
        std::fs::create_dir(&hooks).expect("mkdir");
        let hook = hooks.join("pre-commit");
        std::fs::write(&hook, format!("#!/bin/sh\ntouch '{}'\n", marker.display()))
            .expect("write hook");
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        test_repo::git(repo.path(), &["config", "core.hooksPath", ".hooks"]);
        std::fs::write(repo.path().join("b.txt"), "two\n").expect("write");

        super::checked(repo.path(), &["add", "-A"])
            .await
            .expect("add");
        super::checked(repo.path(), &["commit", "-q", "-m", "second"])
            .await
            .expect("commit");

        test_repo::git(
            repo.path(),
            &["commit", "-q", "--allow-empty", "-m", "control"],
        );
        assert!(marker.exists(), "control: plain git runs the hook");
        std::fs::remove_file(&marker).expect("rm");
        super::checked(
            repo.path(),
            &["commit", "-q", "--allow-empty", "-m", "third"],
        )
        .await
        .expect("commit");
        assert!(!marker.exists(), "orno's git must not run work-tree hooks");
    }
}
