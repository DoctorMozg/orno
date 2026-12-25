//! Runs the `git` binary for executors that manage worktrees: argv only,
//! never a shell, with the scrubbed environment and process-group
//! supervision commands get.

use std::path::{Path, PathBuf};

use tokio::process::Command;

use super::child_env;
use super::child_guard::{ChildGuard, Finished};
use crate::error::WorktreeError;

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

/// Where a git command runs.
#[derive(Debug, Clone, Copy)]
pub(crate) enum At<'a> {
    /// A directory of the user's repository; git finds the repository itself.
    Repo(&'a Path),
    /// A worktree orno made, addressed by its administrative directory so a
    /// `.git` file the work tree's writer replaced is never followed.
    Tree(&'a Tree),
    /// A pinned worktree with an invocation-scoped, Orno-owned index.
    TreeWithIndex(&'a Tree, &'a Path),
}

impl<'a> From<&'a Path> for At<'a> {
    fn from(dir: &'a Path) -> Self {
        Self::Repo(dir)
    }
}

impl<'a> From<&'a PathBuf> for At<'a> {
    fn from(dir: &'a PathBuf) -> Self {
        Self::Repo(dir)
    }
}

impl<'a> From<&'a Tree> for At<'a> {
    fn from(tree: &'a Tree) -> Self {
        Self::Tree(tree)
    }
}

/// A linked worktree: its files and the git directory that owns them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Tree {
    pub(crate) work: PathBuf,
    /// `<git-common-dir>/worktrees/<id>`, found from the repository's side.
    pub(crate) admin: PathBuf,
}

/// A `git` command without the caller's credentials. `GIT_DIR` and friends
/// from an outer hook would redirect git, so they are dropped too.
pub(crate) fn command() -> Command {
    let mut cmd = Command::new("git");
    child_env::scrub_in_place(&mut cmd);
    cmd
}

/// Run git at `at` to completion.
///
/// A non-zero exit is not an error here; the caller decides what it means.
///
/// Errors: `std::io::Error` when `git` cannot be started or supervised.
pub(crate) async fn run(at: impl Into<At<'_>>, args: &[&str]) -> std::io::Result<GitOutput> {
    let mut cmd = command();
    let at = at.into();
    match at {
        At::Repo(dir) => {
            cmd.arg("-C").arg(dir);
        },
        At::Tree(tree) | At::TreeWithIndex(tree, _) => {
            cmd.current_dir(&tree.work)
                .arg("--git-dir")
                .arg(&tree.admin)
                .arg("--work-tree")
                .arg(&tree.work);
        },
    }
    if matches!(at, At::TreeWithIndex(..)) {
        cmd.args(["-c", "core.splitIndex=false"]);
    }
    // Worktrees hold files an agent wrote, so nothing in them may make git run
    // a program: hooks (a relative `core.hooksPath` points into the tree), an
    // fsmonitor, or a status run inside an embedded repository's config.
    // `-c` values reach the git processes git starts, too.
    cmd.args(["-c", "core.hooksPath=/dev/null"])
        .args(["-c", "core.fsmonitor=false"])
        .args(["-c", "diff.ignoreSubmodules=dirty"])
        .args(args);
    if let At::TreeWithIndex(_, index) = at {
        cmd.env("GIT_INDEX_FILE", index);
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
pub(crate) async fn attempt(
    at: impl Into<At<'_>>,
    args: &[&str],
) -> Result<GitOutput, WorktreeError> {
    run(at, args).await.map_err(|source| WorktreeError::Io {
        context: format!("cannot run `git {}`", args.join(" ")),
        source,
    })
}

/// [`attempt`] that also turns a non-zero exit into an error and returns
/// trimmed stdout.
pub(crate) async fn checked(at: impl Into<At<'_>>, args: &[&str]) -> Result<String, WorktreeError> {
    let out = attempt(at, args).await?;
    if !out.success {
        return Err(WorktreeError::Git {
            args: args.join(" "),
            status: out.status,
            stderr: out.stderr.trim().to_string(),
        });
    }
    Ok(out.stdout.trim().to_string())
}

/// Restore staging without updating its current branch if verification attached HEAD.
pub(crate) async fn restore_detached(tree: &Tree, sha: &str) -> Result<(), WorktreeError> {
    checked(
        tree,
        &["checkout", "--detach", "--force", "--quiet", sha, "--"],
    )
    .await?;
    checked(tree, &["clean", "-fdq"]).await?;
    Ok(())
}

/// A scratch repository with one commit, for tests that run real git.
#[cfg(test)]
pub(crate) mod test_repo {
    use std::path::Path;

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
    /// Under a git hook, an inherited `GIT_INDEX_FILE` would name the developer's own index.
    pub(crate) fn git(dir: &Path, args: &[&str]) -> String {
        let out = super::command()
            .as_std_mut()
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
    use crate::test_support::rerun::{current_test, is_rerun, with_env};

    /// Setting `PATH` or clearing the environment would make std fork the host for each call.
    #[test]
    fn a_git_command_leaves_path_to_the_child() {
        if !is_rerun() {
            with_env(&current_test!(), &[("PATH", "/usr/bin:/bin".as_ref())]);
            return;
        }
        let cmd = super::command();
        let cmd = cmd.as_std();

        assert_eq!(cmd.get_program(), "git");
        assert!(
            cmd.get_envs()
                .all(|(name, value)| name != "PATH" && value.is_none())
        );
        // Only the debug form shows that a command clears its environment.
        assert!(!format!("{cmd:?}").contains("env -i"), "{cmd:?}");
    }

    #[tokio::test]
    async fn an_outer_git_dir_does_not_redirect_git() {
        if !is_rerun() {
            with_env(&current_test!(), &[("GIT_DIR", "/nonexistent".as_ref())]);
            return;
        }
        let repo = tempfile::tempdir().expect("tempdir");
        super::checked(repo.path(), &["init", "-q"])
            .await
            .expect("init");

        let git_dir = super::checked(repo.path(), &["rev-parse", "--git-dir"])
            .await
            .expect("find the repository");

        assert_eq!(git_dir, ".git");
    }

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
