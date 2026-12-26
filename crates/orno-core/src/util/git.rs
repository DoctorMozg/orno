//! Runs the `git` binary for executors that manage worktrees: argv only,
//! never a shell, with the scrubbed environment and process-group
//! supervision commands get.

#[cfg(unix)]
use std::ffi::OsStr;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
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

/// Confirmed `.git` directory of a canonical standard checkout containing `repo`,
/// or `None` for linked worktrees, bare repositories, redirected git dirs, or non-repos.
pub(crate) fn standard_dir(repo: &Path) -> Option<PathBuf> {
    let repo = repo.canonicalize().ok()?;
    let common = rev_parse_path(&repo, "--git-common-dir")?;
    if !common.symlink_metadata().ok()?.is_dir()
        || !repo.ancestors().any(|dir| dir.join(".git") == common)
    {
        return None;
    }
    let git_dir = rev_parse_path(&repo, "--git-dir")?;
    let bare = rev_parse_raw(&repo, "--is-bare-repository")?;
    (git_dir == common && bare == b"false").then_some(common)
}

fn rev_parse_raw(repo: &Path, flag: &str) -> Option<Vec<u8>> {
    // Query one flag at a time and strip only Git's trailing line terminator so
    // checkouts with trailing whitespace, newlines, or non-UTF-8 bytes survive.
    let mut cmd = command();
    cmd.arg("-C").arg(repo).args(["rev-parse", flag]);
    let output = cmd.into_std().output().ok()?;
    output.status.success().then_some(())?;
    let bytes = output
        .stdout
        .strip_suffix(b"\r\n")
        .or_else(|| output.stdout.strip_suffix(b"\n"))
        .unwrap_or(&output.stdout);
    Some(bytes.to_vec())
}

fn rev_parse_path(repo: &Path, flag: &str) -> Option<PathBuf> {
    let bytes = rev_parse_raw(repo, flag)?;
    #[cfg(unix)]
    let path = Path::new(OsStr::from_bytes(&bytes));
    #[cfg(not(unix))]
    let path = Path::new(std::str::from_utf8(&bytes).ok()?);
    repo.join(path).canonicalize().ok()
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
pub(crate) mod test_repo;

#[cfg(all(test, unix))]
mod tests;
