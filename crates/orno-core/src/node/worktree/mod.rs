//! Worktree node executor: gives a call its own checkout of the repository
//! the spec's `git` block names.
//!
//! Worktrees live under `<git-common-dir>/orno-worktrees/<run_id>/<name>`, so
//! they stay out of `git status` and out of tools that walk the file tree.
//! The directory is also the executor's only record of what a run created:
//! a resumed run, whose first calls are answered from a recording, still
//! finds the worktrees an earlier attempt left there.

mod cleanup;
mod git_ops;
mod privacy;

use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tracing::{info, instrument};

pub(crate) use self::privacy::CreateError;
#[cfg(feature = "script")]
pub(crate) use self::privacy::with_worktree_privacy;
use self::privacy::{IdentityRule, admit_path};
use crate::error::{NodeError, WorktreeError};
#[cfg(feature = "script")]
use crate::events::Redactor;
use crate::events::{Event, EventSink};
#[cfg(feature = "script")]
use crate::middleware::ResolvedMiddleware;
use crate::util::git::{self, Tree};

use super::{NodeExecutor, NodeRequest, NodeResponse, WorkspaceProvider, WorktreeNodeRequest};

pub(super) const SOURCE_INDEX_PENDING: &str = "orno-source-index";

/// [`NodeExecutor`] for `ctx.worktree.create` and [`WorkspaceProvider`] for its checkouts.
pub struct WorktreeExecutor {
    /// The repository, resolved against the working directory at run start.
    repo: PathBuf,
    sink: Arc<dyn EventSink>,
    /// Serializes worktree changes and keeps checkout exclusion and ref
    /// publication together.
    add_lock: Mutex<()>,
    /// Names this process created, to tell a duplicate from a worktree an
    /// interrupted attempt of the same run left behind.
    created: std::sync::Mutex<HashSet<String>>,
    /// Policy bound at construction so a missed task-local wrapper cannot disable checks.
    privacy: Option<IdentityRule>,
    /// Per-run names refused by privacy on this executor, drained on `end_run`.
    refused: std::sync::Mutex<HashMap<String, HashSet<String>>>,
}

impl std::fmt::Debug for WorktreeExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorktreeExecutor")
            .field("repo", &self.repo)
            .finish_non_exhaustive()
    }
}

impl WorktreeExecutor {
    /// `repo` is a directory inside the work tree, as `GitSpec::check_repo`
    /// returns it.
    #[must_use]
    pub fn new(repo: PathBuf, sink: Arc<dyn EventSink>) -> Self {
        Self {
            repo,
            sink,
            add_lock: Mutex::new(()),
            created: std::sync::Mutex::new(HashSet::new()),
            privacy: None,
            refused: std::sync::Mutex::new(HashMap::new()),
        }
    }

    #[cfg(feature = "script")]
    #[must_use]
    pub(crate) fn with_privacy(
        repo: PathBuf,
        sink: &Arc<dyn EventSink>,
        redactor: &Arc<Redactor>,
        middleware: &ResolvedMiddleware,
    ) -> Self {
        let mut exec = Self::new(repo, Arc::clone(sink));
        exec.privacy = Some(IdentityRule::new(Arc::clone(redactor), middleware.clone()));
        exec
    }

    fn admit_target(
        &self,
        path: &Path,
        identity: impl Fn() -> Value,
    ) -> Result<PathBuf, CreateError> {
        admit_path(self.privacy.as_ref(), path, identity)
    }

    fn take_refused(&self, run_id: &str) -> HashSet<String> {
        self.refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(run_id)
            .unwrap_or_default()
    }

    /// The repository's directory, as the run resolved it.
    pub(crate) fn repo(&self) -> &Path {
        &self.repo
    }
}

/// The actual commit and ref of a checkout. Git prints `HEAD` for a detached ref.
#[derive(PartialEq, Eq)]
pub(super) struct CheckoutHead {
    pub(super) sha: String,
    pub(super) reference: String,
}

impl CheckoutHead {
    pub(super) async fn read(tree: &Tree) -> Result<Self, WorktreeError> {
        let head =
            git::checked(tree, &["rev-parse", "HEAD", "--symbolic-full-name", "HEAD"]).await?;
        let (sha, reference) = head.split_once('\n').ok_or_else(|| WorktreeError::Io {
            context: format!("cannot identify checkout at `{}`", tree.work.display()),
            source: std::io::Error::new(ErrorKind::InvalidData, "Git did not report the HEAD ref"),
        })?;
        Ok(Self {
            sha: sha.to_string(),
            reference: reference.to_string(),
        })
    }
}

/// What git made.
#[derive(Debug)]
struct Created {
    path: String,
    branch: String,
    base_sha: String,
}

impl Created {
    fn output(&self, name: &str, base: &str) -> Value {
        json!({
            "name": name,
            "path": self.path,
            "branch": self.branch,
            "base": base,
            "base_sha": self.base_sha,
        })
    }
}

pub(crate) fn branch_of(run_id: &str, name: &str) -> String {
    format!("orno/{run_id}/{name}")
}

/// Directory name of the staging worktree for merge target `into`; the hash
/// keeps it one safe component whatever the branch name holds.
fn staging_name(into: &str) -> String {
    let hash = blake3::hash(into.as_bytes()).to_hex();
    format!("{STAGING_PREFIX}{}", &hash.as_str()[..32])
}

const STAGING_PREFIX: &str = ".merge-";

fn is_staging(name: &str) -> bool {
    name.starts_with(STAGING_PREFIX)
}

/// The worktree path that has `branch_ref` checked out, per
/// `git worktree list --porcelain`.
fn checked_out_at<'a>(listing: &'a str, branch_ref: &str) -> Option<&'a str> {
    listing.split("\n\n").find_map(|block| {
        let mut path = None;
        let mut on_branch = false;
        for line in block.lines() {
            if let Some(found) = line.strip_prefix("worktree ") {
                path = Some(found);
            } else if line.strip_prefix("branch ") == Some(branch_ref) {
                on_branch = true;
            }
        }
        path.filter(|_| on_branch)
    })
}

/// A name becomes both a directory and the last part of a branch, so it is
/// one plain component.
fn check_name(name: &str) -> Result<(), WorktreeError> {
    let invalid = |reason| WorktreeError::InvalidName {
        name: name.to_string(),
        reason,
    };
    if name.is_empty() {
        return Err(invalid("it is empty"));
    }
    if name == "." || name == ".." {
        return Err(invalid("it is a directory reference"));
    }
    if name.starts_with('-') {
        return Err(invalid("it must not start with `-`"));
    }
    // `.merge-*` directories belong to `ctx.merge`'s staging worktrees.
    if name.starts_with('.') {
        return Err(invalid("it must not start with `.`"));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(invalid(
            "only letters, digits, `.`, `_` and `-` are allowed",
        ));
    }
    Ok(())
}

/// The `(name, path)` of each directory in a run's worktree directory.
fn list_worktrees(dir: &Path) -> Vec<(String, PathBuf)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        // No directory: the run never created a worktree.
        return Vec::new();
    };
    let mut found: Vec<(String, PathBuf)> = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir())
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                entry.path(),
            )
        })
        .collect();
    found.sort();
    found
}

#[async_trait]
impl NodeExecutor for WorktreeExecutor {
    #[instrument(
        skip(self, req),
        fields(node.id = %id, node.kind = "worktree", pipeline.run_id = %run_id),
    )]
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Worktree(WorktreeNodeRequest { name, base }) = req else {
            return Err(NodeError::Execution {
                id: id.to_string(),
                source: std::io::Error::new(
                    ErrorKind::InvalidInput,
                    "WorktreeExecutor received non-worktree NodeRequest",
                )
                .into(),
            });
        };
        let made =
            self.create(run_id, &name, &base)
                .await
                .map_err(|source| NodeError::Execution {
                    id: id.to_string(),
                    source: Box::new(source),
                })?;
        info!(worktree.name = %name, worktree.path = %made.path, base.sha = %made.base_sha, "worktree created");
        self.sink
            .record(Event::WorktreeCreated {
                run_id: run_id.to_string(),
                node_id: id.to_string(),
                name: name.clone(),
                path: made.path.clone(),
                branch: made.branch.clone(),
                base: base.clone(),
                base_sha: made.base_sha.clone(),
            })
            .await;
        Ok(NodeResponse {
            node_id: id.to_string(),
            output: made.output(&name, &base),
        })
    }
}

#[async_trait]
impl WorkspaceProvider for WorktreeExecutor {
    async fn locate(&self, run_id: &str, name: &str, path: &str) -> Result<PathBuf, NodeError> {
        self.locate_worktree(run_id, name, path)
            .await
            .map_err(|source| NodeError::Execution {
                id: name.to_string(),
                source: Box::new(source),
            })
    }

    async fn finish_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
        self.end_run(run_id, run_ok).await
    }
}

#[cfg(test)]
mod tests;
