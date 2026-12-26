//! Merge node executor: folds worktree branches into a named branch, one at
//! a time, in a staging worktree of its own.
//!
//! The user's checkout and HEAD are never touched. `into` must match a
//! `git.merge_into` glob, and a branch that is checked out anywhere is
//! refused. Each merge is made on a detached HEAD and `into` moves to it only
//! once verify passes, so a run cut off mid-verify leaves `into` unchanged.
//! A conflict or a failed verify is a per-branch result; the queue carries on
//! with the next branch.

mod index_lock;
mod pass;
mod source;

use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::sync::{Arc, PoisonError};

use async_trait::async_trait;
use globset::GlobSet;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tracing::{debug, instrument};

use crate::error::{MergeError, NodeError, PipelineError, WorktreeError};
use crate::events::redactor::Keep;
use crate::events::{EventSink, Redactor};
use crate::pipeline::GitSpec;
use crate::util::git::{self, GitOutput};

use super::{MergeNodeRequest, NodeExecutor, NodeRequest, NodeResponse, WorktreeExecutor};
use pass::Pass;
use source::Source;

/// What [`MergeExecutor`] borrows from the rest of the run.
pub struct MergeDeps {
    /// Owns the run directory and the lock `git worktree add` needs.
    pub worktrees: Arc<WorktreeExecutor>,
    /// Runs the verify command through [`NodeExecutor::run_shell`].
    pub shell: Arc<dyn NodeExecutor>,
    pub sink: Arc<dyn EventSink>,
    pub redactor: Arc<Redactor>,
    /// The spec's `git` block; its `merge_into` says what may be merged into.
    pub git: GitSpec,
    /// Bound for the output tails a result carries.
    pub max_output_bytes: usize,
}

/// [`NodeExecutor`] for `ctx.merge`.
pub struct MergeExecutor {
    deps: MergeDeps,
    allowed: GlobSet,
    /// One turn per target branch: two queues into one branch would race on
    /// its staging worktree.
    queues: std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl std::fmt::Debug for MergeExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeExecutor").finish_non_exhaustive()
    }
}

impl MergeExecutor {
    /// Errors: `PipelineError::Validation` for a `merge_into` glob that does
    /// not compile.
    pub fn new(deps: MergeDeps) -> Result<Self, PipelineError> {
        let allowed = deps.git.merge_matcher()?;
        Ok(Self::with_matcher(deps, allowed))
    }

    /// Construct from a `git.merge_into` matcher already compiled during preflight.
    #[must_use]
    pub(crate) fn with_matcher(deps: MergeDeps, allowed: GlobSet) -> Self {
        Self {
            deps,
            allowed,
            queues: std::sync::Mutex::new(HashMap::new()),
        }
    }

    fn queue_of(&self, into: &str) -> Arc<Mutex<()>> {
        let mut queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(queues.entry(into.to_string()).or_default())
    }

    async fn check_into(&self, into: &str) -> Result<(), MergeError> {
        let invalid = |reason| MergeError::InvalidInto {
            into: into.to_string(),
            reason,
        };
        if into.is_empty() {
            return Err(invalid("it is empty"));
        }
        if into.starts_with('-') {
            return Err(invalid("it must not start with `-`"));
        }
        if !self.allowed.is_match(into) {
            return Err(MergeError::IntoNotAllowed {
                into: into.to_string(),
            });
        }
        let named = format!("refs/heads/{into}");
        let accepted = git::attempt(self.deps.worktrees.repo(), &["check-ref-format", &named])
            .await?
            .success;
        if !accepted {
            return Err(invalid("git does not accept it as a branch name"));
        }
        Ok(())
    }

    /// Both identities a commit and a merge commit need, checked before the
    /// first one is made so a missing identity rejects the call untouched.
    async fn require_identity(&self) -> Result<(), MergeError> {
        for role in ["GIT_COMMITTER_IDENT", "GIT_AUTHOR_IDENT"] {
            let out = git::attempt(self.deps.worktrees.repo(), &["var", role]).await?;
            if !out.success {
                return Err(MergeError::NoIdentity {
                    detail: out.stderr.trim().to_string(),
                });
            }
        }
        Ok(())
    }

    async fn merge(
        &self,
        run_id: &str,
        id: &str,
        req: MergeNodeRequest,
    ) -> Result<Value, MergeError> {
        let MergeNodeRequest {
            into,
            branches,
            verify,
            message,
        } = req;
        if branches.is_empty() {
            return Err(MergeError::NoBranches);
        }
        for (i, branch) in branches.iter().enumerate() {
            if branches[..i].iter().any(|seen| seen.name == branch.name) {
                return Err(MergeError::DuplicateBranch {
                    name: branch.name.clone(),
                });
            }
        }
        self.check_into(&into).await?;
        let queue = self.queue_of(&into);
        let _turn = queue.lock().await;

        let mut sources = Vec::with_capacity(branches.len());
        for branch in &branches {
            sources.push(Source::validate(&self.deps.worktrees, branch).await?);
        }
        let base = sources[0].base.clone();
        self.require_identity().await?;
        let mut prepared = Vec::with_capacity(sources.len());
        for source in &mut sources {
            let guard = source.prepare_commit().await?;
            prepared.push((source, guard));
        }
        // A refused target must leave the source worktrees as they were.
        let (staging, mut published_tip) =
            self.deps.worktrees.staging(run_id, &into, &base).await?;
        debug!(merge.into = %into, staging = %staging.work.display(), "staging ready");
        for (source, guard) in prepared {
            source.commit_pending(guard).await?;
        }

        let pass = Pass {
            exec: self,
            run_id,
            id,
            into: &into,
            staging: &staging,
            verify: verify.as_ref(),
            message: message.as_deref(),
        };
        let mut results = Vec::with_capacity(sources.len());
        for source in &sources {
            let before = published_tip.as_deref().unwrap_or(&base);
            let step = pass.branch(source, before).await?;
            pass.publish(source.name, &step, &mut published_tip).await?;
            results.push(step.to_json(source.name));
        }
        let head_sha = published_tip.as_deref().unwrap_or(&base);
        Ok(json!({ "into": into, "head_sha": head_sha, "results": results }))
    }

    fn tail(&self, text: &str) -> String {
        self.deps
            .redactor
            .redact_bounded(text.trim(), self.deps.max_output_bytes, Keep::Tail)
    }
}

fn git_failure(args: &[&str], out: GitOutput) -> WorktreeError {
    WorktreeError::Git {
        args: args.join(" "),
        status: out.status,
        stderr: out.stderr.trim().to_string(),
    }
}

#[async_trait]
impl NodeExecutor for MergeExecutor {
    #[instrument(
        skip(self, req),
        fields(node.id = %id, node.kind = "merge", pipeline.run_id = %run_id),
    )]
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Merge(req) = req else {
            return Err(NodeError::Execution {
                id: id.to_string(),
                source: io::Error::new(
                    ErrorKind::InvalidInput,
                    "MergeExecutor received non-merge NodeRequest",
                )
                .into(),
            });
        };
        let output = self
            .merge(run_id, id, *req)
            .await
            .map_err(|source| NodeError::Execution {
                id: id.to_string(),
                source: Box::new(source),
            })?;
        Ok(NodeResponse {
            node_id: id.to_string(),
            output,
        })
    }
}

#[cfg(all(test, unix))]
mod index_lock_tests;
#[cfg(all(test, unix))]
mod tests;
