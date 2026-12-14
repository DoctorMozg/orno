//! Merge node executor: folds worktree branches into a named branch, one at
//! a time, in a staging worktree of its own.
//!
//! The user's checkout and HEAD are never touched. `into` must match a
//! `git.merge_into` glob, and a branch that is checked out anywhere is
//! refused. Each merge is made on a detached HEAD and `into` moves to it only
//! once verify passes, so a run cut off mid-verify leaves `into` unchanged.
//! A conflict or a failed verify is a per-branch result; the queue carries on
//! with the next branch.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError};

use async_trait::async_trait;
use globset::GlobSet;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tracing::{debug, info, instrument, warn};

use crate::error::{MergeError, NodeError, PipelineError, WorktreeError};
use crate::events::redactor::Keep;
use crate::events::{Event, EventSink, MergeStatus, Redactor};
use crate::pipeline::GitSpec;
use crate::util::git::{self, GitOutput, Tree};

use super::worktree::{WorktreeExecutor, branch_of};
use super::{
    MergeBranch, MergeNodeRequest, NodeExecutor, NodeRequest, NodeResponse, ShellNodeRequest,
    move_sandbox_from_current_dir,
};

/// What [`MergeExecutor`] borrows from the rest of the run.
pub struct MergeDeps {
    /// Owns the run directory and the lock `git worktree add` needs.
    pub worktrees: Arc<WorktreeExecutor>,
    /// Runs the verify command.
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
        Ok(Self {
            allowed: deps.git.merge_matcher()?,
            deps,
            queues: std::sync::Mutex::new(HashMap::new()),
        })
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

    /// Commit what a worktree holds uncommitted, so the merge sees it.
    async fn commit_pending(&self, branch: &MergeBranch) -> Result<(), MergeError> {
        let tree = self.deps.worktrees.tree(&branch.dir).await?;
        if git::checked(&tree, &["status", "--porcelain"])
            .await?
            .is_empty()
        {
            return Ok(());
        }
        git::checked(&tree, &["add", "-A"]).await?;
        let message = format!("orno: {}", branch.name);
        git::checked(&tree, &["commit", "-q", "-m", &message]).await?;
        info!(worktree.name = %branch.name, "committed uncommitted changes before merging");
        Ok(())
    }

    /// The recorded base must be a commit the branch grew from; it seeds
    /// `into` when `into` does not exist yet.
    async fn check_base(&self, first: &MergeBranch) -> Result<(), MergeError> {
        let base = &first.base_sha;
        let invalid = || MergeError::InvalidBase {
            name: first.name.clone(),
            base_sha: base.clone(),
        };
        if base.is_empty() || base.starts_with('-') {
            return Err(invalid());
        }
        let tree = self.deps.worktrees.tree(&first.dir).await?;
        let ancestor = git::attempt(&tree, &["merge-base", "--is-ancestor", base, "HEAD"])
            .await?
            .success;
        if ancestor { Ok(()) } else { Err(invalid()) }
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
        let Some(first) = branches.first() else {
            return Err(MergeError::NoBranches);
        };
        for (i, branch) in branches.iter().enumerate() {
            if branches[..i].iter().any(|seen| seen.name == branch.name) {
                return Err(MergeError::DuplicateBranch {
                    name: branch.name.clone(),
                });
            }
        }
        self.check_into(&into).await?;
        self.check_base(first).await?;

        let queue = self.queue_of(&into);
        let _turn = queue.lock().await;
        self.require_identity().await?;
        // Staging first: a refused `into` must leave the worktrees as they were.
        let staging = self
            .deps
            .worktrees
            .staging(run_id, &into, &first.base_sha)
            .await?;
        debug!(merge.into = %into, staging = %staging.work.display(), "staging ready");
        for branch in &branches {
            self.commit_pending(branch).await?;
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
        let mut results = Vec::with_capacity(branches.len());
        for branch in &branches {
            let step = pass.branch(branch).await?;
            self.deps
                .sink
                .record(Event::MergeStep {
                    run_id: run_id.to_string(),
                    node_id: id.to_string(),
                    into: into.clone(),
                    branch: branch.name.clone(),
                    status: step.status,
                    sha: step.sha.clone(),
                    stderr_tail: step.stderr_tail.clone(),
                })
                .await;
            results.push(step.to_json(&branch.name));
        }
        let head_sha = git::checked(&staging, &["rev-parse", "HEAD"]).await?;
        Ok(json!({ "into": into, "head_sha": head_sha, "results": results }))
    }

    fn tail(&self, text: &str) -> String {
        self.deps
            .redactor
            .redact_bounded(text.trim(), self.deps.max_output_bytes, Keep::Tail)
    }
}

/// How one branch fared.
struct Step {
    status: MergeStatus,
    sha: Option<String>,
    stderr_tail: Option<String>,
}

impl Step {
    fn to_json(&self, name: &str) -> Value {
        let mut entry = json!({ "name": name, "status": self.status });
        if let Some(sha) = &self.sha {
            entry["sha"] = json!(sha);
        }
        if let Some(tail) = &self.stderr_tail {
            entry["stderr_tail"] = json!(tail);
        }
        entry
    }

    fn merged(sha: String) -> Self {
        Self {
            status: MergeStatus::Merged,
            sha: Some(sha),
            stderr_tail: None,
        }
    }

    fn failed(status: MergeStatus, tail: String) -> Self {
        Self {
            status,
            sha: None,
            stderr_tail: Some(tail),
        }
    }
}

/// One queue being worked through in a staging worktree.
struct Pass<'a> {
    exec: &'a MergeExecutor,
    run_id: &'a str,
    id: &'a str,
    into: &'a str,
    staging: &'a Tree,
    verify: Option<&'a ShellNodeRequest>,
    message: Option<&'a str>,
}

impl Pass<'_> {
    async fn head(&self) -> Result<String, WorktreeError> {
        git::checked(self.staging, &["rev-parse", "HEAD"]).await
    }

    async fn branch(&self, branch: &MergeBranch) -> Result<Step, MergeError> {
        let before = self.head().await?;
        let step = match self.merge_in(branch).await? {
            Some(failed) => failed,
            None => self.verified(branch, &before).await?,
        };
        if let Some(sha) = &step.sha {
            self.exec
                .deps
                .worktrees
                .advance(self.into, sha, &before)
                .await?;
        }
        info!(
            merge.into = %self.into,
            merge.branch = %branch.name,
            merge.status = ?step.status,
            "merge step finished"
        );
        Ok(step)
    }

    /// `Some` when git could not combine the branch with `into`.
    async fn merge_in(&self, branch: &MergeBranch) -> Result<Option<Step>, MergeError> {
        let default_message = format!("orno: merge {}", branch.name);
        let message = self.message.unwrap_or(&default_message);
        let source = branch_of(self.run_id, &branch.name);
        let args = ["merge", "--no-ff", "-m", message, &source];
        let out = git::attempt(self.staging, &args).await?;
        if out.success {
            return Ok(None);
        }
        // Git leaves MERGE_HEAD behind only for a merge that stopped on
        // conflicts; anything else is a failure of git itself.
        let conflicted = git::attempt(self.staging, &["rev-parse", "-q", "--verify", "MERGE_HEAD"])
            .await?
            .success;
        if !conflicted {
            return Err(git_failure(&args, out).into());
        }
        git::checked(self.staging, &["merge", "--abort"]).await?;
        let shown = format!("{}\n{}", out.stdout.trim(), out.stderr.trim());
        Ok(Some(Step::failed(
            MergeStatus::Conflict,
            self.exec.tail(&shown),
        )))
    }

    /// Run the verify command on the merge; on failure put the staging back
    /// at `before`. Either way the tree is left as the merge made it, since
    /// a verify that rewrites tracked files would spoil the next merge.
    async fn verified(&self, branch: &MergeBranch, before: &str) -> Result<Step, MergeError> {
        let Some(template) = self.verify else {
            return Ok(Step::merged(self.head().await?));
        };
        let ran = self.run_verify(template.clone()).await;
        let failure = match &ran {
            Err(error) => Some(format!("verify could not run: {error}")),
            Ok(response) => {
                let output = &response.output;
                let timed_out = output.get("timed_out").and_then(Value::as_bool) == Some(true);
                let passed =
                    !timed_out && output.get("exit_code").and_then(Value::as_i64) == Some(0);
                (!passed).then(|| {
                    output
                        .get("stderr")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string()
                })
            },
        };
        let Some(stderr) = failure else {
            let merged = self.head().await?;
            self.rewind(&merged).await?;
            return Ok(Step::merged(merged));
        };
        warn!(merge.branch = %branch.name, "verify failed; undoing the merge");
        self.rewind(before).await?;
        Ok(Step::failed(
            MergeStatus::VerifyFailed,
            self.exec.tail(&stderr),
        ))
    }

    async fn run_verify(&self, mut request: ShellNodeRequest) -> Result<NodeResponse, NodeError> {
        let dir = self.staging.work.clone();
        request.cwd = Some(dir.clone());
        if let Some(mut sandbox) = request.sandbox.take() {
            // Verify runs the merged code, so its mounts move into the staging tree.
            let rebased = tokio::task::spawn_blocking(move || {
                move_sandbox_from_current_dir(&mut sandbox, &dir);
                sandbox
            })
            .await
            .map_err(|source| NodeError::Execution {
                id: self.id.to_string(),
                source: Box::new(source),
            })?;
            request.sandbox = Some(rebased);
        }
        self.exec
            .deps
            .shell
            .execute(self.run_id, self.id, NodeRequest::Shell(request))
            .await
    }

    /// Put the staging tree at `sha`, dropping what verify left behind.
    async fn rewind(&self, sha: &str) -> Result<(), WorktreeError> {
        git::checked(self.staging, &["reset", "--hard", "-q", sha]).await?;
        git::checked(self.staging, &["clean", "-fdq"]).await?;
        Ok(())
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
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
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
