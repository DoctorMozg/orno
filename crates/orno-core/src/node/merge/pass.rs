//! Per-branch merge pass, staging verification, and ref advancement.

use std::io::{self, ErrorKind};

use serde_json::{Value, json};

use crate::error::{MergeError, NodeError, WorktreeError};
use crate::events::{Event, MergeStatus};
use crate::util::git::{self, Tree};

use super::super::worktree::CheckoutHead;
use super::super::{ShellNodeRequest, ShellOutput, move_sandbox_from_current_dir};
use super::source::Source;
use super::{MergeExecutor, git_failure};

/// How one branch fared.
pub(super) struct Step {
    status: MergeStatus,
    sha: Option<String>,
    stderr_tail: Option<String>,
}

impl Step {
    pub(super) fn to_json(&self, name: &str) -> Value {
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
pub(super) struct Pass<'a> {
    pub(super) exec: &'a MergeExecutor,
    pub(super) run_id: &'a str,
    pub(super) id: &'a str,
    pub(super) into: &'a str,
    pub(super) staging: &'a Tree,
    pub(super) verify: Option<&'a ShellNodeRequest>,
    pub(super) message: Option<&'a str>,
}

impl Pass<'_> {
    pub(super) async fn branch(
        &self,
        source: &Source<'_>,
        before: &str,
    ) -> Result<Step, MergeError> {
        source.require_unchanged().await?;
        match self.merge_in(source).await? {
            Some(failed) => Ok(failed),
            None => self.verified(source.name, before).await,
        }
    }

    pub(super) async fn publish(
        &self,
        name: &str,
        step: &Step,
        published_tip: &mut Option<String>,
    ) -> Result<(), MergeError> {
        if let Some(sha) = &step.sha {
            self.exec
                .deps
                .worktrees
                .advance(self.into, sha, published_tip.as_deref().unwrap_or_default())
                .await?;
            *published_tip = Some(sha.clone());
        }
        tracing::event!(
            target: "orno_core::node::merge",
            tracing::Level::INFO,
            merge.into = %self.into,
            merge.branch = %name,
            merge.status = ?step.status,
            "merge step finished"
        );
        self.exec
            .deps
            .sink
            .record(Event::MergeStep {
                run_id: self.run_id.to_string(),
                node_id: self.id.to_string(),
                into: self.into.to_string(),
                branch: name.to_string(),
                status: step.status,
                sha: step.sha.clone(),
                stderr_tail: step.stderr_tail.clone(),
            })
            .await;
        Ok(())
    }

    /// `Some` when git could not combine the source with the staged target.
    async fn merge_in(&self, source: &Source<'_>) -> Result<Option<Step>, MergeError> {
        let default_message = format!("orno: merge {}", source.name);
        let message = self.message.unwrap_or(&default_message);
        let args = ["merge", "--no-ff", "-m", message, &source.head.sha];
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
    async fn verified(&self, name: &str, before: &str) -> Result<Step, MergeError> {
        let merged = CheckoutHead::read(self.staging).await?;
        if merged.reference != "HEAD" {
            return Err(WorktreeError::Io {
                context: format!(
                    "staging worktree {} is attached to {} after merging",
                    self.staging.work.display(),
                    merged.reference,
                ),
                source: io::Error::from(ErrorKind::InvalidData),
            }
            .into());
        }
        let merged = merged.sha;
        let Some(template) = self.verify else {
            return Ok(Step::merged(merged));
        };
        let stderr = match self.run_verify(template.clone()).await {
            Ok(output) if !output.timed_out && output.exit_code == Some(0) => {
                let after = git::attempt(
                    self.staging,
                    &["rev-parse", "HEAD", "--symbolic-full-name", "HEAD"],
                )
                .await?;
                if after.success && after.stdout.trim() == format!("{merged}\nHEAD") {
                    git::restore_detached(self.staging, &merged).await?;
                    return Ok(Step::merged(merged));
                }
                "verify changed the staging checkout".to_string()
            },
            Ok(output) => output.stderr,
            Err(error) => format!("verify could not run: {error}"),
        };
        tracing::event!(
            target: "orno_core::node::merge",
            tracing::Level::WARN,
            merge.branch = %name,
            "verify failed; undoing the merge"
        );
        git::restore_detached(self.staging, before).await?;
        Ok(Step::failed(
            MergeStatus::VerifyFailed,
            self.exec.tail(&stderr),
        ))
    }

    async fn run_verify(&self, mut request: ShellNodeRequest) -> Result<ShellOutput, NodeError> {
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
            .run_shell(self.run_id, self.id, request)
            .await
    }
}
