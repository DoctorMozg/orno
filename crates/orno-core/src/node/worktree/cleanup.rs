//! Run-end worktree cleanup, unlanded-work detection, and kept-worktree listing.

use std::io::ErrorKind;
use std::path::Path;

use serde_json::json;

use crate::error::WorktreeError;
use crate::util::git;

use super::privacy::scoped_refused;
use super::{
    CheckoutHead, SOURCE_INDEX_PENDING, WorktreeExecutor, branch_of, is_staging, list_worktrees,
};

macro_rules! worktree_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::node::worktree", tracing::Level::WARN, $($tt)*)
    };
}

macro_rules! worktree_info {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::node::worktree", tracing::Level::INFO, $($tt)*)
    };
}

impl WorktreeExecutor {
    /// Paths of the worktrees `run_id` has on disk, sorted. A failure to
    /// look is logged and reads as none: the caller has no better answer.
    pub async fn kept(&self, run_id: &str) -> Vec<String> {
        let _held = self.add_lock.lock().await;
        match self.run_dir(run_id).await {
            Ok(dir) => list_worktrees(&dir)
                .into_iter()
                .map(|(_, path)| path.to_string_lossy().into_owned())
                .collect(),
            Err(error) => {
                worktree_warn!(pipeline.run_id = %run_id, %error, "cannot locate the run's worktrees");
                Vec::new()
            },
        }
    }

    /// Drop the worktree and its branch. A staging worktree has no branch of
    /// its own: it sits on the merge target, which outlives the run.
    async fn remove(&self, run_id: &str, name: &str, path: &Path) -> Result<(), WorktreeError> {
        self.git(&["worktree", "remove", "--force", &path.to_string_lossy()])
            .await?;
        if !is_staging(name) {
            self.git(&["branch", "-D", &branch_of(run_id, name)])
                .await?;
        }
        Ok(())
    }

    /// True when removing the worktree would lose work: uncommitted changes,
    /// or commits on its managed branch or actual HEAD that no other ref holds.
    /// A failed check counts as work, since keeping is the safe mistake.
    async fn holds_unlanded_work(&self, run_id: &str, name: &str, path: &Path) -> bool {
        let branch = branch_of(run_id, name);
        let checked = async {
            let tree = self.tree(path).await?;
            let pending = tree.admin.join(SOURCE_INDEX_PENDING);
            if pending.try_exists().map_err(|source| WorktreeError::Io {
                context: format!(
                    "cannot check for source index recovery at {}",
                    pending.display()
                ),
                source,
            })? {
                return Ok(true);
            }
            if !git::checked(&tree, &["--no-optional-locks", "status", "--porcelain"])
                .await?
                .is_empty()
            {
                return Ok(true);
            }
            let head = CheckoutHead::read(&tree).await?;
            let exclude_managed = format!("--exclude={branch}");
            let mut args = vec![
                "rev-list",
                "--max-count=1",
                &branch,
                &head.sha,
                "--not",
                &exclude_managed,
            ];
            // The checked-out branch by itself cannot show that its work landed.
            let exclude_checkout;
            if let Some(current) = head.reference.strip_prefix("refs/heads/") {
                exclude_checkout = format!("--exclude={current}");
                args.push(&exclude_checkout);
            }
            args.extend(["--branches", "--tags", "--remotes"]);
            let unique = self.git(&args).await?;
            Ok::<_, WorktreeError>(!unique.is_empty())
        };
        match checked.await {
            Ok(holds) => holds,
            Err(error) => {
                worktree_warn!(worktree.name = %name, %error, "cannot tell whether the worktree holds work; keeping it");
                true
            },
        }
    }

    /// Keep failed runs for inspection and resume.
    pub(super) async fn end_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
        let refused = self.take_refused(run_id);
        if !run_ok {
            return self.kept(run_id).await;
        }
        let _held = self.add_lock.lock().await;
        let dir = match self.run_dir(run_id).await {
            Ok(dir) => dir,
            Err(error) => {
                worktree_warn!(pipeline.run_id = %run_id, %error, "cannot locate the run's worktrees to clean up");
                return Vec::new();
            },
        };
        let mut kept = Vec::new();
        for (name, path) in list_worktrees(&dir) {
            // A caught refusal must leave a pre-existing target untouched.
            if refused.contains(&name) || scoped_refused(&name) {
                kept.push(path.to_string_lossy().into_owned());
                continue;
            }
            let target = self.admit_target(&path, || {
                json!({
                    "name": name,
                    "path": path.to_string_lossy(),
                    "branch": (!is_staging(&name)).then(|| branch_of(run_id, &name)),
                })
            });
            let Ok(target) = target else {
                kept.push(path.to_string_lossy().into_owned());
                continue;
            };
            if !is_staging(&name) && self.holds_unlanded_work(run_id, &name, &target).await {
                worktree_info!(worktree.name = %name, worktree.path = %path.display(), "worktree holds work no other ref has; keeping it");
                kept.push(path.to_string_lossy().into_owned());
                continue;
            }
            if let Err(error) = self.remove(run_id, &name, &target).await {
                worktree_warn!(worktree.name = %name, worktree.path = %path.display(), %error, "worktree cleanup failed; keeping it");
                kept.push(path.to_string_lossy().into_owned());
            }
        }
        if kept.is_empty()
            && let Err(error) = std::fs::remove_dir(&dir)
            && error.kind() != ErrorKind::NotFound
        {
            tracing::debug!(
                target: "orno_core::node::worktree",
                dir = %dir.display(),
                %error,
                "run worktree directory not removed"
            );
        }
        kept
    }
}
