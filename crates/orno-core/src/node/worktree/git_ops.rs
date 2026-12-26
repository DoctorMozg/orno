//! Git worktree creation, administrative tree lookup, staging, and ref publication.

use std::path::{Path, PathBuf};
use std::sync::PoisonError;

use crate::error::{MergeError, WorktreeError};
use crate::util::git::{self, Tree};

use super::privacy::CreateError;
use super::{Created, WorktreeExecutor, branch_of, check_name, checked_out_at, staging_name};

macro_rules! worktree_info {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::node::worktree", tracing::Level::INFO, $($tt)*)
    };
}

impl WorktreeExecutor {
    pub(super) async fn git(&self, args: &[&str]) -> Result<String, WorktreeError> {
        git::checked(&self.repo, args).await
    }

    /// `<git-common-dir>/orno-worktrees/<run_id>`, absolute.
    pub(super) async fn run_dir(&self, run_id: &str) -> Result<PathBuf, WorktreeError> {
        Ok(self.common_dir().await?.join("orno-worktrees").join(run_id))
    }

    async fn common_dir(&self) -> Result<PathBuf, WorktreeError> {
        let common = self.git(&["rev-parse", "--git-common-dir"]).await?;
        // `common` is relative to `repo` unless git printed an absolute path.
        let common =
            self.repo
                .join(&common)
                .canonicalize()
                .map_err(|source| WorktreeError::Io {
                    context: format!("cannot resolve the git directory `{common}`"),
                    source,
                })?;
        Ok(common)
    }

    /// Git access to the worktree at `work`. Its administrative directory is
    /// found through the repository's records, never through the `.git` file
    /// in `work`, which whoever writes the worktree can replace.
    ///
    /// Errors: `WorktreeError::NotAWorkspace` when no worktree of the
    /// repository is at `work`.
    pub(crate) async fn tree(&self, work: &Path) -> Result<Tree, WorktreeError> {
        let work = work.canonicalize().map_err(|source| WorktreeError::Io {
            context: format!("cannot resolve the worktree `{}`", work.display()),
            source,
        })?;
        let records = self.common_dir().await?.join("worktrees");
        let entries = std::fs::read_dir(&records).map_err(|source| WorktreeError::Io {
            context: format!("cannot list `{}`", records.display()),
            source,
        })?;
        for entry in entries.filter_map(Result::ok) {
            let Ok(gitfile) = std::fs::read_to_string(entry.path().join("gitdir")) else {
                continue;
            };
            let at = Path::new(gitfile.trim()).parent().map(Path::canonicalize);
            if matches!(at, Some(Ok(dir)) if dir == work) {
                return Ok(Tree {
                    work,
                    admin: entry.path(),
                });
            }
        }
        Err(WorktreeError::NotAWorkspace {
            name: work.to_string_lossy().into_owned(),
            reason: "is not a worktree of the repository".to_string(),
        })
    }

    pub(super) async fn create(
        &self,
        run_id: &str,
        name: &str,
        base: &str,
    ) -> Result<Created, CreateError> {
        check_name(name)?;
        if base.starts_with('-') {
            return Err(WorktreeError::InvalidBase {
                base: base.to_string(),
            }
            .into());
        }
        let base_sha = self
            .git(&["rev-parse", "--verify", &format!("{base}^{{commit}}")])
            .await?;
        let _held = self.add_lock.lock().await;
        let path = self.run_dir(run_id).await?.join(name);
        let made = Created {
            path: path.to_string_lossy().into_owned(),
            branch: branch_of(run_id, name),
            base_sha,
        };
        let target = match self.admit_target(&path, || made.output(name, base)) {
            Ok(target) => target,
            Err(CreateError::PrivacyBlocked) => {
                self.refused
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .entry(run_id.to_owned())
                    .or_default()
                    .insert(name.to_owned());
                return Err(CreateError::PrivacyBlocked);
            },
            Err(error) => return Err(error),
        };
        let fresh = self
            .created
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_string());
        if target.exists() {
            if fresh && self.untouched(&target, &made.branch, &made.base_sha).await {
                // A resumed run repeats a create that was cut off after git
                // made the worktree; nothing can hold a handle to it.
                worktree_info!(worktree.name = %name, "adopting the worktree an interrupted attempt left");
                return Ok(made);
            }
            return Err(WorktreeError::AlreadyExists {
                name: name.to_string(),
                path: made.path,
            }
            .into());
        }
        self.git(&[
            "worktree",
            "add",
            "-b",
            &made.branch,
            &target.to_string_lossy(),
            &made.base_sha,
        ])
        .await?;
        Ok(made)
    }

    /// True when the worktree at `path` is on `branch`, at `base_sha`, clean.
    async fn untouched(&self, path: &Path, branch: &str, base_sha: &str) -> bool {
        let Ok(tree) = self.tree(path).await else {
            return false;
        };
        let on = git::checked(&tree, &["symbolic-ref", "-q", "HEAD"]).await;
        let at = git::checked(&tree, &["rev-parse", "HEAD"]).await;
        let dirty = git::checked(&tree, &["status", "--porcelain"]).await;
        matches!(
            (on, at, dirty),
            (Ok(on), Ok(at), Ok(dirty))
                if on == format!("refs/heads/{branch}") && at == base_sha && dirty.is_empty()
        )
    }

    /// The directory of worktree `name`, checked against what this run would
    /// have created: a valid name, the path `create` returned, still on disk.
    pub(super) async fn locate_worktree(
        &self,
        run_id: &str,
        name: &str,
        path: &str,
    ) -> Result<PathBuf, WorktreeError> {
        check_name(name)?;
        let _held = self.add_lock.lock().await;
        let expected = self.run_dir(run_id).await?.join(name);
        let refuse = |reason: String| WorktreeError::NotAWorkspace {
            name: name.to_string(),
            reason,
        };
        if Path::new(path) != expected {
            return Err(refuse(format!(
                "is not at `{path}`; this run keeps it at `{}`",
                expected.display()
            )));
        }
        if !expected.is_dir() {
            return Err(refuse(
                "does not exist in this run (never created, or already removed)".to_string(),
            ));
        }
        Ok(expected)
    }

    /// The staging worktree `ctx.merge` builds `into` in, on a detached
    /// HEAD at the current target tip or `base_sha` for an absent target.
    /// Returns the staging tree and the target tip if the ref exists.
    ///
    /// Errors: `MergeError::BranchCheckedOut` when `into` is checked out in
    /// any worktree, which is never touched.
    pub(crate) async fn staging(
        &self,
        run_id: &str,
        into: &str,
        base_sha: &str,
    ) -> Result<(Tree, Option<String>), MergeError> {
        let _held = self.add_lock.lock().await;
        let branch_ref = format!("refs/heads/{into}");
        self.refuse_checked_out(into, &branch_ref).await?;
        let refs = self
            .git(&[
                "for-each-ref",
                "--format=%(refname) %(objectname)",
                &branch_ref,
            ])
            .await?;
        let target = refs.lines().find_map(|line| {
            let (name, sha) = line.split_once(' ')?;
            (name == branch_ref).then(|| sha.to_string())
        });
        let tip = target.as_deref().unwrap_or(base_sha);
        let path = self.run_dir(run_id).await?.join(staging_name(into));
        if !path.is_dir() {
            let path_text = path.to_string_lossy().into_owned();
            self.git(&["worktree", "add", "--detach", &path_text, tip])
                .await?;
            return Ok((self.tree(&path).await?, target));
        }
        // A run cut off mid-merge or mid-verify left the staging anywhere.
        let tree = self.tree(&path).await?;
        git::restore_detached(&tree, tip).await?;
        Ok((tree, target))
    }

    /// Publish `new` only if `into` still matches `old` and is not checked out.
    /// Git interprets an empty `old` as requiring an absent ref.
    pub(crate) async fn advance(&self, into: &str, new: &str, old: &str) -> Result<(), MergeError> {
        let _held = self.add_lock.lock().await;
        let branch_ref = format!("refs/heads/{into}");
        self.refuse_checked_out(into, &branch_ref).await?;
        self.git(&["update-ref", "--no-deref", &branch_ref, new, old])
            .await?;
        Ok(())
    }

    async fn refuse_checked_out(&self, into: &str, branch_ref: &str) -> Result<(), MergeError> {
        let listing = self.git(&["worktree", "list", "--porcelain"]).await?;
        if let Some(at) = checked_out_at(&listing, branch_ref) {
            return Err(MergeError::BranchCheckedOut {
                into: into.to_string(),
                path: at.to_string(),
            });
        }
        Ok(())
    }
}
