//! Source worktree validation, uncommitted-change committing, and transaction hook guard.

use std::fs;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::error::{MergeError, WorktreeError};
use crate::util::git::{self, Tree};

use super::super::worktree::{CheckoutHead, SOURCE_INDEX_PENDING};
use super::super::{MergeBranch, WorktreeExecutor};
use super::git_failure;
use super::index_lock::{SourceIndexLock, index_io, path_exists};

/// A source checkout whose actual HEAD passed the recorded-base check.
pub(super) struct Source<'a> {
    pub(super) name: &'a str,
    pub(super) tree: Tree,
    pub(super) head: CheckoutHead,
    /// The recorded base as a full commit id: a symbolic base such as `HEAD`
    /// would name the merge just made once staging moves, so it is resolved here.
    pub(super) base: String,
}

impl<'a> Source<'a> {
    pub(super) async fn validate(
        worktrees: &WorktreeExecutor,
        branch: &'a MergeBranch,
    ) -> Result<Self, MergeError> {
        let base = &branch.base_sha;
        let invalid = || MergeError::InvalidBase {
            name: branch.name.clone(),
            base_sha: base.clone(),
        };
        if base.is_empty() || base.starts_with('-') {
            return Err(invalid());
        }
        let tree = worktrees.tree(&branch.dir).await?;
        let commit = format!("{base}^{{commit}}");
        let resolved = git::attempt(&tree, &["rev-parse", "--verify", "--quiet", &commit]).await?;
        if !resolved.success {
            return Err(invalid());
        }
        let base_commit = resolved.stdout.trim().to_string();
        if base_commit != *base {
            tracing::event!(
                target: "orno_core::node::merge",
                tracing::Level::DEBUG,
                worktree.name = %branch.name,
                merge.base = %base,
                merge.base_commit = %base_commit,
                "resolved recorded base"
            );
        }
        let head = CheckoutHead::read(&tree).await?;
        let ancestor = git::attempt(
            &tree,
            &["merge-base", "--is-ancestor", &base_commit, &head.sha],
        )
        .await?;
        if !ancestor.success {
            return Err(invalid());
        }
        Ok(Self {
            name: &branch.name,
            tree,
            head,
            base: base_commit,
        })
    }

    pub(super) async fn require_unchanged(&self) -> Result<(), MergeError> {
        if CheckoutHead::read(&self.tree).await? != self.head {
            return Err(self.changed());
        }
        Ok(())
    }

    fn changed(&self) -> MergeError {
        MergeError::SourceChanged {
            name: self.name.to_string(),
        }
    }

    pub(super) async fn prepare_commit(&self) -> Result<Option<SourceCommitGuard>, MergeError> {
        if path_exists(&self.tree.admin.join(SOURCE_INDEX_PENDING))? {
            let lock = SourceIndexLock::acquire(&self.tree.admin)?;
            lock.reconcile(self).await?;
        }
        let status = git::checked(
            &self.tree,
            &["--no-optional-locks", "status", "--porcelain"],
        )
        .await?;
        self.require_unchanged().await?;
        if status.is_empty() {
            return Ok(None);
        }
        SourceCommitGuard::probe(self).await.map(Some)
    }

    pub(super) async fn commit_pending(
        &mut self,
        guard: Option<SourceCommitGuard>,
    ) -> Result<(), MergeError> {
        self.require_unchanged().await?;
        let Some(guard) = guard else {
            return Ok(());
        };

        let admin = self.tree.admin.clone();
        let (guard, lock) = tokio::task::spawn_blocking(move || {
            let lock = SourceIndexLock::acquire(&admin)?;
            lock.snapshot(guard.dir.path())?;
            Ok::<_, WorktreeError>((guard, lock))
        })
        .await
        .map_err(|err| {
            index_io(
                "prepare the source index in",
                &self.tree.admin,
                io::Error::other(err),
            )
        })??;
        let index = guard.dir.path().join("index");
        let isolated = git::At::TreeWithIndex(&self.tree, &index);
        git::checked(isolated, &["update-index", "--no-split-index"]).await?;
        git::checked(isolated, &["add", "-A"]).await?;
        self.require_unchanged().await?;

        let pending = lock.retain(guard)?;
        let isolated = git::At::TreeWithIndex(&self.tree, &pending.join("index"));
        let config = hook_config(&pending)?;
        let message = format!("orno: {}", self.name);
        let args = ["-c", &config, "commit", "-q", "-m", &message];
        let out = git::attempt(isolated, &args).await?;
        let refused = path_exists(&pending.join("source-changed"))?;
        let sha = lock.reconcile(self).await?;
        if refused {
            return Err(self.changed());
        }
        if !out.success {
            if sha.is_none() {
                self.require_unchanged().await?;
            }
            return Err(git_failure(&args, out).into());
        }
        self.head.sha = sha.ok_or_else(|| {
            index_io(
                "find the approved source commit in",
                &pending,
                io::Error::new(
                    ErrorKind::InvalidData,
                    "Git did not publish the approved commit",
                ),
            )
        })?;
        tracing::event!(
            target: "orno_core::node::merge",
            tracing::Level::INFO,
            worktree.name = %self.name,
            "committed uncommitted changes before merging"
        );
        Ok(())
    }
}

/// Linux refuses to run a file open for writing, and a process another call is starting
/// can hold a copy of the hook's write handle until it execs. No retry begins after this.
const HOOK_START_LIMIT: Duration = Duration::from_millis(500);
const HOOK_RETRY_DELAY: Duration = Duration::from_millis(25);

pub(super) struct SourceCommitGuard {
    pub(super) dir: tempfile::TempDir,
}

impl SourceCommitGuard {
    async fn probe(source: &Source<'_>) -> Result<Self, MergeError> {
        let dir = tempfile::Builder::new()
            .prefix("orno-commit-")
            .tempdir_in(&source.tree.admin)
            .map_err(|err| {
                index_io(
                    "create a source commit directory in",
                    &source.tree.admin,
                    err,
                )
            })?;
        install_hook(dir.path()).await?;
        if !hook_stops_updates(dir.path()).await? {
            return Err(MergeError::SourceCommitGuardUnavailable {
                name: source.name.to_string(),
            });
        }
        let expected = dir.path().join("expected");
        fs::write(
            &expected,
            format!("{}\n{}\n", source.head.reference, source.head.sha),
        )
        .map_err(|err| index_io("write the expected source checkout to", &expected, err))?;
        Ok(Self { dir })
    }
}

/// Put the hook in `dir`, next to an empty `probe` repository to try it on.
pub(super) async fn install_hook(dir: &Path) -> Result<(), WorktreeError> {
    let hook = dir.join("reference-transaction");
    fs::write(&hook, SOURCE_COMMIT_HOOK)
        .map_err(|err| index_io("write the source commit guard to", &hook, err))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        fs::set_permissions(&hook, fs::Permissions::from_mode(0o700))
            .map_err(|err| index_io("make the source commit guard executable at", &hook, err))?;
    }

    git::checked(dir, &["init", "--quiet", "--bare", "--template=", "probe"]).await?;
    Ok(())
}

/// What trying the hook on an update of the `probe` repository showed.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum HookTrial {
    /// The hook ran and refused the update.
    Refused,
    /// Git updated the repository without asking the hook.
    Bypassed,
    /// Git refused the update, but the hook left no mark.
    NotStarted,
}

pub(super) async fn try_hook(dir: &Path) -> Result<HookTrial, WorktreeError> {
    let config = hook_config(dir)?;
    let out = git::attempt(
        &dir.join("probe"),
        &["-c", &config, "update-ref", "-d", "refs/orno/guard-probe"],
    )
    .await?;
    if out.success {
        return Ok(HookTrial::Bypassed);
    }
    if path_exists(&dir.join("probe-prepared"))? {
        return Ok(HookTrial::Refused);
    }
    tracing::event!(
        target: "orno_core::node::merge",
        tracing::Level::DEBUG,
        git.stderr = %out.stderr.trim(),
        "git could not start the source commit guard"
    );
    Ok(HookTrial::NotStarted)
}

/// Whether git lets the hook in `dir` refuse an update.
pub(super) async fn hook_stops_updates(dir: &Path) -> Result<bool, WorktreeError> {
    let trial = retry_until_started(|| try_hook(dir)).await?;
    Ok(trial == HookTrial::Refused)
}

pub(super) async fn retry_until_started<TTrial>(
    mut trial: impl FnMut() -> TTrial,
) -> Result<HookTrial, WorktreeError>
where
    TTrial: Future<Output = Result<HookTrial, WorktreeError>>,
{
    let deadline = Instant::now() + HOOK_START_LIMIT;
    loop {
        let outcome = trial().await?;
        let out_of_time = Instant::now() + HOOK_RETRY_DELAY >= deadline;
        if outcome != HookTrial::NotStarted || out_of_time {
            return Ok(outcome);
        }
        tokio::time::sleep(HOOK_RETRY_DELAY).await;
    }
}

fn hook_config(dir: &Path) -> Result<String, WorktreeError> {
    let hooks = dir.to_str().ok_or_else(|| {
        index_io(
            "configure hooks at",
            dir,
            io::Error::new(ErrorKind::InvalidData, "the path is not UTF-8"),
        )
    })?;
    Ok(format!("core.hooksPath={hooks}"))
}

// The prepared transaction holds the checkout's HEAD/ref locks. Git 2.28
// includes HEAD in the attached transaction payload, while newer Git can omit it.
const SOURCE_COMMIT_HOOK: &str = include_str!("source_commit_hook.sh");
