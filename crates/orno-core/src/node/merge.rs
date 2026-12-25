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
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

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

use super::worktree::{CheckoutHead, SOURCE_INDEX_PENDING};
use super::{
    MergeBranch, MergeNodeRequest, NodeExecutor, NodeRequest, NodeResponse, ShellNodeRequest,
    ShellOutput, WorktreeExecutor, move_sandbox_from_current_dir,
};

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

/// A source checkout whose actual HEAD passed the recorded-base check.
struct Source<'a> {
    name: &'a str,
    tree: Tree,
    head: CheckoutHead,
    /// The recorded base as a full commit id: a symbolic base such as `HEAD`
    /// would name the merge just made once staging moves, so it is resolved here.
    base: String,
}

impl<'a> Source<'a> {
    async fn validate(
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
            debug!(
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

    async fn require_unchanged(&self) -> Result<(), MergeError> {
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

    async fn prepare_commit(&self) -> Result<Option<SourceCommitGuard>, MergeError> {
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

    async fn commit_pending(&mut self, guard: Option<SourceCommitGuard>) -> Result<(), MergeError> {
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
        info!(worktree.name = %self.name, "committed uncommitted changes before merging");
        Ok(())
    }
}

/// Linux refuses to run a file open for writing, and a process another call is starting
/// can hold a copy of the hook's write handle until it execs. No retry begins after this.
const HOOK_START_LIMIT: Duration = Duration::from_millis(500);
const HOOK_RETRY_DELAY: Duration = Duration::from_millis(25);

struct SourceCommitGuard {
    dir: tempfile::TempDir,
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
async fn install_hook(dir: &Path) -> Result<(), WorktreeError> {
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
enum HookTrial {
    /// The hook ran and refused the update.
    Refused,
    /// Git updated the repository without asking the hook.
    Bypassed,
    /// Git refused the update, but the hook left no mark.
    NotStarted,
}

async fn try_hook(dir: &Path) -> Result<HookTrial, WorktreeError> {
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
    debug!(git.stderr = %out.stderr.trim(), "git could not start the source commit guard");
    Ok(HookTrial::NotStarted)
}

/// Whether git lets the hook in `dir` refuse an update.
async fn hook_stops_updates(dir: &Path) -> Result<bool, WorktreeError> {
    let trial = retry_until_started(|| try_hook(dir)).await?;
    Ok(trial == HookTrial::Refused)
}

async fn retry_until_started<TTrial>(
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

struct SourceIndexLock {
    dir: PathBuf,
}

impl SourceIndexLock {
    fn acquire(dir: &Path) -> Result<Self, WorktreeError> {
        let path = dir.join("index.lock");
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|err| index_io("lock the source index at", &path, err))?;
        Ok(Self {
            dir: dir.to_owned(),
        })
    }

    fn snapshot(&self, dir: &Path) -> Result<(), WorktreeError> {
        let index = self.dir.join("index");
        if is_index_file(&index)? {
            let original = dir.join("original");
            fs::copy(&index, &original)
                .map_err(|err| index_io("snapshot the source index at", &original, err))?;
            let prepared = dir.join("index");
            fs::copy(&original, &prepared)
                .map_err(|err| index_io("prepare the private source index at", &prepared, err))?;
        }
        Ok(())
    }

    fn retain(&self, guard: SourceCommitGuard) -> Result<PathBuf, WorktreeError> {
        let pending = self.dir.join(SOURCE_INDEX_PENDING);
        if path_exists(&pending)? {
            return Err(index_io(
                "prepare another source commit with recovery pending at",
                &pending,
                io::Error::new(ErrorKind::AlreadyExists, "retry source index recovery"),
            ));
        }
        // Keep the candidate discoverable if the Git future is dropped after publishing.
        fs::rename(guard.dir.path(), &pending)
            .map_err(|err| index_io("retain the source index at", &pending, err))?;
        drop(guard.dir.keep());
        Ok(pending)
    }

    async fn reconcile(&self, source: &Source<'_>) -> Result<Option<String>, MergeError> {
        let pending = self.dir.join(SOURCE_INDEX_PENDING);
        if !path_exists(&pending)? {
            return Ok(None);
        }
        let approved = pending.join("approved");
        if !path_exists(&approved)? {
            self.retire(&pending)?;
            return Ok(None);
        }
        let sha = fs::read_to_string(&approved)
            .map_err(|err| index_io("read the approved source SHA from", &approved, err))?;
        let sha = sha.trim();
        let refusal = |detail: String| MergeError::SourceCommitIndexInstall {
            name: source.name.to_string(),
            sha: sha.to_string(),
            detail,
        };
        let expected = pending.join("expected");
        let expected = fs::read_to_string(&expected).map_err(|err| {
            refusal(index_io("read the original source checkout at", &expected, err).to_string())
        })?;
        let (reference, old) = expected.trim_end().split_once('\n').ok_or_else(|| {
            refusal("the original source checkout record is incomplete".to_string())
        })?;
        let head = CheckoutHead::read(&source.tree)
            .await
            .map_err(|err| refusal(err.to_string()))?;
        if head.reference == reference
            && head.sha == old
            && !path_exists(&pending.join("published"))?
        {
            self.retire(&pending)?;
            return Ok(None);
        }
        if head.reference != reference || head.sha != sha {
            return Err(refusal(format!(
                "the checkout is {} at {}, expected {reference} at {sha}",
                head.reference, head.sha,
            )));
        }
        self.install(&pending)
            .map_err(|err| refusal(err.to_string()))?;
        self.retire(&pending)?;
        debug!(worktree.name = %source.name, source.sha = %sha, "reconciled the source index");
        Ok(Some(sha.to_string()))
    }

    fn install(&self, pending: &Path) -> Result<(), WorktreeError> {
        let index = self.dir.join("index");
        let current = read_index(&index)?;
        let prepared = pending.join("index");
        let candidate = fs::read(&prepared)
            .map_err(|err| index_io("read the prepared source index at", &prepared, err))?;
        if current.as_deref() == Some(candidate.as_slice()) {
            return Ok(());
        }
        if current != read_index(&pending.join("original"))? {
            return Err(index_io(
                "replace the changed source index at",
                &index,
                io::Error::new(ErrorKind::InvalidData, "it differs from the original index"),
            ));
        }
        let replacement = pending.join("replacement");
        fs::copy(&prepared, &replacement).map_err(|err| {
            index_io("prepare the replacement source index at", &replacement, err)
        })?;
        fs::rename(&replacement, &index)
            .map_err(|err| index_io("install the prepared source index at", &index, err))
    }

    fn retire(&self, pending: &Path) -> Result<(), WorktreeError> {
        // Retire the record atomically so cleanup cannot leave half a recovery record.
        let cleanup = tempfile::tempdir_in(&self.dir).map_err(|err| {
            index_io("create a source index cleanup directory in", &self.dir, err)
        })?;
        fs::rename(pending, cleanup.path().join("finished"))
            .map_err(|err| index_io("retire source index recovery at", pending, err))
    }
}

fn read_index(path: &Path) -> Result<Option<Vec<u8>>, WorktreeError> {
    if !is_index_file(path)? {
        return Ok(None);
    }
    fs::read(path)
        .map(Some)
        .map_err(|err| index_io("read the source index at", path, err))
}

fn is_index_file(path: &Path) -> Result<bool, WorktreeError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(true),
        Ok(_) => Err(index_io(
            "read the source index at",
            path,
            io::Error::new(ErrorKind::InvalidData, "the path is not a regular file"),
        )),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(index_io("inspect the source index at", path, err)),
    }
}

impl Drop for SourceIndexLock {
    fn drop(&mut self) {
        let path = self.dir.join("index.lock");
        if let Err(error) = fs::remove_file(&path) {
            warn!(index.path = %path.display(), %error, "could not release the source index lock");
        }
    }
}

fn path_exists(path: &Path) -> Result<bool, WorktreeError> {
    path.try_exists()
        .map_err(|err| index_io("check", path, err))
}

fn index_io(operation: &str, path: &Path, source: io::Error) -> WorktreeError {
    WorktreeError::Io {
        context: format!("cannot {operation} {}: {source}", path.display()),
        source,
    }
}

// The prepared transaction holds the checkout's HEAD/ref locks. Git 2.28
// includes HEAD in the attached transaction payload, while newer Git can omit it.
const SOURCE_COMMIT_HOOK: &str = r#"#!/bin/sh
set -eu
dir=${0%/*}

case "$1" in prepared|committed) ;; *) exit 0 ;; esac
if [ ! -f "$dir/expected" ]; then
    [ "$1" = prepared ] || exit 0
    : > "$dir/probe-prepared"
    exit 1
fi
# Git may clean up AUTO_MERGE in a separate transaction after publishing HEAD.
[ ! -f "$dir/published" ] || exit 0
{ IFS= read -r expected_ref && IFS= read -r expected_old; } < "$dir/expected"

read_update() {
    candidate=
    target_seen=
    while IFS=' ' read -r old new ref; do
        case "$ref" in HEAD|"$expected_ref") ;; *) return 1 ;; esac
        case "$new" in ""|*[!0-9a-f]*) return 1 ;; esac
        [ "$old" = "$expected_old" ] && [ "${#new}" -eq "${#old}" ] || return 1
        [ -z "$candidate" ] || [ "$candidate" = "$new" ] || return 1
        candidate=$new
        [ "$ref" != "$expected_ref" ] || target_seen=1
    done
    [ -n "$target_seen" ]
}

if [ "$1" = prepared ]; then
    current=$(git -c core.hooksPath=/dev/null symbolic-ref -q HEAD) || {
        [ "$?" -eq 1 ] || exit 1
        current=HEAD
    }
    if [ "$current" != "$expected_ref" ] || ! read_update; then
        : > "$dir/source-changed"
        exit 1
    fi
    printf '%s\n' "$candidate" > "$dir/approving"
    mv -f -- "$dir/approving" "$dir/approved"
else
    IFS= read -r approved < "$dir/approved"
    read_update && [ "$candidate" = "$approved" ] || exit 1
    printf '%s\n' "$candidate" > "$dir/published"
fi
"#;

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
    async fn branch(&self, source: &Source<'_>, before: &str) -> Result<Step, MergeError> {
        source.require_unchanged().await?;
        match self.merge_in(source).await? {
            Some(failed) => Ok(failed),
            None => self.verified(source.name, before).await,
        }
    }

    async fn publish(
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
        info!(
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
        warn!(merge.branch = %name, "verify failed; undoing the merge");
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
mod tests;
