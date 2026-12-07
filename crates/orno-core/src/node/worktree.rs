//! Worktree node executor: gives a call its own checkout of the repository
//! the spec's `git` block names.
//!
//! Worktrees live under `<git-common-dir>/orno-worktrees/<run_id>/<name>`, so
//! they stay out of `git status` and out of tools that walk the file tree.
//! The directory is also the executor's only record of what a run created:
//! a resumed run, whose first calls are answered from a recording, still
//! finds the worktrees an earlier attempt left there.

use std::collections::HashSet;
#[cfg(feature = "script")]
use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tracing::{debug, info, instrument, warn};

use crate::error::{MergeError, NodeError, WorktreeError};
use crate::events::{Event, EventSink, Redactor};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::util::git::{self, Tree};

use super::{NodeExecutor, NodeRequest, NodeResponse, WorktreeNodeRequest};

tokio::task_local! {
    static IDENTITY_POLICY: IdentityPolicy;
}

struct IdentityPolicy {
    redactor: Arc<Redactor>,
    middleware: ResolvedMiddleware,
    refused_names: HashSet<String>,
}

/// Bind the host's policy to this executor invocation without serializing it
/// into the request. Parallel calls each poll with their own policy.
#[cfg(feature = "script")]
pub(crate) async fn with_worktree_privacy<T>(
    redactor: &Arc<Redactor>,
    policy: &ResolvedMiddleware,
    refused_names: HashSet<String>,
    operation: impl Future<Output = T>,
) -> T {
    if policy.pii.is_some() || !redactor.is_noop() || !refused_names.is_empty() {
        IDENTITY_POLICY
            .scope(
                IdentityPolicy {
                    redactor: Arc::clone(redactor),
                    middleware: policy.clone(),
                    refused_names,
                },
                operation,
            )
            .await
    } else {
        operation.await
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CreateError {
    #[error(transparent)]
    Git(#[from] WorktreeError),
    #[error("worktree identity blocked by privacy policy")]
    PrivacyBlocked,
}

fn admit_target(path: &Path, identity: impl FnOnce() -> Value) -> Result<PathBuf, CreateError> {
    IDENTITY_POLICY
        .try_with(|scope| {
            let target = canonical_target(path).map_err(|_| CreateError::PrivacyBlocked)?;
            let Some(canonical) = target.to_str() else {
                return Err(CreateError::PrivacyBlocked);
            };
            if path.to_str().is_none() {
                return Err(CreateError::PrivacyBlocked);
            }
            let mut value = identity();
            if !scope
                .redactor
                .protect_json(&mut value, &scope.middleware, Boundary::Identity)
            {
                return Err(CreateError::PrivacyBlocked);
            }
            if target != path {
                value["path"] = json!(canonical);
                if !scope
                    .redactor
                    .protect_json(&mut value, &scope.middleware, Boundary::Identity)
                {
                    return Err(CreateError::PrivacyBlocked);
                }
            }
            Ok(target)
        })
        .unwrap_or_else(|_| Ok(path.to_path_buf()))
}

fn canonical_target(path: &Path) -> std::io::Result<PathBuf> {
    for ancestor in path.ancestors() {
        match ancestor.symlink_metadata() {
            Ok(_) => {
                let rest = path.strip_prefix(ancestor).expect("ancestor is a prefix");
                let resolved = ancestor.canonicalize()?;
                return Ok(if rest.as_os_str().is_empty() {
                    resolved
                } else {
                    resolved.join(rest)
                });
            },
            Err(error) if error.kind() == ErrorKind::NotFound => {},
            Err(error) => return Err(error),
        }
    }
    Err(ErrorKind::NotFound.into())
}

/// [`NodeExecutor`] for `ctx.worktree.create`, and the run-end cleanup of
/// what it created.
pub struct WorktreeExecutor {
    /// The repository, resolved against the working directory at run start.
    repo: PathBuf,
    sink: Arc<dyn EventSink>,
    /// Git takes a lock on `.git/worktrees` while it adds one, so parallel
    /// creates would fail on each other instead of waiting their turn.
    add_lock: Mutex<()>,
    /// Names this process created, to tell a duplicate from a worktree an
    /// interrupted attempt of the same run left behind.
    created: std::sync::Mutex<HashSet<String>>,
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
        }
    }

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
                warn!(pipeline.run_id = %run_id, %error, "cannot locate the run's worktrees");
                Vec::new()
            },
        }
    }

    async fn git(&self, args: &[&str]) -> Result<String, WorktreeError> {
        git::checked(&self.repo, args).await
    }

    /// `<git-common-dir>/orno-worktrees/<run_id>`, absolute.
    async fn run_dir(&self, run_id: &str) -> Result<PathBuf, WorktreeError> {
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

    async fn create(&self, run_id: &str, name: &str, base: &str) -> Result<Created, CreateError> {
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
        let target = admit_target(&path, || made.output(name, base))?;
        let fresh = self
            .created
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_string());
        if target.exists() {
            if fresh && self.untouched(&target, &made.branch, &made.base_sha).await {
                // A resumed run repeats a create that was cut off after git
                // made the worktree; nothing can hold a handle to it.
                info!(worktree.name = %name, "adopting the worktree an interrupted attempt left");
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
    async fn locate(&self, run_id: &str, name: &str, path: &str) -> Result<PathBuf, WorktreeError> {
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
    /// or commits on its branch or detached HEAD that no other ref holds.
    /// A failed check counts as work, since keeping is the safe mistake.
    async fn holds_unlanded_work(&self, run_id: &str, name: &str, path: &Path) -> bool {
        let branch = branch_of(run_id, name);
        let exclude = format!("--exclude={branch}");
        let checked = async {
            let tree = self.tree(path).await?;
            let dirty = git::checked(&tree, &["status", "--porcelain"]).await?;
            let head = git::checked(&tree, &["rev-parse", "HEAD"]).await?;
            // Not `--all`: it counts every worktree's HEAD, including this one's.
            let unique = self
                .git(&[
                    "rev-list",
                    "--max-count=1",
                    &branch,
                    &head,
                    "--not",
                    &exclude,
                    "--branches",
                    "--tags",
                    "--remotes",
                ])
                .await?;
            Ok::<_, WorktreeError>(!dirty.is_empty() || !unique.is_empty())
        };
        match checked.await {
            Ok(holds) => holds,
            Err(error) => {
                warn!(worktree.name = %name, %error, "cannot tell whether the worktree holds work; keeping it");
                true
            },
        }
    }

    /// The staging worktree `ctx.merge` builds `into` in, on a detached
    /// HEAD at `into`'s tip so the branch moves only through [`Self::advance`].
    /// Made on the first merge into `into` and reset to its tip after. A
    /// missing `into` is created at `base_sha`.
    ///
    /// Errors: `MergeError::BranchCheckedOut` when `into` is checked out in
    /// any worktree, which is never touched.
    pub(crate) async fn staging(
        &self,
        run_id: &str,
        into: &str,
        base_sha: &str,
    ) -> Result<Tree, MergeError> {
        let _held = self.add_lock.lock().await;
        let branch_ref = format!("refs/heads/{into}");
        self.refuse_checked_out(into, &branch_ref).await?;
        let exists = git::attempt(
            &self.repo,
            &["rev-parse", "--verify", "--quiet", &branch_ref],
        )
        .await?
        .success;
        if !exists {
            // The empty old value makes this a create that loses any race.
            self.git(&["update-ref", &branch_ref, base_sha, ""]).await?;
        }
        let tip = self.git(&["rev-parse", "--verify", &branch_ref]).await?;
        let path = self.run_dir(run_id).await?.join(staging_name(into));
        if !path.is_dir() {
            let path_text = path.to_string_lossy().into_owned();
            self.git(&["worktree", "add", "--detach", &path_text, &tip])
                .await?;
            return Ok(self.tree(&path).await?);
        }
        // A run cut off mid-merge or mid-verify left the staging anywhere.
        let tree = self.tree(&path).await?;
        if git::attempt(&tree, &["rev-parse", "-q", "--verify", "MERGE_HEAD"])
            .await?
            .success
        {
            git::checked(&tree, &["merge", "--abort"]).await?;
        }
        git::checked(&tree, &["reset", "--hard", "-q", &tip]).await?;
        git::checked(&tree, &["clean", "-fdq"]).await?;
        Ok(tree)
    }

    /// Move `into` from `old` to `new`. Fails when the branch moved since
    /// `old` was read or got checked out somewhere in the meantime.
    pub(crate) async fn advance(&self, into: &str, new: &str, old: &str) -> Result<(), MergeError> {
        let branch_ref = format!("refs/heads/{into}");
        self.refuse_checked_out(into, &branch_ref).await?;
        self.git(&["update-ref", &branch_ref, new, old]).await?;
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

    /// The repository's directory, as the run resolved it.
    pub(crate) fn repo(&self) -> &Path {
        &self.repo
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
    format!("{STAGING_PREFIX}{}", &hash.as_str()[..8])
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

    async fn workspace(&self, run_id: &str, name: &str, path: &str) -> Result<PathBuf, NodeError> {
        self.locate(run_id, name, path)
            .await
            .map_err(|source| NodeError::Execution {
                id: name.to_string(),
                source: Box::new(source),
            })
    }

    /// A good run's worktrees go away unless they hold work nothing else has;
    /// a failed run keeps them all for the operator and for `--resume`.
    /// Returns the paths still on disk.
    async fn end_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
        if !run_ok {
            return self.kept(run_id).await;
        }
        let _held = self.add_lock.lock().await;
        let dir = match self.run_dir(run_id).await {
            Ok(dir) => dir,
            Err(error) => {
                warn!(pipeline.run_id = %run_id, %error, "cannot locate the run's worktrees to clean up");
                return Vec::new();
            },
        };
        let mut kept = Vec::new();
        for (name, path) in list_worktrees(&dir) {
            // A caught refusal must leave a pre-existing target untouched.
            if IDENTITY_POLICY
                .try_with(|scope| scope.refused_names.contains(&name))
                .unwrap_or(false)
            {
                kept.push(path.to_string_lossy().into_owned());
                continue;
            }
            let target = admit_target(&path, || {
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
                info!(worktree.name = %name, worktree.path = %path.display(), "worktree holds work no other ref has; keeping it");
                kept.push(path.to_string_lossy().into_owned());
                continue;
            }
            if let Err(error) = self.remove(run_id, &name, &target).await {
                warn!(worktree.name = %name, worktree.path = %path.display(), %error, "worktree cleanup failed; keeping it");
                kept.push(path.to_string_lossy().into_owned());
            }
        }
        if kept.is_empty()
            && let Err(error) = std::fs::remove_dir(&dir)
            && error.kind() != ErrorKind::NotFound
        {
            debug!(dir = %dir.display(), %error, "run worktree directory not removed");
        }
        kept
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::events::InMemorySink;
    use crate::util::git::test_repo;

    #[rstest]
    #[case::plain("task1")]
    #[case::dotted("fix.parser_v2-x")]
    fn safe_names_pass(#[case] name: &str) {
        check_name(name).expect("safe name");
    }

    #[rstest]
    #[case::empty("")]
    #[case::dot(".")]
    #[case::dotdot("..")]
    #[case::leading_dash("-x")]
    #[case::leading_dot(".hidden")]
    #[case::staging_name(".merge-0123abcd")]
    #[case::slash("a/b")]
    #[case::traversal("../x")]
    #[case::space("a b")]
    #[case::unicode("ключ")]
    fn unsafe_names_fail(#[case] name: &str) {
        let err = check_name(name).expect_err("unsafe name");
        assert!(err.to_string().contains("invalid worktree name"), "{err}");
    }

    #[test]
    fn a_branch_is_found_in_the_worktree_that_holds_it() {
        let listing = "worktree /r\nHEAD aaa\nbranch refs/heads/main\n\n\
                       worktree /r/.git/w\nHEAD bbb\nbranch refs/heads/orno/x\n\n\
                       worktree /r/d\nHEAD ccc\ndetached";
        assert_eq!(
            checked_out_at(listing, "refs/heads/orno/x"),
            Some("/r/.git/w")
        );
        assert_eq!(checked_out_at(listing, "refs/heads/orno"), None);
        assert_eq!(checked_out_at(listing, "refs/heads/gone"), None);
    }

    #[test]
    fn staging_names_are_stable_per_target_and_never_valid_worktree_names() {
        assert_eq!(staging_name("orno/a"), staging_name("orno/a"));
        assert_ne!(staging_name("orno/a"), staging_name("orno/b"));
        assert!(is_staging(&staging_name("orno/a")));
        check_name(&staging_name("orno/a")).expect_err("reserved");
    }

    fn executor(repo: &Path) -> WorktreeExecutor {
        WorktreeExecutor::new(
            repo.canonicalize().expect("repo path"),
            Arc::new(InMemorySink::new()),
        )
    }

    #[tokio::test]
    async fn a_run_dir_inside_a_subdirectory_still_lands_in_the_common_git_dir() {
        let repo = test_repo::init();
        std::fs::create_dir(repo.path().join("sub")).expect("mkdir");
        let exec = executor(&repo.path().join("sub"));

        let made = exec.create("run_x", "t", "HEAD").await.expect("created");

        let git_dir = repo.path().canonicalize().expect("path").join(".git");
        assert!(
            made.path.starts_with(
                &git_dir
                    .join("orno-worktrees/run_x")
                    .to_string_lossy()
                    .to_string()
            ),
            "{}",
            made.path
        );
    }

    #[tokio::test]
    async fn a_good_run_keeps_only_worktrees_whose_work_would_be_lost() {
        let repo = test_repo::init();
        let exec = executor(repo.path());
        let mut made = std::collections::BTreeMap::new();
        for name in ["clean", "detached", "dirty", "landed", "unmerged"] {
            made.insert(
                name,
                exec.create("run_x", name, "HEAD")
                    .await
                    .expect("created")
                    .path,
            );
        }
        let commit = |name: &str| {
            let dir = Path::new(&made[name]);
            std::fs::write(dir.join(format!("{name}.txt")), name).expect("write");
            test_repo::git(dir, &["add", "-A"]);
            test_repo::git(dir, &["commit", "-q", "-m", name]);
        };
        std::fs::write(Path::new(&made["dirty"]).join("wip.txt"), "wip").expect("write");
        commit("unmerged");
        commit("landed");
        test_repo::git(
            Path::new(&made["detached"]),
            &["checkout", "-q", "--detach"],
        );
        commit("detached");
        test_repo::git(repo.path(), &["branch", "orno/target", "orno/run_x/landed"]);

        let kept = exec.end_run("run_x", true).await;

        assert_eq!(
            kept,
            [
                made["detached"].clone(),
                made["dirty"].clone(),
                made["unmerged"].clone()
            ]
        );
        assert!(!Path::new(&made["clean"]).exists() && !Path::new(&made["landed"]).exists());
        let branches = test_repo::git(repo.path(), &["branch", "--list", "orno/run_x/*"]);
        assert!(
            branches.contains("orno/run_x/unmerged") && !branches.contains("landed"),
            "{branches}"
        );
    }

    #[tokio::test]
    async fn base_that_looks_like_an_option_is_refused_before_git_runs() {
        let repo = test_repo::init();
        let err = executor(repo.path())
            .create("run_x", "t", "--output=/tmp/x")
            .await
            .expect_err("refused");
        assert!(
            matches!(err, CreateError::Git(WorktreeError::InvalidBase { .. })),
            "{err}"
        );
    }

    #[tokio::test]
    async fn a_resumed_run_adopts_the_worktree_a_cut_off_create_left() {
        let repo = test_repo::init();
        let first = executor(repo.path())
            .create("run_x", "t", "HEAD")
            .await
            .expect("created");

        let resumed = executor(repo.path());
        let again = resumed.create("run_x", "t", "HEAD").await.expect("adopted");
        let twice = resumed.create("run_x", "t", "HEAD").await;

        assert_eq!(again.path, first.path);
        assert_eq!(again.base_sha, first.base_sha);
        assert!(
            matches!(
                twice,
                Err(CreateError::Git(WorktreeError::AlreadyExists { .. }))
            ),
            "{twice:?}"
        );
    }

    #[tokio::test]
    async fn a_worktree_that_changed_is_never_adopted() {
        let repo = test_repo::init();
        let made = executor(repo.path())
            .create("run_x", "t", "HEAD")
            .await
            .expect("created");
        std::fs::write(Path::new(&made.path).join("wip.txt"), "wip").expect("write");

        let err = executor(repo.path())
            .create("run_x", "t", "HEAD")
            .await
            .expect_err("refused");

        assert!(
            matches!(err, CreateError::Git(WorktreeError::AlreadyExists { .. })),
            "{err}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cleanup_never_follows_a_git_file_the_worktree_replaced() {
        let repo = test_repo::init();
        let exec = executor(repo.path());
        let made = exec.create("run_x", "t", "HEAD").await.expect("created");
        let work = Path::new(&made.path);
        let marker = repo.path().join("fsmonitor-ran");
        test_repo::git(work, &["init", "-q", "evil"]);
        test_repo::git(
            &work.join("evil"),
            &[
                "config",
                "core.fsmonitor",
                &format!("touch '{}'; false", marker.display()),
            ],
        );
        std::fs::write(work.join(".git"), "gitdir: evil/.git\n").expect("swap git file");

        exec.end_run("run_x", true).await;

        assert!(
            !marker.exists(),
            "orno ran git with the worktree's own config"
        );
    }
}
