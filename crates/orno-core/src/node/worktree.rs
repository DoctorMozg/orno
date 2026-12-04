//! Worktree node executor: gives a call its own checkout of the repository
//! the spec's `git` block names.
//!
//! Worktrees live under `<git-common-dir>/orno-worktrees/<run_id>/<name>`, so
//! they stay out of `git status` and out of tools that walk the file tree.
//! The directory is also the executor's only record of what a run created:
//! a resumed run, whose first calls are answered from a recording, still
//! finds the worktrees an earlier attempt left there.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use tokio::sync::Mutex;
use tracing::{debug, info, instrument, warn};

use crate::error::{MergeError, NodeError, WorktreeError};
use crate::events::{Event, EventSink};
use crate::util::git;

use super::{NodeExecutor, NodeRequest, NodeResponse, WorktreeNodeRequest};

/// [`NodeExecutor`] for `ctx.worktree.create`, and the run-end cleanup of
/// what it created.
pub struct WorktreeExecutor {
    /// The repository, resolved against the working directory at run start.
    repo: PathBuf,
    sink: Arc<dyn EventSink>,
    /// Git takes a lock on `.git/worktrees` while it adds one, so parallel
    /// creates would fail on each other instead of waiting their turn.
    add_lock: Mutex<()>,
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
        Ok(common.join("orno-worktrees").join(run_id))
    }

    async fn create(&self, run_id: &str, name: &str, base: &str) -> Result<Created, WorktreeError> {
        check_name(name)?;
        if base.starts_with('-') {
            return Err(WorktreeError::InvalidBase {
                base: base.to_string(),
            });
        }
        let base_sha = self
            .git(&["rev-parse", "--verify", &format!("{base}^{{commit}}")])
            .await?;
        let _held = self.add_lock.lock().await;
        let path = self.run_dir(run_id).await?.join(name);
        if path.exists() {
            return Err(WorktreeError::AlreadyExists {
                name: name.to_string(),
                path: path.to_string_lossy().into_owned(),
            });
        }
        let branch = branch_of(run_id, name);
        let path_text = path.to_string_lossy().into_owned();
        self.git(&["worktree", "add", "-b", &branch, &path_text, &base_sha])
            .await?;
        Ok(Created {
            path: path_text,
            branch,
            base_sha,
        })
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
    /// or commits on its branch that no other ref holds (an unmerged branch).
    /// A failed check counts as work, since keeping is the safe mistake.
    async fn holds_unlanded_work(&self, run_id: &str, name: &str, path: &Path) -> bool {
        let branch = branch_of(run_id, name);
        let exclude = format!("--exclude={branch}");
        let dirty = git::checked(path, &["status", "--porcelain"]).await;
        // Not `--all`: it counts every worktree's HEAD, including this one's.
        let unique = self
            .git(&[
                "rev-list",
                "--max-count=1",
                &branch,
                "--not",
                &exclude,
                "--branches",
                "--tags",
                "--remotes",
            ])
            .await;
        match (dirty, unique) {
            (Ok(dirty), Ok(unique)) => !dirty.is_empty() || !unique.is_empty(),
            (Err(error), _) | (_, Err(error)) => {
                warn!(worktree.name = %name, %error, "cannot tell whether the worktree holds work; keeping it");
                true
            },
        }
    }

    /// The staging worktree `ctx.merge` builds `into` in: made on the first
    /// merge into it and reused after, so later merges build on earlier ones.
    /// A missing `into` is created at `base_sha`.
    ///
    /// Errors: `MergeError::BranchCheckedOut` when `into` is checked out in
    /// another worktree, which is never touched.
    pub(crate) async fn staging(
        &self,
        run_id: &str,
        into: &str,
        base_sha: &str,
    ) -> Result<PathBuf, MergeError> {
        let _held = self.add_lock.lock().await;
        let path = self.run_dir(run_id).await?.join(staging_name(into));
        if path.is_dir() {
            // A run that died mid-merge may have left the staging dirty.
            git::checked(&path, &["reset", "--hard", "-q"]).await?;
            git::checked(&path, &["clean", "-fdq"]).await?;
            return Ok(path);
        }
        let path_text = path.to_string_lossy().into_owned();
        let branch_ref = format!("refs/heads/{into}");
        let exists = git::attempt(
            &self.repo,
            &["rev-parse", "--verify", "--quiet", &branch_ref],
        )
        .await?
        .success;
        if !exists {
            self.git(&["worktree", "add", "-b", into, &path_text, base_sha])
                .await?;
            return Ok(path);
        }
        let listing = self.git(&["worktree", "list", "--porcelain"]).await?;
        if let Some(at) = checked_out_at(&listing, &branch_ref) {
            return Err(MergeError::BranchCheckedOut {
                into: into.to_string(),
                path: at.to_string(),
            });
        }
        self.git(&["worktree", "add", &path_text, into]).await?;
        Ok(path)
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
                    std::io::ErrorKind::InvalidInput,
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
            output: json!({
                "name": name,
                "path": made.path,
                "branch": made.branch,
                "base": base,
                "base_sha": made.base_sha,
            }),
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
            if !is_staging(&name) && self.holds_unlanded_work(run_id, &name, &path).await {
                info!(worktree.name = %name, worktree.path = %path.display(), "worktree holds work no other ref has; keeping it");
                kept.push(path.to_string_lossy().into_owned());
                continue;
            }
            if let Err(error) = self.remove(run_id, &name, &path).await {
                warn!(worktree.name = %name, worktree.path = %path.display(), %error, "worktree cleanup failed; keeping it");
                kept.push(path.to_string_lossy().into_owned());
            }
        }
        if kept.is_empty()
            && let Err(error) = std::fs::remove_dir(&dir)
            && error.kind() != std::io::ErrorKind::NotFound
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
        for name in ["clean", "dirty", "landed", "unmerged"] {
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
        test_repo::git(repo.path(), &["branch", "orno/target", "orno/run_x/landed"]);

        let kept = exec.end_run("run_x", true).await;

        assert_eq!(kept, [made["dirty"].clone(), made["unmerged"].clone()]);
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
        assert!(matches!(err, WorktreeError::InvalidBase { .. }), "{err}");
    }
}
