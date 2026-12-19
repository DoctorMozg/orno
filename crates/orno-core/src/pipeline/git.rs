//! The `git` block of a spec: the repository a run may create worktrees
//! in and the refs it may move.

use std::path::{Path, PathBuf};

use globset::{Glob, GlobBuilder, GlobSet, GlobSetBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::PipelineError;

/// Opt-in git access for a run. Without this block the script gets no
/// worktree or merge calls.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct GitSpec {
    /// Repository path, relative to the working directory.
    pub repo: PathBuf,
    /// Most worktrees the run may create.
    pub max_worktrees: u32,
    /// Ref globs a merge may move, such as `orno/*`. Empty allows no merge.
    #[serde(default)]
    pub merge_into: Vec<String>,
}

impl GitSpec {
    /// Allow worktrees in a repository. Merge targets start empty.
    #[must_use]
    pub fn new(repo: impl Into<PathBuf>, max_worktrees: u32) -> Self {
        Self {
            repo: repo.into(),
            max_worktrees,
            merge_into: Vec::new(),
        }
    }
}

impl GitSpec {
    pub(crate) fn validate(&self, errors: &mut Vec<String>) {
        if self.repo.as_os_str().is_empty() {
            errors.push("git.repo must not be empty".to_string());
        } else if self.repo.is_absolute() {
            errors.push(format!(
                "git.repo `{}` must be relative to the working directory",
                self.repo.display()
            ));
        }
        if self.max_worktrees == 0 {
            errors.push("git.max_worktrees must be greater than zero".to_string());
        }
        for (i, pattern) in self.merge_into.iter().enumerate() {
            if let Err(e) = Glob::new(pattern) {
                errors.push(format!(
                    "git.merge_into[{i}] `{pattern}` is not a valid glob: {e}"
                ));
            }
        }
    }

    /// The `merge_into` globs as one matcher. `*` stops at `/`, so `orno/*`
    /// covers `orno/integrate` but not the `orno/<run>/<name>` worktree
    /// branches.
    ///
    /// Errors: `PipelineError::Validation` for a glob that does not compile.
    pub(crate) fn merge_matcher(&self) -> Result<GlobSet, PipelineError> {
        let mut set = GlobSetBuilder::new();
        for pattern in &self.merge_into {
            let glob = GlobBuilder::new(pattern)
                .literal_separator(true)
                .build()
                .map_err(|e| {
                    PipelineError::Validation(format!(
                        "git.merge_into `{pattern}` is not a valid glob: {e}"
                    ))
                })?;
            set.add(glob);
        }
        set.build()
            .map_err(|e| PipelineError::Validation(format!("git.merge_into: {e}")))
    }

    /// Checks that `repo`, resolved against `base`, lies inside a git work
    /// tree, and returns its canonical path. Looks for a `.git` entry upward
    /// instead of running `git`, so it needs no binary. Runs at run start,
    /// not at validation, because `orno validate` must work where the
    /// repository is absent.
    ///
    /// Errors: `PipelineError::Validation` naming `git.repo` and the path.
    pub fn check_repo(&self, base: &Path) -> Result<PathBuf, PipelineError> {
        let path = base.join(&self.repo);
        let resolved = path.canonicalize().map_err(|e| {
            PipelineError::Validation(format!(
                "git.repo `{}` cannot be resolved: {e}",
                self.repo.display()
            ))
        })?;
        if resolved.ancestors().any(|dir| dir.join(".git").exists()) {
            return Ok(resolved);
        }
        Err(PipelineError::Validation(format!(
            "git.repo `{}` is not inside a git work tree",
            self.repo.display()
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(repo: &str) -> GitSpec {
        GitSpec {
            repo: repo.into(),
            max_worktrees: 1,
            merge_into: vec![],
        }
    }

    #[test]
    fn merge_globs_do_not_cross_a_slash() {
        let mut git = spec(".");
        git.merge_into = vec!["orno/*".to_string()];
        let matcher = git.merge_matcher().expect("globs compile");
        assert!(matcher.is_match("orno/integrate"));
        assert!(!matcher.is_match("orno/run_x/task"));
        assert!(!matcher.is_match("main"));
    }

    #[test]
    fn repo_inside_a_work_tree_passes_from_a_subdirectory() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join(".git")).expect("mkdir .git");
        std::fs::create_dir_all(dir.path().join("sub/deep")).expect("mkdir");
        spec("sub/deep").check_repo(dir.path()).expect("inside");
    }

    #[test]
    fn a_gitfile_marks_a_linked_work_tree() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join(".git"), "gitdir: elsewhere").expect("write");
        spec(".").check_repo(dir.path()).expect("linked worktree");
    }

    #[test]
    fn repo_outside_any_work_tree_is_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let err = spec(".").check_repo(dir.path()).expect_err("no repo");
        assert!(err.to_string().contains("git.repo `.`"), "{err}");
    }

    #[test]
    fn missing_repo_path_is_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let err = spec("nope").check_repo(dir.path()).expect_err("missing");
        assert!(err.to_string().contains("git.repo `nope`"), "{err}");
    }
}
