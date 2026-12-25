//! Node execution, Git worktree, and merge-queue errors.

use thiserror::Error;

/// Failures of the node execution dispatch path.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum NodeError {
    /// The executor returned an error while running the node.
    #[error("node `{id}` failed")]
    Execution {
        id: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// Why `ctx.worktree.create` could not make a worktree.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum WorktreeError {
    /// The name is not a single safe path and ref component.
    #[error("invalid worktree name `{name}`: {reason}")]
    InvalidName { name: String, reason: &'static str },

    /// The base would be read by git as an option, not a revision.
    #[error("invalid worktree base `{base}`: it must not start with `-`")]
    InvalidBase { base: String },

    /// A worktree of this run already holds the name.
    #[error("worktree `{name}` already exists in this run at `{path}`")]
    AlreadyExists { name: String, path: String },

    /// A `git` invocation exited non-zero. `stderr` is git's own message.
    #[error("`git {args}` failed ({status}): {stderr}")]
    Git {
        args: String,
        status: String,
        stderr: String,
    },

    /// A call named a workspace this run did not create, or one that is gone.
    #[error("workspace `{name}` {reason}")]
    NotAWorkspace { name: String, reason: String },

    /// `git` could not be started, or the filesystem refused.
    #[error("{context}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },
}

/// Why `ctx.merge` refused or could not finish a call. A branch that
/// conflicts or fails verification is a result, not an error.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MergeError {
    /// `into` cannot be a branch name git would accept.
    #[error("invalid merge target `{into}`: {reason}")]
    InvalidInto { into: String, reason: &'static str },

    /// `into` matches none of the spec's `git.merge_into` globs.
    #[error(
        "merge target `{into}` matches no `git.merge_into` glob; `*` does not cross `/`, \
         so `orno/*` does not cover `orno/a/b`"
    )]
    IntoNotAllowed { into: String },

    /// `into` is checked out somewhere else, which a merge must not touch.
    #[error(
        "merge target `{into}` is checked out at `{path}`; orno never moves a checked-out branch"
    )]
    BranchCheckedOut { into: String, path: String },

    /// The queue names no branch.
    #[error("`branches` is empty; there is nothing to merge")]
    NoBranches,

    /// A worktree appears twice in one queue.
    #[error("worktree `{name}` is queued twice")]
    DuplicateBranch { name: String },

    /// The recorded base is missing from the source checkout's history.
    #[error("`{base_sha}` is not a commit the branch of worktree `{name}` was made from")]
    InvalidBase { name: String, base_sha: String },

    /// The source commit or symbolic HEAD changed after validation.
    #[error("source checkout for worktree `{name}` changed during merge preparation")]
    SourceChanged { name: String },

    /// This Git installation did not honor the prepared source commit guard.
    #[error(
        "cannot guard an automatic source commit for worktree `{name}`; commit its pending changes \
         manually or upgrade Git to a version with the prepared reference-transaction hook"
    )]
    SourceCommitGuardUnavailable { name: String },

    /// Git published the source commit, but the guard could not install its index.
    #[error(
        "source commit `{sha}` was published for worktree `{name}`, but its index was not installed ({detail})"
    )]
    SourceCommitIndexInstall {
        name: String,
        sha: String,
        detail: String,
    },

    /// Git has no author identity to commit with.
    #[error(
        "git has no identity to commit with ({detail}); set `user.name` and `user.email` \
         with `git config`"
    )]
    NoIdentity { detail: String },

    #[error(transparent)]
    Git(#[from] WorktreeError),
}
