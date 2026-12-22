//! Workspace binding and finalization for live script runs.

use std::path::PathBuf;

use async_trait::async_trait;

use crate::error::NodeError;

/// Resolves workspace handles and finalizes the workspaces belonging to a run.
#[async_trait]
pub trait WorkspaceProvider: Send + Sync {
    /// Validate that the handle belongs to the run and return its working directory.
    /// Return a `NodeError` when the handle is invalid or its workspace is unavailable.
    async fn locate(&self, run_id: &str, name: &str, path: &str) -> Result<PathBuf, NodeError>;

    /// Finalize a live run after its calls settle and return the paths kept on disk.
    /// A failed run has `run_ok = false`; offline replay never invokes this hook.
    async fn finish_run(&self, run_id: &str, run_ok: bool) -> Vec<String>;
}
