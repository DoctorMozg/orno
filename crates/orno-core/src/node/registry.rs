//! Kind-keyed executor registry. The script runner resolves `NodeRequest` to
//! an executor through here.

use std::collections::HashMap;
use std::sync::Arc;

use super::{NodeExecutor, WorkspaceProvider};

#[derive(Default)]
pub struct NodeRegistry {
    map: HashMap<String, Arc<dyn NodeExecutor>>,
    workspace_provider: Option<Arc<dyn WorkspaceProvider>>,
}

impl NodeRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, kind: impl Into<String>, executor: Arc<dyn NodeExecutor>) {
        self.map.insert(kind.into(), executor);
    }

    #[must_use]
    pub fn get(&self, kind: &str) -> Option<Arc<dyn NodeExecutor>> {
        self.map.get(kind).cloned()
    }

    /// Set the workspace provider for live runs, replacing any previous provider.
    pub fn register_workspace_provider(&mut self, provider: Arc<dyn WorkspaceProvider>) {
        self.workspace_provider = Some(provider);
    }

    /// Get the separately registered workspace provider, if present.
    #[must_use]
    pub fn workspace_provider(&self) -> Option<&dyn WorkspaceProvider> {
        self.workspace_provider.as_deref()
    }
}
