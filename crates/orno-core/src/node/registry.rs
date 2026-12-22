//! Kind-keyed executor registry. The script runner resolves `NodeRequest` to
//! an executor through here.

use std::collections::{HashMap, hash_map::Entry};
use std::sync::Arc;

use crate::error::NodeError;

use super::{CustomNodeRequest, NodeExecutor, WorkspaceProvider};

#[derive(Default)]
pub struct NodeRegistry {
    map: HashMap<String, Arc<dyn NodeExecutor>>,
    custom: HashMap<String, Arc<dyn NodeExecutor>>,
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

    /// Install a trusted Rust executor under a new custom name.
    ///
    /// # Errors
    /// Returns [`NodeError::Execution`] for invalid, reserved or already registered names.
    pub fn register_custom(
        &mut self,
        name: &str,
        executor: Arc<dyn NodeExecutor>,
    ) -> Result<(), NodeError> {
        let invalid = |reason: &'static str| NodeError::Execution {
            id: name.to_owned(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                reason,
            )),
        };
        CustomNodeRequest::validate_name(name).map_err(invalid)?;
        match self.custom.entry(name.to_owned()) {
            Entry::Vacant(slot) => {
                slot.insert(executor);
                Ok(())
            },
            Entry::Occupied(_) => Err(invalid("custom executor is already registered")),
        }
    }

    #[cfg(feature = "script")]
    pub(crate) fn get_custom(&self, name: &str) -> Option<Arc<dyn NodeExecutor>> {
        self.custom.get(name).cloned()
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
