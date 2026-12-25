//! Validation options carrying caller transports, tools, and workspace paths.

#[cfg(feature = "script")]
use std::path::Path;
use std::path::PathBuf;

use crate::llm::ProviderDescriptor;
use crate::vocab::ToolDescriptor;

use super::super::git::GitSpec;
use super::PipelineSpec;

/// Options for validating a plan with the caller's transports, tools, and workspace capability.
#[derive(Debug, Clone, Default)]
pub struct ValidationOptions {
    providers: Vec<ProviderDescriptor>,
    tools: Vec<ToolDescriptor>,
    git_only_workspaces: bool,
    pub(crate) masked_schema_errors: bool,
    pub(crate) allow_undeclared_secrets: bool,
    pub(crate) workspace_paths: Option<WorkspacePaths>,
}

/// Repository and sandbox paths selected before runtime validation.
#[derive(Debug, Clone)]
pub(crate) struct WorkspacePaths {
    pub(crate) base: PathBuf,
    pub(crate) managed_repo: Option<PathBuf>,
}

impl ValidationOptions {
    /// Accept agents naming `descriptor`'s provider, served by an embedder's transport.
    /// A descriptor named like a built-in provider changes nothing.
    #[must_use]
    pub fn with_provider(mut self, descriptor: ProviderDescriptor) -> Self {
        self.providers.push(descriptor);
        self
    }

    /// Accept a custom handler's descriptor for semantic validation of allowed tools.
    #[must_use]
    pub fn with_tool(mut self, descriptor: ToolDescriptor) -> Self {
        self.tools.push(descriptor);
        self
    }

    /// Require a plan's `git` block for workspace relocation during validation.
    /// By default, validation allows for an independent workspace provider.
    #[must_use]
    pub fn with_git_only_workspaces(mut self) -> Self {
        self.git_only_workspaces = true;
        self
    }

    /// Omit submitted instance values from schema diagnostics sent across a trust boundary.
    #[must_use]
    pub fn with_masked_schema_errors(mut self) -> Self {
        self.masked_schema_errors = true;
        self
    }

    /// Skip the `undeclared_secrets` check for offline replay plans whose
    /// secret handles are resolved with masks instead of live values.
    #[must_use]
    pub fn with_allow_undeclared_secrets(mut self) -> Self {
        self.allow_undeclared_secrets = true;
        self
    }

    #[cfg(feature = "script")]
    pub(crate) fn with_workspace_paths(mut self, base: &Path, managed_repo: Option<&Path>) -> Self {
        self.workspace_paths = Some(WorkspacePaths {
            base: base.to_path_buf(),
            managed_repo: managed_repo.map(Path::to_path_buf),
        });
        self
    }

    pub(crate) fn can_relocate_to_workspace(&self, spec: &PipelineSpec) -> bool {
        !self.git_only_workspaces || spec.git.is_some()
    }

    pub(crate) fn managed_git<'a>(&self, spec: &'a PipelineSpec) -> Option<&'a GitSpec> {
        if self.git_only_workspaces {
            spec.git.as_ref()
        } else {
            None
        }
    }

    pub(crate) fn custom_tools(&self) -> &[ToolDescriptor] {
        &self.tools
    }

    /// The custom provider names, without built-in names or repeats, in registration order.
    pub(crate) fn custom_providers(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        for name in self.providers.iter().map(ProviderDescriptor::name) {
            if ProviderDescriptor::builtin(name).is_none() && !names.contains(&name) {
                names.push(name);
            }
        }
        names
    }
}
