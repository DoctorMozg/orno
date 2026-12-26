//! Preflight validation, secret resolution, sandbox setup, and transport construction.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use globset::GlobSet;

use crate::events::Redactor;
use crate::llm::{GenAiTransport, LlmTransport};
use crate::node::command_tool::validate_command_tools;
use crate::pipeline::checks::check_endpoint;
use crate::pipeline::{GitSpec, PipelineSpec, ValidationOptions};
use crate::sandbox::SandboxBackend;

use super::{RunBuilder, RunPreparation, RunPreparationError};

impl RunBuilder {
    /// Resolve secrets and check setup before opening a recording or starting MCP.
    ///
    /// # Errors
    /// Returns a redacted preparation error if configuration cannot be used.
    pub fn preflight(
        mut self,
        secrets: &BTreeMap<String, String>,
    ) -> Result<RunPreparation, RunPreparationError> {
        let redactor = &self.redactor;
        for value in Redactor::pipeline_values(&self.plan, secrets, |name| std::env::var(name).ok())
        {
            redactor.register(&value);
        }
        let host_workspace = self.registry.workspace_provider().is_some();
        if host_workspace && self.plan.git.is_some() {
            return Err(RunPreparationError::setup(
                redactor,
                "managed Git cannot be combined with a host workspace provider",
            ));
        }
        let plan_value = self
            .plan
            .to_plan_value()
            .map_err(|error| RunPreparationError::setup(redactor, error))?;
        let repo = self
            .plan
            .git
            .as_ref()
            .map(|git| git.check_repo(&self.base_dir))
            .transpose();
        let options = self.validation_options(
            host_workspace,
            repo.as_ref().ok().and_then(Option::as_deref),
        );
        let mut spec = self.resolve_spec(secrets, &options)?;
        let sandbox = prepare_sandboxes(&mut spec, &self.base_dir).map_err(|error| {
            RunPreparationError::setup(
                redactor,
                format_args!("the run needs a sandbox it cannot set up: {error}"),
            )
        })?;
        // Keep sandbox setup diagnostics ahead of a missing repository.
        let repo = repo.map_err(|error| {
            RunPreparationError::setup(
                redactor,
                format_args!("the run needs a git repository it cannot find: {error}"),
            )
        })?;
        let merge_matcher = self.validate_executors(&spec)?;
        let transport = self.resolve_transport(&spec, secrets)?;
        Ok(RunPreparation {
            spec,
            plan_value,
            sink: self.sink,
            redactor: self.redactor,
            config: self.config,
            transport,
            callbacks: self.callbacks,
            hooks: self.hooks,
            tools: self.tools,
            registry: self.registry,
            sandbox,
            repo,
            merge_matcher,
        })
    }

    fn resolve_transport(
        &mut self,
        spec: &PipelineSpec,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn LlmTransport>, RunPreparationError> {
        if let Some(transport) = self.transport.take() {
            return Ok(transport);
        }
        let providers = spec.agents.values().map(|agent| agent.provider.as_str());
        GenAiTransport::from_providers(providers, secrets)
            .map(|transport| Arc::new(transport) as Arc<dyn LlmTransport>)
            .map_err(|error| {
                RunPreparationError::setup(
                    &self.redactor,
                    format_args!("constructing LLM transport: {error}"),
                )
            })
    }

    fn validation_options(&self, host_workspace: bool, repo: Option<&Path>) -> ValidationOptions {
        let options = self.validation.clone().with_masked_schema_errors();
        if self.plan.git.is_some() {
            options
                .with_git_only_workspaces()
                .with_workspace_paths(&self.base_dir, repo)
        } else if host_workspace {
            options
        } else {
            options.with_git_only_workspaces()
        }
    }

    fn resolve_spec(
        &self,
        secrets: &BTreeMap<String, String>,
        options: &ValidationOptions,
    ) -> Result<PipelineSpec, RunPreparationError> {
        self.plan
            .validate_with(options)
            .map_err(|error| RunPreparationError::setup(&self.redactor, error))?;
        let spec = self.plan.resolve_secrets(secrets).map_err(|error| {
            RunPreparationError::setup(&self.redactor, format_args!("resolving secrets: {error}"))
        })?;
        for value in spec.literal_credentials().into_values() {
            self.redactor.register(&value);
        }
        for (name, config) in &spec.agents {
            check_endpoint(name, config.base_url.as_deref(), &config.headers)
                .map_err(|error| RunPreparationError::setup(&self.redactor, error))?;
        }
        if !spec.callback_tools.is_empty() && self.callbacks.is_none() {
            return Err(RunPreparationError::setup(
                &self.redactor,
                "callback tools require a callback hub",
            ));
        }
        check_mcp_features(&spec)
            .map_err(|message| RunPreparationError::setup(&self.redactor, message))?;
        Ok(spec)
    }

    fn validate_executors(
        &self,
        spec: &PipelineSpec,
    ) -> Result<Option<GlobSet>, RunPreparationError> {
        let merge_matcher = spec
            .git
            .as_ref()
            .map(GitSpec::merge_matcher)
            .transpose()
            .map_err(|error| RunPreparationError::setup(&self.redactor, error))?;
        validate_command_tools(&spec.commands).map_err(|error| {
            RunPreparationError::setup(
                &self.redactor,
                format_args!("building the `cmd.<name>` tools: {error}"),
            )
        })?;
        Ok(merge_matcher)
    }
}

fn check_mcp_features(spec: &PipelineSpec) -> Result<(), &'static str> {
    #[cfg(not(feature = "mcp"))]
    if !spec.referenced_mcp_servers().is_empty() {
        return Err("the run requires the `mcp` Cargo feature");
    }
    #[cfg(all(feature = "mcp", not(feature = "mcp-auth")))]
    {
        use crate::pipeline::{McpAuthConfig, McpServerConfig};

        for name in spec.referenced_mcp_servers() {
            if let Some(McpServerConfig::Http(config)) = spec.mcp_servers.get(name)
                && matches!(
                    config.auth,
                    Some(
                        McpAuthConfig::OauthClientSecret { .. }
                            | McpAuthConfig::OauthPrivateKeyJwt { .. }
                    )
                )
            {
                return Err("OAuth requires the `mcp-auth` Cargo feature");
            }
        }
    }
    #[cfg(feature = "mcp-auth")]
    let _ = spec;
    Ok(())
}

fn prepare_sandboxes(
    spec: &mut PipelineSpec,
    base: &Path,
) -> Result<Option<Arc<dyn SandboxBackend>>, crate::error::SandboxError> {
    #[cfg(feature = "sandbox")]
    return crate::sandbox::prepare(spec.sandbox_sites(), base, crate::sandbox::Bwrap::locate);
    #[cfg(not(feature = "sandbox"))]
    {
        let _ = base;
        if spec.sandbox_sites().next().is_some() {
            return Err(crate::error::SandboxError::FeatureDisabled);
        }
        Ok(None)
    }
}
