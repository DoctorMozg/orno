//! The value a JS pipeline's `plan()` returns, as typed Rust.
//!
//! A secret handle (`{"$secret": "NAME"}`) parses into a [`SecretString`]
//! and stays one until `resolve_secrets` swaps in the value, so printing a
//! spec shows handles and never values.

use std::collections::{BTreeMap, BTreeSet};
#[cfg(feature = "script")]
use std::path::Path;
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::PipelineError;
use crate::llm::ProviderDescriptor;
use crate::middleware::{MiddlewareConfig, ResolvedMiddleware};
use crate::sandbox::{SandboxSite, SandboxSpec};
use crate::vocab::ToolDescriptor;

use super::git::GitSpec;
use super::schema::{
    AgentConfig, DeclaredEffect, McpAuthConfig, McpDefaults, McpServerConfig, RetryPolicy,
};
use super::secret::{SecretString, credential_env_key, opaque_env_value};

pub(crate) const HANDLE_KEY: &str = "$secret";

/// A validated `plan()` result.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PipelineSpec {
    pub budget: SpecBudget,
    /// Named agent configurations, called from `run()` as `ctx.agent.<name>`.
    #[serde(default)]
    pub agents: BTreeMap<String, AgentConfig>,
    /// MCP servers; those an agent references are spawned at run start and
    /// torn down at run end.
    #[serde(default)]
    pub mcp_servers: BTreeMap<String, McpServerConfig>,
    /// Named external commands, called from `run()` as `ctx.cmd.<name>`.
    #[serde(default)]
    pub commands: BTreeMap<String, CommandSpec>,
    /// Tools an SDK host serves with its own functions; agents call them as `callback.<name>`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub callback_tools: BTreeMap<String, CallbackToolSpec>,
    /// Opt-in git access: worktrees and merges. Absent means neither.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<GitSpec>,
    /// Defaults for agents and run-level middleware.
    #[serde(default, skip_serializing_if = "MiddlewareConfig::is_empty")]
    pub middleware: MiddlewareConfig,
    /// Retry policy for every agent's LLM calls; an agent's `retry` overrides it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryPolicy>,
    /// Defaults for MCP servers that do not set their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_defaults: Option<McpDefaults>,
    /// Name that lets a recording replay on another host: 1-128 characters of
    /// `A-Z a-z 0-9 . _ : / -`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<String>,
}

/// Whether `name` is a valid plan `workflow`: 1-128 characters of `A-Z a-z 0-9 . _ : / -`.
#[must_use]
pub fn is_valid_workflow(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:/-".contains(&byte))
}

impl PipelineSpec {
    /// Create a `PipelineSpec` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(budget: SpecBudget) -> Self {
        Self {
            budget,
            agents: BTreeMap::new(),
            mcp_servers: BTreeMap::new(),
            commands: BTreeMap::new(),
            callback_tools: BTreeMap::new(),
            git: None,
            middleware: MiddlewareConfig::default(),
            retry: None,
            mcp_defaults: None,
            workflow: None,
        }
    }
}

/// Run-level limits. The two required fields bound every run.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SpecBudget {
    /// Most agent calls the run may start.
    pub max_agent_calls: u32,
    /// Wall-clock limit for the whole run, in seconds.
    pub timeout_secs: u64,
    /// Most command calls the run may start. `None` leaves them unbounded.
    #[serde(default)]
    pub max_cmd_calls: Option<u32>,
    /// Tokens across every agent call. `None` leaves them unbounded.
    #[serde(default)]
    pub max_total_tokens: Option<u64>,
    /// Spend in USD across every agent call. Needs a `price` on every agent.
    #[serde(default)]
    pub max_cost_usd: Option<f64>,
}

impl SpecBudget {
    /// Create a `SpecBudget` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(max_agent_calls: u32, timeout_secs: u64) -> Self {
        Self {
            max_agent_calls,
            timeout_secs,
            max_cmd_calls: None,
            max_total_tokens: None,
            max_cost_usd: None,
        }
    }
}

/// An external program the script may run. `argv` is never passed through
/// a shell.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CommandSpec {
    /// Program and fixed leading arguments.
    pub argv: Vec<String>,
    /// Environment overrides for the child, on top of the safe allowlist.
    /// A value may be a secret handle.
    #[serde(default)]
    pub env: BTreeMap<String, SecretString>,
    /// Per-call wall-clock limit in seconds.
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// Runs the command inside bubblewrap (Linux only). It starts in the
    /// working directory of the orno process, which must lie inside a `ro`
    /// or `rw` path. The run refuses to start when `bwrap` is missing.
    #[serde(default)]
    pub sandbox: Option<SandboxSpec>,
    /// Offers the command to agents as the tool `cmd.<name>`.
    // Not nullable in the schema, so a malformed block reports its own fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "CommandTool")]
    pub tool: Option<CommandTool>,
}

impl CommandSpec {
    /// Create a `CommandSpec` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(argv: Vec<String>) -> Self {
        Self {
            argv,
            env: BTreeMap::new(),
            timeout_secs: None,
            sandbox: None,
            tool: None,
        }
    }
}

/// How a command is offered to agents as a tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CommandTool {
    /// What the model reads about the tool; must not be blank.
    pub description: String,
    /// Side effects the command has, checked against the calling agent's
    /// gates. `read_only` needs a closed `sandbox` that writes nowhere.
    #[serde(default)]
    pub effect: DeclaredEffect,
    /// Whether the model may append arguments to `argv`.
    #[serde(default)]
    pub allow_args: bool,
}

impl CommandTool {
    /// Expose a command as a tool with the default effect and fixed arguments.
    #[must_use]
    pub fn new(description: impl Into<String>) -> Self {
        Self {
            description: description.into(),
            effect: DeclaredEffect::default(),
            allow_args: false,
        }
    }
}

/// A tool backed by a function of the SDK host that runs the pipeline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CallbackToolSpec {
    /// What the model reads about the tool; must not be blank.
    pub description: String,
    /// JSON Schema object of the arguments, shown to the model as is.
    pub input_schema: Value,
    /// Side effects the host function has, checked against the calling agent's gates.
    pub effect: DeclaredEffect,
    /// Seconds the host may take to answer; the calling agent's deadline caps it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

impl CallbackToolSpec {
    /// Create a `CallbackToolSpec` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(
        description: impl Into<String>,
        input_schema: Value,
        effect: DeclaredEffect,
    ) -> Self {
        Self {
            description: description.into(),
            input_schema,
            effect,
            timeout_secs: None,
        }
    }
}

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

#[derive(Clone, Copy)]
pub(crate) enum SecretSite<'a> {
    Header,
    Auth,
    Env(&'a str),
}

impl SecretSite<'_> {
    pub(super) fn is_credential(self, text: &str, declared: &[String]) -> bool {
        match self {
            Self::Header | Self::Auth => true,
            Self::Env(key) => {
                credential_env_key(key)
                    || opaque_env_value(text)
                    || declared.iter().any(|name| name == key)
            },
        }
    }
}

// Shared by the read and mutable visitors so each secret site is declared once.
macro_rules! visit_secret_sites {
    ($spec:ident, $visit:ident, $iter:ident, $($borrow:tt)+) => {{
        for (name, agent) in $spec.agents.$iter() {
            for (key, text) in agent.headers.$iter() {
                $visit(format!("agents.{name}.headers.{key}"), SecretSite::Header, text);
            }
            for (key, text) in agent.policy.bash_env.set.$iter() {
                $visit(format!("agents.{name}.policy.bash_env.set.{key}"), SecretSite::Env(key), text);
            }
        }
        for (name, server) in $spec.mcp_servers.$iter() {
            match server {
                McpServerConfig::Stdio(stdio) => {
                    for (key, text) in stdio.env.$iter() {
                        $visit(format!("mcp_servers.{name}.env.{key}"), SecretSite::Env(key), text);
                    }
                },
                McpServerConfig::Http(http) => {
                    for (key, text) in http.headers.$iter() {
                        $visit(format!("mcp_servers.{name}.headers.{key}"), SecretSite::Header, text);
                    }
                    let (field, text) = match $($borrow)+ http.auth {
                        Some(McpAuthConfig::Bearer { token }) => ("token", token),
                        Some(McpAuthConfig::Basic { password, .. }) => ("password", password),
                        Some(McpAuthConfig::OauthClientSecret { client_secret, .. }) => ("client_secret", client_secret),
                        Some(McpAuthConfig::OauthPrivateKeyJwt { private_key, .. }) => ("private_key", private_key),
                        None | Some(McpAuthConfig::None) => continue,
                    };
                    $visit(format!("mcp_servers.{name}.auth.{field}"), SecretSite::Auth, text);
                },
            }
        }
        for (name, command) in $spec.commands.$iter() {
            for (key, text) in command.env.$iter() {
                $visit(format!("commands.{name}.env.{key}"), SecretSite::Env(key), text);
            }
        }
    }};
}

impl PipelineSpec {
    /// Every sandbox the spec declares, for [`crate::sandbox::prepare`] at
    /// run start.
    pub fn sandbox_sites(&mut self) -> impl Iterator<Item = SandboxSite<'_>> {
        let commands = self
            .commands
            .values_mut()
            .filter_map(|cmd| cmd.sandbox.as_mut())
            .map(|spec| SandboxSite { spec, roots: None });
        commands.chain(agent_sandbox_sites(&mut self.agents, true))
    }

    /// Effective middleware for a declared agent, including a child agent.
    /// Every agent starts from the same pipeline defaults.
    #[must_use]
    pub fn resolved_middleware(&self, agent_name: &str) -> Option<ResolvedMiddleware> {
        self.agents
            .get(agent_name)
            .map(|agent| self.middleware.resolve(Some(&agent.middleware)))
    }

    /// Effective retry policy for an agent: its own `retry`, else the plan's,
    /// else [`RetryPolicy::default`]. An undeclared agent skips the first step.
    #[must_use]
    pub fn resolved_retry(&self, agent_name: &str) -> RetryPolicy {
        self.agents
            .get(agent_name)
            .and_then(|agent| agent.retry)
            .or(self.retry)
            .unwrap_or_default()
    }

    /// A copy with every secret reference replaced by its value, for use at
    /// run time.
    ///
    /// Errors: `PipelineError::Validation` naming each referenced secret
    /// that has no value.
    pub fn resolve_secrets(
        &self,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Self, PipelineError> {
        let mut resolved = self.clone();
        let mut missing = Vec::new();
        resolved.visit_secret_strings_mut(|_, _, text| {
            if text.secret_name().is_some() {
                match text.resolved(secrets) {
                    Some(value) => *text = value,
                    None => missing.extend(text.secret_name().map(str::to_string)),
                }
            }
        });
        missing.sort();
        missing.dedup();
        collect_errors(
            missing
                .into_iter()
                .map(|name| {
                    format!(
                        "secret `{name}` has no value; set it in the process environment \
                         or pass it with `--secrets-file`"
                    )
                })
                .collect(),
        )?;
        Ok(resolved)
    }

    /// Canonical declaration JSON for internal use. Unresolved handles remain
    /// handles, and literal declarations are retained for identity checks.
    pub fn to_plan_value(&self) -> Result<Value, serde_json::Error> {
        serde_json::to_value(self)
    }

    /// Render a masked plan with the same credential sources used at runtime.
    ///
    /// # Errors
    /// Returns a serialization error if a plan setting cannot be encoded.
    pub fn to_plan_display_value_with_env(
        &self,
        secrets: &BTreeMap<String, String>,
        declared: &[String],
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Value, serde_json::Error> {
        let known = crate::events::Redactor::pipeline_values(self, secrets, lookup)
            .into_iter()
            .enumerate()
            .map(|(index, value)| (index.to_string(), value))
            .collect();
        self.to_plan_display_value_with(&known, declared)
    }

    /// Run-level middleware without agent overrides.
    #[must_use]
    pub fn default_middleware(&self) -> ResolvedMiddleware {
        self.middleware.resolve(None)
    }

    /// Whether the run or any agent has an effective PII policy.
    #[must_use]
    pub fn has_any_pii(&self) -> bool {
        self.default_middleware().pii.is_some()
            || self.agents.keys().any(|name| {
                self.resolved_middleware(name)
                    .is_some_and(|policy| policy.pii.is_some())
            })
    }

    pub(crate) fn visit_secret_strings<'a>(
        &'a self,
        mut visit: impl FnMut(String, SecretSite<'a>, &'a SecretString),
    ) {
        visit_secret_sites!(self, visit, iter, &);
    }

    pub(super) fn visit_secret_strings_mut(
        &mut self,
        mut visit: impl FnMut(String, SecretSite<'_>, &mut SecretString),
    ) {
        visit_secret_sites!(self, visit, iter_mut, &mut);
    }

    /// Distinct secret handle names referenced across every secret-bearing site in this plan.
    #[must_use]
    pub fn referenced_secret_names(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        self.visit_secret_strings(|_, _, text| {
            if let Some(name) = text.secret_name() {
                names.insert(name.to_owned());
            }
        });
        names
    }

    /// Literal credential text keyed by path, for the run's `Redactor`: headers, MCP auth (Basic
    /// as `user:password`), and env or `bash_env.set` values named or shaped like a credential.
    #[must_use]
    pub fn literal_credentials(&self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        self.visit_secret_strings(|path, site, value| {
            if let Some(text) = value.literal().filter(|text| site.is_credential(text, &[])) {
                out.insert(path, text.to_owned());
            }
        });
        for (name, server) in &self.mcp_servers {
            if let McpServerConfig::Http(http) = server
                && let Some(McpAuthConfig::Basic { user, password }) = &http.auth
                && let Some(password) = password.literal()
            {
                out.insert(
                    format!("mcp_servers.{name}.auth.basic"),
                    format!("{user}:{password}"),
                );
            }
        }
        out
    }

    /// Declared MCP servers that some agent, subagents included, lists as
    /// `mcp.<server>.<tool>` or `mcp.<server>.*`.
    #[must_use]
    pub fn referenced_mcp_servers(&self) -> BTreeSet<&str> {
        self.agents
            .values()
            .flat_map(|agent| &agent.allowed_tools)
            .filter_map(|tool| crate::util::mcp_tool_parts(tool))
            .map(|(server, _)| server)
            .filter(|server| self.mcp_servers.contains_key(*server))
            .collect()
    }
}

/// The sandboxes of `agents`. With `bind_rw_to_roots`, an agent that
/// confines its file tools to `roots` and relies on its sandbox for `Bash`
/// has its `rw` paths held inside those roots.
pub fn agent_sandbox_sites(
    agents: &mut BTreeMap<String, AgentConfig>,
    bind_rw_to_roots: bool,
) -> impl Iterator<Item = SandboxSite<'_>> {
    agents.values_mut().filter_map(move |cfg| {
        let AgentConfig {
            policy,
            allowed_tools,
            ..
        } = cfg;
        let confined = bind_rw_to_roots
            && !policy.unconfined_shell
            && !policy.roots.is_empty()
            && allowed_tools.iter().any(|t| t == "Bash");
        let roots = confined.then_some(policy.roots.as_slice());
        policy
            .sandbox
            .as_mut()
            .map(|spec| SandboxSite { spec, roots })
    })
}

/// One error is reported as is, several as a numbered list.
pub(crate) fn collect_errors(mut errors: Vec<String>) -> Result<(), PipelineError> {
    match errors.len() {
        0 => Ok(()),
        1 => Err(PipelineError::Validation(errors.remove(0))),
        n => Err(PipelineError::Validation(format!(
            "{n} errors:\n  - {}",
            errors.join("\n  - ")
        ))),
    }
}

/// Names the environment can carry and `secret("NAME")` can refer to.
pub fn is_secret_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests;
