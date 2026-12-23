//! The value a JS pipeline's `plan()` returns, as typed Rust.
//!
//! A secret handle (`{"$secret": "NAME"}`) parses into a [`SecretString`]
//! and stays one until `resolve_secrets` swaps in the value, so printing a
//! spec shows handles and never values.

use std::collections::{BTreeMap, BTreeSet};
#[cfg(feature = "script")]
use std::path::Path;
use std::path::PathBuf;
use std::sync::OnceLock;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::PipelineError;
use crate::llm::ProviderDescriptor;
use crate::middleware::{MiddlewareConfig, ResolvedMiddleware};
use crate::sandbox::{SandboxSite, SandboxSpec};
use crate::tool::ToolDescriptor;

use super::checks;
use super::git::GitSpec;
use super::schema::{
    AgentConfig, DeclaredEffect, McpAuthConfig, McpDefaults, McpServerConfig, RetryPolicy,
};
use super::secret::{SecretString, credential_env_key, opaque_env_value};

const HANDLE_KEY: &str = "$secret";
const WORKFLOW_RULE: &str = "workflow must be 1-128 characters of A-Z a-z 0-9 . _ : / -";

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
    masked_schema_errors: bool,
    allow_undeclared_secrets: bool,
    pub(super) workspace_paths: Option<WorkspacePaths>,
}

/// Repository and sandbox paths selected before runtime validation.
#[derive(Debug, Clone)]
pub(super) struct WorkspacePaths {
    pub(super) base: PathBuf,
    pub(super) managed_repo: Option<PathBuf>,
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
pub(super) enum SecretSite<'a> {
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
    /// Build a spec from `plan()`'s JSON result, accepting only the built-in
    /// providers; see [`Self::from_plan_value_with`].
    ///
    /// Errors: `PipelineError::Validation` listing every problem found.
    pub fn from_plan_value(
        value: Value,
        declared_secrets: &[String],
    ) -> Result<Self, PipelineError> {
        Self::from_plan_value_with(value, declared_secrets, &ValidationOptions::default())
    }

    /// Build a spec from `plan()`'s JSON result.
    ///
    /// The shape is validated against the schema so errors carry the JSON
    /// field path, then every secret handle is checked against
    /// `declared_secrets`, then the semantic checks run under `options`.
    ///
    /// Errors: `PipelineError::Validation` listing every problem found.
    pub fn from_plan_value_with(
        mut value: Value,
        declared_secrets: &[String],
        options: &ValidationOptions,
    ) -> Result<Self, PipelineError> {
        // Normalize effort before the canonical schema checks its uppercase enum.
        if let Some(agents) = value.get_mut("agents").and_then(Value::as_object_mut) {
            for agent in agents.values_mut() {
                if let Some(Value::String(level)) = agent.get_mut("effort") {
                    level.make_ascii_uppercase();
                }
            }
        }
        checks::collect_errors(schema_violations(&value, options.masked_schema_errors))?;
        let spec: Self = serde_json::from_value(value).map_err(|error| {
            let detail = if options.masked_schema_errors {
                "plan() result could not be decoded as a pipeline specification".to_owned()
            } else {
                format!("plan() result: {error}")
            };
            PipelineError::Validation(detail)
        })?;
        if !options.allow_undeclared_secrets {
            checks::collect_errors(undeclared_secrets(&spec, declared_secrets))?;
        }
        spec.validate_with(options)?;
        Ok(spec)
    }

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

    /// [`Self::validate_with`] accepting only the built-in providers.
    ///
    /// Errors: `PipelineError::Validation` listing every problem found.
    pub fn validate(&self) -> Result<(), PipelineError> {
        self.validate_with(&ValidationOptions::default())
    }

    /// The semantic checks: budgets, commands, the git block, retry, MCP
    /// defaults and servers, and agents, whose providers are the built-ins
    /// plus the custom ones `options` registers.
    ///
    /// Errors: `PipelineError::Validation` listing every problem found.
    pub fn validate_with(&self, options: &ValidationOptions) -> Result<(), PipelineError> {
        let mut errors = Vec::new();
        // The rule text alone: a rejected name may be anything, so it is never echoed.
        if self
            .workflow
            .as_deref()
            .is_some_and(|name| !is_valid_workflow(name))
        {
            errors.push(WORKFLOW_RULE.to_owned());
        }
        validate_budget(&self.budget, &self.agents, &mut errors);
        validate_commands(&self.commands, &mut errors);
        checks::validate_callback_tools(&self.callback_tools, &mut errors);
        if let Some(git) = &self.git {
            git.validate(&mut errors);
            // Their calls are the node ids `worktree#<n>` and `merge#<n>`; a
            // command or agent of that name would share them.
            for reserved in ["worktree", "merge"] {
                if self.agents.contains_key(reserved) || self.commands.contains_key(reserved) {
                    errors.push(format!(
                        "`{reserved}` names `ctx.{reserved}` once `git` is declared; \
                         rename the agent or command"
                    ));
                }
            }
        }
        if let Some(retry) = &self.retry {
            checks::validate_retry("retry", retry, &mut errors);
        }
        if let Some(defaults) = &self.mcp_defaults {
            checks::validate_mcp_defaults(defaults, &mut errors);
        }
        checks::validate_mcp_servers(&self.mcp_servers, &mut errors);
        checks::validate_agents(self, options, &mut errors);
        for name in self.agents.keys() {
            let window = self
                .resolved_middleware(name)
                .expect("declared agent")
                .context_budget
                .map(|budget| budget.window_tokens);
            checks::validate_output_cap(name, &self.agents[name].policy, window, &mut errors);
        }
        self.middleware.validate(
            "middleware",
            &self
                .agents
                .values()
                .flat_map(|agent| agent.allowed_tools.iter().map(String::as_str)),
            &mut errors,
        );
        checks::collect_errors(errors)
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
        checks::collect_errors(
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

    pub(super) fn visit_secret_strings<'a>(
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

    /// Validation warnings: the agent checks plus literals under credential-shaped
    /// env and `bash_env.set` names, which belong in a secret.
    #[must_use]
    pub fn warnings(&self) -> Vec<String> {
        let mut literal_env = Vec::new();
        self.visit_secret_strings(|at, site, value| {
            if let SecretSite::Env(key) = site
                && credential_env_key(key)
                && value.literal().is_some()
            {
                literal_env.push(format!(
                    "`{at}` holds a literal credential; declare it in `export const secrets` \
                     and use `secret(\"{key}\")`"
                ));
            }
        });
        let referenced = self.referenced_mcp_servers();
        let unreferenced = self
            .mcp_servers
            .keys()
            .filter(|name| !referenced.contains(name.as_str()))
            .map(|name| {
                format!(
                    "MCP server `{name}` is not in any agent's allowed_tools; \
                     `orno run` will not start it"
                )
            });
        checks::warnings(&self.agents)
            .into_iter()
            .chain(literal_env)
            .chain(unreferenced)
            .collect()
    }

    /// Declared MCP servers that some agent, subagents included, lists as
    /// `mcp.<server>.<tool>` or `mcp.<server>.*`.
    #[must_use]
    pub fn referenced_mcp_servers(&self) -> BTreeSet<&str> {
        self.agents
            .values()
            .flat_map(|agent| &agent.allowed_tools)
            .filter_map(|tool| checks::mcp_tool_parts(tool))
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

fn validate_budget(
    budget: &SpecBudget,
    agents: &BTreeMap<String, AgentConfig>,
    errors: &mut Vec<String>,
) {
    if budget.max_agent_calls == 0 {
        errors.push("budget.max_agent_calls must be greater than zero".to_string());
    }
    if budget.timeout_secs == 0 {
        errors.push("budget.timeout_secs must be greater than zero".to_string());
    }
    if budget.max_cmd_calls == Some(0) {
        errors.push("budget.max_cmd_calls must be greater than zero when set".to_string());
    }
    if budget.max_total_tokens == Some(0) {
        errors.push("budget.max_total_tokens must be greater than zero when set".to_string());
    }
    if let Some(max) = budget.max_cost_usd {
        if !(max.is_finite() && max > 0.0) {
            errors
                .push("budget.max_cost_usd must be a finite number greater than zero".to_string());
        }
        // A call the run cannot price would silently escape the cap.
        errors.extend(
            agents
                .iter()
                .filter(|(_, cfg)| cfg.price.is_none())
                .map(|(name, _)| {
                    format!("budget.max_cost_usd is set but agents.{name} has no `price`")
                }),
        );
    }
}

fn validate_commands(commands: &BTreeMap<String, CommandSpec>, errors: &mut Vec<String>) {
    for (name, cmd) in commands {
        let at = format!("commands.{name}");
        if name.is_empty() {
            errors.push("commands: a command name must not be empty".to_string());
        }
        match cmd.argv.first() {
            None => errors.push(format!("{at}.argv must not be empty")),
            Some(program) if program.is_empty() => {
                errors.push(format!("{at}.argv[0] (the program) must not be empty"));
            },
            Some(_) => {},
        }
        if cmd.argv.iter().any(|arg| arg.contains('\0')) {
            errors.push(format!("{at}.argv must not contain NUL bytes"));
        }
        if cmd.timeout_secs == Some(0) {
            errors.push(format!("{at}.timeout_secs must be greater than zero"));
        }
        if let Some(sandbox) = &cmd.sandbox {
            sandbox.check(&format!("{at}.sandbox"), errors);
        }
        if let Some(tool) = &cmd.tool {
            validate_command_tool(&at, tool, cmd.sandbox.as_ref(), errors);
        }
        for (key, value) in &cmd.env {
            if key.is_empty() || key.contains(['=', '\0']) {
                errors.push(format!("{at}.env: `{key}` is not a valid variable name"));
            }
            if value.literal().is_some_and(|text| text.contains('\0')) {
                errors.push(format!("{at}.env.{key} must not contain NUL bytes"));
            }
        }
    }
}

// A read-only claim waives both agent gates, so only a sandbox that can
// neither write nor reach the network may back it.
fn validate_command_tool(
    at: &str,
    tool: &CommandTool,
    sandbox: Option<&SandboxSpec>,
    errors: &mut Vec<String>,
) {
    if tool.description.trim().is_empty() {
        errors.push(format!("{at}.tool.description must not be empty"));
    }
    if tool.effect == DeclaredEffect::ReadOnly
        && !sandbox.is_some_and(|s| !s.network && s.rw.is_empty())
    {
        errors.push(format!(
            "{at}.tool: `effect: read_only` needs a `sandbox` with `network: false` and no `rw` paths"
        ));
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

/// One error per reference to a secret the script did not declare in
/// `export const secrets`.
fn undeclared_secrets(spec: &PipelineSpec, declared: &[String]) -> Vec<String> {
    let mut errors = Vec::new();
    spec.visit_secret_strings(|path, _, text| {
        if let Some(name) = text.secret_name()
            && !declared.iter().any(|item| item == name)
        {
            errors.push(format!(
                "{path}: secret `{name}` is not declared in `export const secrets`"
            ));
        }
    });
    errors
}

fn spec_validator() -> &'static jsonschema::Validator {
    static VALIDATOR: OnceLock<jsonschema::Validator> = OnceLock::new();
    VALIDATOR.get_or_init(|| {
        let schema = schemars::schema_for!(PipelineSpec);
        jsonschema::validator_for(schema.as_value())
            .expect("the schema generated from PipelineSpec compiles")
    })
}

/// A oneOf error reports the enclosing entry, so the handle can sit deeper.
fn holds_handle(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.contains_key(HANDLE_KEY) || map.values().any(holds_handle),
        Value::Array(items) => items.iter().any(holds_handle),
        _ => false,
    }
}

/// Shape errors, sorted so the output is stable, each with its field path.
fn schema_violations(value: &Value, mask_instances: bool) -> Vec<String> {
    let mut found: Vec<String> = spec_validator()
        .iter_errors(value)
        .map(|e| {
            let pointer = e.instance_path().to_string();
            let path = schema_error_path(&e, mask_instances);
            if is_middleware_path(&pointer) {
                return middleware_shape_error(&e, &path, mask_instances);
            }
            let hint = if holds_handle(e.instance()) {
                "; secret handles go in agent headers and `policy.bash_env.set`, MCP env, headers \
                 and auth, and command env"
            } else {
                ""
            };
            // jsonschema prints the rejected value, and a workflow name may be sensitive.
            let detail = if mask_instances || is_workflow_path(&pointer) {
                masked_schema_detail(&e)
            } else {
                e.to_string()
            };
            if path.is_empty() {
                format!("plan() result: {detail}{hint}")
            } else {
                format!("{path}: {detail}{hint}")
            }
        })
        .collect();
    found.sort();
    found
}

fn schema_error_path(error: &jsonschema::ValidationError<'_>, masked: bool) -> String {
    if !masked {
        return error
            .instance_path()
            .as_str()
            .trim_start_matches('/')
            .replace('/', ".");
    }

    // Schema paths contain the spec's declared fields instead of submitted map keys.
    let mut segments = error.schema_path().as_str().split('/').skip(1);
    let mut path = Vec::new();
    while let Some(segment) = segments.next() {
        match segment {
            "properties" => path.extend(segments.next()),
            "additionalProperties" | "patternProperties" | "items"
                if segments.clone().next().is_some() =>
            {
                path.push("*");
                if segment == "patternProperties" {
                    segments.next();
                }
            },
            _ => {},
        }
    }
    path.join(".")
}

fn masked_schema_detail(error: &jsonschema::ValidationError<'_>) -> String {
    use jsonschema::error::ValidationErrorKind;

    // jsonschema's masked display still prints unexpected property names.
    match error.kind() {
        ValidationErrorKind::AdditionalProperties { .. } => {
            "Additional properties are not allowed".into()
        },
        ValidationErrorKind::UnevaluatedProperties { .. } => {
            "Unevaluated properties are not allowed".into()
        },
        ValidationErrorKind::PropertyNames { .. } => "Invalid property name".into(),
        kind @ (ValidationErrorKind::Referencing(_)
        | ValidationErrorKind::BacktrackLimitExceeded { .. }
        | ValidationErrorKind::Custom { .. }) => {
            format!("failed the {} constraint", kind.keyword())
        },
        _ => error.masked().to_string(),
    }
}

fn is_workflow_path(pointer: &str) -> bool {
    pointer == "/workflow" || pointer.starts_with("/workflow/")
}

fn is_middleware_path(pointer: &str) -> bool {
    let mut segments = pointer.split('/').skip(1);
    match segments.next() {
        Some("middleware") => true,
        Some("agents") => segments.nth(1) == Some("middleware"),
        _ => false,
    }
}

fn middleware_shape_error(
    error: &jsonschema::ValidationError<'_>,
    path: &str,
    masked: bool,
) -> String {
    use jsonschema::error::ValidationErrorKind;

    // The first alternative is the plugin settings object. Its nested paths
    // carry the location of shape failures without printing any rule values.
    if let ValidationErrorKind::AnyOf { context } = error.kind()
        && error.instance().is_object()
        && let Some(branch) = context.first()
    {
        let mut paths: Vec<_> = branch
            .iter()
            .flat_map(|error| middleware_error_paths(error, masked))
            .collect();
        paths.sort();
        paths.dedup();
        if !paths.is_empty() {
            return format!("{}: invalid middleware declaration", paths.join(", "));
        }
    }
    format!("{path}: invalid middleware declaration")
}

fn middleware_error_paths(error: &jsonschema::ValidationError<'_>, masked: bool) -> Vec<String> {
    use jsonschema::error::ValidationErrorKind;

    // A recognizer's tagged union can report errors from unrelated variants.
    // Only descend into the branch whose discriminator matched.
    if let ValidationErrorKind::OneOfNotValid { context } = error.kind()
        && let Some(branch) = context.iter().find(|branch| {
            !branch.iter().any(|error| {
                matches!(error.kind(), ValidationErrorKind::Constant { .. })
                    && error.instance_path().to_string().ends_with("/kind")
            })
        })
    {
        return branch
            .iter()
            .flat_map(|error| middleware_error_paths(error, masked))
            .collect();
    }
    vec![schema_error_path(error, masked)]
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn policy() -> Value {
        json!({
            "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 0,
            "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
            "max_parse_retries": 0
        })
    }

    fn agent() -> Value {
        json!({ "model": "m", "provider": "openai", "policy": policy() })
    }

    fn minimal() -> Value {
        json!({ "budget": { "max_agent_calls": 2, "timeout_secs": 60 } })
    }

    fn parse(value: Value) -> Result<PipelineSpec, String> {
        PipelineSpec::from_plan_value(value, &["TOKEN".to_string()]).map_err(|e| e.to_string())
    }

    #[test]
    fn minimal_spec_is_valid() {
        let spec = parse(minimal()).expect("valid");
        assert_eq!(spec.budget.max_agent_calls, 2);
        assert!(spec.agents.is_empty() && spec.commands.is_empty());
    }

    #[test]
    fn middleware_is_absent_from_legacy_and_empty_canonical_plans() {
        for explicit in [false, true] {
            let mut input = minimal();
            input["agents"] = json!({ "worker": agent() });
            if explicit {
                input["middleware"] = json!({});
                input["agents"]["worker"]["middleware"] = json!({});
            }
            let spec = parse(input).expect("valid");
            assert!(spec.resolved_middleware("worker").unwrap().is_empty());
            let plan = spec.to_plan_value().unwrap();
            assert!(plan.get("middleware").is_none());
            assert!(plan["agents"]["worker"].get("middleware").is_none());
            assert_eq!(spec.to_plan_display_value().unwrap(), plan);
        }
    }

    #[test]
    fn false_only_declarations_are_canonical_but_have_no_effective_display() {
        let mut input = minimal();
        input["middleware"] = json!({ "compression": false });
        input["agents"] = json!({ "worker": agent() });
        input["agents"]["worker"]["middleware"] = json!({ "pii": false });
        let spec = parse(input).unwrap();
        let display = spec.to_plan_display_value().unwrap();
        assert!(display.get("middleware").is_none());
        assert!(display["agents"]["worker"].get("middleware").is_none());
        let canonical = spec.to_plan_value().unwrap();
        assert_eq!(canonical["middleware"]["compression"], false);
        assert_eq!(canonical["agents"]["worker"]["middleware"]["pii"], false);
    }

    #[test]
    fn middleware_inherits_replaces_and_disables_each_plugin() {
        let mut input = minimal();
        input["middleware"] = json!({
            "context_budget": { "window_tokens": 8192, "completion_reserve": 512, "tools": ["subagent.child"] },
            "compression": {}, "cache_telemetry": {}, "command_filter": false,
            "prompt_cache": { "ttl": "1h" }
        });
        let mut parent = agent();
        parent["allowed_tools"] = json!(["subagent.child"]);
        parent["policy"]["max_tool_calls"] = json!(1);
        parent["policy"]["max_subagent_depth"] = json!(1);
        parent["middleware"] = json!({
            "context_budget": { "window_tokens": 4096, "completion_reserve": 256 },
            "compression": false, "command_filter": {}, "prompt_cache": false
        });
        input["agents"] = json!({ "parent": parent, "child": agent() });
        let spec = parse(input).expect("valid");
        let parent = spec.resolved_middleware("parent").unwrap();
        let child = spec.resolved_middleware("child").unwrap();
        assert!(parent.command_filter.is_some() && child.command_filter.is_none());
        assert!(parent.compression.is_none() && child.compression.is_some());
        assert!(parent.cache_telemetry.is_some() && child.cache_telemetry.is_some());
        assert!(parent.prompt_cache.is_none());
        assert_eq!(
            child.prompt_cache.and_then(|cache| cache.ttl),
            Some(crate::middleware::cache::CacheTtl::OneHour)
        );
        assert!(spec.resolved_middleware("missing").is_none());
        let parent_budget = parent.context_budget.unwrap();
        assert_eq!(parent_budget.window_tokens, 4096);
        assert!(parent_budget.tools.is_none(), "replace the whole config");
        assert_eq!(child.context_budget.unwrap().window_tokens, 8192);
        assert_eq!(
            spec.to_plan_value().unwrap(),
            parse(spec.to_plan_value().unwrap())
                .unwrap()
                .to_plan_value()
                .unwrap(),
            "canonical plan retains all declarations needed for resolution"
        );
    }

    #[rstest::rstest]
    #[case(json!({"unknown_plugin": {}}), "middleware")]
    #[case(json!({"cache_telemetry": true}), "middleware.cache_telemetry")]
    #[case(json!({"compression": null}), "middleware.compression")]
    #[case(json!({"prompt_cache": {"ttl": "2h"}}), "middleware.prompt_cache")]
    #[case(json!({"prompt_cache": {"ttl": null}}), "middleware.prompt_cache")]
    #[case(json!({"command_filter": {"unknown_option": true}}), "middleware.command_filter")]
    #[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 0}}), "completion_reserve")]
    #[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 1024}}), "completion_reserve")]
    #[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 1, "tools": ["Read"]}}), "tools")]
    #[case(json!({"pii": {"fields": [{"id": "field", "pointer": "bad/path", "action": "redact"}]}}), "pointer")]
    #[case(json!({"pii": {"fields": [{"id": "field", "pointer": "/bad~2path", "action": "block"}]}}), "pointer")]
    #[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "(raw-secret-canary", "action": "redact"}]}}), "pattern")]
    #[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "raw-secret-canary|", "action": "block"}]}}), "pattern")]
    #[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "raw-secret-canary".repeat(40), "action": "redact"}]}}), "middleware.pii")]
    #[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "email", "pattern": "raw-secret-canary", "action": "redact"}]}}), "recognizers")]
    #[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "email", "action": "allow"}]}}), "recognizers")]
    #[case(json!({"pii": {"fields": vec![json!({"id": "field", "pointer": "/field", "action": "redact"}); 65]}}), "fields")]
    #[case(json!({"pii": {"fields": [{"id": "dup", "pointer": "/x", "action": "redact"}], "recognizers": [{"id": "dup", "kind": "email", "action": "block"}]}}), "id")]
    fn middleware_rejects_invalid_declarations(#[case] middleware: Value, #[case] path: &str) {
        for scope in ["pipeline", "agent"] {
            let mut input = minimal();
            input["agents"] = json!({ "worker": agent() });
            if scope == "pipeline" {
                input["middleware"] = middleware.clone();
            } else {
                input["agents"]["worker"]["middleware"] = middleware.clone();
            }
            let error = parse(input).unwrap_err();
            assert!(error.contains(path), "{scope}: {error}");
            assert!(!error.contains("raw-secret-canary"), "{scope}: {error}");
        }
    }

    #[test]
    fn middleware_tool_selection_accepts_concrete_tools_from_declared_mcp_wildcards() {
        let mut worker = agent();
        worker["allowed_tools"] = json!(["mcp.repo.*"]);
        worker["policy"]["max_tool_calls"] = json!(1);
        worker["policy"]["allow_network"] = json!(true);
        worker["policy"]["allow_mutations"] = json!(true);
        worker["middleware"] = json!({
            "context_budget": { "window_tokens": 4096, "completion_reserve": 128, "tools": ["mcp.repo.lookup.item"] }
        });
        let mut input = minimal();
        input["agents"] = json!({ "worker": worker });
        input["mcp_servers"] = json!({ "repo": { "transport": "stdio", "command": ["repo"] } });
        let mut spec = parse(input.clone()).unwrap();
        assert_eq!(
            spec.to_plan_display_value().unwrap()["agents"]["worker"]["middleware"]["context_budget"]
                ["tools"],
            json!(["mcp.repo.lookup.item"])
        );
        let allowed_mcp_tools = BTreeMap::from([("repo".into(), vec!["lookup.item".into()])]);
        crate::pipeline::expand_agent_wildcards(&mut spec.agents, &allowed_mcp_tools);
        assert_eq!(
            spec.agents["worker"].allowed_tools,
            ["mcp.repo.lookup.item"]
        );
        for name in [
            "mcp.repo_other.lookup",
            "mcp.repo..lookup",
            "mcp.repo.lookup.*",
        ] {
            input["agents"]["worker"]["middleware"]["context_budget"]["tools"] = json!([name]);
            assert!(parse(input.clone()).unwrap_err().contains("tools[0]"));
        }
        input["agents"]["worker"]["allowed_tools"] = json!(["mcp.repo.lookup.*"]);
        input["agents"]["worker"]["middleware"]["context_budget"]["tools"] =
            json!(["mcp.repo.lookup.item"]);
        let error = parse(input).unwrap_err();
        assert!(error.contains("is not a valid mcp tool reference"));
        assert!(error.contains("tools[0]"));
    }

    #[rstest::rstest]
    #[case(json!({"context_budget": {"window_tokens": 4_294_967_296_u64, "completion_reserve": 1}}))]
    #[case(json!({"context_budget": {"window_tokens": 4096, "completion_reserve": 4_294_967_296_u64}}))]
    #[case(json!({"pii": {"fields": [{"id": "invalid id", "pointer": "/x", "action": "redact"}]}}))]
    #[case(json!({"pii": {"fields": [{"id": "valid-until-newline\n", "pointer": "/x", "action": "redact"}]}}))]
    #[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "email", "action": "redact"}]}}))]
    #[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "luhn", "action": "redact"}]}}))]
    #[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "regex", "pattern": "abc", "action": "redact"}]}}))]
    fn published_schema_rejects_invalid_middleware_limits_and_ids(#[case] middleware: Value) {
        let schema: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../schemas/pipeline.schema.json"
        )))
        .unwrap();
        let validator = jsonschema::validator_for(&schema).unwrap();
        let mut input = minimal();
        input["middleware"] = json!({
            "context_budget": { "window_tokens": u32::MAX, "completion_reserve": u32::MAX - 1 },
            "pii": { "fields": [{ "id": "a_z-9", "pointer": "/x", "action": "redact" }] }
        });
        assert!(validator.is_valid(&input));
        input["middleware"] = middleware;
        assert!(!validator.is_valid(&input));
    }

    #[test]
    fn published_privacy_limits_document_runtime_utf8_byte_bounds() {
        let schema: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../schemas/pipeline.schema.json"
        )))
        .unwrap();
        let pointer = &schema["$defs"]["FieldRule"]["properties"]["pointer"];
        assert!(
            pointer["description"]
                .as_str()
                .unwrap()
                .contains("1024 UTF-8 bytes")
        );
        let regex = schema["$defs"]["Recognizer"]["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|variant| variant["properties"].get("pattern"))
            .unwrap();
        assert!(
            regex["description"]
                .as_str()
                .unwrap()
                .contains("512 UTF-8 bytes")
        );

        let mut input = minimal();
        input["middleware"] = json!({ "pii": {
            "fields": [{ "id": "field", "pointer": format!("/a{}", "é".repeat(511)), "action": "redact" }],
            "recognizers": [{ "id": "regex", "kind": "regex", "pattern": "é".repeat(256), "action": "redact" }]
        } });
        let validator = jsonschema::validator_for(&schema).unwrap();
        assert!(validator.is_valid(&input));
        assert!(parse(input.clone()).is_ok());

        let mut oversized_pointer = input.clone();
        oversized_pointer["middleware"]["pii"]["fields"][0]["pointer"] =
            json!(format!("/{}", "é".repeat(512)));
        assert!(validator.is_valid(&oversized_pointer));
        assert!(parse(oversized_pointer).unwrap_err().contains("pointer"));

        input["middleware"]["pii"]["recognizers"][0]["pattern"] =
            json!(format!("{}a", "é".repeat(256)));
        assert!(validator.is_valid(&input));
        assert!(
            parse(input)
                .unwrap_err()
                .contains("pattern has an invalid length")
        );
    }

    #[test]
    fn effort_is_canonicalized_in_the_plan() {
        for (input, canonical) in [
            ("none", "NONE"),
            ("low", "LOW"),
            ("Medium", "MEDIUM"),
            ("HiGh", "HIGH"),
            ("xhigh", "XHIGH"),
            ("MAX", "MAX"),
        ] {
            let mut value = minimal();
            value["agents"] = json!({ "a": agent() });
            value["agents"]["a"]["effort"] = json!(input);
            let plan = parse(value).unwrap().to_plan_value().unwrap();
            assert_eq!(plan["agents"]["a"]["effort"], canonical);
        }
    }

    #[test]
    fn invalid_effort_reports_the_field_path() {
        let mut value = minimal();
        value["agents"] = json!({ "a": agent() });
        value["agents"]["a"]["effort"] = json!("heavy");
        assert!(parse(value).unwrap_err().contains("agents.a.effort"));
    }

    #[test]
    fn explicit_effort_conflicts_with_a_model_effort_suffix() {
        for (provider, model) in [
            ("openai", "gpt-5-high"),
            ("anthropic", "claude-sonnet-4-6-low"),
            ("openrouter", "openai/gpt-5-medium"),
        ] {
            let mut value = minimal();
            value["agents"] = json!({ "a": agent() });
            value["agents"]["a"]["provider"] = json!(provider);
            value["agents"]["a"]["model"] = json!(model);
            let plan = parse(value.clone()).unwrap().to_plan_value().unwrap();
            assert!(plan["agents"]["a"].get("effort").is_none());

            value["agents"]["a"]["effort"] = json!("LOW");
            assert!(parse(value).unwrap_err().contains("model effort suffix"));
        }
    }

    #[test]
    fn explicit_effort_accepts_literal_model_suffixes() {
        for (provider, model) in [("ollama", "my-model-high"), ("openai", "deepseek-r1-zero")] {
            let mut value = minimal();
            value["agents"] = json!({ "a": agent() });
            value["agents"]["a"]["provider"] = json!(provider);
            value["agents"]["a"]["model"] = json!(model);
            value["agents"]["a"]["effort"] = json!("LOW");
            assert_eq!(parse(value).unwrap().agents["a"].model, model);
        }
    }

    #[test]
    fn secret_handle_round_trips_through_the_spec() {
        let mut value = minimal();
        value["commands"] = json!({
            "run": { "argv": ["tool"], "env": { "API": { "$secret": "TOKEN" } } }
        });
        let spec = parse(value).expect("valid");
        assert_eq!(spec.commands["run"].env["API"].secret_name(), Some("TOKEN"));
        let out = spec.to_plan_value().expect("serializes");
        assert_eq!(
            out["commands"]["run"]["env"]["API"],
            json!({ "$secret": "TOKEN" })
        );
    }

    #[test]
    fn resolving_secrets_replaces_references_and_leaves_literal_braces_alone() {
        let mut value = minimal();
        let mut cfg = agent();
        cfg["system"] = json!("literal {{ secrets.TOKEN }} stays");
        cfg["headers"] = json!({ "x-key": { "$secret": "TOKEN" } });
        value["agents"] = json!({ "a": cfg });
        value["commands"] = json!({
            "run": { "argv": ["echo", "{{ x }}"], "env": { "K": { "$secret": "TOKEN" } } }
        });
        let spec = parse(value).expect("valid");

        let resolved = spec
            .resolve_secrets(&BTreeMap::from([("TOKEN".into(), "s3cret".into())]))
            .expect("resolves");

        assert_eq!(
            resolved.agents["a"].headers["x-key"].expose().unwrap(),
            "s3cret"
        );
        assert_eq!(
            resolved.commands["run"].env["K"].expose().unwrap(),
            "s3cret"
        );
        assert_eq!(resolved.commands["run"].argv, ["echo", "{{ x }}"]);
        assert_eq!(
            resolved.agents["a"].system.as_deref(),
            Some("literal {{ secrets.TOKEN }} stays")
        );
    }

    #[test]
    fn resolving_a_secret_without_a_value_names_it() {
        let mut value = minimal();
        value["commands"] =
            json!({ "run": { "argv": ["t"], "env": { "A": { "$secret": "TOKEN" } } } });
        let spec = parse(value).expect("valid");

        let err = spec
            .resolve_secrets(&BTreeMap::new())
            .expect_err("no value for TOKEN")
            .to_string();

        assert!(err.contains("`TOKEN`") && err.contains("no value"), "{err}");
    }

    #[test]
    fn handle_is_accepted_in_every_secret_spot() {
        let mut value = minimal();
        let mut cfg = agent();
        cfg["headers"] = json!({ "x-api-key": { "$secret": "TOKEN" } });
        value["agents"] = json!({ "a": cfg });
        value["mcp_servers"] = json!({
            "s": { "transport": "http", "url": "https://mcp.example",
                   "headers": { "X": { "$secret": "TOKEN" } },
                   "auth": { "kind": "bearer", "token": { "$secret": "TOKEN" } } },
            "t": { "transport": "stdio", "command": ["srv"],
                   "env": { "K": { "$secret": "TOKEN" } } },
            "u": { "transport": "http", "url": "https://mcp2.example",
                   "auth": { "kind": "basic", "user": "bob", "password": { "$secret": "TOKEN" } } }
        });
        parse(value).expect("handles are valid in every spot");
    }

    #[rstest::rstest]
    #[case::system_prompt("agents.a.system", "agents.a.system")]
    #[case::argv("commands.run.argv.0", "commands.run.argv")]
    // The transport `oneOf` reports the whole server entry, not the url field.
    #[case::mcp_url("mcp_servers.s.url", "mcp_servers.s")]
    fn handle_outside_a_secret_spot_is_rejected(#[case] path: &str, #[case] reported: &str) {
        let mut value = minimal();
        let mut cfg = agent();
        cfg["system"] = json!("x");
        value["agents"] = json!({ "a": cfg });
        value["commands"] = json!({ "run": { "argv": ["tool"] } });
        value["mcp_servers"] =
            json!({ "s": { "transport": "http", "url": "https://mcp.example" } });
        let mut pointer = String::new();
        for segment in path.split('.') {
            pointer.push('/');
            pointer.push_str(segment);
        }
        *value.pointer_mut(&pointer).expect("path exists") = json!({ "$secret": "TOKEN" });
        let err = parse(value).expect_err("handle must be rejected");
        assert!(
            err.contains(reported) && err.contains("secret handles go in"),
            "{err}"
        );
    }

    #[test]
    fn undeclared_secret_is_rejected_with_its_path() {
        let mut value = minimal();
        value["commands"] =
            json!({ "run": { "argv": ["t"], "env": { "A": { "$secret": "OTHER" } } } });
        let err = parse(value).expect_err("undeclared secret");
        assert!(
            err.contains("commands.run.env.A") && err.contains("`OTHER`"),
            "{err}"
        );
    }

    #[test]
    fn braces_in_a_secret_spot_are_literal_text() {
        let mut value = minimal();
        value["commands"] =
            json!({ "run": { "argv": ["t"], "env": { "A": "{{ secrets.TOKEN }}" } } });
        let spec = parse(value).expect("no template layer reads it");
        assert_eq!(
            spec.commands["run"].env["A"].literal(),
            Some("{{ secrets.TOKEN }}")
        );
    }

    #[test]
    fn malformed_handle_is_rejected() {
        let mut value = minimal();
        value["commands"] = json!({
            "run": { "argv": ["t"], "env": { "A": { "$secret": "TOKEN", "extra": 1 } } }
        });
        let err = parse(value).expect_err("extra key");
        assert!(err.contains("commands.run.env.A"), "{err}");
    }

    #[rstest::rstest]
    #[case::missing_budget(json!({}), "budget")]
    #[case::missing_required(json!({"budget": {"max_agent_calls": 1}}), "timeout_secs")]
    #[case::unknown_top_level(
        { let mut v = minimal(); v["nodes"] = json!([]); v },
        "nodes"
    )]
    #[case::wrong_type(
        json!({"budget": {"max_agent_calls": "two", "timeout_secs": 1}}),
        "budget.max_agent_calls"
    )]
    fn shape_errors_name_the_field(#[case] value: Value, #[case] needle: &str) {
        let err = parse(value).expect_err("shape error");
        assert!(err.contains(needle), "{err}");
    }

    #[test]
    fn nested_shape_error_carries_the_full_path() {
        let mut value = minimal();
        let mut cfg = agent();
        cfg["policy"]["max_iterations"] = json!("many");
        value["agents"] = json!({ "triage": cfg });
        let err = parse(value).expect_err("wrong type");
        assert!(err.contains("agents.triage.policy.max_iterations"), "{err}");
    }

    #[rstest::rstest]
    #[case::zero_agent_calls(json!({"max_agent_calls": 0, "timeout_secs": 1}), "max_agent_calls")]
    #[case::zero_timeout(json!({"max_agent_calls": 1, "timeout_secs": 0}), "timeout_secs")]
    #[case::zero_cmd_calls(
        json!({"max_agent_calls": 1, "timeout_secs": 1, "max_cmd_calls": 0}),
        "max_cmd_calls"
    )]
    #[case::zero_tokens(
        json!({"max_agent_calls": 1, "timeout_secs": 1, "max_total_tokens": 0}),
        "max_total_tokens"
    )]
    #[case::negative_cost(
        json!({"max_agent_calls": 1, "timeout_secs": 1, "max_cost_usd": -1.0}),
        "max_cost_usd"
    )]
    fn bad_budget_is_rejected(#[case] budget: Value, #[case] field: &str) {
        let err = parse(json!({ "budget": budget })).expect_err("bad budget");
        assert!(err.contains(&format!("budget.{field}")), "{err}");
    }

    #[test]
    fn run_cost_cap_requires_a_price_on_every_agent() {
        let mut value = minimal();
        value["budget"]["max_cost_usd"] = json!(5.0);
        value["agents"] = json!({ "a": agent() });
        let err = parse(value.clone()).expect_err("unpriced agent");
        assert!(err.contains("agents.a") && err.contains("price"), "{err}");

        value["agents"]["a"]["price"] =
            json!({ "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 });
        parse(value).expect("priced agent satisfies the cap");
    }

    #[rstest::rstest]
    #[case::empty_argv(json!({"argv": []}), "argv must not be empty")]
    #[case::empty_program(json!({"argv": [""]}), "argv[0]")]
    #[case::zero_timeout(json!({"argv": ["t"], "timeout_secs": 0}), "timeout_secs")]
    #[case::bad_env_name(json!({"argv": ["t"], "env": {"A=B": "x"}}), "not a valid variable name")]
    fn bad_command_is_rejected(#[case] cmd: Value, #[case] needle: &str) {
        let mut value = minimal();
        value["commands"] = json!({ "run": cmd });
        let err = parse(value).expect_err("bad command");
        assert!(
            err.contains("commands.run") && err.contains(needle),
            "{err}"
        );
    }

    fn with_git(git: Value) -> Value {
        let mut value = minimal();
        value["git"] = git;
        value
    }

    #[test]
    fn git_block_is_accepted_and_kept() {
        let spec = parse(with_git(
            json!({"repo": ".", "max_worktrees": 4, "merge_into": ["orno/*"]}),
        ))
        .expect("valid");
        let git = spec.git.expect("git block");
        assert_eq!(git.max_worktrees, 4);
        assert_eq!(git.merge_into, ["orno/*"]);
    }

    #[test]
    fn git_block_defaults_to_no_merge_targets() {
        let spec = parse(with_git(json!({"repo": "r", "max_worktrees": 1}))).expect("valid");
        assert!(spec.git.expect("git block").merge_into.is_empty());
    }

    #[test]
    fn spec_without_git_is_valid_and_prints_no_git_key() {
        let spec = parse(minimal()).expect("valid");
        assert!(spec.git.is_none());
        assert!(
            spec.to_plan_value()
                .expect("serializes")
                .get("git")
                .is_none()
        );
    }

    #[rstest::rstest]
    #[case::missing_max(json!({"repo": "."}), "git")]
    #[case::missing_repo(json!({"max_worktrees": 1}), "git")]
    #[case::unknown_field(json!({"repo": ".", "max_worktrees": 1, "branch": "x"}), "branch")]
    #[case::zero_max(json!({"repo": ".", "max_worktrees": 0}), "git.max_worktrees")]
    #[case::empty_repo(json!({"repo": "", "max_worktrees": 1}), "git.repo")]
    #[case::absolute_repo(json!({"repo": "/srv/x", "max_worktrees": 1}), "/srv/x")]
    #[case::bad_glob(
        json!({"repo": ".", "max_worktrees": 1, "merge_into": ["ok/*", "bad/[x"]}),
        "bad/[x"
    )]
    fn bad_git_block_is_rejected(#[case] git: Value, #[case] needle: &str) {
        let err = parse(with_git(git)).expect_err("bad git block");
        assert!(err.contains("git") && err.contains(needle), "{err}");
    }

    #[rstest::rstest]
    #[case::worktree("worktree")]
    #[case::merge("merge")]
    fn a_command_named_like_a_git_call_clashes_only_under_git(#[case] name: &str) {
        let mut value = with_git(json!({"repo": ".", "max_worktrees": 1}));
        value["commands"] = json!({ name: {"argv": ["t"]} });
        let err = parse(value.clone()).expect_err("reserved name");
        assert!(
            err.contains(&format!("`{name}` names `ctx.{name}`")),
            "{err}"
        );

        value.as_object_mut().expect("object").remove("git");
        parse(value).expect("without git the name is free");
    }

    #[test]
    fn semantic_checks_apply_to_agents_and_mcp_servers() {
        let mut value = minimal();
        let mut cfg = agent();
        cfg["policy"]["max_iterations"] = json!(0);
        cfg["allowed_tools"] = json!(["mcp.ghost.tool", "subagent.nobody"]);
        value["agents"] = json!({ "a": cfg });
        value["mcp_servers"] = json!({
            "foo": { "transport": "stdio", "command": ["x"] },
            "foo_bar": { "transport": "stdio", "command": ["y"] }
        });
        let err = parse(value).expect_err("semantic errors");
        for needle in [
            "max_iterations must be > 0",
            "undeclared MCP server `ghost`",
            "undeclared agent `nobody`",
            "underscore-prefix",
        ] {
            assert!(err.contains(needle), "missing `{needle}` in {err}");
        }
    }

    #[test]
    fn all_problems_are_reported_together() {
        let mut value = minimal();
        value["budget"] = json!({ "max_agent_calls": 0, "timeout_secs": 0 });
        value["commands"] = json!({ "run": { "argv": [] } });
        let err = parse(value).expect_err("several errors");
        assert!(
            err.starts_with("pipeline validation failed: 3 errors"),
            "{err}"
        );
    }

    /// An agent that lists `Bash` with the given confinement and sandbox.
    fn bash_agent(roots: &[&str], domains: &[&str], sandbox: Option<Value>) -> Value {
        let mut cfg = agent();
        cfg["allowed_tools"] = json!(["Bash"]);
        cfg["policy"]["max_tool_calls"] = json!(5);
        cfg["policy"]["allow_mutations"] = json!(true);
        cfg["policy"]["allow_network"] = json!(true);
        cfg["policy"]["roots"] = json!(roots);
        cfg["policy"]["allowed_domains"] = json!(domains);
        if let Some(sandbox) = sandbox {
            cfg["policy"]["sandbox"] = sandbox;
        }
        json!({ "a": cfg })
    }

    fn with_agents(agents: Value) -> Value {
        let mut value = minimal();
        value["agents"] = agents;
        value
    }

    #[rstest::rstest]
    #[case::sandbox_covers_roots(
        &["/work"], &[], Some(json!({ "rw": ["/work/out"], "network": false })), None
    )]
    #[case::sandbox_covers_domains(
        &[], &["api.test"], Some(json!({ "network": false })), None
    )]
    #[case::sandbox_covers_both(
        &["/work"], &["api.test"],
        Some(json!({ "ro": ["/etc/ssl"], "rw": ["/work"], "network": false })), None
    )]
    #[case::no_rw_is_inside_every_root(
        &["/work"], &[], Some(json!({ "ro": ["/opt"], "network": true })), None
    )]
    #[case::rw_outside_roots(
        &["/work"], &[], Some(json!({ "rw": ["/data"], "network": false })), Some("`roots`")
    )]
    #[case::rw_beside_roots_sharing_a_prefix(
        &["/work"], &[], Some(json!({ "rw": ["/workshop"], "network": false })), Some("`roots`")
    )]
    #[case::relative_rw_has_no_location_yet(
        &["/work"], &[], Some(json!({ "rw": ["out"], "network": false })), Some("`roots`")
    )]
    #[case::network_next_to_domains(
        &[], &["api.test"], Some(json!({ "network": true })), Some("`allowed_domains`")
    )]
    #[case::network_with_no_domains_is_fine(
        &[], &[], Some(json!({ "network": true })), None
    )]
    #[case::both_uncovered(
        &["/work"], &["api.test"], Some(json!({ "rw": ["/data"], "network": true })),
        Some("`allowed_domains` and `roots`")
    )]
    fn sandbox_replaces_unconfined_shell_only_where_it_confines(
        #[case] roots: &[&str],
        #[case] domains: &[&str],
        #[case] sandbox: Option<Value>,
        #[case] uncovered: Option<&str>,
    ) {
        let result = parse(with_agents(bash_agent(roots, domains, sandbox)));

        match (result, uncovered) {
            (Ok(_), None) => {},
            (Err(err), Some(what)) => {
                assert!(
                    err.contains("`a`") && err.contains(what) && err.contains("unconfined_shell"),
                    "{err}"
                );
                assert!(
                    err.contains("`sandbox`"),
                    "the hint should name the sandbox: {err}"
                );
            },
            (other, expected) => panic!("expected {expected:?}, got {other:?}"),
        }
    }

    #[test]
    fn unconfined_shell_still_accepts_an_uncovered_sandbox() {
        let mut agents = bash_agent(&["/work"], &["api.test"], Some(json!({ "network": true })));
        agents["a"]["policy"]["unconfined_shell"] = json!(true);

        parse(with_agents(agents)).expect("the escape hatch is explicit");
    }

    #[test]
    fn sandbox_needs_bash_to_apply_to() {
        let mut agents = bash_agent(&[], &[], Some(json!({ "network": false })));
        agents["a"]["allowed_tools"] = json!([]);

        let err = parse(with_agents(agents)).expect_err("dead config");

        assert!(
            err.contains("sets `sandbox` but does not list `Bash`"),
            "{err}"
        );
    }

    #[rstest::rstest]
    #[case::parent_dir(json!({ "ro": ["/a/../b"], "network": false }), "`..`")]
    #[case::root(json!({ "rw": ["/"], "network": false }), "file system root")]
    #[case::empty(json!({ "rw": [""], "network": false }), "is empty")]
    fn sandbox_paths_are_checked_for_commands_and_agents(
        #[case] sandbox: Value,
        #[case] expected: &str,
    ) {
        let mut value = with_agents(bash_agent(&[], &[], Some(sandbox.clone())));
        value["commands"] = json!({ "run": { "argv": ["t"], "sandbox": sandbox } });

        let err = parse(value).expect_err("unusable path");

        assert!(err.contains("commands.run.sandbox"), "{err}");
        assert!(err.contains("agent `a` sandbox"), "{err}");
        assert!(err.contains(expected), "{err}");
    }

    #[test]
    fn relative_sandbox_paths_are_valid_for_a_command() {
        let mut value = minimal();
        value["commands"] = json!({
            "run": { "argv": ["t"], "sandbox": { "ro": ["src"], "rw": ["./out"], "network": false } }
        });

        parse(value).expect("they resolve against the pipeline directory at run start");
    }

    #[test]
    fn sandbox_must_state_its_network_choice() {
        let mut value = minimal();
        value["commands"] = json!({ "run": { "argv": ["t"], "sandbox": { "rw": ["/w"] } } });

        let err = parse(value).expect_err("network is required");

        assert!(err.contains("commands.run.sandbox"), "{err}");
    }

    #[test]
    fn sandbox_survives_the_plan_round_trip() {
        let mut value = minimal();
        value["commands"] = json!({
            "run": { "argv": ["t"], "sandbox": { "ro": ["/a"], "rw": ["/b"], "network": true } }
        });
        let spec = parse(value).expect("valid");

        let out = spec.to_plan_value().expect("serializes");

        assert_eq!(
            out["commands"]["run"]["sandbox"],
            json!({ "ro": ["/a"], "rw": ["/b"], "network": true })
        );
    }

    /// `Read` needs no sandbox, so the policy fields under test are the only ones that matter.
    fn read_agent_with_roots(roots: Value) -> Value {
        let mut cfg = agent();
        cfg["allowed_tools"] = json!(["Read"]);
        cfg["policy"]["max_tool_calls"] = json!(5);
        cfg["policy"]["roots"] = roots;
        json!({ "a": cfg })
    }

    fn assert_reparses_identically(plan: &Value) {
        let again = parse(plan.clone()).expect("the canonical plan parses again");
        assert_eq!(&again.to_plan_value().expect("serializes"), plan);
    }

    #[rstest::rstest]
    #[case::string_root(json!(["/work"]), json!(["/work"]))]
    #[case::ro_root(
        json!(["/work", { "path": "/data", "mode": "ro" }]),
        json!(["/work", { "path": "/data", "mode": "ro" }])
    )]
    #[case::rw_object_root(
        json!([{ "path": "/work", "mode": "rw" }, "/srv"]),
        json!(["/work", "/srv"])
    )]
    fn root_entries_round_trip_through_the_plan(#[case] roots: Value, #[case] expected: Value) {
        let spec = parse(with_agents(read_agent_with_roots(roots))).expect("valid roots");

        let plan = spec.to_plan_value().expect("serializes");

        assert_eq!(plan["agents"]["a"]["policy"]["roots"], expected);
        assert_reparses_identically(&plan);
    }

    #[rstest::rstest]
    #[case::omitted(None, None)]
    #[case::all_defaults(Some(json!({})), None)]
    #[case::explicit_defaults(Some(json!({ "hidden": false, "respect_ignore": true })), None)]
    #[case::hidden(
        Some(json!({ "hidden": true })),
        Some(json!({ "hidden": true, "respect_ignore": true }))
    )]
    #[case::ignore_off(
        Some(json!({ "respect_ignore": false })),
        Some(json!({ "hidden": false, "respect_ignore": false }))
    )]
    fn search_policy_round_trips_through_the_plan(
        #[case] search: Option<Value>,
        #[case] expected: Option<Value>,
    ) {
        let mut agents = read_agent_with_roots(json!(["/work"]));
        if let Some(search) = search {
            agents["a"]["policy"]["search"] = search;
        }
        let spec = parse(with_agents(agents)).expect("valid search policy");

        let plan = spec.to_plan_value().expect("serializes");

        assert_eq!(
            plan["agents"]["a"]["policy"].get("search"),
            expected.as_ref()
        );
        assert_reparses_identically(&plan);
    }

    #[rstest::rstest]
    #[case::omitted(None, None)]
    #[case::empty(Some(json!({})), None)]
    #[case::empty_parts(Some(json!({ "set": {}, "pass": [] })), None)]
    #[case::pass_only(Some(json!({ "pass": ["HOME"] })), Some(json!({ "pass": ["HOME"] })))]
    #[case::set_and_pass(
        Some(json!({ "set": { "MODE": "fast" }, "pass": ["HOME", "PATH"] })),
        Some(json!({ "set": { "MODE": "fast" }, "pass": ["HOME", "PATH"] }))
    )]
    fn bash_env_round_trips_through_the_plan(
        #[case] bash_env: Option<Value>,
        #[case] expected: Option<Value>,
    ) {
        let mut agents = bash_agent(&[], &[], None);
        if let Some(bash_env) = bash_env {
            agents["a"]["policy"]["bash_env"] = bash_env;
        }
        let spec = parse(with_agents(agents)).expect("valid bash_env");

        let plan = spec.to_plan_value().expect("serializes");

        assert_eq!(
            plan["agents"]["a"]["policy"].get("bash_env"),
            expected.as_ref()
        );
        assert_reparses_identically(&plan);
    }

    #[rstest::rstest]
    #[case::omitted(json!({ "argv": ["lint"] }), None)]
    #[case::default_effect(
        json!({ "argv": ["lint"], "tool": { "description": "Run the linter" } }),
        Some(json!({
            "description": "Run the linter", "effect": "mutations_and_network", "allow_args": false
        }))
    )]
    #[case::explicit_effect(
        json!({
            "argv": ["lint"], "sandbox": { "network": false },
            "tool": { "description": "Check", "effect": "read_only", "allow_args": true },
        }),
        Some(json!({ "description": "Check", "effect": "read_only", "allow_args": true }))
    )]
    fn command_tool_round_trips_through_the_plan(
        #[case] command: Value,
        #[case] expected: Option<Value>,
    ) {
        let mut value = minimal();
        value["commands"] = json!({ "run": command });
        let spec = parse(value).expect("valid command tool");

        let plan = spec.to_plan_value().expect("serializes");

        assert_eq!(plan["commands"]["run"].get("tool"), expected.as_ref());
        assert_reparses_identically(&plan);
    }

    // Credential canaries: assertions on them use `assert!` with fixed messages, never
    // `assert_eq!`, and errors pass through `scrubbed`, so no failure prints a canary.
    const BASH_ENV_LITERAL: &str = "bash-env-literal-canary-7f3k";
    const BASH_ENV_SECRET: &str = "bash-env-secret-canary-9q2m";

    fn bash_env_agents(set: Value) -> Value {
        let mut agents = bash_agent(&[], &[], None);
        agents["a"]["policy"]["bash_env"]["set"] = set;
        agents
    }

    fn scrubbed(err: &str) -> String {
        err.replace(BASH_ENV_LITERAL, "<literal>")
            .replace(BASH_ENV_SECRET, "<secret>")
    }

    fn parse_bash_env(set: Value) -> PipelineSpec {
        parse(with_agents(bash_env_agents(set)))
            .unwrap_or_else(|err| panic!("valid bash_env: {}", scrubbed(&err)))
    }

    #[test]
    fn bash_env_set_accepts_a_declared_secret_handle() {
        let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" } }));

        let plan = spec.to_plan_value().expect("serializes");

        assert_eq!(
            plan["agents"]["a"]["policy"]["bash_env"]["set"]["API_KEY"],
            json!({ "$secret": "TOKEN" })
        );
    }

    #[test]
    fn bash_env_set_rejects_an_undeclared_secret_handle() {
        let err = parse(with_agents(bash_env_agents(
            json!({ "API_KEY": { "$secret": "OTHER" } }),
        )))
        .expect_err("OTHER is not declared");

        assert!(
            err.contains("agents.a.policy.bash_env.set.API_KEY") && err.contains("`OTHER`"),
            "{err}"
        );
    }

    #[test]
    fn bash_env_set_secret_handle_is_resolved() {
        let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" }, "MODE": "fast" }));

        let resolved = spec
            .resolve_secrets(&BTreeMap::from([(
                "TOKEN".to_string(),
                BASH_ENV_SECRET.to_string(),
            )]))
            .unwrap_or_else(|err| panic!("TOKEN has a value: {}", scrubbed(&err.to_string())));

        let plan = resolved.to_plan_value().expect("serializes");
        let set = &plan["agents"]["a"]["policy"]["bash_env"]["set"];
        assert!(
            set["API_KEY"] == json!(BASH_ENV_SECRET),
            "the handle must resolve to the secret value"
        );
        assert_eq!(set["MODE"], json!("fast"));
    }

    #[test]
    fn bash_env_set_secret_without_a_value_is_named() {
        let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" } }));

        let err = spec
            .resolve_secrets(&BTreeMap::new())
            .expect_err("no value for TOKEN")
            .to_string();

        assert!(err.contains("`TOKEN`"), "{err}");
    }

    #[test]
    fn bash_env_set_literal_feeds_literal_credentials() {
        let spec =
            parse_bash_env(json!({ "MODE": BASH_ENV_LITERAL, "API_KEY": { "$secret": "TOKEN" } }));

        let credentials = spec.literal_credentials();

        assert!(
            credentials
                .get("agents.a.policy.bash_env.set.MODE")
                .map(String::as_str)
                == Some(BASH_ENV_LITERAL),
            "the literal `bash_env.set` value must be a credential under its path"
        );
        assert!(
            !credentials.contains_key("agents.a.policy.bash_env.set.API_KEY"),
            "a handle contributes no literal"
        );
    }

    #[test]
    fn bash_env_set_literal_is_masked_in_the_plan_display() {
        let spec =
            parse_bash_env(json!({ "MODE": BASH_ENV_LITERAL, "API_KEY": { "$secret": "TOKEN" } }));

        let display = spec.to_plan_display_value().expect("serializes");

        assert!(
            !display.to_string().contains(BASH_ENV_LITERAL),
            "the plan display must not carry the literal"
        );
        let set = &display["agents"]["a"]["policy"]["bash_env"]["set"];
        assert!(set["MODE"] == json!("***"), "the literal shows as `***`");
        assert_eq!(set["API_KEY"], json!({ "$secret": "TOKEN" }));
    }

    #[test]
    fn bash_env_set_is_listed_in_the_secret_handle_hint() {
        let mut value = minimal();
        let mut cfg = agent();
        cfg["system"] = json!({ "$secret": "TOKEN" });
        value["agents"] = json!({ "a": cfg });

        let err = parse(value).expect_err("a system prompt takes no handle");

        assert!(
            err.contains("secret handles go in") && err.contains("bash_env.set"),
            "{err}"
        );
    }
}
