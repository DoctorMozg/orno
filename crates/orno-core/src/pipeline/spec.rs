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
use crate::vocab::ToolDescriptor;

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
mod tests;
