//! Top-level semantic validation and warning collection on [`PipelineSpec`].

use std::collections::BTreeMap;

use crate::error::PipelineError;
use crate::pipeline::schema::{AgentConfig, DeclaredEffect};
use crate::pipeline::secret::credential_env_key;
use crate::pipeline::spec::{
    CommandSpec, CommandTool, PipelineSpec, SecretSite, SpecBudget, ValidationOptions,
    collect_errors, is_valid_workflow,
};
use crate::sandbox::SandboxSpec;

use super::workspace::WorkspaceContext;

const WORKFLOW_RULE: &str = "workflow must be 1-128 characters of A-Z a-z 0-9 . _ : / -";

impl PipelineSpec {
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
        let workspace = WorkspaceContext::resolve(self, options);
        validate_spec(self, options, &workspace)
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
        super::warnings(&self.agents)
            .into_iter()
            .chain(literal_env)
            .chain(unreferenced)
            .collect()
    }
}

pub(super) fn validate_spec(
    spec: &PipelineSpec,
    options: &ValidationOptions,
    workspace: &WorkspaceContext,
) -> Result<(), PipelineError> {
    let mut errors = Vec::new();
    // The rule text alone: a rejected name may be anything, so it is never echoed.
    if spec
        .workflow
        .as_deref()
        .is_some_and(|name| !is_valid_workflow(name))
    {
        errors.push(WORKFLOW_RULE.to_owned());
    }
    validate_budget(&spec.budget, &spec.agents, &mut errors);
    validate_commands(&spec.commands, &mut errors);
    super::validate_callback_tools(&spec.callback_tools, &mut errors);
    if let Some(git) = &spec.git {
        git.validate(&mut errors);
        // Their calls are the node ids `worktree#<n>` and `merge#<n>`; a
        // command or agent of that name would share them.
        for reserved in ["worktree", "merge"] {
            if spec.agents.contains_key(reserved) || spec.commands.contains_key(reserved) {
                errors.push(format!(
                    "`{reserved}` names `ctx.{reserved}` once `git` is declared; \
                     rename the agent or command"
                ));
            }
        }
    }
    if let Some(retry) = &spec.retry {
        super::validate_retry("retry", retry, &mut errors);
    }
    if let Some(defaults) = &spec.mcp_defaults {
        super::validate_mcp_defaults(defaults, &mut errors);
    }
    super::validate_mcp_servers(&spec.mcp_servers, &mut errors);
    super::validate_agents(spec, options, workspace, &mut errors);
    for name in spec.agents.keys() {
        let window = spec
            .resolved_middleware(name)
            .expect("declared agent")
            .context_budget
            .map(|budget| budget.window_tokens);
        super::validate_output_cap(name, &spec.agents[name].policy, window, &mut errors);
    }
    spec.middleware.validate(
        "middleware",
        &spec
            .agents
            .values()
            .flat_map(|agent| agent.allowed_tools.iter().map(String::as_str)),
        &mut errors,
    );
    collect_errors(errors)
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
