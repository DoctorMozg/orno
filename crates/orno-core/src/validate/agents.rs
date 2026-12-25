//! Per-agent semantic checks: providers, tools, wire-name collisions, and generated tool lookup.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use crate::llm::wire::check_tool_alias;
use crate::llm::{KNOWN_PROVIDERS, ProviderDescriptor, has_legacy_effort_suffix};
use crate::pipeline::schema::{AgentConfig, AgentPolicy, McpServerConfig};
use crate::pipeline::spec::{CallbackToolSpec, CommandSpec, PipelineSpec, ValidationOptions};
use crate::tool::{ToolDescriptor, ToolEffect, ToolEffects, builtin_descriptor};
use crate::util::mcp_tool_parts;

use super::budgets::{
    validate_budgets, validate_cost, validate_cost_coverage, validate_output_schema, validate_retry,
};
use super::delegation::{
    managed_worktree_root, validate_command_roots, validate_compose_down, validate_transitive_roots,
};
use super::mcp::endpoint_errors;
use super::shell::{
    validate_bash_confinement, validate_bash_env, validate_primary_root_is_rw,
    validate_roots_have_no_parent_dir,
};

pub(super) fn validate_agents(
    spec: &PipelineSpec,
    options: &ValidationOptions,
    errors: &mut Vec<String>,
) {
    let agents = &spec.agents;
    let custom_providers = options.custom_providers();
    validate_cost_coverage(spec, errors);
    let mut custom_tools = BTreeMap::new();
    for descriptor in options.custom_tools() {
        let name = descriptor.name.as_str();
        let generated = match spec.generated_tool(name) {
            // A concrete selection promises this MCP tool. Other advertisement names are only
            // known at discovery, when the live registry checks their actual names for duplicates.
            Some(GeneratedTool::Mcp(..)) => {
                !is_mcp_selector(name)
                    && agents
                        .values()
                        .any(|agent| agent.allowed_tools.iter().any(|tool| tool == name))
            },
            tool => tool.is_some(),
        };
        if builtin_descriptor(name).is_some()
            || generated
            || custom_tools.insert(name, descriptor).is_some()
        {
            errors.push(format!("duplicate tool descriptor for `{name}`"));
        }
    }
    let declared = Declared {
        spec,
        options,
        custom_tools,
        managed_root: OnceCell::new(),
    };
    for (name, config) in agents {
        config.middleware.validate(
            &format!("agents.{name}.middleware"),
            &config.allowed_tools.iter().map(String::as_str),
            errors,
        );
        validate_budgets(name, config, errors);
        validate_roots_have_no_parent_dir(name, config, errors);
        validate_primary_root_is_rw(name, config, errors);
        validate_provider(name, config, &custom_providers, errors);
        if config.effort.is_some() && has_legacy_effort_suffix(&config.provider, &config.model) {
            errors.push(format!(
                "agent `{name}`: `effort` conflicts with a model effort suffix; remove the suffix"
            ));
        }
        validate_bash_confinement(name, config, errors);
        validate_bash_env(name, &config.policy, errors);
        validate_wire_name_collisions(name, config, spec, errors);
        let location = format!("agent `{name}`");
        validate_command_roots(&location, config, &config.policy.roots, &declared, errors);
        validate_output_schema(name, config, errors);
        validate_endpoint(name, config, errors);
        validate_cost(name, config, errors);
        if let Some(retry) = &config.retry {
            validate_retry(&format!("agents.{name}.retry"), retry, errors);
        }
        for tool in &config.allowed_tools {
            validate_tool(name, config, tool, &declared, errors);
        }
    }
    validate_transitive_roots(&declared, errors);
}

fn validate_endpoint(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    endpoint_errors(name, config.base_url.as_deref(), &config.headers, errors);
}

fn validate_provider(name: &str, config: &AgentConfig, custom: &[&str], errors: &mut Vec<String>) {
    let provider = config.provider.as_str();
    if ProviderDescriptor::builtin(provider).is_some() || custom.contains(&provider) {
        return;
    }
    let known: Vec<&str> = KNOWN_PROVIDERS.iter().chain(custom).copied().collect();
    errors.push(format!(
        "agent `{name}`: unknown provider `{provider}`; known: {}",
        known.join(", ")
    ));
}

fn validate_wire_name_collisions(
    name: &str,
    config: &AgentConfig,
    spec: &PipelineSpec,
    errors: &mut Vec<String>,
) {
    let mut by_wire = HashMap::new();
    let mut selectors = BTreeSet::new();
    for tool in &config.allowed_tools {
        if is_mcp_selector(tool) && spec.generated_tool(tool).is_some() {
            if !selectors.insert(tool) {
                errors.push(format!(
                    "agent `{name}`: duplicate tool `{tool}` in allowed_tools"
                ));
            }
            continue;
        }
        errors.extend(
            check_tool_alias(&mut by_wire, tool, config.output_schema.is_some())
                .map(|reason| format!("agent `{name}`: {reason}")),
        );
    }
}

pub(super) enum GeneratedTool<'a> {
    Subagent(&'a str, &'a AgentConfig),
    Command(&'a CommandSpec),
    Callback(&'a CallbackToolSpec),
    Mcp(&'a McpServerConfig),
}

impl PipelineSpec {
    /// Resolve generated tools and MCP selections against their actual declarations.
    pub(super) fn generated_tool<'a>(&'a self, tool: &'a str) -> Option<GeneratedTool<'a>> {
        if let Some(name) = tool.strip_prefix("subagent.") {
            self.agents
                .get(name)
                .map(|config| GeneratedTool::Subagent(name, config))
        } else if let Some(name) = tool.strip_prefix("cmd.") {
            self.commands
                .get(name)
                .filter(|cmd| cmd.tool.is_some())
                .map(GeneratedTool::Command)
        } else if let Some(name) = tool.strip_prefix("callback.") {
            self.callback_tools.get(name).map(GeneratedTool::Callback)
        } else {
            let (server, _) = mcp_tool_parts(tool)?;
            self.mcp_servers.get(server).map(GeneratedTool::Mcp)
        }
    }

    pub(super) fn delegated_children<'a>(
        &'a self,
        config: &'a AgentConfig,
    ) -> impl Iterator<Item = (&'a str, &'a AgentConfig)> {
        config
            .allowed_tools
            .iter()
            .filter_map(|tool| match self.generated_tool(tool) {
                Some(GeneratedTool::Subagent(name, child)) => Some((name, child)),
                _ => None,
            })
    }
}

pub(super) struct Declared<'a> {
    pub(super) spec: &'a PipelineSpec,
    pub(super) options: &'a ValidationOptions,
    custom_tools: BTreeMap<&'a str, &'a ToolDescriptor>,
    managed_root: OnceCell<Option<PathBuf>>,
}

impl Declared<'_> {
    pub(super) fn managed_workspace_root(&self, cwd: Option<&Path>) -> Option<&Path> {
        self.managed_root
            .get_or_init(|| {
                if let Some(paths) = &self.options.workspace_paths {
                    paths
                        .managed_repo
                        .as_deref()
                        .and_then(managed_worktree_root)
                } else {
                    cwd.zip(self.options.managed_git(self.spec))
                        .and_then(|(cwd, git)| cwd.join(&git.repo).canonicalize().ok())
                        .as_deref()
                        .and_then(managed_worktree_root)
                }
            })
            .as_deref()
    }
}

fn validate_tool(
    agent: &str,
    config: &AgentConfig,
    tool: &str,
    declared: &Declared<'_>,
    errors: &mut Vec<String>,
) {
    let effects = match declared.spec.generated_tool(tool) {
        Some(GeneratedTool::Subagent(child_name, child)) => {
            validate_compose_down(agent, config, child_name, child, errors);
            return;
        },
        Some(GeneratedTool::Command(command)) => command
            .tool
            .as_ref()
            .map(|tool| ToolEffect::from(tool.effect).into()),
        Some(GeneratedTool::Callback(spec)) => Some(ToolEffect::from(spec.effect).into()),
        Some(GeneratedTool::Mcp(cfg)) => Some(ToolEffect::from(cfg.effect()).into()),
        None => builtin_descriptor(tool)
            .or_else(|| declared.custom_tools.get(tool).copied())
            .map(|descriptor| {
                if descriptor.requires_jail && config.policy.roots.is_empty() {
                    errors.push(format!(
                        "agent `{agent}`: `policy.roots` must be non-empty for `{tool}`, which resolves paths against it"
                    ));
                }
                descriptor.effects
            }),
    };
    if let Some(effects) = effects {
        check_effect(agent, tool, effects, &config.policy, errors);
    } else {
        errors.push(format!(
            "agent `{agent}` allowed_tools: {}",
            unregistered_tool(tool, declared.spec)
        ));
    }
}

fn unregistered_tool(tool: &str, spec: &PipelineSpec) -> String {
    if let Some(child) = tool.strip_prefix("subagent.") {
        format!("`{tool}` references undeclared agent `{child}`")
    } else if let Some(command) = tool.strip_prefix("cmd.") {
        if spec.commands.contains_key(command) {
            format!(
                "`{tool}` needs a `tool` block on `commands.{command}` to offer the command to agents"
            )
        } else {
            format!("`{tool}` references undeclared command `{command}`")
        }
    } else if let Some(callback) = tool.strip_prefix("callback.") {
        format!(
            "`{tool}` references undeclared callback tool `{callback}`; declare it under `callback_tools`"
        )
    } else if let Some((server, _)) = mcp_tool_parts(tool) {
        format!("`{tool}` references undeclared MCP server `{server}`")
    } else if tool.starts_with("mcp.") {
        format!(
            "`{tool}` is not a valid mcp tool reference (expected `mcp.<server>.<tool>` or `mcp.<server>.*`)"
        )
    } else {
        format!(
            "`{tool}` is not a known builtin, subagent reference, mcp tool, command tool (`cmd.<name>`), or callback tool (`callback.<name>`)"
        )
    }
}

fn is_mcp_selector(tool: &str) -> bool {
    matches!(mcp_tool_parts(tool), Some((_, "*")))
}

// Silent runtime denials become explicit validation failures.
fn check_effect(
    agent: &str,
    tool: &str,
    effect: ToolEffects,
    policy: &AgentPolicy,
    errors: &mut Vec<String>,
) {
    if effect.mutations && !policy.allow_mutations {
        errors.push(format!(
            "agent `{agent}` allowed_tools: `{tool}` requires mutations but allow_mutations is false"
        ));
    }
    if effect.network && !policy.allow_network {
        errors.push(format!(
            "agent `{agent}` allowed_tools: `{tool}` requires network but allow_network is false"
        ));
    }
    if effect.context_self && !policy.allow_context_writes {
        errors.push(format!(
            "agent `{agent}` allowed_tools: `{tool}` requires context writes but allow_context_writes is false"
        ));
    }
}
