//! The value a JS pipeline's `plan()` returns, as typed Rust.
//!
//! A secret handle (`{"$secret": "NAME"}`) parses into a [`SecretString`]
//! and stays one until `resolve_secrets` swaps in the value, so printing a
//! spec shows handles and never values.

mod options;
mod secrets;

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::middleware::MiddlewareConfig;
use crate::sandbox::SandboxSpec;

use super::git::GitSpec;
use super::schema::{AgentConfig, DeclaredEffect, McpDefaults, McpServerConfig, RetryPolicy};
use super::secret::SecretString;

pub use options::ValidationOptions;
pub(crate) use secrets::{SecretSite, collect_errors};
pub use secrets::{agent_sandbox_sites, is_secret_name};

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

#[cfg(test)]
mod tests;
