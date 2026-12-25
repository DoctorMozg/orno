//! The spec a JS pipeline's `plan()` returns: its types, schema and checks.

pub mod checks;
pub mod git;
mod mask;
mod redactor;
pub mod schema;
pub mod secret;
pub mod spec;
pub mod wildcards;

pub use git::GitSpec;
pub use schema::{
    AgentConfig, AgentPolicy, BashEnv, DEFAULT_OUTPUT_CORRECTIONS, DeclaredEffect, DenialRecovery,
    JwtAlgorithm, MAX_RECOVERY_RETRIES, McpAuthConfig, McpDefaults, McpHttpConfig, McpServerConfig,
    McpStdioConfig, OnHistoryOverflow, OnIterationLimit, Price, RetryPolicy, Root, RootMode,
    SearchPolicy,
};
pub use secret::{SecretRef, SecretString, credential_env_key};
pub use spec::{
    CallbackToolSpec, CommandSpec, CommandTool, PipelineSpec, SpecBudget, ValidationOptions,
    is_valid_workflow,
};
pub use wildcards::expand_agent_wildcards;

#[cfg(test)]
mod tests;
