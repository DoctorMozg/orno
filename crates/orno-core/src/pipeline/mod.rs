//! The spec a JS pipeline's `plan()` returns: its types, schema and checks.

pub mod checks;
pub mod git;
pub mod schema;
pub mod secret;
pub mod spec;
pub mod wildcards;

pub use git::GitSpec;
pub use schema::{
    AgentConfig, AgentPolicy, DEFAULT_OUTPUT_CORRECTIONS, DenialRecovery, JwtAlgorithm,
    MAX_RECOVERY_RETRIES, McpAuthConfig, McpHttpConfig, McpServerConfig, McpStdioConfig,
    OnHistoryOverflow, OnIterationLimit, Price,
};
pub use secret::{SecretRef, SecretString, credential_env_key};
pub use spec::{CommandSpec, PipelineSpec, SpecBudget};
pub use wildcards::expand_agent_wildcards;

#[cfg(test)]
mod tests;
