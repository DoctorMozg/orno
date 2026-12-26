//! Semantic checks behind [`crate::pipeline::PipelineSpec::validate`]. Every function
//! appends to a shared error list so one run reports every problem at once.

mod agents;
mod budgets;
mod decode;
mod delegation;
mod mcp;
mod shell;
mod spec;
mod workspace;

use std::collections::BTreeMap;

use crate::pipeline::schema::AgentConfig;

use agents::validate_agents;
use budgets::{validate_output_cap, validate_retry};
pub use mcp::check_endpoint;
use mcp::{validate_callback_tools, validate_mcp_defaults, validate_mcp_servers};

/// Warnings that do not fail validation.
#[must_use]
pub fn warnings(agents: &BTreeMap<String, AgentConfig>) -> Vec<String> {
    // Domain lists under `allow_network=false` never apply until a later
    // flag flip, so surface them as a possible mistake.
    let unused_domains = agents
        .iter()
        .filter(|(_, c)| {
            !c.policy.allow_network
                && (!c.policy.allowed_domains.is_empty() || !c.policy.blocked_domains.is_empty())
        })
        .map(|(name, _)| {
            format!(
                "agent `{name}`: allowed_domains/blocked_domains is set but \
                 allow_network=false — the domain list will never apply"
            )
        });
    // Roots and domain allow-lists only bind builtins, which users may
    // wrongly assume also confines MCP servers.
    let unscoped_mcp = agents
        .iter()
        .filter(|(_, c)| {
            c.allowed_tools.iter().any(|t| t.starts_with("mcp."))
                && (!c.policy.roots.is_empty() || !c.policy.allowed_domains.is_empty())
        })
        .map(|(name, _)| {
            format!(
                "agent `{name}` lists MCP tools but declares `roots`/`allowed_domains`; \
                 MCP servers run out of process; only URLs in the arguments of tools whose server effect includes network are gated"
            )
        });
    unused_domains.chain(unscoped_mcp).collect()
}

#[cfg(test)]
mod tests;
