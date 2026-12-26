//! `mcp.<server>.*` expansion in agent tool lists.

use std::collections::{BTreeMap, HashSet};

use super::schema::AgentConfig;

/// Expand `mcp.<server>.*` wildcards in every agent's `allowed_tools`
/// against the tools each server advertised at handshake. Servers missing
/// from `server_tools` expand to nothing. Entries keep declaration order and
/// the first occurrence of a duplicate wins, so an explicit
/// `mcp.<server>.<tool>` is not re-emitted by a wildcard.
pub fn expand_agent_wildcards(
    agents: &mut BTreeMap<String, AgentConfig>,
    server_tools: &BTreeMap<String, Vec<String>>,
) {
    for agent_config in agents.values_mut() {
        let mut expanded: Vec<String> = Vec::with_capacity(agent_config.allowed_tools.len());
        let mut seen: HashSet<String> = HashSet::new();

        for tool in &agent_config.allowed_tools {
            // Wildcard form: `mcp.<server>.*`. Anything else (including
            // `mcp.<server>.<tool>`) takes the literal-keep branch.
            if let Some(rest) = tool.strip_prefix("mcp.")
                && let Some(server_name) = rest.strip_suffix(".*")
            {
                if let Some(tools) = server_tools.get(server_name) {
                    for tool_name in tools {
                        let full_name = format!("mcp.{server_name}.{tool_name}");
                        if seen.insert(full_name.clone()) {
                            expanded.push(full_name);
                        }
                    }
                }
                continue;
            }

            if seen.insert(tool.clone()) {
                expanded.push(tool.clone());
            }
        }

        agent_config.allowed_tools = expanded;
    }
}

#[cfg(test)]
mod tests;
