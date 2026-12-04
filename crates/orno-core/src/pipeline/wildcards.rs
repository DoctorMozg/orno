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
mod tests {
    use serde_json::json;

    use super::*;

    fn agents(entries: &[(&str, &[&str])]) -> BTreeMap<String, AgentConfig> {
        entries
            .iter()
            .map(|(name, tools)| {
                let cfg = serde_json::from_value(json!({
                    "model": "m", "provider": "p", "allowed_tools": tools,
                    "policy": {
                        "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 1,
                        "max_subagent_depth": 1, "allow_mutations": true, "allow_network": true,
                        "on_parse_error": "fail"
                    }
                }))
                .expect("agent parses");
                ((*name).to_string(), cfg)
            })
            .collect()
    }

    fn server_tools(entries: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
        entries
            .iter()
            .map(|(server, tools)| {
                (
                    (*server).to_string(),
                    tools.iter().map(|t| (*t).to_string()).collect(),
                )
            })
            .collect()
    }

    fn expanded(
        entries: &[(&str, &[&str])],
        tools: &[(&str, &[&str])],
        agent: &str,
    ) -> Vec<String> {
        let mut agents = agents(entries);
        expand_agent_wildcards(&mut agents, &server_tools(tools));
        agents[agent].allowed_tools.clone()
    }

    #[test]
    fn wildcard_expands_to_advertised_tools_in_position() {
        let got = expanded(
            &[("a", &["Bash", "mcp.fs.*", "Read"])],
            &[("fs", &["read_file", "write_file"])],
            "a",
        );
        assert_eq!(
            got,
            ["Bash", "mcp.fs.read_file", "mcp.fs.write_file", "Read"]
        );
    }

    #[test]
    fn wildcard_dedupes_against_explicit_entry() {
        let got = expanded(
            &[("a", &["mcp.fs.read_file", "mcp.fs.*"])],
            &[("fs", &["read_file", "write_file"])],
            "a",
        );
        assert_eq!(got, ["mcp.fs.read_file", "mcp.fs.write_file"]);
    }

    #[test]
    fn wildcard_for_a_server_without_tools_drops_to_nothing() {
        assert!(expanded(&[("a", &["mcp.fs.*"])], &[("fs", &[])], "a").is_empty());
        assert!(expanded(&[("a", &["mcp.fs.*"])], &[], "a").is_empty());
    }

    #[test]
    fn explicit_and_non_mcp_entries_pass_through() {
        let got = expanded(
            &[("a", &["Bash", "mcp.fs.read_file", "subagent.b"])],
            &[("fs", &["other"])],
            "a",
        );
        assert_eq!(got, ["Bash", "mcp.fs.read_file", "subagent.b"]);
    }

    #[test]
    fn every_agent_is_expanded_so_subagent_clones_see_it() {
        let mut all = agents(&[
            ("child", &["mcp.fs.*"]),
            ("parent", &["subagent.child", "mcp.fs.*"]),
        ]);
        expand_agent_wildcards(&mut all, &server_tools(&[("fs", &["r", "w"])]));

        assert_eq!(all["child"].allowed_tools, ["mcp.fs.r", "mcp.fs.w"]);
        assert_eq!(
            all["parent"].allowed_tools,
            ["subagent.child", "mcp.fs.r", "mcp.fs.w"]
        );
    }
}
