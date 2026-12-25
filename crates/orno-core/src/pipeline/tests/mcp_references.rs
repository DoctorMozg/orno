//! Which declared MCP servers a plan uses.

use super::*;

fn gated(tools: &[&str]) -> Value {
    agent_with(
        tools,
        json!({ "allow_mutations": true, "allow_network": true }),
    )
}

#[test]
fn a_startup_timeout_is_accepted_on_both_transports() {
    let servers = json!({
        "s": { "transport": "stdio", "command": ["srv"], "startup_timeout_secs": 5 },
        "h": { "transport": "http", "url": "https://mcp.example", "startup_timeout_secs": 90 },
    });
    check(spec(
        json!({ "a": gated(&["mcp.s.*", "mcp.h.x"]) }),
        servers,
    ))
    .expect("a positive startup timeout is valid");
}

#[test]
fn concrete_and_wildcard_references_count_from_any_agent() {
    let agents = json!({
        "parent": agent_with(
            &["subagent.child", "mcp.wild.*"],
            json!({ "allow_mutations": true, "allow_network": true, "max_subagent_depth": 1 }),
        ),
        "child": gated(&["mcp.named.tool.with.dots"]),
    });
    let servers = json!({ "wild": stdio(), "named": stdio(), "idle": stdio() });
    let parsed = check(spec(agents, servers)).expect("valid spec");

    let referenced: Vec<_> = parsed.referenced_mcp_servers().into_iter().collect();

    assert_eq!(referenced, ["named", "wild"]);
}

#[test]
fn an_unreferenced_server_warns_without_failing() {
    let value = spec(
        json!({ "a": gated(&["mcp.used.*"]) }),
        json!({ "used": stdio(), "idle": stdio() }),
    );

    let warnings = check(value).expect("only a warning").warnings();

    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].contains("MCP server `idle`") && warnings[0].contains("will not start"),
        "{warnings:?}"
    );
}
