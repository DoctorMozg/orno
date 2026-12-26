use serde_json::json;

use super::*;

fn agent_with(extra: (&str, serde_json::Value)) -> serde_json::Value {
    let mut agent = json!({
        "model": "m", "provider": "p",
        "policy": {
            "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
            "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
            "max_parse_retries": 0
        }
    });
    agent[extra.0] = extra.1;
    agent
}

#[test]
fn unknown_agent_key_is_rejected() {
    let err = serde_json::from_value::<AgentConfig>(agent_with(("prompt", json!("y"))))
        .expect_err("unknown key must fail to parse")
        .to_string();
    assert!(err.contains("prompt"), "{err}");
}

#[test]
fn unknown_policy_key_is_rejected() {
    let mut agent = agent_with(("system", json!("x")));
    agent["policy"]["blocked_domain"] = json!(["x.com"]);
    let err = serde_json::from_value::<AgentConfig>(agent)
        .expect_err("typo'd policy key must fail")
        .to_string();
    assert!(err.contains("blocked_domain"), "{err}");
}

#[test]
fn unknown_mcp_key_is_rejected() {
    let server = json!({ "transport": "stdio", "command": ["x"], "cwd": "/" });
    let err = serde_json::from_value::<McpServerConfig>(server)
        .expect_err("unknown mcp key must fail")
        .to_string();
    assert!(err.contains("cwd"), "{err}");
}
