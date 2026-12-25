//! Tools registered twice.

use super::*;

#[tokio::test]
async fn repair2_wildcard_discovery_rejects_a_duplicate_live_registration() {
    use std::collections::BTreeMap;

    use super::super::subagent::child_agent_config;
    use crate::error::AgentError;
    use crate::pipeline::{PipelineSpec, ValidationOptions, expand_agent_wildcards};
    use crate::test_support::agent::{RecordingScriptedTransport, text_response};
    use serde_json::json;

    let name = "mcp.gate.echo";
    let custom = Arc::new(EchoTool {
        name,
        ..EchoTool::new(ToolEffect::ReadOnly, "custom output")
    });
    let mut cfg = child_agent_config();
    cfg.allowed_tools = vec!["mcp.gate.*".into()];
    cfg.policy.max_tool_calls = 1;
    let mut plan = PipelineSpec::from_plan_value_with(
        json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 10},
            "agents": {"root": cfg},
            "mcp_servers": {"gate": {"transport": "stdio", "command": ["unused"], "effect": "read_only"}}
        }),
        &[],
        &ValidationOptions::default().with_tool(custom.descriptor()),
    )
    .expect("advertised names are unknown during validation");
    let dir = tempfile::tempdir().expect("MCP fixture directory");
    let invoked = dir.path().join("mcp-args.json");
    let (client, discovered) = start_mcp_fixture(&invoked, "echo", 1).await;
    expand_agent_wildcards(
        &mut plan.agents,
        &BTreeMap::from([("gate".into(), vec![discovered.name.clone()])]),
    );
    let sink = Arc::new(InMemorySink::new());
    let handler = mcp_fixture_handler(
        Arc::new(client),
        &discovered,
        sink.clone(),
        ToolEffect::ReadOnly,
    );
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response(
        "unexpected",
    )]));
    let agent = agent_with_tools(transport.clone(), sink, vec![custom, handler]);
    let mut req = request();
    req.allowed_tools
        .clone_from(&plan.agents["root"].allowed_tools);

    assert_eq!(req.allowed_tools, [name]);
    let run = agent.run("run_test", "n", req).await;
    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(ref reason))
        if reason.contains("duplicate registered tool") && reason.contains(name))
    );
    assert!(transport.prompts_seen().is_empty());
    assert!(!invoked.exists());
}
