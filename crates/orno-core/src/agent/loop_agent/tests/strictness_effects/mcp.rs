//! MCP tools: effects, timeouts and lost servers.

use super::*;

/// Run one agent call that invokes `mcp.gate.echo` once, then answers `final_text`.
async fn run_mcp_fixture_agent(
    handler: Arc<dyn ToolHandler>,
    sink: Arc<InMemorySink>,
    allow_effects: bool,
    final_text: &str,
) -> (
    Result<crate::agent::AgentOutput, crate::error::AgentError>,
    Arc<crate::test_support::agent::RecordingScriptedTransport>,
) {
    let transport = Arc::new(crate::test_support::agent::RecordingScriptedTransport::new(
        vec![
            ScriptedTransport::tool_call_response(
                "fixture-mcp",
                "mcp_gate_echo",
                serde_json::json!({"message":"hi"}),
            ),
            ScriptedTransport::text_response(final_text),
        ],
    ));
    let agent = agent_with_tools(transport.clone(), sink, vec![handler]);
    let mut req = request();
    req.allowed_tools = vec!["mcp.gate.echo".into()];
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.policy.allow_mutations = allow_effects;
    req.policy.allow_network = allow_effects;
    let result = agent.run("test", "mcp_fixture", req).await.result;
    (result, transport)
}

/// The `ToolResult` the model saw for the fixture call on its second turn.
fn mcp_fixture_feedback(
    transport: &crate::test_support::agent::RecordingScriptedTransport,
) -> String {
    use crate::llm::OrnoChatMessage;

    transport.messages_seen()[1]
        .iter()
        .find_map(|message| match message {
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } if call_id == "fixture-mcp" => Some(content.clone()),
            _ => None,
        })
        .expect("the second turn carries the fixture call's tool result")
}

async fn shutdown_mcp_fixture(client: Arc<crate::mcp::RmcpClient>) {
    use crate::mcp::McpClient;

    tokio::time::timeout(std::time::Duration::from_secs(5), client.shutdown())
        .await
        .unwrap()
        .unwrap();
}

/// `(tool_name, reason_code)` of every `ToolDenied` event, in order.
fn tool_denials(sink: &InMemorySink) -> Vec<(String, crate::events::ToolDenialCode)> {
    sink.snapshot()
        .iter()
        .filter_map(|envelope| match &envelope.event {
            Event::ToolDenied {
                tool_name,
                reason_code,
                ..
            } => Some((tool_name.clone(), *reason_code)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn mcp_call_timeout_feeds_back_and_the_agent_finishes_ok() {
    let dir = tempfile::tempdir().unwrap();
    let invoked = dir.path().join("mcp-args.json");
    let (client, discovered) = start_mcp_fixture(&invoked, "slow", 1).await;
    let client = Arc::new(client);
    let sink = Arc::new(InMemorySink::new());
    let handler = mcp_fixture_handler(
        client.clone(),
        &discovered,
        sink.clone(),
        ToolEffect::MutationsAndNetwork,
    );

    let (result, transport) =
        run_mcp_fixture_agent(handler, sink.clone(), true, "moved on without it").await;

    let output = result.expect("an MCP call timeout must feed back, not terminate");
    assert_eq!(output.content, "moved on without it");
    let feedback = mcp_fixture_feedback(&transport);
    assert!(
        feedback.contains("timed out after 1s"),
        "the model must see the timeout: {feedback:?}"
    );
    assert!(
        invoked.exists(),
        "the server received the call before it timed out"
    );
    assert!(sink.snapshot().iter().any(|envelope| matches!(
        envelope.event,
        Event::McpToolCallCompleted { ok: false, .. }
    )));
    shutdown_mcp_fixture(client).await;
}

#[tokio::test]
async fn mcp_server_dropping_mid_call_terminates_the_agent() {
    let dir = tempfile::tempdir().unwrap();
    let invoked = dir.path().join("mcp-args.json");
    let (client, discovered) = start_mcp_fixture(&invoked, "exit", 30).await;
    let client = Arc::new(client);
    let sink = Arc::new(InMemorySink::new());
    let handler = mcp_fixture_handler(
        client.clone(),
        &discovered,
        sink.clone(),
        ToolEffect::MutationsAndNetwork,
    );

    let (result, transport) =
        run_mcp_fixture_agent(handler, sink, true, "must not be reached").await;

    let err = result.expect_err("a dropped MCP connection must terminate the agent");
    assert!(
        matches!(
            &err,
            crate::error::AgentError::Tool {
                name,
                source: crate::error::ToolError::Invocation { name: inner, .. },
            } if name == "mcp_gate_echo" && inner == "mcp.gate.echo"
        ),
        "{err:?}"
    );
    assert_eq!(
        transport.messages_seen().len(),
        1,
        "no second LLM turn after a terminal MCP failure"
    );
    shutdown_mcp_fixture(client).await;
}

/// What one `mcp.gate.echo` call without effect grants left behind.
struct GateOutcome {
    feedback: String,
    denials: Vec<(String, crate::events::ToolDenialCode)>,
    server_called: bool,
}

/// Runs the gate fixture agent with no effect grants against a server declaring `declared`.
async fn run_gate_without_effect_grants(declared: DeclaredEffect) -> GateOutcome {
    let dir = tempfile::tempdir().unwrap();
    let invoked = dir.path().join("mcp-args.json");
    let (client, discovered) = start_mcp_fixture(&invoked, "echo", 3).await;
    let client = Arc::new(client);
    let sink = Arc::new(InMemorySink::new());
    // The CLI builds each handler's effect from its server's declaration.
    let handler = mcp_fixture_handler(
        client.clone(),
        &discovered,
        sink.clone(),
        ToolEffect::from(declared),
    );

    let (result, transport) = run_mcp_fixture_agent(handler, sink.clone(), false, "done").await;

    let output = result.expect("an effect denial feeds back, a permitted call succeeds");
    assert_eq!(output.content, "done");
    let outcome = GateOutcome {
        feedback: mcp_fixture_feedback(&transport),
        denials: tool_denials(&sink),
        server_called: invoked.exists(),
    };
    shutdown_mcp_fixture(client).await;
    outcome
}

#[tokio::test]
async fn mcp_read_only_server_runs_without_effect_grants() {
    let outcome = run_gate_without_effect_grants(DeclaredEffect::ReadOnly).await;

    assert!(outcome.denials.is_empty(), "{:?}", outcome.denials);
    assert!(
        outcome.feedback.contains("fixture effect completed"),
        "{:?}",
        outcome.feedback
    );
    assert!(
        outcome.server_called,
        "the read_only server must receive the call"
    );
}

#[tokio::test]
async fn mcp_default_effect_server_is_denied_without_effect_grants() {
    let outcome = run_gate_without_effect_grants(DeclaredEffect::default()).await;

    assert_eq!(
        outcome.denials,
        vec![(
            "mcp.gate.echo".to_string(),
            crate::events::ToolDenialCode::EffectDisallowed
        )]
    );
    assert!(
        outcome.feedback.starts_with("denied:"),
        "{:?}",
        outcome.feedback
    );
    assert!(
        !outcome.server_called,
        "a denied call must not reach the server"
    );
}
