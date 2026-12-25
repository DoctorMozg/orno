use crate::agent::Agent;
use crate::agent::loop_agent::LoopAgent;
use crate::events::{Event, InMemorySink};
use crate::llm::dummy::ScriptedTransport;
use crate::pipeline::Root;
#[cfg(all(feature = "mcp", unix))]
use crate::pipeline::schema::DeclaredEffect;
use crate::test_support::agent::{EchoTool, FixedResolver, agent_with_tools, request};
use crate::tool::{ToolEffect, ToolHandler, WebFetchHandler};
use rstest::rstest;
use std::sync::Arc;

#[tokio::test]
async fn context_writes_denied_feeds_back_as_tool_result_and_loop_continues() {
    // `ContextSelf` tools are gated by `allow_context_writes`. Like
    // `Mutations` / `Network` denials, a refusal is non-terminal — the denial
    // string reaches the model as a `ToolResult` and the loop continues. A
    // SetState call with the flag off must not mutate the node-state buffer
    // and must not terminate the loop.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::ContextSelf, "should not run"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("noted — state writes disabled"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_context_writes = false;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("context-writes denial must feed back, not terminate");

    assert!(
        out.content.contains("state writes disabled"),
        "final output should carry the model's acknowledgment: {:?}",
        out.content,
    );
    // The denial string must be routed as the tool's `ToolResult` so a
    // downstream pair of `ToolCallRecorded` + next `LlmRequestStarted` shows
    // the gate fired.
    let events = sink.snapshot();
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must still fire for a gated ContextSelf call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("allow_context_writes=false"),
            "denial excerpt must name the gate: {output_excerpt:?}",
        );
    }
    // Because no SetState write landed, the buffer stays empty and
    // `AgentOutput.state` collapses to `None`.
    assert!(
        out.state.is_none(),
        "no SetState call landed, state must be None: {:?}",
        out.state,
    );
}

#[tokio::test]
async fn an_omitted_set_state_call_still_honors_the_effect_gate() {
    use crate::events::Redactor;
    use crate::llm::OrnoChatMessage;
    use crate::middleware::{ResolvedMiddleware, budget::ContextBudgetSettings};
    use crate::test_support::agent::RecordingScriptedTransport;
    use crate::tool::SetStateHandler;

    let mut denials = Vec::new();
    for selected in [false, true] {
        let tool = Arc::new(SetStateHandler::new(Arc::new(Redactor::default()), 256));
        let transport = Arc::new(RecordingScriptedTransport::new(vec![
            ScriptedTransport::tool_call_response(
                "gated-state",
                "SetState",
                serde_json::json!({"key":"flag","value":true}),
            ),
            ScriptedTransport::text_response("noted"),
        ]));
        let sink = Arc::new(InMemorySink::new());
        let agent = agent_with_tools(transport.clone(), sink.clone(), vec![tool]);
        let mut req = request();
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        req.policy.allow_context_writes = false;
        req.allowed_tools = vec!["SetState".into()];
        if selected {
            req.middleware = Arc::new(ResolvedMiddleware {
                context_budget: Some(ContextBudgetSettings {
                    window_tokens: 1000,
                    completion_reserve: 100,
                    tools: Some(Vec::new()),
                }),
                ..ResolvedMiddleware::default()
            });
        }
        let out = agent.run("test", "effect_gate", req).await.result.unwrap();
        assert!(out.state.is_none());
        assert_eq!(out.content, "noted");
        assert_eq!(transport.tools_seen()[0].is_empty(), selected);
        let history = transport.messages_seen();
        assert!(history[1].iter().any(|message| matches!(
            message, OrnoChatMessage::ToolResult { call_id, content, .. }
            if call_id == "gated-state" && content.contains("allow_context_writes=false")
        )));
        let recorded = sink.snapshot();
        let denial = recorded
            .iter()
            .find_map(|envelope| match &envelope.event {
                Event::ToolDenied {
                    tool_name, reason, ..
                } if tool_name == "SetState" => Some(reason.clone()),
                _ => None,
            })
            .expect("effect denial is observable");
        denials.push(denial);
    }
    assert_eq!(denials[0], denials[1]);
}

#[cfg(unix)]
#[tokio::test]
async fn projected_bash_keeps_the_ordinary_effect_gate() {
    use crate::middleware::{
        ResolvedMiddleware, budget::ContextBudgetSettings, command::CommandFilterSettings,
    };
    use crate::test_support::agent::RecordingScriptedTransport;
    use crate::tool::BashHandler;

    const CHILD_MODE: &str = "ORNO_TEST_PROJECTED_BASH_EFFECT_CHILD";
    if std::env::var_os(CHILD_MODE).is_none() {
        run_bash_effect_fixture(CHILD_MODE).await;
        return;
    }

    let project = std::env::current_dir().unwrap();
    assert_eq!(
        std::env::var_os("PATH").as_deref(),
        Some(project.as_os_str())
    );
    assert!(project.join("cargo").is_file());
    let marker = project.join("cargo-ran");
    for (projection, omit_schema, allow_mutations, allow_network, denial) in [
        (false, false, false, true, Some("allow_mutations=false")),
        (true, false, false, true, Some("allow_mutations=false")),
        (true, true, false, true, Some("allow_mutations=false")),
        (true, true, true, false, Some("allow_network=false")),
        (true, true, true, true, None),
    ] {
        let transport = Arc::new(RecordingScriptedTransport::new(vec![
            ScriptedTransport::tool_call_response(
                "gated-cargo",
                "Bash",
                serde_json::json!({"command":"cargo test --offline","timeout_secs":2}),
            ),
            ScriptedTransport::text_response("noted"),
        ]));
        let sink = Arc::new(InMemorySink::new());
        let agent = agent_with_tools(
            transport.clone(),
            sink.clone(),
            vec![Arc::new(BashHandler::default())],
        );
        let mut req = request();
        req.allowed_tools = vec!["Bash".into()];
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        req.policy.roots = vec![Root::rw(project.clone())];
        req.policy.allow_mutations = allow_mutations;
        req.policy.allow_network = allow_network;
        req.middleware = Arc::new(ResolvedMiddleware {
            command_filter: projection.then_some(CommandFilterSettings::default()),
            context_budget: omit_schema.then_some(ContextBudgetSettings {
                window_tokens: 2000,
                completion_reserve: 100,
                tools: Some(Vec::new()),
            }),
            ..ResolvedMiddleware::default()
        });
        let out = agent.run("test", "bash_gate", req).await.result.unwrap();
        assert_eq!(out.content, "noted");
        assert_eq!(transport.tools_seen()[0].is_empty(), omit_schema);
        assert_eq!(marker.is_file(), denial.is_none(), "synthetic Cargo effect");
        assert_cargo_effect_feedback(&transport, &sink, denial);
    }
}

#[cfg(unix)]
async fn run_bash_effect_fixture(child_mode: &str) {
    use std::os::unix::fs::PermissionsExt as _;

    let project = tempfile::tempdir().unwrap();
    let cargo = project.path().join("cargo");
    std::fs::write(
        &cargo,
        "#!/bin/sh\n[ \"$*\" = 'test --offline' ] || exit 2\nprintf ran > cargo-ran\n",
    )
    .unwrap();
    std::fs::set_permissions(cargo, std::fs::Permissions::from_mode(0o700)).unwrap();
    let (_, module) = module_path!().split_once("::").unwrap();
    let project_dir = project.path().canonicalize().unwrap();
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            &format!("{module}::projected_bash_keeps_the_ordinary_effect_gate"),
        ])
        .env(child_mode, "1")
        .env("PATH", &project_dir)
        .current_dir(project_dir)
        .kill_on_drop(true);
    let output = tokio::time::timeout(std::time::Duration::from_secs(15), child.output())
        .await
        .expect("isolated effect test must finish")
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(
        std::fs::read_to_string(project.path().join("cargo-ran")).unwrap(),
        "ran"
    );
}

#[cfg(all(feature = "mcp", unix))]
#[tokio::test]
async fn active_privacy_keeps_the_mcp_network_effect_gate() {
    use crate::events::Redactor;
    use crate::mcp::McpClient;
    use crate::middleware::MiddlewareConfig;
    use crate::test_support::agent::RecordingScriptedTransport;
    use crate::tool::{McpToolHandler, McpToolHandlerConfig};
    use serde_json::json;

    const RAW: &str = "mcp-network-gate@example.test";
    let dir = tempfile::tempdir().unwrap();
    let invoked = dir.path().join("mcp-args.json");
    let (client, discovered) = start_mcp_gate_fixture(&invoked).await;
    let client = Arc::new(client);
    let privacy: MiddlewareConfig = serde_json::from_value(json!({"pii":{"recognizers":[{
        "id":"mcp_msg_email","kind":"email","action":"redact"
    }]}}))
    .unwrap();
    for allow_network in [false, true] {
        let transport = Arc::new(RecordingScriptedTransport::new(vec![
            ScriptedTransport::tool_call_response(
                "gated-mcp",
                "mcp_gate_echo",
                json!({"message":RAW}),
            ),
            ScriptedTransport::text_response("noted"),
        ]));
        let sink = Arc::new(InMemorySink::new());
        let handler = McpToolHandler::new(
            McpToolHandlerConfig {
                tool_name: "mcp.gate.echo".into(),
                server: "gate".into(),
                tool: discovered.name.clone(),
                description: discovered.description.clone(),
                schema: discovered.schema.clone(),
                body_excerpt_max_bytes: 256,
                redactor: Arc::new(Redactor::default()),
                effect: ToolEffect::MutationsAndNetwork,
            },
            client.clone(),
            sink.clone(),
        );
        let agent = agent_with_tools(transport.clone(), sink.clone(), vec![Arc::new(handler)]);
        let mut req = request();
        req.allowed_tools = vec!["mcp.gate.echo".into()];
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        req.policy.allow_mutations = true;
        req.policy.allow_network = allow_network;
        req.middleware = Arc::new(privacy.resolve(None));
        let output = agent.run("test", "mcp_gate", req).await.result.unwrap();
        assert_eq!(output.content, "noted");
        assert_mcp_effect_feedback(&transport, &sink, &invoked, allow_network, RAW);
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), client.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[cfg(all(feature = "mcp", unix))]
async fn start_mcp_gate_fixture(
    invoked: &std::path::Path,
) -> (crate::mcp::RmcpClient, crate::mcp::McpTool) {
    start_mcp_fixture(invoked, "echo", 3).await
}

/// Python stdio MCP server behind `start_mcp_fixture`: argv[1] records the
/// call arguments, argv[2] is the mode.
#[cfg(all(feature = "mcp", unix))]
const MCP_FIXTURE_SERVER: &str = r#"
import json, sys, time
from pathlib import Path

MODE = sys.argv[2]
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"gate-fixture","version":"1"}}
    elif method == "tools/list":
        schema = {"type":"object","properties":{"message":{"type":"string"}},"required":["message"]}
        result = {"tools":[{"name":"echo","description":"Synthetic fixture","inputSchema":schema}]}
    elif method == "tools/call":
        Path(sys.argv[1]).write_text(json.dumps(msg["params"]["arguments"]))
        if MODE == "exit":
            sys.exit(0)
        if MODE == "slow":
            time.sleep(3)
        result = {"content":[{"type":"text","text":"fixture effect completed"}],"isError":False}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"result":result}), flush=True)
"#;

/// Stdio fixture with one `echo` tool; `mode` picks how `tools/call` ends:
/// `echo` answers, `slow` answers after 3s, `exit` drops the connection.
#[cfg(all(feature = "mcp", unix))]
async fn start_mcp_fixture(
    invoked: &std::path::Path,
    mode: &str,
    call_timeout_secs: u64,
) -> (crate::mcp::RmcpClient, crate::mcp::McpTool) {
    use crate::mcp::{McpClient, McpTool, RmcpClient};
    use crate::pipeline::schema::McpStdioConfig;

    let config = McpStdioConfig {
        command: vec![
            "/usr/bin/python3".into(),
            "-c".into(),
            MCP_FIXTURE_SERVER.into(),
            invoked.to_str().unwrap().into(),
            mode.into(),
        ],
        env: Default::default(),
        call_timeout_secs: Some(call_timeout_secs),
        startup_timeout_secs: None,
        effect: DeclaredEffect::default(),
    };
    let client = RmcpClient::new_stdio("gate".into(), &config, None).unwrap();
    let tools = tokio::time::timeout(std::time::Duration::from_secs(5), client.initialize())
        .await
        .unwrap()
        .unwrap();
    let [discovered]: [McpTool; 1] = tools
        .try_into()
        .unwrap_or_else(|_| panic!("fixture advertises one tool"));
    (client, discovered)
}

/// `mcp.gate.echo` bound to the fixture client with the given runtime effect.
#[cfg(all(feature = "mcp", unix))]
fn mcp_fixture_handler(
    client: Arc<crate::mcp::RmcpClient>,
    discovered: &crate::mcp::McpTool,
    sink: Arc<InMemorySink>,
    effect: ToolEffect,
) -> Arc<dyn ToolHandler> {
    use crate::events::Redactor;
    use crate::tool::{McpToolHandler, McpToolHandlerConfig};

    Arc::new(McpToolHandler::new(
        McpToolHandlerConfig {
            tool_name: "mcp.gate.echo".into(),
            server: "gate".into(),
            tool: discovered.name.clone(),
            description: discovered.description.clone(),
            schema: discovered.schema.clone(),
            body_excerpt_max_bytes: 256,
            redactor: Arc::new(Redactor::default()),
            effect,
        },
        client,
        sink,
    ))
}

/// Run one agent call that invokes `mcp.gate.echo` once, then answers `final_text`.
#[cfg(all(feature = "mcp", unix))]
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
#[cfg(all(feature = "mcp", unix))]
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

#[cfg(all(feature = "mcp", unix))]
async fn shutdown_mcp_fixture(client: Arc<crate::mcp::RmcpClient>) {
    use crate::mcp::McpClient;

    tokio::time::timeout(std::time::Duration::from_secs(5), client.shutdown())
        .await
        .unwrap()
        .unwrap();
}

/// `(tool_name, reason_code)` of every `ToolDenied` event, in order.
#[cfg(all(feature = "mcp", unix))]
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

#[cfg(all(feature = "mcp", unix))]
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

#[cfg(all(feature = "mcp", unix))]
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
#[cfg(all(feature = "mcp", unix))]
struct GateOutcome {
    feedback: String,
    denials: Vec<(String, crate::events::ToolDenialCode)>,
    server_called: bool,
}

/// Runs the gate fixture agent with no effect grants against a server declaring `declared`.
#[cfg(all(feature = "mcp", unix))]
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

#[cfg(all(feature = "mcp", unix))]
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

#[cfg(all(feature = "mcp", unix))]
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

#[cfg(all(feature = "mcp", unix))]
fn assert_mcp_effect_feedback(
    transport: &crate::test_support::agent::RecordingScriptedTransport,
    sink: &InMemorySink,
    invoked: &std::path::Path,
    allow_network: bool,
    raw: &str,
) {
    use crate::llm::OrnoChatMessage;
    use serde_json::{Value, json};

    let messages = transport.messages_seen();
    let feedback = messages[1]
        .iter()
        .find_map(|message| match message {
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } if call_id == "gated-mcp" => Some(content.as_str()),
            _ => None,
        })
        .unwrap();
    let events = sink.snapshot();
    let sent = events
        .iter()
        .filter(|envelope| matches!(envelope.event, Event::McpToolCallSent { .. }))
        .count();
    let completed = events
        .iter()
        .filter(|envelope| matches!(envelope.event, Event::McpToolCallCompleted { .. }))
        .count();
    if allow_network {
        let received: Value =
            serde_json::from_str(&std::fs::read_to_string(invoked).unwrap()).unwrap();
        assert_eq!(received, json!({"message":"[REDACTED:EMAIL]"}));
        assert!(feedback.contains("fixture effect completed"));
        assert_eq!((sent, completed), (1, 1));
    } else {
        assert!(!invoked.exists());
        assert_eq!((sent, completed), (0, 0));
        assert_eq!(
            feedback,
            "denied: tool `mcp.gate.echo` blocked by allow_network=false"
        );
        assert!(events.iter().any(|envelope| matches!(&envelope.event,
            Event::ToolDenied { tool_name, reason, .. }
            if tool_name == "mcp.gate.echo" && reason == "allow_network=false"
        )));
    }
    assert!(!serde_json::to_string(&messages[1]).unwrap().contains(raw));
    assert!(!serde_json::to_string(&events).unwrap().contains(raw));
}

#[cfg(unix)]
fn assert_cargo_effect_feedback(
    transport: &crate::test_support::agent::RecordingScriptedTransport,
    sink: &InMemorySink,
    expected_denial: Option<&str>,
) {
    use crate::llm::OrnoChatMessage;

    let history = transport.messages_seen();
    let feedback = history[1]
        .iter()
        .find_map(|message| match message {
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } if call_id == "gated-cargo" => Some(content.as_str()),
            _ => None,
        })
        .expect("both outcomes are paired with the original Bash call");
    let events = sink.snapshot();
    let denial = events.iter().find_map(|envelope| match &envelope.event {
        Event::ToolDenied {
            tool_name, reason, ..
        } => Some((tool_name.as_str(), reason.as_str())),
        _ => None,
    });
    if let Some(reason) = expected_denial {
        assert_eq!(feedback, format!("denied: tool `Bash` blocked by {reason}"));
        assert_eq!(denial, Some(("Bash", reason)));
        let recorded = events.iter().find_map(|envelope| match &envelope.event {
            Event::ToolCallRecorded { output_excerpt, .. } => Some(output_excerpt.as_str()),
            _ => None,
        });
        assert_eq!(
            recorded,
            Some(feedback),
            "the recording keeps the model's text"
        );
    } else {
        assert!(feedback.contains("exit_code: 0"), "{feedback}");
        assert_eq!(denial, None);
    }
}

#[tokio::test]
async fn mutations_denied_feeds_back_as_tool_result_and_loop_continues() {
    // Bounded effects via the feed-back mechanism. A denied mutation is *not*
    // a terminal error — the denial string reaches the next LLM turn as a
    // `ToolResult` and the model adapts. The loop only terminates on iteration
    // limit, budget, unknown tool, or a final text turn.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::Mutations, "mutation done"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("understood, I cannot mutate"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = false;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("policy denial must not terminate the loop — it feeds back to the model");

    assert!(
        out.content.contains("cannot mutate"),
        "final output should carry the model's acknowledgment: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let denied_event = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolDenied { .. }))
        .expect("ToolDenied must fire for a mutations denial");
    if let Event::ToolDenied {
        tool_name, reason, ..
    } = &denied_event.event
    {
        assert_eq!(tool_name, "EchoTool");
        assert!(
            reason.contains("allow_mutations=false"),
            "reason was: {reason}",
        );
    } else {
        panic!("unexpected event type");
    }
}

#[tokio::test]
async fn tool_denied_emits_declared_name_for_dotted_subagent() {
    // When a dotted declared name (`subagent.child`) is sanitized
    // to wire form (`subagent_child`) at the schema boundary, a policy denial
    // must still surface the declared form operators wrote in their pipeline.
    // Otherwise an event reader grepping for the tool name in their allowed_tools
    // cannot find the matching `ToolDenied` and the feed-back string back to
    // the model uses a name that does not appear anywhere in the
    // operator-authored config.
    use crate::test_support::agent::DottedMutationTool;

    let sink = Arc::new(InMemorySink::new());
    let dotted = Arc::new(DottedMutationTool);

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "subagent_child", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledging mutation denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![dotted]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.allow_mutations = false;
    req.allowed_tools = vec!["subagent.child".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("mutations denial must feed back, not terminate");

    let events = sink.snapshot();
    let denied = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolDenied { .. }))
        .expect("ToolDenied must fire for a dotted-name mutations denial");
    if let Event::ToolDenied {
        tool_name, reason, ..
    } = &denied.event
    {
        assert_eq!(
            tool_name, "subagent.child",
            "ToolDenied.tool_name must be the declared form, not the wire form `subagent_child`",
        );
        assert!(
            reason.contains("allow_mutations=false"),
            "denial reason must name the gate: {reason:?}",
        );
    } else {
        panic!("unexpected event type");
    }

    // The feed-back string back to the model must also use the declared form so
    // the model sees consistent naming with the `allowed_tools` the operator wrote.
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must fire for a denied dotted-name call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.starts_with("denied: tool `subagent.child`"),
            "feed-back string must use the declared form: {output_excerpt:?}",
        );
    }
}

#[tokio::test]
async fn network_denied_feeds_back_as_tool_result_and_loop_continues() {
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::Network, "net done"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("understood, I cannot reach network"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = false;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("network denial must feed back, not terminate");

    assert!(
        out.content.contains("cannot reach network"),
        "final output should carry the model's acknowledgment: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must fire for a denied network call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("allow_network=false"),
            "denial excerpt must name the gate: {output_excerpt:?}",
        );
    }
    let tool_denied = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolDenied { .. }))
        .expect("ToolDenied must fire for a network denial");
    if let Event::ToolDenied {
        tool_name, reason, ..
    } = &tool_denied.event
    {
        assert_eq!(tool_name, "EchoTool");
        assert!(
            reason.contains("allow_network=false"),
            "ToolDenied.reason must name the gate: {reason:?}",
        );
    }
}

#[tokio::test]
async fn domain_blocked_feeds_back_and_emits_tool_denied_event() {
    let sink = Arc::new(InMemorySink::new());
    let handler: Arc<dyn ToolHandler> = Arc::new(WebFetchHandler::default());

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response(
            "c1",
            "WebFetch",
            serde_json::json!({ "url": "https://evil.com/data" }),
        ),
        ScriptedTransport::text_response("acknowledging domain denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![handler]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = true;
    req.policy.blocked_domains = vec!["evil.com".into()];
    req.allowed_tools = vec!["WebFetch".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("domain denial must feed back, not terminate");
    assert!(
        out.content.contains("acknowledging domain denial"),
        "parent should continue after denial: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let tool_denied = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolDenied { .. }))
        .expect("ToolDenied must fire for a blocked domain");
    if let Event::ToolDenied { reason, .. } = &tool_denied.event {
        assert!(
            reason.contains("evil.com"),
            "reason should name the domain: {reason:?}",
        );
        assert!(
            reason.contains("blocked_domains"),
            "reason should name the gate: {reason:?}",
        );
    }

    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must still fire for a domain-blocked call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.starts_with("denied: tool `WebFetch`"),
            "denial string must route through the tool result: {output_excerpt:?}",
        );
    }
}

#[tokio::test]
async fn mutations_and_network_tool_denied_when_mutations_false() {
    // `MutationsAndNetwork` is the effect class for Bash and any tool that
    // both mutates state and opens network sockets. The gate must deny when
    // EITHER underlying flag is off — here `allow_mutations=false` blocks
    // even when network is allowed. Denial is non-terminal: the loop feeds
    // the denial string back as a `ToolResult` and the model continues.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(
        ToolEffect::MutationsAndNetwork,
        "should not run",
    ));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledged mutation denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = false;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["EchoTool".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("MutationsAndNetwork denial must feed back, not terminate");

    let events = sink.snapshot();
    let reason = events
        .iter()
        .find_map(|e| match &e.event {
            Event::ToolDenied { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .expect("ToolDenied must fire when mutations are disallowed");
    assert!(
        reason.contains("allow_mutations=false"),
        "reason must name the mutations gate: {reason:?}",
    );
}

#[tokio::test]
async fn mutations_and_network_tool_denied_when_network_false() {
    // Mirror of the prior test on the second underlying flag. With
    // `allow_mutations=true` and `allow_network=false`, the same combined
    // effect must still be denied — neither half can be satisfied alone.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(
        ToolEffect::MutationsAndNetwork,
        "should not run",
    ));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledged network denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = true;
    req.policy.allow_network = false;
    req.allowed_tools = vec!["EchoTool".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("MutationsAndNetwork denial must feed back, not terminate");

    let events = sink.snapshot();
    let reason = events
        .iter()
        .find_map(|e| match &e.event {
            Event::ToolDenied { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .expect("ToolDenied must fire when network is disallowed");
    assert!(
        reason.contains("allow_network=false"),
        "reason must name the network gate: {reason:?}",
    );
}

#[tokio::test]
async fn bash_with_allowed_domains_and_allow_network_is_permitted() {
    // `allowed_domains` is an HTTP-tool domain filter — it gates URL-bearing
    // `Network` effect tools, not the broader `MutationsAndNetwork` class
    // that covers Bash. A user who configures `allowed_domains` for
    // `WebFetch` while also enabling Bash must still be able to invoke
    // Bash; the `allow_network` flag is the kill-switch for shell network
    // access, not the domain allowlist. Verify Bash passes the gate when
    // both `allow_mutations` and `allow_network` are on, even with a
    // non-empty `allowed_domains`.
    use crate::tool::BashHandler;

    let sink = Arc::new(InMemorySink::new());
    let handler: Arc<dyn ToolHandler> = Arc::new(BashHandler::default());

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response(
            "c1",
            "Bash",
            serde_json::json!({ "command": "echo hello" }),
        ),
        ScriptedTransport::text_response("done"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![handler]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = true;
    req.policy.allow_network = true;
    req.policy.allowed_domains = vec!["example.com".into()];
    req.allowed_tools = vec!["Bash".into()];

    let out =
        agent.run("run_test", "n", req).await.result.expect(
            "Bash must be permitted when allow_network=true even if allowed_domains is set",
        );

    assert!(
        out.content.contains("done"),
        "loop must terminate on the final text response: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let denied = events.iter().find_map(|e| match &e.event {
        Event::ToolDenied { reason, .. } => Some(reason.clone()),
        _ => None,
    });
    assert!(
        denied.is_none(),
        "ToolDenied must NOT fire for Bash when allow_network=true: {denied:?}",
    );
    let output_excerpt = events
        .iter()
        .find_map(|e| match &e.event {
            Event::ToolCallRecorded { output_excerpt, .. } => Some(output_excerpt.clone()),
            _ => None,
        })
        .expect("ToolCallRecorded must fire for the permitted Bash call");
    assert!(
        output_excerpt.contains("hello"),
        "Bash must actually run, not just escape the gate: {output_excerpt:?}",
    );
}

#[tokio::test]
async fn mutations_and_network_tool_allowed_when_both_true() {
    // Positive control: when both underlying flags are on, the combined
    // effect must pass through to the handler and produce a real tool
    // result. The URL/domain gate runs for `MutationsAndNetwork` too, but
    // these arguments carry no URL, so no `ToolDenied` event must fire.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::MutationsAndNetwork, "ran ok"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("done"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool])
        .with_resolver(FixedResolver::public());

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = true;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("both flags on must allow the tool to execute");

    assert!(
        out.content.contains("done"),
        "loop must terminate on the final text response: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let denied = events.iter().find_map(|e| match &e.event {
        Event::ToolDenied { reason, .. } => Some(reason.clone()),
        _ => None,
    });
    assert!(
        denied.is_none(),
        "ToolDenied must NOT fire when both gates are open: {denied:?}",
    );
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must fire for an allowed call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("ran ok"),
            "recorded output must carry the handler's payload: {output_excerpt:?}",
        );
    }
}

fn network_agent(
    tool: Arc<dyn ToolHandler>,
    calls: Vec<serde_json::Value>,
    name: &str,
) -> (LoopAgent, Arc<InMemorySink>) {
    let sink = Arc::new(InMemorySink::new());
    let mut script: Vec<_> = calls
        .into_iter()
        .map(|args| ScriptedTransport::tool_call_response("c1", name, args))
        .collect();
    script.push(ScriptedTransport::text_response("done"));
    let agent = agent_with_tools(
        Arc::new(ScriptedTransport::new(script)),
        sink.clone(),
        vec![tool],
    )
    .with_resolver(FixedResolver::public());
    (agent, sink)
}

fn denial_reasons(sink: &InMemorySink) -> Vec<String> {
    sink.snapshot()
        .iter()
        .filter_map(|e| match &e.event {
            Event::ToolDenied { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum GateTool {
    WebFetch,
    NetworkEcho,
}

/// Domain lists the agent policy carries for one gate case.
struct Domains {
    allowed: &'static [&'static str],
    blocked: &'static [&'static str],
}

const NO_LISTS: Domains = Domains {
    allowed: &[],
    blocked: &[],
};
const BLOCK_EVIL: Domains = Domains {
    allowed: &[],
    blocked: &["evil.com"],
};
const ALLOW_TRUSTED: Domains = Domains {
    allowed: &["api.trusted.com"],
    blocked: &[],
};

/// `expect_denied_with`: `None` means no `ToolDenied` may fire; `Some` lists
/// substrings the denial reason must contain.
#[rstest]
#[case::allowed_domains_allowlist_denies_host_not_in_list(
    GateTool::WebFetch,
    "https://random.example/data",
    ALLOW_TRUSTED,
    Some(&["allowed_domains", "random.example"][..]),
)]
// Suffix matching: `evil.com` must deny `sub.evil.com`.
#[case::blocked_domains_matches_subdomain_by_suffix(
    GateTool::WebFetch,
    "https://sub.evil.com/data",
    BLOCK_EVIL,
    Some(&["sub.evil.com", "blocked_domains"][..]),
)]
// Suffix matching needs a `.` boundary, so a sibling name like `notevil.com` passes.
#[case::blocked_domains_does_not_match_unrelated_host_with_shared_suffix(
    GateTool::NetworkEcho,
    "https://notevil.com/data",
    Domains { allowed: &["notevil.com"], blocked: &["evil.com"] },
    None,
)]
#[case::blocked_domains_still_matches_exact_host(
    GateTool::WebFetch,
    "https://evil.com/data",
    BLOCK_EVIL,
    Some(&["evil.com", "blocked_domains"][..]),
)]
// An exact-match allowlist would force operators to enumerate every subdomain.
#[case::allowed_domains_matches_subdomain_by_suffix(
    GateTool::NetworkEcho,
    "https://sub.api.trusted.com/data",
    ALLOW_TRUSTED,
    None
)]
// Non-HTTP schemes are refused regardless of domain lists.
#[case::non_http_scheme_denied(
    GateTool::NetworkEcho,
    "file:///etc/passwd",
    NO_LISTS,
    Some(&["`file`"][..]),
)]
#[case::loopback_ip_denied(
    GateTool::NetworkEcho,
    "http://127.0.0.1/secret",
    NO_LISTS,
    Some(&["127.0.0.1"][..]),
)]
#[case::private_ip_denied(
    GateTool::NetworkEcho,
    "http://192.168.1.100/internal",
    NO_LISTS,
    Some(&["192.168.1.100"][..]),
)]
#[tokio::test]
async fn url_destination_gate(
    #[case] gate_tool: GateTool,
    #[case] url: &str,
    #[case] domains: Domains,
    #[case] expect_denied_with: Option<&[&str]>,
) {
    // `NetworkEcho` runs the gate on its `url` arg without touching the
    // network; the fixed resolver keeps DNS hermetic for every case.
    let (handler, name): (Arc<dyn ToolHandler>, &str) = match gate_tool {
        GateTool::WebFetch => (Arc::new(WebFetchHandler::default()), "WebFetch"),
        GateTool::NetworkEcho => (
            Arc::new(EchoTool::new(ToolEffect::Network, "ok")),
            "EchoTool",
        ),
    };
    let (agent, sink) = network_agent(handler, vec![serde_json::json!({ "url": url })], name);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = true;
    req.policy.allowed_domains = domains.allowed.iter().map(|d| (*d).into()).collect();
    req.policy.blocked_domains = domains.blocked.iter().map(|d| (*d).into()).collect();
    req.allowed_tools = vec![name.into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("a gate decision must feed back, not terminate");

    let reasons = denial_reasons(&sink);
    match expect_denied_with {
        None => assert!(
            reasons.is_empty(),
            "ToolDenied must NOT fire for {url}: {reasons:?}",
        ),
        Some(needles) => {
            let [reason] = reasons.as_slice() else {
                panic!("exactly one ToolDenied must fire for {url}: {reasons:?}");
            };
            for needle in needles {
                assert!(
                    reason.contains(needle),
                    "reason should contain {needle:?}: {reason:?}",
                );
            }
        },
    }
}

#[tokio::test]
async fn url_nested_in_arguments_is_gated() {
    let tool = Arc::new(EchoTool::new(ToolEffect::Network, "should not run"));
    let args = serde_json::json!({ "opts": { "dest": "HTTP://169.254.169.254/latest" } });
    let (agent, sink) = network_agent(tool, vec![args], "EchoTool");

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["EchoTool".into()];
    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("denial is non-terminal");

    let reasons = denial_reasons(&sink);
    assert!(
        reasons.iter().any(|r| r.contains("169.254.169.254")),
        "nested metadata URL must be denied: {reasons:?}",
    );
}

#[tokio::test]
async fn subagent_prompt_that_looks_like_a_url_is_not_gated() {
    let tool = Arc::new(EchoTool {
        effect: ToolEffect::Network,
        output: "child ran",
        name: "subagent.net",
    });
    let args = serde_json::json!({ "prompt": "http://127.0.0.1/summarise-this" });
    let (agent, sink) = network_agent(tool, vec![args], "subagent_net");

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["subagent.net".into()];
    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("prompt is not a destination");

    assert!(
        denial_reasons(&sink).is_empty(),
        "prompt text must not be gated"
    );
}

#[tokio::test]
async fn agent_domain_lists_reach_the_handler() {
    use crate::error::ToolError;
    use crate::tool::ToolInvocation;
    use std::sync::Mutex;

    type Seen = (Vec<String>, Vec<String>);
    struct DomainSpy(Mutex<Option<Seen>>);

    #[async_trait::async_trait]
    impl ToolHandler for DomainSpy {
        fn name(&self) -> &str {
            "Spy"
        }
        fn description(&self) -> &str {
            "records the domain lists it was invoked with"
        }
        fn schema(&self) -> serde_json::Value {
            serde_json::json!({})
        }
        fn effect(&self) -> ToolEffect {
            ToolEffect::ReadOnly
        }
        async fn invoke(
            &self,
            inv: ToolInvocation<'_>,
            _args: serde_json::Value,
        ) -> Result<String, ToolError> {
            *self.0.lock().expect("spy lock") =
                Some((inv.domains.allowed.to_vec(), inv.domains.blocked.to_vec()));
            Ok("ok".into())
        }
    }

    let spy = Arc::new(DomainSpy(Mutex::new(None)));
    let (agent, _sink) = network_agent(spy.clone(), vec![serde_json::json!({})], "Spy");
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allowed_domains = vec!["good.test".into()];
    req.policy.blocked_domains = vec!["evil.test".into()];
    req.allowed_tools = vec!["Spy".into()];
    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    let seen = spy.0.lock().expect("spy lock").clone();
    assert_eq!(
        seen,
        Some((vec!["good.test".to_string()], vec!["evil.test".to_string()]))
    );
}

// U11 grouped repair 1 test region
// BEGIN U11 custom descriptor API
mod u11_custom_descriptors {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use rstest::rstest;
    use serde_json::{Value, json};

    use crate::agent::Agent;
    use crate::error::{AgentError, ToolError};
    use crate::events::{Event, InMemorySink, ToolDenialCode};
    use crate::llm::OrnoChatMessage;
    use crate::pipeline::{PipelineSpec, Root, ValidationOptions};
    use crate::test_support::agent::{
        RecordingScriptedTransport, agent_with_tools, request, text_response, tool_calls_response,
    };
    use crate::tool::{ToolEffect, ToolEffects, ToolHandler, ToolInvocation};

    struct Probe {
        name: &'static str,
        caps: u8,
        jailed: bool,
    }

    #[async_trait]
    impl ToolHandler for Probe {
        fn name(&self) -> &'static str {
            self.name
        }

        fn description(&self) -> &'static str {
            "Checks a synthetic fixture."
        }

        fn schema(&self) -> Value {
            json!({"type":"object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::ReadOnly
        }

        fn effects(&self) -> ToolEffects {
            ToolEffects {
                mutations: self.caps & 1 != 0,
                network: self.caps & 2 != 0,
                context_self: self.caps & 4 != 0,
            }
        }

        fn requires_jail(&self) -> bool {
            self.jailed
        }

        async fn invoke(
            &self,
            _inv: ToolInvocation<'_>,
            _args: Value,
        ) -> Result<String, ToolError> {
            Ok("probe ran".into())
        }
    }

    fn plan(tool: &str, grants: u8) -> Value {
        json!({
            "budget":{"max_agent_calls":1,"timeout_secs":10},
            "agents":{"a":{
                "provider":"openai","model":"fixture","allowed_tools":[tool],
                "policy":{
                    "max_iterations":3,"max_total_tokens":1000,"max_tool_calls":2,
                    "max_subagent_depth":0,"allow_mutations":grants & 1 != 0,
                    "allow_network":grants & 2 != 0,"allow_context_writes":grants & 4 != 0
                }
            }}
        })
    }

    fn registered(tool: &Probe) -> ValidationOptions {
        ValidationOptions::default().with_tool(tool.descriptor())
    }

    fn assert_effect_outcome(
        sink: &InMemorySink,
        transcript: &[OrnoChatMessage],
        probe: &Probe,
        missing_flag: Option<&str>,
    ) {
        let denials: Vec<_> = sink
            .snapshot()
            .into_iter()
            .filter_map(|env| match env.event {
                Event::ToolDenied {
                    tool_name,
                    reason,
                    reason_code,
                    ..
                } => {
                    assert_eq!(tool_name, probe.name());
                    assert_eq!(reason_code, ToolDenialCode::EffectDisallowed);
                    Some(reason)
                },
                _ => None,
            })
            .collect();
        let saw_output = transcript.iter().any(|msg| {
            matches!(
                msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                    if call_id == "fixture" && content == "probe ran"
            )
        });
        if let Some(flag) = missing_flag {
            let [reason] = denials.as_slice() else {
                panic!("expected one denial: {denials:?}")
            };
            assert!(reason.contains(flag), "{reason}");
            assert!(!saw_output);
        } else {
            assert!(denials.is_empty());
            assert!(saw_output);
        }
    }

    #[rstest]
    #[case::none(0)]
    #[case::mutation(1)]
    #[case::network(2)]
    #[case::mutation_and_network(3)]
    #[case::context(4)]
    #[case::mutation_and_context(5)]
    #[case::network_and_context(6)]
    #[case::all(7)]
    #[tokio::test]
    async fn each_effect_is_required_by_static_validation_and_live_dispatch(#[case] caps: u8) {
        let probe = Arc::new(Probe {
            name: "inspect.fixture",
            caps,
            jailed: false,
        });
        let options = registered(&probe);
        for (grants, missing_flag) in std::iter::once((caps, None)).chain(
            [
                (1, "allow_mutations"),
                (2, "allow_network"),
                (4, "allow_context_writes"),
            ]
            .into_iter()
            .filter(|(bit, _)| caps & bit != 0)
            .map(|(bit, flag)| (caps & !bit, Some(flag))),
        ) {
            let value = plan(probe.name(), grants);
            let validated = PipelineSpec::from_plan_value_with(value, &[], &options);
            if let Some(flag) = missing_flag {
                let error = validated
                    .expect_err("the required capability is disabled")
                    .to_string();
                assert!(
                    error.contains(probe.name()) && error.contains(flag),
                    "{error}"
                );
            } else {
                validated.expect("exactly the required grants are sufficient");
            }
            let mut req = request();
            req.policy.allow_mutations = grants & 1 != 0;
            req.policy.allow_network = grants & 2 != 0;
            req.policy.allow_context_writes = grants & 4 != 0;

            let (run, sink, transport) = dispatch_descriptor(probe.clone(), json!({}), req).await;

            assert_eq!(
                run.result.expect("non-terminal effect gate").content,
                "done"
            );
            assert_eq!(transport.tools_seen()[0], ["inspect_fixture"]);
            assert_effect_outcome(&sink, &run.transcript, &probe, missing_flag);
        }
    }

    #[rstest]
    #[case::no_roots(false)]
    #[case::rooted(true)]
    #[tokio::test]
    async fn registered_jail_requirement_matches_static_and_live_policy(#[case] rooted: bool) {
        let probe = Arc::new(Probe {
            name: "inspect.fixture",
            caps: 0,
            jailed: true,
        });
        let options = registered(&probe);
        let temp = tempfile::tempdir().expect("temporary root");
        let mut value = plan(probe.name(), 0);
        let mut req = request();
        req.allowed_tools = vec![probe.name().into()];
        if rooted {
            value["agents"]["a"]["policy"]["roots"] = json!([temp.path()]);
            req.policy.roots = vec![Root::rw(temp.path())];
        }
        let validated = PipelineSpec::from_plan_value_with(value, &[], &options);
        let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response("done")]));
        let agent = agent_with_tools(
            transport.clone(),
            Arc::new(InMemorySink::new()),
            vec![probe],
        );
        let run = agent.run("run_test", "n", req).await;
        if rooted {
            validated.expect("a root satisfies the registered descriptor");
            assert_eq!(run.result.expect("rooted run").content, "done");
            assert_eq!(transport.tools_seen()[0], ["inspect_fixture"]);
        } else {
            let err = validated
                .expect_err("the custom tool needs roots")
                .to_string();
            assert!(
                err.contains("roots") && err.contains("inspect.fixture"),
                "{err}"
            );
            assert!(
                matches!(run.result, Err(AgentError::InvalidPolicy(msg)) if msg.contains("roots"))
            );
            assert!(transport.prompts_seen().is_empty());
        }
    }

    #[test]
    fn respond_is_only_reserved_for_agents_with_an_output_schema() {
        let probe = Probe {
            name: "Respond",
            caps: 0,
            jailed: false,
        };
        let options = registered(&probe);
        let mut value = plan(probe.name(), 0);
        PipelineSpec::from_plan_value_with(value.clone(), &[], &options)
            .expect("a normal agent may declare its own Respond");
        value["agents"]["a"]["output_schema"] = json!({"type":"object"});
        let err = PipelineSpec::from_plan_value_with(value, &[], &options)
            .expect_err("structured output reserves Respond")
            .to_string();
        assert!(
            err.contains("Respond") && err.contains("output_schema"),
            "{err}"
        );
    }
    #[derive(Default)]
    struct ArgumentProbe {
        pointers: bool,
        target_paths: bool,
        network: bool,
        seen: Mutex<Vec<Value>>,
    }

    #[async_trait]
    impl ToolHandler for ArgumentProbe {
        fn name(&self) -> &'static str {
            "fixture_arguments"
        }

        fn description(&self) -> &'static str {
            "Echoes synthetic arguments."
        }

        fn schema(&self) -> Value {
            json!({"type":"object"})
        }

        fn effect(&self) -> ToolEffect {
            if self.network {
                ToolEffect::Network
            } else {
                ToolEffect::ReadOnly
            }
        }

        fn protected_argument_pointers(&self, args: &Value) -> Vec<String> {
            if self.pointers && args.pointer("/batch/0/slot~1name").is_some() {
                vec!["/batch/0/slot~1name".into()]
            } else {
                Vec::new()
            }
        }

        fn protect_target_paths(&self) -> bool {
            self.target_paths
        }

        fn gate_network_arguments(&self) -> bool {
            false
        }

        async fn invoke(&self, _inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
            let feedback = args.to_string();
            self.seen.lock().unwrap().push(args);
            Ok(feedback)
        }
    }

    async fn dispatch_descriptor(
        handler: Arc<dyn ToolHandler>,
        args: Value,
        mut req: crate::agent::AgentRequest,
    ) -> (
        crate::agent::AgentRun,
        Arc<InMemorySink>,
        Arc<RecordingScriptedTransport>,
    ) {
        use crate::test_support::agent::FixedResolver;

        req.allowed_tools = vec![handler.name().to_owned()];
        let wire = crate::agent::loop_agent::wire_name(handler.name());
        let transport = Arc::new(RecordingScriptedTransport::new(vec![
            tool_calls_response(&[("fixture", &wire, args)]),
            text_response("done"),
        ]));
        let sink = Arc::new(InMemorySink::new());
        let agent = agent_with_tools(transport.clone(), sink.clone(), vec![handler])
            .with_resolver(FixedResolver::public());
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        let run = agent.run("run_test", "n", req).await;
        (run, sink, transport)
    }

    #[derive(Clone, Copy)]
    enum Field {
        Pointer,
        Path,
        Note,
    }

    impl Field {
        fn value_mut(self, args: &mut Value) -> &mut Value {
            match self {
                Self::Pointer => &mut args["batch"][0]["slot/name"],
                Self::Path => &mut args["batch"][0]["path"],
                Self::Note => &mut args["note"],
            }
        }
    }

    #[derive(Clone, Copy)]
    enum Protection {
        Neither,
        Pointer,
        Path,
    }

    #[rstest]
    #[case::redacts_open_pointer(Field::Pointer, Protection::Neither)]
    #[case::blocks_protected_pointer(Field::Pointer, Protection::Pointer)]
    #[case::redacts_open_path(Field::Path, Protection::Neither)]
    #[case::blocks_protected_target_path(Field::Path, Protection::Path)]
    #[case::redacts_note_without_protection(Field::Note, Protection::Neither)]
    #[case::redacts_note_with_pointer_protection(Field::Note, Protection::Pointer)]
    #[case::redacts_note_with_path_protection(Field::Note, Protection::Path)]
    #[tokio::test]
    async fn custom_argument_privacy_follows_the_handler(
        #[case] field: Field,
        #[case] protection: Protection,
    ) {
        use crate::middleware::privacy::{BlockReason, Disposition};
        use crate::test_support::agent::{SYNTHETIC_EMAIL, email_rule, resolved_pii};

        let handler = Arc::new(ArgumentProbe {
            pointers: matches!(protection, Protection::Pointer),
            target_paths: matches!(protection, Protection::Path),
            ..ArgumentProbe::default()
        });
        let protected = matches!(
            (field, protection),
            (Field::Pointer, Protection::Pointer) | (Field::Path, Protection::Path)
        );
        let mut req = request();
        req.middleware = resolved_pii(&[email_rule()]);
        let mut sensitive = json!({"batch":[{"slot/name":"public-id","path":"fixtures/public"}]});
        *field.value_mut(&mut sensitive) = json!(SYNTHETIC_EMAIL);
        let (run, _, transport) =
            dispatch_descriptor(handler.clone(), sensitive.clone(), req).await;
        let requests = transport.messages_seen();

        let seen = handler.seen.lock().unwrap();
        if protected {
            assert!(
                matches!(run.result, Err(AgentError::PrivacyBlocked { ref decision })
                    if decision.disposition == Disposition::Blocked(BlockReason::Identity)),
                "{:?}",
                run.result
            );
            assert_eq!(requests.len(), 1);
            assert!(seen.is_empty());
        } else {
            assert_eq!(
                run.result.expect("redacted arguments dispatch").content,
                "done"
            );
            *field.value_mut(&mut sensitive) = json!("[REDACTED:EMAIL]");
            assert_eq!(reply_text(&requests[1]), sensitive.to_string());
            assert_eq!(*seen, [sensitive]);
        }
    }

    #[rstest]
    #[case::default_gate_allows_listed_host(true, "allowed.test", None)]
    #[case::default_gate_denies_unlisted_host(
        true,
        "scoped.test",
        Some(ToolDenialCode::DomainNotAllowed)
    )]
    #[case::disabled_gate_preserves_url_text(false, "scoped.test", None)]
    #[tokio::test]
    async fn custom_network_argument_gate_defaults_to_the_network_effect(
        #[case] gate: bool,
        #[case] host: &str,
        #[case] denial: Option<ToolDenialCode>,
    ) {
        let handler: Arc<dyn ToolHandler> = if gate {
            Arc::new(Probe {
                name: "inspect.fixture",
                caps: 2,
                jailed: false,
            })
        } else {
            Arc::new(ArgumentProbe {
                network: true,
                ..ArgumentProbe::default()
            })
        };
        let options = ValidationOptions::default().with_tool(handler.descriptor());
        PipelineSpec::from_plan_value_with(plan(handler.name(), 2), &[], &options)
            .expect("network effects are permitted");
        let error = PipelineSpec::from_plan_value_with(plan(handler.name(), 0), &[], &options)
            .expect_err("opting out of the URL gate does not waive network effects");
        assert!(error.to_string().contains("allow_network"));

        let args = json!({"batch":[{"url":format!("https://{host}/fixture")}]});
        let mut req = request();
        req.policy.allow_network = true;
        req.policy.allowed_domains = vec!["allowed.test".into()];
        let (run, sink, transport) = dispatch_descriptor(handler.clone(), args.clone(), req).await;
        let requests = transport.messages_seen();

        assert_eq!(run.result.expect("the loop finishes").content, "done");
        let denials = sink
            .snapshot()
            .into_iter()
            .filter_map(|env| match env.event {
                Event::ToolDenied {
                    tool_name,
                    reason_code,
                    terminal,
                    ..
                } => {
                    assert_eq!(tool_name, handler.name());
                    assert!(!terminal);
                    Some(reason_code)
                },
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(denials, denial.into_iter().collect::<Vec<_>>());
        let feedback = reply_text(&requests[1]);
        if denial.is_some() {
            assert!(feedback.contains("allowed_domains"), "{feedback}");
        } else if gate {
            assert_eq!(feedback, "probe ran");
        } else {
            assert_eq!(feedback, args.to_string());
        }
    }

    struct Reply {
        content: String,
        structured: bool,
        verbatim: bool,
    }

    #[async_trait]
    impl ToolHandler for Reply {
        fn name(&self) -> &'static str {
            "fixture_reply"
        }

        fn description(&self) -> &'static str {
            "Produces synthetic tool feedback."
        }

        fn schema(&self) -> Value {
            json!({"type":"object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::ReadOnly
        }

        fn structured_output(&self) -> bool {
            self.structured
        }

        fn skip_output_compression(&self) -> bool {
            self.verbatim
        }

        async fn invoke(
            &self,
            _inv: ToolInvocation<'_>,
            _args: Value,
        ) -> Result<String, ToolError> {
            Ok(self.content.clone())
        }
    }

    async fn dispatch_reply(
        reply: Reply,
        cap: usize,
        middleware: Arc<crate::middleware::ResolvedMiddleware>,
    ) -> (crate::agent::AgentRun, Vec<Vec<OrnoChatMessage>>) {
        let mut req = request();
        req.policy.max_tool_output_bytes = Some(cap);
        req.middleware = middleware;
        let (run, _, transport) = dispatch_descriptor(Arc::new(reply), json!({}), req).await;
        (run, transport.messages_seen())
    }

    fn reply_text(messages: &[OrnoChatMessage]) -> &str {
        messages
            .iter()
            .find_map(|message| match message {
                OrnoChatMessage::ToolResult {
                    call_id, content, ..
                } if call_id == "fixture" => Some(content.as_str()),
                _ => None,
            })
            .expect("tool feedback reaches the next request")
    }

    #[rstest]
    #[case::default_text_is_bounded(false, 64)]
    #[case::structured_document_over_the_cap(true, 64)]
    #[case::structured_document_fits(true, 512)]
    #[tokio::test]
    async fn structured_cap_protects_json_while_default_text_can_be_truncated(
        #[case] structured: bool,
        #[case] cap: usize,
    ) {
        use crate::test_support::agent::{SYNTHETIC_EMAIL, email_rule, resolved_pii};

        let document = json!({"label":"x".repeat(160),"owner":SYNTHETIC_EMAIL});
        let (run, requests) = dispatch_reply(
            Reply {
                content: document.to_string(),
                structured,
                verbatim: false,
            },
            cap,
            resolved_pii(&[email_rule()]),
        )
        .await;

        if structured && cap < document.to_string().len() {
            assert!(
                matches!(run.result, Err(AgentError::PrivacyBlocked { .. })),
                "{:?}",
                run.result
            );
            assert_eq!(requests.len(), 1);
        } else {
            assert_eq!(run.result.expect("tool feedback is sent").content, "done");
            let feedback = reply_text(&requests[1]);
            assert!(feedback.len() <= cap);
            assert!(!feedback.contains(SYNTHETIC_EMAIL));
            if structured {
                assert_eq!(
                    serde_json::from_str::<Value>(feedback).expect("whole JSON document"),
                    json!({"label":"x".repeat(160),"owner":"[REDACTED:EMAIL]"})
                );
            } else {
                assert!(feedback.starts_with(r#"{"label":"xxx"#));
                assert!(feedback.ends_with('…'), "{feedback}");
            }
        }
    }

    #[rstest]
    #[case::eligible(false, 2048)]
    #[case::verbatim(true, 2048)]
    #[case::verbatim_still_capped(true, 160)]
    #[tokio::test]
    async fn compression_exemption_follows_the_handler_without_waiving_the_cap(
        #[case] verbatim: bool,
        #[case] cap: usize,
    ) {
        use crate::middleware::{ResolvedMiddleware, compress::CompressionSettings};

        let log = "INFO production scheduler checked worker availability\n".repeat(14);
        let (run, requests) = dispatch_reply(
            Reply {
                content: log.clone(),
                structured: false,
                verbatim,
            },
            cap,
            Arc::new(ResolvedMiddleware {
                compression: Some(CompressionSettings {}),
                ..ResolvedMiddleware::default()
            }),
        )
        .await;

        assert_eq!(run.result.expect("tool feedback is sent").content, "done");
        let feedback = reply_text(&requests[1]);
        assert!(feedback.len() <= cap);
        if verbatim && log.len() <= cap {
            assert_eq!(feedback, log);
        } else if verbatim {
            assert!(
                log.starts_with(feedback.trim_end_matches('…')),
                "{feedback}"
            );
            assert!(feedback.ends_with('…'), "{feedback}");
        } else {
            assert!(
                feedback.contains("[orno: omitted 13 identical lines]"),
                "{feedback}"
            );
            assert_eq!(reply_text(&run.transcript), log);
        }
    }

    #[tokio::test]
    async fn verbatim_feedback_is_redacted_before_reaching_the_provider() {
        use crate::middleware::{ResolvedMiddleware, compress::CompressionSettings};
        use crate::test_support::agent::{SYNTHETIC_EMAIL, email_rule, resolved_pii};

        let mut entries = vec![SYNTHETIC_EMAIL];
        entries.extend(["scheduler checked worker availability"; 14]);
        let content = json!(entries).to_string();
        let protected = content.replace(SYNTHETIC_EMAIL, "[REDACTED:EMAIL]");
        let middleware = Arc::new(ResolvedMiddleware {
            compression: Some(CompressionSettings {}),
            ..Arc::unwrap_or_clone(resolved_pii(&[email_rule()]))
        });

        for cap in [2048, 160] {
            let (run, requests) = dispatch_reply(
                Reply {
                    content: content.clone(),
                    structured: false,
                    verbatim: true,
                },
                cap,
                middleware.clone(),
            )
            .await;

            assert_eq!(run.result.expect("tool feedback is sent").content, "done");
            let feedback = reply_text(&requests[1]);
            assert!(
                feedback.starts_with(r#"["[REDACTED:EMAIL]","#),
                "{feedback}"
            );
            assert!(!feedback.contains(SYNTHETIC_EMAIL));
            if protected.len() <= cap {
                assert_eq!(feedback, protected);
            } else {
                assert_eq!(feedback.len(), cap);
                let prefix = feedback.strip_suffix('…').expect("text was truncated");
                assert!(protected.starts_with(prefix), "{feedback}");
            }
        }
    }
}
// END U11 custom descriptor API
// End U11 grouped repair 1 test region

#[cfg(all(feature = "mcp", unix))]
#[tokio::test]
async fn repair2_wildcard_discovery_rejects_a_duplicate_live_registration() {
    use std::collections::BTreeMap;

    use super::subagent::child_agent_config;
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
