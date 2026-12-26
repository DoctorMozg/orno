//! Effect gates next to projections and privacy rules.

use super::*;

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
