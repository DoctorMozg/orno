use crate::agent::Agent;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::AgentError;
use crate::events::{Event, InMemorySink, Redactor};
use crate::llm::{DummyTransport, dummy::ScriptedTransport};
use crate::pipeline::Root;
use crate::test_support::agent::{DottedEchoTool, EchoTool, request};
use crate::tool::ToolEffect;
use std::sync::Arc;

#[tokio::test]
async fn unknown_tool_in_allowed_list_is_rejected_before_any_call() {
    // `run` cross-checks `allowed_tools` against registered handlers at the
    // top of `run`. A name absent from the handler set is a configuration
    // error, `UnregisteredTool`, raised before the LLM is even contacted.
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(Arc::new(DummyTransport), sink);
    let mut req = request();
    req.allowed_tools = vec!["UnregisteredTool".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("unknown tool must be rejected");
    match err {
        AgentError::UnregisteredTool { name } => assert_eq!(name, "UnregisteredTool"),
        other => panic!("expected UnregisteredTool, got {other:?}"),
    }
}

#[tokio::test]
async fn model_calling_unknown_tool_terminates_with_unknown_tool_called() {
    // Bounded tool surface. A tool-call turn naming a handler the agent was
    // never given must terminate with `UnknownToolCalled` — not silently drop,
    // not retry, not ask the model to pick again.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"));

    let transport = ScriptedTransport::new(vec![ScriptedTransport::tool_call_response(
        "c1",
        "HackerTool",
        serde_json::json!({}),
    )]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.allowed_tools = vec!["EchoTool".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("calling unknown tool must terminate");
    match err {
        AgentError::UnknownToolCalled { name } => assert_eq!(name, "HackerTool"),
        other => panic!("expected UnknownToolCalled, got {other:?}"),
    }
}

#[tokio::test]
async fn tool_dispatch_success_feeds_result_to_next_llm_turn() {
    // Happy-path companion to the strictness tests: model calls a tool, the
    // result reaches the next LLM turn, the model emits a text response, and
    // the loop exits with `finish_reason: stop`.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "file contents here"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("I read the file successfully"),
    ]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("tool dispatch succeeds");
    assert!(
        out.content.contains("successfully"),
        "model's final response should be the text turn: {:?}",
        out.content,
    );
    assert_eq!(
        out.finish_reason.as_deref(),
        Some("stop"),
        "finish_reason should be stop for a completed text turn",
    );
}

#[tokio::test]
async fn dotted_tool_name_translates_to_underscore_on_wire_and_back() {
    // The LLM sees `subagent_child` (underscore) because providers reject dots
    // in function names; when the model's tool call comes back with that wire
    // form, the loop must reverse the translation and dispatch to the
    // `subagent.child` handler.
    let sink = Arc::new(InMemorySink::new());
    let dotted = Arc::new(DottedEchoTool);

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "subagent_child", serde_json::json!({})),
        ScriptedTransport::text_response("done"),
    ]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![dotted],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    // Raise the subagent-depth budget so the gate does NOT fire —
    // this test is about name translation, not about the gate.
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("dotted-name dispatch should succeed after wire translation");
    assert!(out.content.contains("done"));

    // The dotted handler's canned output ("dotted ok") must reach the next LLM
    // turn as the tool result — only possible if the wire-form tool call
    // resolved to the dotted handler.
    let events = sink.snapshot();
    let tool_call = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must fire");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &tool_call.event {
        assert!(
            output_excerpt.contains("dotted ok"),
            "handler output must be the dotted echo's fixed string: {output_excerpt:?}",
        );
    }
}

#[tokio::test]
async fn set_state_call_surfaces_in_agent_output_state() {
    // End-to-end check: a `ContextSelf` tool that writes through the per-call
    // `state_handle` must appear in the returned `AgentOutput.state`. The flag
    // is on, the handler is the real `SetStateHandler`, and the transport
    // scripts one SetState call followed by a text turn so the loop exits on
    // iteration two with the buffer populated.
    use crate::tool::SetStateHandler;

    let sink = Arc::new(InMemorySink::new());
    let redactor = Arc::new(Redactor::default());
    let state_tool = Arc::new(SetStateHandler::new(redactor.clone(), 2048));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response(
            "c1",
            "SetState",
            serde_json::json!({ "key": "plan", "value": { "status": "ready" } }),
        ),
        ScriptedTransport::text_response("wrote plan"),
    ]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor,
        body_excerpt_max_bytes: 2048,
        tools: vec![state_tool],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_context_writes = true;
    req.allowed_tools = vec!["SetState".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("SetState dispatch succeeds");

    let state = out
        .state
        .expect("state must be present after a SetState call");
    assert_eq!(state["plan"]["status"], "ready");
}

#[tokio::test]
async fn colliding_wire_names_are_invalid_policy() {
    // `a.b` and `a_b` both reach the model as `a_b`, so a call to it could
    // dispatch to either handler; the request must be rejected up front.
    let tool = |name| {
        Arc::new(EchoTool {
            name,
            ..EchoTool::new(ToolEffect::ReadOnly, "ok")
        })
    };
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(ScriptedTransport::new(vec![
            ScriptedTransport::text_response("done"),
        ])),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool("a.b"), tool("a_b")],
    });
    let mut req = request();
    req.allowed_tools = vec!["a.b".into(), "a_b".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("two allowed tools sharing a wire name must be rejected");
    match err {
        AgentError::InvalidPolicy(msg) => assert!(msg.contains("a_b"), "{msg}"),
        other => panic!("expected InvalidPolicy, got {other:?}"),
    }
}

fn search_agent(transport: ScriptedTransport) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![
            Arc::new(crate::tool::ReadHandler),
            Arc::new(crate::tool::GrepHandler),
            Arc::new(crate::tool::GlobHandler),
        ],
    })
}

#[rstest::rstest]
#[case::grep("Grep")]
#[case::glob("Glob")]
#[tokio::test]
async fn search_tools_without_roots_fail_with_invalid_policy(#[case] tool: &str) {
    let agent = search_agent(ScriptedTransport::new(vec![]));
    let mut req = request();
    req.allowed_tools = vec![tool.into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("search tools need a jail");
    match err {
        AgentError::InvalidPolicy(msg) => assert!(msg.contains("roots"), "{msg}"),
        other => panic!("expected InvalidPolicy, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::grep("Grep", serde_json::json!({"pattern": "x"}))]
#[case::glob("Glob", serde_json::json!({"pattern": "*"}))]
#[tokio::test]
async fn search_tool_outside_allowed_tools_is_unknown_tool_called(
    #[case] tool: &str,
    #[case] args: serde_json::Value,
) {
    let root = tempfile::TempDir::new().unwrap();
    let agent = search_agent(ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", tool, args),
    ]));
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 5;
    req.policy.roots = vec![Root::rw(root.path())];
    req.allowed_tools = vec!["Read".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("unlisted search tool must terminate");
    match err {
        AgentError::UnknownToolCalled { name } => assert_eq!(name, tool),
        other => panic!("expected UnknownToolCalled, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::grep("Grep", serde_json::json!({"pattern": "needle"}))]
#[case::glob("Glob", serde_json::json!({"pattern": "*.txt"}))]
#[tokio::test]
async fn search_tools_run_under_a_read_only_policy(
    #[case] tool: &str,
    #[case] args: serde_json::Value,
) {
    let root = tempfile::TempDir::new().unwrap();
    std::fs::write(root.path().join("a.txt"), "needle\n").unwrap();
    let agent = search_agent(ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", tool, args),
        ScriptedTransport::text_response("found it"),
    ]));
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 5;
    req.policy.roots = vec![Root::rw(root.path())];
    req.allowed_tools = vec![tool.into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("ReadOnly tool needs no effect flags");
    assert_eq!(out.content, "found it");
}

#[rstest::rstest]
#[case::duplicate_list_entries(false, true)]
#[case::duplicate_handlers(true, false)]
#[case::reserved_respond(false, false)]
#[tokio::test]
async fn u11_tool_collisions_are_rejected_before_a_provider_request(
    #[case] duplicate_handlers: bool,
    #[case] duplicate_list_entries: bool,
) {
    use crate::test_support::agent::{RecordingScriptedTransport, agent_with_tools, text_response};

    let reserved = !duplicate_handlers && !duplicate_list_entries;
    let name = if reserved { "Respond" } else { "EchoTool" };
    let tool = || {
        Arc::new(EchoTool {
            name,
            ..EchoTool::new(ToolEffect::ReadOnly, "ok")
        }) as Arc<dyn crate::tool::ToolHandler>
    };
    let mut tools = vec![tool()];
    if duplicate_handlers {
        tools.push(tool());
    }
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response("done")]));
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.allowed_tools = vec![name.into()];
    if duplicate_list_entries {
        req.allowed_tools.push(name.into());
    }
    if reserved {
        req.output_schema = Some(serde_json::json!({"type":"object"}));
    }

    let run = agent.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(ref reason)) if reason.contains(name)),
        "{:?}",
        run.result
    );
    assert!(transport.prompts_seen().is_empty());
}

#[tokio::test]
async fn u11_respond_name_is_available_without_an_output_schema() {
    use crate::llm::OrnoChatMessage;
    use crate::test_support::agent::{
        RecordingScriptedTransport, agent_with_tools, text_response, tool_calls_response,
    };
    use serde_json::json;

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Respond", json!({}))]),
        text_response("done"),
    ]));
    let tool = Arc::new(EchoTool {
        name: "Respond",
        ..EchoTool::new(ToolEffect::ReadOnly, "custom response")
    });
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), vec![tool]);
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.allowed_tools = vec!["Respond".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("plain turn succeeds");

    assert!(transport.messages_seen()[1].iter().any(|msg| matches!(
        msg, OrnoChatMessage::ToolResult { call_id, content, .. }
            if call_id == "c1" && content == "custom response"
    )));
}

// U11 grouped repair 1 test region
#[rstest::rstest]
#[case::delegate("subagent.child")]
#[case::command("cmd.local")]
#[case::callback("callback.local")]
#[tokio::test]
async fn repair_u11_generated_and_custom_registrations_collide(#[case] name: &'static str) {
    use super::subagent::{agent_with_subagents, child_agent_config};
    use crate::node::ShellExecutor;
    use crate::pipeline::{PipelineSpec, ValidationOptions};
    use crate::test_support::agent::{RecordingScriptedTransport, agent_with_tools, text_response};
    use crate::tool::{CallbackHub, CallbackToolHandler, CommandToolHandler, ToolHandler};
    use serde_json::json;

    let custom: Arc<dyn ToolHandler> = Arc::new(EchoTool {
        name,
        ..EchoTool::new(ToolEffect::ReadOnly, "custom handler")
    });
    let mut root = child_agent_config();
    root.allowed_tools = vec![name.into()];
    root.policy.max_subagent_depth = 1;
    root.policy.max_tool_calls = 1;
    root.policy.allow_mutations = true;
    let plan = json!({
        "budget": {"max_agent_calls": 2, "timeout_secs": 10},
        "agents": {"root": root, "child": child_agent_config()},
        "commands": {"local": {
            "argv": ["unused"], "tool": {"description": "fixture", "effect": "mutations"}
        }},
        "callback_tools": {"local": {
            "description": "fixture", "input_schema": {"type": "object"}, "effect": "read_only"
        }}
    });
    let validated = PipelineSpec::from_plan_value(plan.clone(), &[])
        .expect("valid generated handlers without the custom registration");
    let result = PipelineSpec::from_plan_value_with(
        plan,
        &[],
        &ValidationOptions::default().with_tool(custom.descriptor()),
    );

    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response("done")]));
    let sink = Arc::new(InMemorySink::new());
    let mut req = request();
    req.policy = validated.agents["root"].policy.clone();
    req.allowed_tools = validated.agents["root"].allowed_tools.clone();
    let live = if name == "subagent.child" {
        agent_with_subagents(
            transport.clone(),
            sink,
            vec![("child", validated.agents["child"].clone())],
            vec![custom],
        )
    } else {
        let generated: Arc<dyn ToolHandler> = if name == "cmd.local" {
            Arc::new(
                CommandToolHandler::new(
                    "local",
                    &validated.commands["local"],
                    ShellExecutor::default(),
                )
                .expect("command declaration is valid")
                .expect("command is offered as a tool"),
            )
        } else {
            let (hub, _requests) = CallbackHub::new();
            Arc::new(CallbackToolHandler::new(
                "local",
                &validated.callback_tools["local"],
                hub,
            ))
        };
        Arc::new(agent_with_tools(
            transport.clone(),
            sink,
            vec![custom, generated],
        ))
    };

    let run = live.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(ref reason)) if reason.contains(name)),
        "{:?}",
        run.result
    );
    assert!(transport.prompts_seen().is_empty());
    let err = result.expect_err("plan validation must reject the same duplicate registration");
    assert!(err.to_string().contains(name), "{err}");
}

#[tokio::test]
async fn repair_u11_only_generated_delegation_has_graph_effects() {
    use super::subagent::child_agent_config;
    use crate::llm::OrnoChatMessage;
    use crate::pipeline::{PipelineSpec, ValidationOptions};
    use crate::test_support::agent::{
        RecordingScriptedTransport, agent_with_tools, text_response, tool_calls_response,
    };
    use crate::tool::ToolHandler;
    use serde_json::json;

    let custom = Arc::new(EchoTool {
        name: "subagent.child",
        ..EchoTool::new(ToolEffect::ReadOnly, "custom result")
    });
    let mut root = child_agent_config();
    root.allowed_tools = vec![custom.name().into()];
    root.policy.max_iterations = 2;
    root.policy.max_tool_calls = 1;
    let mut plan = json!({
        "budget": {"max_agent_calls": 2, "timeout_secs": 10},
        "agents": {"root": root}
    });
    let spec = PipelineSpec::from_plan_value_with(
        plan.clone(),
        &[],
        &ValidationOptions::default().with_tool(custom.descriptor()),
    )
    .expect("a registered custom descriptor with this prefix isn't an agent edge");

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({}))]),
        text_response("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), vec![custom]);
    let mut req = request();
    req.policy = spec.agents["root"].policy.clone();
    req.allowed_tools = spec.agents["root"].allowed_tools.clone();
    let run = agent.run("run_test", "n", req).await;
    assert_eq!(
        run.result.expect("custom dispatch succeeds").content,
        "done"
    );
    assert!(transport.messages_seen()[1].iter().any(|msg| matches!(
        msg, OrnoChatMessage::ToolResult { call_id, content, .. }
            if call_id == "c1" && content == "custom result"
    )));
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|env| matches!(env.event, Event::SubagentStarted { .. }))
    );

    plan["agents"]["child"] = json!(child_agent_config());
    let err = PipelineSpec::from_plan_value(plan, &[])
        .expect_err("the generated subagent is subject to the depth rule");
    assert!(err.to_string().contains("max_subagent_depth"), "{err}");
}
// End U11 grouped repair 1 test region
