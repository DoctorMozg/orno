use super::helpers::{
    AlwaysInvalid, DottedEchoTool, RecordingScriptedTransport, request, text_response,
    tool_calls_response,
};
use crate::agent::Agent;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::AgentError;
use crate::events::{BudgetKind, Event, EventSink, InMemorySink, Redactor};
use crate::llm::{
    Effort, LlmResponse, LlmTransport, OrnoChatToolCall, Usage, dummy::ScriptedTransport,
};
use crate::pipeline::{AgentConfig, AgentPolicy, OnHistoryOverflow, OnParseError, Root};
use crate::tool::ToolHandler;
use std::sync::{Arc, Weak};

#[tokio::test]
async fn subagent_depth_gate_denies_when_child_depth_exceeds_max_and_emits_event() {
    // At depth N with `max_subagent_depth = 0`, any subagent call would run at
    // depth 1 which is > 0, so the gate must fire. The child is never invoked;
    // the parent receives a denial string and an observability event appears on
    // the wire.
    let sink = Arc::new(InMemorySink::new());
    let dotted = Arc::new(DottedEchoTool);

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "subagent_child", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledging denial"),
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
    req.policy.max_subagent_depth = 0;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("depth-gate denial is non-terminal");
    assert!(
        out.content.contains("acknowledging denial"),
        "parent should continue after denial: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let depth_exceeded = events
        .iter()
        .find(|e| matches!(e.event, Event::SubagentDepthExceeded { .. }))
        .expect("SubagentDepthExceeded must fire on depth overflow");
    if let Event::SubagentDepthExceeded {
        attempted_child_agent,
        depth_attempted,
        max_depth,
        ..
    } = &depth_exceeded.event
    {
        assert_eq!(attempted_child_agent, "child");
        assert_eq!(*depth_attempted, 1);
        assert_eq!(*max_depth, 0);
    }

    // Denial reaches the model as a tool-result string, so the
    // ToolCallRecorded envelope carries it verbatim — that's the
    // bounded-effects feed-back contract applied to the depth case.
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must still fire for a denied subagent call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("exceeding max_subagent_depth"),
            "denial excerpt should name the gate: {output_excerpt:?}",
        );
    }
}

pub(super) fn child_agent_config() -> AgentConfig {
    AgentConfig {
        model: "gpt-5".into(),
        effort: None,
        provider: "openai".into(),
        system: None,
        allowed_tools: Vec::new(),
        output_schema: None,
        base_url: None,
        headers: std::collections::BTreeMap::new(),
        price: None,
        retry: None,
        middleware: crate::middleware::MiddlewareConfig::default(),
        policy: AgentPolicy {
            max_iterations: 1,
            max_total_tokens: 1_000,
            max_output_tokens: None,
            max_cost_usd: None,
            max_tool_calls: 0,
            max_subagent_depth: 0,
            max_tool_output_bytes: None,
            allow_mutations: false,
            allow_network: false,
            allow_context_writes: false,
            allowed_domains: Vec::new(),
            blocked_domains: Vec::new(),
            roots: Vec::new(),
            search: Default::default(),
            bash_env: Default::default(),
            on_parse_error: OnParseError::Fail,
            max_message_history_bytes: None,
            on_history_overflow: OnHistoryOverflow::Truncate,
            unconfined_shell: false,
            sandbox: None,
        },
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "wires a parent, a subagent and a recording transport end-to-end; splitting would obscure the propagation invariant"
)]
async fn parent_token_budget_covers_subagent_spend() {
    // A subagent loop's per-LLM-response usage must charge
    // against the parent loop's `max_total_tokens`. The assertion runs against
    // the recording transport's captured `max_tokens` field on the parent's
    // SECOND request — that's the iteration the parent enters after the
    // subagent returned.
    //
    // Wiring: parent budget = 100 tokens, child uses 80 tokens inside a single
    // subagent dispatch. Parent's second iteration must request `Some(20)`, not
    // `Some(100)` — the latter would mean child usage was lost.
    //
    // Transport call ordering across the same recorder:
    //   [0] parent iter 0 → tool_call subagent_child (max=Some(100))
    //   [1] child  iter 0 → text answer with usage 80 (max=Some(<child policy>))
    //   [2] parent iter 1 → text answer terminating loop (max=Some(20))
    let sink = Arc::new(InMemorySink::new());

    let parent_first = LlmResponse {
        finish_reason: Some("tool_calls".to_string()),
        tool_calls: vec![OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "subagent_child".into(),
            fn_arguments: serde_json::json!({"prompt": "do thing"}),
        }],
        ..LlmResponse::default()
    };
    let child_only = LlmResponse {
        content: "child done".into(),
        finish_reason: Some("stop".to_string()),
        usage: Some(Usage {
            input_tokens: 40,
            output_tokens: 40,
            total_tokens: 80,
            ..Default::default()
        }),
        ..LlmResponse::default()
    };
    let parent_second = LlmResponse {
        content: "all done".into(),
        finish_reason: Some("stop".to_string()),
        ..LlmResponse::default()
    };
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        parent_first,
        child_only,
        parent_second,
    ]));

    let event_sink: Arc<dyn EventSink> = sink.clone();
    let transport_dyn: Arc<dyn LlmTransport> = transport.clone();

    // `Arc::new_cyclic` matches the production wiring in `cli/run.rs`: a
    // `SubagentHandler` holds a `Weak<LoopAgent>` back-pointer to break the
    // Arc cycle.
    let agent: Arc<LoopAgent> = Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let subagent: Arc<dyn ToolHandler> = Arc::new(crate::tool::SubagentHandler::new(
            "subagent.child".into(),
            "child".into(),
            child_agent_config(),
            weak.clone(),
            event_sink.clone(),
        ));
        LoopAgent::new(LoopAgentConfig {
            transport: transport_dyn,
            sink: event_sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            tools: vec![subagent],
        })
    });

    let mut req = request();
    req.policy.max_iterations = 5;
    req.policy.max_total_tokens = 100;
    req.policy.max_tool_calls = 5;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("parent loop must terminate cleanly within budget");
    assert_eq!(
        out.total_tokens, 80,
        "parent's reported total_tokens must include the subagent's 80 tokens",
    );

    let max_tokens_seen = transport.max_tokens_seen();
    assert_eq!(
        max_tokens_seen.len(),
        3,
        "transport must observe 3 calls (parent#1, child#1, parent#2)",
    );
    assert_eq!(
        max_tokens_seen[0],
        Some(100),
        "parent's first call must request the full 100-token budget",
    );
    assert_eq!(
        max_tokens_seen[2],
        Some(20),
        "parent's second call must request 20 tokens (100 - 80 child spend)",
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "wires a parent, a subagent and a recording transport end-to-end and asserts the terminal variant after an overrun; splitting would obscure the bound"
)]
async fn parent_token_budget_breach_on_subagent_overrun() {
    // Companion: when a subagent's spend pushes the parent's running total past
    // `max_total_tokens`, the parent's NEXT iteration entry detects the breach.
    // The parent never reaches a third LLM request; it terminates with
    // `BudgetExceeded { Tokens }` because the per-iteration check at the top
    // of `run()` saturates `remaining` to zero, but the post-response check
    // from the previous iteration already breached.
    //
    // Wiring: parent budget = 50; child uses 80 tokens. The loop sees 80 > 50
    // on the post-child iteration's assistant turn and terminates.
    let sink = Arc::new(InMemorySink::new());

    let parent_first = LlmResponse {
        finish_reason: Some("tool_calls".to_string()),
        tool_calls: vec![OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "subagent_child".into(),
            fn_arguments: serde_json::json!({"prompt": "do thing"}),
        }],
        ..LlmResponse::default()
    };
    let child_only = LlmResponse {
        content: "child done".into(),
        finish_reason: Some("stop".to_string()),
        usage: Some(Usage {
            input_tokens: 40,
            output_tokens: 40,
            total_tokens: 80,
            ..Default::default()
        }),
        ..LlmResponse::default()
    };
    // Parent's second response would charge another 30 tokens; the
    // post-response check totals 80 + 30 = 110 > 50 → BudgetExceeded.
    let parent_second = LlmResponse {
        content: "after child".into(),
        finish_reason: Some("stop".to_string()),
        usage: Some(Usage {
            input_tokens: 15,
            output_tokens: 15,
            total_tokens: 30,
            ..Default::default()
        }),
        ..LlmResponse::default()
    };
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        parent_first,
        child_only,
        parent_second,
    ]));

    let event_sink: Arc<dyn EventSink> = sink.clone();
    let transport_dyn: Arc<dyn LlmTransport> = transport.clone();

    let agent: Arc<LoopAgent> = Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let subagent: Arc<dyn ToolHandler> = Arc::new(crate::tool::SubagentHandler::new(
            "subagent.child".into(),
            "child".into(),
            child_agent_config(),
            weak.clone(),
            event_sink.clone(),
        ));
        LoopAgent::new(LoopAgentConfig {
            transport: transport_dyn,
            sink: event_sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            tools: vec![subagent],
        })
    });

    let mut req = request();
    req.policy.max_iterations = 5;
    req.policy.max_total_tokens = 50;
    req.policy.max_tool_calls = 5;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("budget breach via child spend must terminate the parent");
    assert!(
        matches!(
            err,
            AgentError::BudgetExceeded {
                kind: BudgetKind::Tokens
            }
        ),
        "expected BudgetExceeded(Tokens), got {err:?}",
    );
}

#[rstest::rstest]
#[case::dotted_declared_name("subagent.child")]
#[case::wire_name("subagent_child")]
#[tokio::test]
async fn unlisted_subagent_call_terminates_with_unknown_tool(#[case] called: &str) {
    // `subagent.child` is registered on the agent but absent from
    // `allowed_tools`, so neither spelling may reach its handler.
    let transport = ScriptedTransport::new(vec![ScriptedTransport::tool_call_response(
        "c1",
        called,
        serde_json::json!({}),
    )]);
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(DottedEchoTool)],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = Vec::new();

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("unlisted subagent must terminate the loop");
    assert!(
        matches!(&err, AgentError::UnknownToolCalled { name } if name == called),
        "got {err:?}",
    );
}

/// Tool that counts how many times it ran.
struct CountingTool(std::sync::atomic::AtomicU32);

#[async_trait::async_trait]
impl ToolHandler for CountingTool {
    fn name(&self) -> &str {
        "CountingTool"
    }
    fn description(&self) -> &str {
        "Counts calls."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> crate::tool::ToolEffect {
        crate::tool::ToolEffect::ReadOnly
    }
    async fn invoke(
        &self,
        _inv: crate::tool::ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, crate::error::ToolError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok("counted".into())
    }
}

/// Parent loop wired with a `SubagentHandler` per `(name, config)` pair, the
/// same way the CLI does it.
pub(super) fn agent_with_subagents(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<dyn EventSink>,
    children: Vec<(&'static str, AgentConfig)>,
    extra_tools: Vec<Arc<dyn ToolHandler>>,
) -> Arc<LoopAgent> {
    Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let mut tools = extra_tools;
        for (name, config) in children {
            tools.push(Arc::new(crate::tool::SubagentHandler::new(
                format!("subagent.{name}"),
                name.into(),
                config,
                weak.clone(),
                sink.clone(),
            )));
        }
        LoopAgent::new(LoopAgentConfig {
            transport,
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            tools,
        })
    })
}

#[tokio::test]
async fn grandchild_token_spend_trips_the_root_budget() {
    // The grandchild's own limit is generous; only the root's 100 can stop it.
    let mut child = child_agent_config();
    child.allowed_tools = vec!["subagent.grandchild".into()];
    child.policy.max_iterations = 3;
    child.policy.max_subagent_depth = 1;
    let mut grandchild = child_agent_config();
    grandchild.policy.max_total_tokens = 10_000;

    let mut grandchild_reply = text_response("grandchild done");
    grandchild_reply.usage = Some(Usage {
        input_tokens: 75,
        output_tokens: 75,
        total_tokens: 150,
        ..Default::default()
    });
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[(
            "c2",
            "subagent_grandchild",
            serde_json::json!({"prompt": "go deeper"}),
        )]),
        grandchild_reply,
        text_response("never requested"),
    ]));
    let agent = agent_with_subagents(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![("child", child), ("grandchild", grandchild)],
        Vec::new(),
    );

    let mut req = request();
    req.policy.max_iterations = 4;
    req.policy.max_total_tokens = 100;
    req.policy.max_subagent_depth = 2;
    req.allowed_tools = vec!["subagent.child".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("depth-2 spend must reach the root budget");

    assert!(
        matches!(
            err,
            AgentError::BudgetExceeded {
                kind: BudgetKind::Tokens
            }
        ),
        "got {err:?}",
    );
    assert_eq!(
        transport.max_tokens_seen().len(),
        3,
        "no LLM call may follow the breach",
    );
}

fn depth_denied(events: &[crate::events::EventEnvelope]) -> bool {
    events
        .iter()
        .any(|e| matches!(e.event, Event::SubagentDepthExceeded { .. }))
}

fn completed_depth(events: &[crate::events::EventEnvelope], child: &str) -> Option<u32> {
    events.iter().find_map(|e| match &e.event {
        Event::SubagentCompleted {
            child_agent, depth, ..
        } if child_agent == child => Some(*depth),
        _ => None,
    })
}

#[tokio::test]
async fn child_with_one_remaining_level_can_delegate() {
    // `max_subagent_depth` counts remaining levels: the child runs at depth 1
    // with one level left, so its call into the grandchild must go through.
    let mut child = child_agent_config();
    child.allowed_tools = vec!["subagent.grandchild".into()];
    child.policy.max_iterations = 3;
    child.policy.max_subagent_depth = 1;

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[(
            "c2",
            "subagent_grandchild",
            serde_json::json!({"prompt": "go deeper"}),
        )]),
        text_response("gc done"),
        text_response("child done"),
        text_response("root done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        vec![("child", child), ("grandchild", child_agent_config())],
        Vec::new(),
    );

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 2;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    let events = sink.snapshot();
    assert!(
        !depth_denied(&events),
        "the grandchild call must not be denied"
    );
    assert_eq!(completed_depth(&events, "grandchild"), Some(2));
    assert_eq!(out.content, "root done");
}

#[tokio::test]
async fn deep_request_with_remaining_depth_delegates() {
    // The absolute depth of the caller is irrelevant; only its remaining
    // levels decide. A depth-3 request with one level left may still delegate.
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        text_response("child done"),
        text_response("parent done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        vec![("child", child_agent_config())],
        Vec::new(),
    );

    let mut req = request();
    req.depth = 3;
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    let events = sink.snapshot();
    assert!(
        !depth_denied(&events),
        "a call with one remaining level must not be denied"
    );
    assert_eq!(completed_depth(&events, "child"), Some(4));
    assert_eq!(out.content, "parent done");
}

#[tokio::test]
async fn child_tool_calls_count_against_the_parent_limit() {
    let mut child = child_agent_config();
    child.allowed_tools = vec!["CountingTool".into()];
    child.policy.max_iterations = 5;
    let counting = Arc::new(CountingTool(std::sync::atomic::AtomicU32::new(0)));

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[("c2", "CountingTool", serde_json::json!({}))]),
        tool_calls_response(&[("c3", "CountingTool", serde_json::json!({}))]),
        text_response("parent carries on"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        vec![("child", child)],
        vec![counting.clone()],
    );

    let mut req = request();
    req.policy.max_iterations = 4;
    // One call for the subagent itself plus one child call fit; the second child call does not.
    req.policy.max_tool_calls = 2;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the parent survives its child's failure");

    assert_eq!(
        counting.0.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "the child's second call must be refused",
    );
    let failed = sink.snapshot().into_iter().find_map(|e| match e.event {
        Event::SubagentFailed { error, .. } => Some(error),
        _ => None,
    });
    assert!(
        failed.is_some_and(|e| e.contains("ToolCalls")),
        "child must fail on the tool-call budget",
    );
}

fn child_with_roots(roots: Vec<std::path::PathBuf>) -> AgentConfig {
    let mut child = child_agent_config();
    child.system = Some("You are alpha".into());
    child.allowed_tools = vec!["Read".into()];
    child.policy.max_iterations = 3;
    child.policy.roots = roots.into_iter().map(Root::rw).collect();
    child
}

#[tokio::test]
async fn child_gets_its_own_system_prompt_roots_and_effort() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::create_dir(tmp.path().join("sub")).unwrap();
    std::fs::write(tmp.path().join("sub/hello.txt"), "hello contents").unwrap();
    let root = tmp.path().to_path_buf();

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[("c2", "Read", serde_json::json!({"path": "hello.txt"}))]),
        text_response("child done"),
        text_response("parent done"),
    ]));
    let mut child = child_with_roots(vec![root.join("sub")]);
    child.effort = Some(Effort::High);
    let agent = agent_with_subagents(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![("child", child)],
        vec![Arc::new(crate::tool::ReadHandler)],
    );

    let mut req = request();
    req.effort = Some(Effort::Low);
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.roots = vec![Root::rw(root.clone())];
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    assert_eq!(out.content, "parent done");
    assert_eq!(
        transport.effort_seen(),
        [
            Some(Effort::Low),
            Some(Effort::High),
            Some(Effort::High),
            Some(Effort::Low),
        ]
    );
    assert_eq!(
        transport.systems_seen()[1].as_deref(),
        Some("You are alpha"),
        "the child runs under its own system prompt",
    );
    let child_second_request = &transport.messages_seen()[2];
    assert!(
        child_second_request.iter().any(|m| matches!(
            m,
            crate::llm::OrnoChatMessage::ToolResult { content, .. } if content == "hello contents"
        )),
        "the child's own root must let it read inside it: {child_second_request:?}",
    );
}

#[rstest::rstest]
#[case::sibling_directory(false)]
#[case::parent_dir_component(true)]
#[tokio::test]
async fn child_root_outside_the_parent_roots_is_rejected(#[case] dotdot: bool) {
    let parent_dir = tempfile::TempDir::new().unwrap();
    let outside = tempfile::TempDir::new().unwrap();
    let child_root = if dotdot {
        parent_dir.path().join("../escape")
    } else {
        outside.path().to_path_buf()
    };

    let transport = Arc::new(RecordingScriptedTransport::new(vec![tool_calls_response(
        &[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))],
    )]));
    let agent = agent_with_subagents(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![("child", child_with_roots(vec![child_root]))],
        vec![Arc::new(crate::tool::ReadHandler)],
    );

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.roots = vec![Root::rw(parent_dir.path())];
    req.allowed_tools = vec!["subagent.child".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("a root outside the parent's must be a terminal policy error");

    assert!(
        matches!(
            &err,
            AgentError::Tool {
                source: crate::error::ToolError::Denied { .. },
                ..
            }
        ),
        "got {err:?}",
    );
    assert_eq!(
        transport.max_tokens_seen().len(),
        1,
        "the child loop must never start",
    );
}

#[tokio::test]
async fn child_run_gets_its_own_parse_retry() {
    // The parent spends its retry before delegating; the child is a separate
    // run and must still get one of its own.
    let mut child = child_agent_config();
    child.allowed_tools = vec!["AlwaysInvalid".into()];
    child.policy.on_parse_error = OnParseError::RetryOnce;
    child.policy.max_iterations = 3;
    child.policy.max_subagent_depth = 0;

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "AlwaysInvalid", serde_json::json!({}))]),
        tool_calls_response(&[("c2", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[("c3", "AlwaysInvalid", serde_json::json!({}))]),
        text_response("child done"),
        text_response("parent done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("child", child)],
        vec![Arc::new(AlwaysInvalid)],
    );

    let mut req = request();
    req.policy.on_parse_error = OnParseError::RetryOnce;
    req.policy.max_iterations = 5;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["AlwaysInvalid".into(), "subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the child's first parse error must be fed back, not terminate");

    assert_eq!(out.content, "parent done");
    assert_eq!(transport.max_tokens_seen().len(), 5);
    assert!(completed_depth(&sink.snapshot(), "child").is_some());
}

#[tokio::test]
async fn child_cache_counts_roll_up_to_the_root_agent_output() {
    let mut child_reply = text_response("child done");
    child_reply.usage = Some(Usage {
        input_tokens: 100,
        output_tokens: 5,
        total_tokens: 105,
        cache_read_tokens: Some(30),
        cache_write_tokens: Some(20),
        ..Default::default()
    });
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        child_reply,
        text_response("root done"),
    ]));
    let agent = agent_with_subagents(
        transport,
        Arc::new(InMemorySink::new()),
        vec![("child", child_agent_config())],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("child and root settle");

    assert_eq!(out.content, "root done");
    // Only the child's reply reported usage, so the root's totals are exactly the child's.
    assert_eq!((out.cache_read_tokens, out.cache_write_tokens), (30, 20));
    assert_eq!(
        (out.input_tokens, out.output_tokens, out.total_tokens),
        (100, 5, 105)
    );
}

#[tokio::test]
async fn pii_child_cache_counts_stay_out_of_a_plain_parent_output() {
    let mut parent_call =
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]);
    parent_call.usage = Some(Usage {
        input_tokens: 10,
        output_tokens: 5,
        total_tokens: 15,
        cache_read_tokens: Some(7),
        cache_write_tokens: Some(3),
        ..Default::default()
    });
    let mut child_reply = text_response("child done");
    child_reply.usage = Some(Usage {
        input_tokens: 100,
        output_tokens: 5,
        total_tokens: 105,
        cache_read_tokens: Some(30),
        cache_write_tokens: Some(20),
        cache_write_1h_tokens: Some(5),
    });
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        parent_call,
        child_reply,
        text_response("root done"),
    ]));
    let mut child = child_agent_config();
    child.middleware = serde_json::from_value(serde_json::json!({"pii": {"recognizers": [
        {"id": "child_email", "kind": "email", "action": "redact"}
    ]}}))
    .expect("pii middleware config");
    let agent = agent_with_subagents(
        transport,
        Arc::new(InMemorySink::new()),
        vec![("child", child)],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("child and root settle");

    assert_eq!(out.content, "root done");
    // Cache counts reveal shared prompt prefixes, so a pii child adds none to its parent.
    assert_eq!((out.cache_read_tokens, out.cache_write_tokens), (7, 3));
    // Plain token totals still include the child's spend.
    assert_eq!(
        (out.input_tokens, out.output_tokens, out.total_tokens),
        (110, 10, 120)
    );
}
