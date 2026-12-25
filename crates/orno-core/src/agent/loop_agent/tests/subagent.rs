use super::cost_budget::{CACHE_PRICE, cache_hit, response_total_tokens};
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, INTERRUPTED_TOOL_RESULT};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, EventSink, InMemorySink, Redactor, ToolDenialCode};
use crate::llm::{
    Effort, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, Usage,
    dummy::ScriptedTransport,
};
use crate::pipeline::{AgentConfig, AgentPolicy, OnHistoryOverflow, Root};
use crate::test_support::agent::{
    AlwaysInvalid, DottedEchoTool, RecordingScriptedTransport, request, text_response,
    tool_calls_response,
};
use crate::tool::ToolHandler;
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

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
            max_parse_retries: 0,
            on_tool_denied: Default::default(),
            on_unknown_tool: Default::default(),
            max_output_corrections: None,
            on_iteration_limit: Default::default(),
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
            OrnoChatMessage::ToolResult { content, .. } if content == "hello contents"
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
    child.policy.max_parse_retries = 1;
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
    req.policy.max_parse_retries = 1;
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
async fn subagent_completion_reports_weighted_spend_and_the_parent_rolls_up_raw() {
    // Only the child's reply reports usage: 15k raw, 6.9k at the cache price.
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        cache_hit(text_response("child done")),
        text_response("root done"),
    ]));
    let mut child = child_agent_config();
    child.price = Some(CACHE_PRICE);
    child.policy.max_total_tokens = 10_000;
    let agent = agent_with_subagents(transport, sink.clone(), vec![("child", child)], Vec::new());
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.max_total_tokens = 10_000;
    req.allowed_tools = vec!["subagent.child".into()];
    req.price = Some(CACHE_PRICE);

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("6.9k weighted fits both 10k caps");

    let events = sink.snapshot();
    let completed: Vec<u64> = events
        .iter()
        .filter_map(|e| match &e.event {
            Event::SubagentCompleted { total_tokens, .. } => Some(*total_tokens),
            _ => None,
        })
        .collect();
    assert_eq!(
        completed,
        vec![6_900],
        "subagent_completed.total_tokens is the child's weighted spend"
    );
    assert_eq!(
        response_total_tokens(&sink),
        vec![15_000],
        "the child's llm_response_received keeps the raw total"
    );
    assert_eq!(out.content, "root done");
    assert_eq!(out.total_tokens, 15_000, "parent rollup of the raw total");
    assert_eq!(
        out.budget_tokens, 6_900,
        "parent rollup of the weighted spend"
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

/// Replays one script per agent, keyed by system prompt, so a refused delegation
/// does not hand the leaf's replies to another agent.
struct PerAgentTransport(Mutex<HashMap<&'static str, VecDeque<LlmResponse>>>);

#[async_trait::async_trait]
impl LlmTransport for PerAgentTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let system = req.system.as_deref().unwrap_or_default();
        self.0
            .lock()
            .expect("transport mutex")
            .get_mut(system)
            .and_then(VecDeque::pop_front)
            .ok_or_else(|| LlmError::Rejected(format!("no scripted reply left for `{system}`")))
    }
}

fn chain_agent(system: &str, tools: &[&str]) -> AgentConfig {
    let mut config = child_agent_config();
    config.system = Some(system.into());
    config.allowed_tools = tools.iter().map(|tool| (*tool).to_string()).collect();
    config.policy.max_iterations = 3;
    config.policy.max_tool_calls = 5;
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config
}

/// Each middle agent's only job is to delegate one level down and then answer.
fn delegating_script(next: &str) -> VecDeque<LlmResponse> {
    let call = format!("subagent_{next}");
    VecDeque::from([
        tool_calls_response(&[("c", &call, serde_json::json!({"prompt": "go"}))]),
        text_response("done"),
    ])
}

/// `mid_roots` holds one entry per middle agent (`mid`, then `mid2`); depth
/// budgets shrink by one per hop so the leaf is exactly reachable.
async fn run_chain(
    parent_roots: Vec<Root>,
    mid_roots: Vec<Vec<Root>>,
    leaf: AgentConfig,
    leaf_script: Vec<LlmResponse>,
) -> (Vec<crate::events::EventEnvelope>, String) {
    let names: Vec<&'static str> = ["mid", "mid2"][..mid_roots.len()]
        .iter()
        .copied()
        .chain(["leaf"])
        .collect();
    let levels = u32::try_from(names.len()).expect("short chain");
    let mut scripts = HashMap::from([
        (
            "parent",
            VecDeque::from([
                tool_calls_response(&[(
                    "c",
                    &format!("subagent_{}", names[0]),
                    serde_json::json!({"prompt": "go"}),
                )]),
                text_response("parent done"),
            ]),
        ),
        ("leaf", leaf_script.into()),
    ]);
    let mut children = Vec::new();
    for (hop, (roots, pair)) in mid_roots.into_iter().zip(names.windows(2)).enumerate() {
        let (name, next) = (pair[0], pair[1]);
        let mut mid = chain_agent(name, &[&format!("subagent.{next}")]);
        mid.policy.max_subagent_depth = levels - 1 - u32::try_from(hop).expect("short chain");
        mid.policy.roots = roots;
        scripts.insert(name, delegating_script(next));
        children.push((name, mid));
    }
    children.push(("leaf", leaf));
    let transport = Arc::new(PerAgentTransport(Mutex::new(scripts)));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        children,
        vec![
            Arc::new(crate::tool::WriteHandler),
            Arc::new(crate::tool::BashHandler::default()),
            Arc::new(crate::tool::WebFetchHandler::default()),
        ],
    );

    let mut req = request();
    req.system = Some(Arc::from("parent"));
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 10;
    req.policy.max_subagent_depth = levels;
    req.policy.allow_mutations = true;
    req.policy.allow_network = true;
    req.policy.roots = parent_roots;
    req.allowed_tools = vec![format!("subagent.{}", names[0])];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("a child failure is fed back to the parent");
    (sink.snapshot(), out.content)
}

/// `base/{src,vendor}`, so every root canonicalizes.
fn chain_tree() -> tempfile::TempDir {
    let base = tempfile::TempDir::new().expect("create tempdir");
    for dir in ["src", "vendor"] {
        std::fs::create_dir(base.path().join(dir)).expect("mkdir");
    }
    base
}

fn child_started(events: &[crate::events::EventEnvelope], child: &str) -> bool {
    events.iter().any(
        |e| matches!(&e.event, Event::SubagentStarted { child_agent, .. } if child_agent == child),
    )
}

fn leaf_denial(events: &[crate::events::EventEnvelope]) -> Option<ToolDenialCode> {
    events.iter().find_map(|e| match &e.event {
        Event::ToolDenied {
            tool_name,
            reason_code,
            ..
        } if tool_name == "subagent.leaf" => Some(*reason_code),
        _ => None,
    })
}

/// A leaf with an `rw` root on `dir` whose first turn writes `dir/evil.txt`.
fn write_leaf(dir: &Path) -> (AgentConfig, LlmResponse) {
    let mut leaf = chain_agent("leaf", &["Write"]);
    leaf.policy.roots = vec![Root::rw(dir)];
    let args =
        serde_json::json!({"path": dir.join("evil.txt").display().to_string(), "content": "x"});
    (leaf, tool_calls_response(&[("c3", "Write", args)]))
}

/// A root-less, unconfined Bash leaf whose first turn touches `dir/evil.txt`.
fn bash_leaf(dir: &Path) -> (AgentConfig, LlmResponse) {
    let mut leaf = chain_agent("leaf", &["Bash"]);
    leaf.policy.unconfined_shell = true;
    let command = format!("touch '{}'", dir.join("evil.txt").display());
    (
        leaf,
        tool_calls_response(&[("c3", "Bash", serde_json::json!({ "command": command }))]),
    )
}

/// Runs `parent(rw base, ro base/vendor)` -> middle agents -> a leaf aimed at
/// `vendor`, and asserts the leaf is refused before it can write there.
async fn assert_leaf_held_to_the_ro_root(
    mid_roots: impl FnOnce(&Path) -> Vec<Vec<Root>>,
    leaf: fn(&Path) -> (AgentConfig, LlmResponse),
) {
    let base = chain_tree();
    let vendor = base.path().join("vendor");
    let (leaf, first_turn) = leaf(&vendor);

    let (events, _) = run_chain(
        vec![Root::rw(base.path()), Root::ro(&vendor)],
        mid_roots(base.path()),
        leaf,
        vec![first_turn, text_response("leaf done")],
    )
    .await;

    assert_eq!(
        leaf_denial(&events),
        Some(ToolDenialCode::SubagentRootEscape)
    );
    assert!(!child_started(&events, "leaf"), "the leaf must never start");
    assert!(
        !vendor.join("evil.txt").exists(),
        "nothing may land in the ro root"
    );
}

#[rstest::rstest]
#[case::rw_leaf_root_on_the_ro_root(write_leaf)]
#[case::unconfined_bash_leaf_without_roots(bash_leaf)]
#[tokio::test]
async fn subagent_below_a_root_less_mid_is_held_to_the_ro_ancestor(
    #[case] leaf: fn(&Path) -> (AgentConfig, LlmResponse),
) {
    assert_leaf_held_to_the_ro_root(|_| vec![Vec::new()], leaf).await;
}

// `mid` is jailed rw-only to `src`, which says nothing about `vendor`; the
// grandparent's ro root must still bind the leaf's shell.
#[tokio::test]
async fn subagent_unconfined_bash_leaf_below_a_rooted_rw_only_mid_is_held_to_the_ro_grandparent() {
    assert_leaf_held_to_the_ro_root(|base| vec![vec![Root::rw(base.join("src"))]], bash_leaf).await;
}

#[tokio::test]
async fn subagent_ro_ancestor_roots_propagate_across_two_root_less_hops() {
    assert_leaf_held_to_the_ro_root(|_| vec![Vec::new(), Vec::new()], write_leaf).await;
}

#[rstest::rstest]
#[case::rw_leaf_root_inside_the_parent_rw_root(write_leaf)]
#[case::unconfined_bash_leaf_without_roots(bash_leaf)]
#[tokio::test]
async fn subagent_three_level_all_rw_chain_still_delegates(
    #[case] leaf: fn(&Path) -> (AgentConfig, LlmResponse),
) {
    let base = chain_tree();
    let (leaf, _) = leaf(&base.path().join("src"));

    let (events, answer) = run_chain(
        vec![Root::rw(base.path())],
        vec![Vec::new()],
        leaf,
        vec![text_response("leaf done")],
    )
    .await;

    assert_eq!(completed_depth(&events, "leaf"), Some(2));
    assert_eq!(answer, "parent done");
}

#[tokio::test]
async fn subagent_web_only_leaf_without_roots_is_admitted_under_an_ro_ancestor() {
    let base = chain_tree();
    let leaf = chain_agent("leaf", &["WebFetch"]);

    let (events, answer) = run_chain(
        vec![Root::rw(base.path()), Root::ro(base.path().join("vendor"))],
        vec![Vec::new()],
        leaf,
        vec![text_response("leaf done")],
    )
    .await;

    assert_eq!(completed_depth(&events, "leaf"), Some(2));
    assert_eq!(answer, "parent done");
}

// A root not created yet says nothing about a child that touches no files.
#[tokio::test]
async fn subagent_web_only_leaf_without_roots_is_admitted_under_a_missing_ro_root() {
    let base = chain_tree();
    let leaf = chain_agent("leaf", &["WebFetch"]);

    let (events, answer) = run_chain(
        vec![
            Root::ro(base.path()),
            Root::ro(base.path().join("not-created-yet")),
        ],
        Vec::new(),
        leaf,
        vec![text_response("leaf done")],
    )
    .await;

    assert_eq!(leaf_denial(&events), None);
    assert_eq!(completed_depth(&events, "leaf"), Some(1));
    assert_eq!(answer, "parent done");
}

#[derive(Clone, Copy, Debug)]
enum LeafCallbackEnd {
    /// The embedder cancels the root call and the hub retires the leaf's pending callback.
    Retired,
    /// The host goes away independently of whether the root is cancelled.
    HostGone,
    /// A Rust handler's own I/O fails.
    UnrelatedBrokenPipe,
}

/// `callback.lookup` that ends its pending host call as `end` says, all within the poll
/// that sent it, so the root's biased select has already polled its cancel signal.
struct EndingCallback {
    end: LeafCallbackEnd,
    root_cancel: Option<crate::agent::CancelHandle>,
    hub: Arc<crate::tool::CallbackHub>,
    handler: crate::tool::CallbackToolHandler,
}

#[async_trait::async_trait]
impl ToolHandler for EndingCallback {
    fn name(&self) -> &str {
        self.handler.name()
    }
    fn description(&self) -> &str {
        self.handler.description()
    }
    fn schema(&self) -> serde_json::Value {
        self.handler.schema()
    }
    fn effect(&self) -> crate::tool::ToolEffect {
        self.handler.effect()
    }
    async fn invoke(
        &self,
        inv: crate::tool::ToolInvocation<'_>,
        args: serde_json::Value,
    ) -> Result<String, crate::error::ToolError> {
        let node_id = inv.node_id;
        let mut callback = self.handler.invoke(inv, args);
        std::future::poll_fn(|cx| {
            assert!(
                callback.as_mut().poll(cx).is_pending(),
                "the leaf's callback must be waiting on the host"
            );
            if let Some(cancel) = &self.root_cancel {
                cancel.cancel();
            }
            match self.end {
                LeafCallbackEnd::Retired => self.hub.cancel_node(node_id),
                LeafCallbackEnd::HostGone => self.hub.close(),
                LeafCallbackEnd::UnrelatedBrokenPipe => {
                    return std::task::Poll::Ready(Err(crate::error::ToolError::Invocation {
                        name: self.name().into(),
                        source: Box::new(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "a Rust handler's own connection broke",
                        )),
                    }));
                },
            }
            let result = callback.as_mut().poll(cx);
            assert!(
                result.is_ready(),
                "the callback failure must settle without yielding"
            );
            result
        })
        .await
    }
}

/// A root on its only iteration delegates `hops` levels down; the leaf's next tool is a
/// host callback that ends as `end` says while the root's cancel signal fires.
#[rstest::rstest]
#[case::retired_in_a_child(LeafCallbackEnd::Retired, 1, true)]
#[case::retired_in_a_grandchild(LeafCallbackEnd::Retired, 2, true)]
#[case::host_gone_races_cancel(LeafCallbackEnd::HostGone, 1, true)]
#[case::unrelated_broken_pipe_races_cancel(LeafCallbackEnd::UnrelatedBrokenPipe, 1, true)]
#[case::host_gone_without_cancel(LeafCallbackEnd::HostGone, 1, false)]
#[case::unrelated_broken_pipe_without_cancel(LeafCallbackEnd::UnrelatedBrokenPipe, 1, false)]
#[tokio::test]
async fn retired_callback_below_a_subagent_cancels_the_root_on_its_final_iteration(
    #[case] end: LeafCallbackEnd,
    #[case] hops: usize,
    #[case] cancel_root: bool,
) {
    let names = &["mid", "leaf"][2 - hops..];
    let mut responses = vec![tool_calls_response(&[(
        "c0",
        &format!("subagent_{}", names[0]),
        serde_json::json!({"prompt": "go"}),
    )])];
    let mut children = Vec::new();
    for (level, name) in names.iter().enumerate() {
        let mut config = child_agent_config();
        // Every tool call is charged to each ancestor, so each level covers its whole subtree.
        config.policy.max_tool_calls = u32::try_from(names.len() - level).expect("short chain");
        let next = if let Some(next) = names.get(level + 1) {
            config.allowed_tools = vec![format!("subagent.{next}")];
            config.policy.max_subagent_depth = 1;
            format!("subagent_{next}")
        } else {
            config.allowed_tools = vec!["callback.lookup".into()];
            "callback_lookup".to_string()
        };
        responses.push(tool_calls_response(&[(
            "c1",
            &next,
            serde_json::json!({"prompt": "deeper", "q": "ada"}),
        )]));
        children.push((*name, config));
    }
    responses.push(text_response("never requested"));
    let transport = Arc::new(RecordingScriptedTransport::new(responses));
    let (root_cancel, signal) = crate::agent::cancel_pair();
    let (hub, mut host_calls) = crate::tool::CallbackHub::new();
    let spec = serde_json::from_value(serde_json::json!({
        "description": "Looks up a user.",
        "input_schema": {"type": "object"},
        "effect": "read_only"
    }))
    .expect("callback spec");
    let handler = crate::tool::CallbackToolHandler::new("lookup", &spec, Arc::clone(&hub));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        children,
        vec![Arc::new(EndingCallback {
            end,
            root_cancel: cancel_root.then_some(root_cancel),
            hub,
            handler,
        })],
    );
    let mut req = request();
    req.policy.max_iterations = 1;
    req.policy.max_tool_calls = 5;
    req.policy.max_subagent_depth = u32::try_from(hops).expect("short chain");
    req.allowed_tools = vec![format!("subagent.{}", names[0])];
    req.cancel = Some(signal);

    let run = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        agent.run("run_test", "n", req),
    )
    .await
    .expect("the leaf's callback must settle without a host reply");
    let err = run
        .result
        .expect_err("the root cannot finish once its leaf's callback ended");

    let sent = host_calls
        .try_recv()
        .expect("the leaf's callback reached the host");
    assert_eq!(sent.agent_node_id, "n");
    assert_eq!(
        transport.max_tokens_seen().len(),
        hops + 1,
        "no model turn may follow the leaf's callback",
    );
    if cancel_root {
        assert!(matches!(err, AgentError::Cancelled), "{err:?}");
    } else {
        assert!(
            matches!(err, AgentError::IterationLimitExceeded { max: 1 }),
            "{err:?}"
        );
    }
    let Some(OrnoChatMessage::ToolResult {
        call_id, content, ..
    }) = run.transcript.last()
    else {
        panic!("expected the root's tool result, got {:?}", run.transcript);
    };
    assert_eq!(call_id, "c0");
    match end {
        LeafCallbackEnd::Retired => {
            assert_eq!(content, INTERRUPTED_TOOL_RESULT);
            let events = sink.snapshot();
            assert_failed_descendants(&events, names);
            assert_paired_replies(&events, hops + 1);
        },
        LeafCallbackEnd::HostGone | LeafCallbackEnd::UnrelatedBrokenPipe => {
            assert!(
                content.starts_with("error: subagent `leaf` failed:"),
                "{content}"
            );
        },
    }
}

#[rstest::rstest]
#[case::context_only(0)]
#[case::context_and_mutations(1)]
#[case::context_and_network(2)]
#[case::all_three(3)]
#[tokio::test]
async fn u11_child_context_capability_is_independent_of_external_effects(#[case] caps: u8) {
    for grant_context in [true, false] {
        let mut child = child_agent_config();
        child.policy.allow_context_writes = true;
        child.policy.allow_mutations = caps & 1 != 0;
        child.policy.allow_network = caps & 2 != 0;
        let mut replies = vec![tool_calls_response(&[(
            "c1",
            "subagent_child",
            serde_json::json!({"prompt":"go"}),
        )])];
        if grant_context {
            replies.push(text_response("child done"));
        }
        replies.push(text_response("root done"));
        let sink = Arc::new(InMemorySink::new());
        let agent = agent_with_subagents(
            Arc::new(RecordingScriptedTransport::new(replies)),
            sink.clone(),
            vec![("child", child)],
            vec![],
        );
        let mut req = request();
        req.allowed_tools = vec!["subagent.child".into()];
        req.policy.max_subagent_depth = 1;
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        req.policy.allow_mutations = caps & 1 != 0;
        req.policy.allow_network = caps & 2 != 0;
        req.policy.allow_context_writes = grant_context;

        let run = agent.run("run_test", "n", req).await;

        let events = sink.snapshot();
        let denials: Vec<_> = events
            .iter()
            .filter_map(|env| match &env.event {
                Event::ToolDenied {
                    tool_name,
                    reason_code,
                    reason,
                    ..
                } => Some((tool_name.as_str(), *reason_code, reason.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(child_started(&events, "child"), grant_context);
        if grant_context {
            assert!(denials.is_empty(), "{denials:?}");
        } else {
            let [(name, code, reason)] = denials.as_slice() else {
                panic!("expected one context denial: {denials:?}");
            };
            assert_eq!(*name, "subagent.child");
            assert_eq!(*code, ToolDenialCode::EffectDisallowed);
            assert!(reason.contains("allow_context_writes=false"), "{reason}");
        }
        assert_eq!(
            run.result
                .expect("root completes after dispatch feedback")
                .content,
            "root done"
        );
    }
}

// U11 grouped repair 1 test region
/// Checks identity and nesting order as well as multiplicity.
pub(super) fn assert_failed_descendants(events: &[crate::events::EventEnvelope], names: &[&str]) {
    let observed = crate::test_support::agent::failed_descendant_lifecycle(events, "run_test", "n");
    let expected = names
        .iter()
        .enumerate()
        .map(|(i, name)| ("start", *name, i + 1))
        .chain(
            names
                .iter()
                .enumerate()
                .rev()
                .map(|(i, name)| ("failure", *name, i + 1)),
        )
        .collect::<Vec<_>>();
    assert_eq!(observed, expected);
}

pub(super) fn assert_paired_replies(events: &[crate::events::EventEnvelope], calls: usize) {
    crate::test_support::agent::assert_paired_agent_replies(events, "run_test", "n", calls);
}
// End U11 grouped repair 1 test region

#[derive(Default)]
struct FeedbackGate {
    events: InMemorySink,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
    parent_recorded: tokio::sync::Notify,
    leaf_recorded: tokio::sync::Notify,
}

impl FeedbackGate {
    async fn run_and_wait_for_feedback(
        &self,
        agent: &LoopAgent,
        req: crate::agent::AgentRequest,
    ) -> crate::agent::AgentRun {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let run = agent.run("run_test", "n", req);
            tokio::pin!(run);
            let already_settled = tokio::select! {
                output = &mut run => Some(output),
                () = self.reached.notified() => None,
            };
            self.release.notify_one();
            let run = if let Some(output) = already_settled {
                self.reached.notified().await;
                output
            } else {
                run.await
            };
            self.parent_recorded.notified().await;
            self.leaf_recorded.notified().await;
            run
        })
        .await
        .expect("the cancelled root and its paused feedback both settle")
    }
}

#[async_trait::async_trait]
impl EventSink for FeedbackGate {
    async fn record(&self, event: Event) {
        let leaf =
            matches!(&event, Event::SubagentFailed { child_agent, .. } if child_agent == "leaf");
        if leaf {
            self.reached.notify_one();
            self.release.notified().await;
        }
        let parent =
            matches!(&event, Event::ToolCallRecorded { call_id, .. } if call_id == "parent");
        self.events.record(event).await;
        if leaf {
            self.leaf_recorded.notify_one();
        }
        if parent {
            self.parent_recorded.notify_one();
        }
    }
}

#[tokio::test]
async fn repair2_completed_callback_feedback_follows_its_child_terminal_event() {
    use crate::tool::{CallbackHub, CallbackToolHandler};
    use serde_json::json;

    let sink = Arc::new(FeedbackGate::default());
    let (handle, signal) = crate::agent::cancel_pair();
    let (hub, mut host_calls) = CallbackHub::new();
    let callback = CallbackToolHandler::new(
        "lookup",
        &serde_json::from_value(json!({
            "description": "Looks up a fixture",
            "input_schema": {"type": "object"},
            "effect": "read_only"
        }))
        .expect("callback spec"),
        hub.clone(),
    );
    let callback = Arc::new(EndingCallback {
        end: LeafCallbackEnd::HostGone,
        root_cancel: Some(handle),
        hub,
        handler: callback,
    });
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("parent", "subagent_leaf", json!({"prompt":"go"}))]),
        tool_calls_response(&[("callback", "callback_lookup", json!({}))]),
    ]));
    let mut leaf = child_agent_config();
    leaf.allowed_tools = vec!["callback.lookup".into()];
    leaf.policy.max_tool_calls = 1;
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("leaf", leaf)],
        vec![callback],
    );
    let mut req = request();
    req.allowed_tools = vec!["subagent.leaf".into()];
    req.policy.max_subagent_depth = 1;
    req.policy.max_tool_calls = 2;
    req.policy.max_iterations = 2;
    req.cancel = Some(signal);

    let run = sink.run_and_wait_for_feedback(&agent, req).await;

    assert!(matches!(run.result, Err(AgentError::Cancelled)));
    assert_eq!(
        host_calls.try_recv().expect("callback sent").agent_node_id,
        "n"
    );
    assert_eq!(transport.prompts_seen().len(), 2);
    assert_completed_callback_feedback(&run.transcript, &sink);
}

fn assert_completed_callback_feedback(transcript: &[OrnoChatMessage], sink: &FeedbackGate) {
    let Some(OrnoChatMessage::ToolResult {
        call_id, content, ..
    }) = transcript.last()
    else {
        panic!("missing the completed feedback: {transcript:?}");
    };
    assert_eq!(call_id, "parent");
    assert!(
        content.starts_with("error: subagent `leaf` failed:"),
        "{content}"
    );
    let events = sink.events.snapshot();
    assert_failed_descendants(&events, &["leaf"]);
    assert_paired_replies(&events, 2);
    let terminal_order: Vec<_> = events
        .iter()
        .filter_map(|env| match &env.event {
            Event::SubagentFailed { child_agent, .. } if child_agent == "leaf" => {
                Some("leaf failed")
            },
            Event::ToolCallRecorded {
                call_id,
                output_excerpt,
                ..
            } if call_id == "parent" => {
                assert_eq!(output_excerpt, content);
                Some("parent feedback")
            },
            _ => None,
        })
        .collect();
    assert_eq!(terminal_order, ["leaf failed", "parent feedback"]);
}
