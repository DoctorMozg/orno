//! Budgets and usage shared with the parent.

use super::*;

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

#[tokio::test]
async fn child_tool_calls_count_against_the_parent_limit() {
    let mut child = child_agent_config();
    child.allowed_tools = vec!["CountingTool".into()];
    child.policy.max_iterations = 5;
    let counting = Arc::new(CountingTool::default());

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
        counting.calls(),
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
