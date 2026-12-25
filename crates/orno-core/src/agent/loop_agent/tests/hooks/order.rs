//! When each hook fires and what an abort stops.

use super::*;

/// Every `ToolResult` of the transcript, serialized like `RecordingHooks` logs it.
fn transcript_results(transcript: &[OrnoChatMessage]) -> Vec<(String, Value)> {
    transcript
        .iter()
        .filter_map(|m| match m {
            OrnoChatMessage::ToolResult { call_id, .. } => Some((
                call_id.clone(),
                serde_json::to_value(m).expect("a tool result serializes"),
            )),
            _ => None,
        })
        .collect()
}

/// Runs `req` on an agent with `CountingTool` and `hooks` attached.
async fn run_counting(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<InMemorySink>,
    hooks: Arc<RecordingHooks>,
    req: AgentRequest,
) -> (AgentRun, Arc<CountingTool>) {
    let tool = Arc::new(CountingTool::default());
    let tools: Vec<Arc<dyn ToolHandler>> = vec![tool.clone(), Arc::new(DottedEchoTool)];
    let agent = agent_with_tools(transport, sink, tools).with_hooks(hooks);
    (agent.run("run_test", "n", req).await, tool)
}

#[tokio::test]
async fn hooks_fire_in_order() {
    let reasoning = vec![ReasoningPart::Text {
        text: "two reads".into(),
    }];
    let mut tool_turn = tool_calls_response(&[counted("c1"), counted("c2")]);
    tool_turn.content = "checking both".into();
    tool_turn.reasoning = reasoning.clone();
    let transport = scripted(vec![tool_turn, text_response("done")]);
    let hooks = Arc::new(RecordingHooks::default());

    let (run, _) = run_counting(
        transport,
        Arc::new(InMemorySink::new()),
        hooks.clone(),
        counting_request(),
    )
    .await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    let results = transcript_results(&run.transcript);
    assert_eq!(results.len(), 2, "{:?}", turns(&run.transcript));
    let entry = |seen: Seen, iteration: u32| Entry {
        seen,
        run_id: "run_test".into(),
        node_id: "n".into(),
        agent_name: "greeter".into(),
        depth: 0,
        iteration,
    };
    let after =
        |(call_id, message): (String, Value)| entry(Seen::AfterResult { call_id, message }, 0);
    let mut results = results.into_iter();
    assert_eq!(
        hooks.log(),
        [
            entry(Seen::BeforeLlmCall("turn"), 0),
            entry(
                Seen::BeforeDispatch {
                    content: "checking both".into(),
                    call_ids: vec!["c1".into(), "c2".into()],
                    reasoning,
                },
                0,
            ),
            after(results.next().expect("c1 result")),
            after(results.next().expect("c2 result")),
            entry(Seen::BeforeLlmCall("turn"), 1),
        ],
    );
}

#[tokio::test]
async fn before_dispatch_abort_runs_no_tool() {
    let transport = scripted(vec![
        tool_calls_response(&[counted("c1"), counted("c2")]),
        text_response("done"),
    ]);
    let hooks = Arc::new(RecordingHooks::aborting_at(Hook::BeforeDispatch, 0));

    let (run, tool) = run_counting(
        transport,
        Arc::new(InMemorySink::new()),
        hooks.clone(),
        counting_request(),
    )
    .await;

    assert_aborted_by(&run.result, Hook::BeforeDispatch);
    assert_eq!(tool.calls(), 0);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1, c2".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
            format!("result c2: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    // Interrupted closures reach the embedder only through the transcript.
    assert_eq!(hooks.hooks(), [Hook::BeforeLlmCall, Hook::BeforeDispatch]);
}

#[tokio::test]
async fn before_llm_call_abort_sends_nothing() {
    let transport = scripted(vec![text_response("done")]);
    let sink = Arc::new(InMemorySink::new());
    let hooks = Arc::new(RecordingHooks::aborting_at(Hook::BeforeLlmCall, 0));

    let (run, _) = run_counting(
        transport.clone(),
        sink.clone(),
        hooks.clone(),
        counting_request(),
    )
    .await;

    assert_aborted_by(&run.result, Hook::BeforeLlmCall);
    assert!(
        transport.prompts_seen().is_empty(),
        "no request may be sent"
    );
    let started = sink
        .snapshot()
        .iter()
        .filter(|env| matches!(env.event, Event::LlmRequestStarted { .. }))
        .count();
    assert_eq!(started, 0);
    assert_eq!(turns(&run.transcript), ["user: say hi"]);
    assert_eq!(hooks.hooks(), [Hook::BeforeLlmCall]);
}

#[tokio::test]
async fn after_result_abort_stops_batch() {
    let transport = scripted(vec![
        tool_calls_response(&[counted("c1"), counted("c2")]),
        text_response("done"),
    ]);
    let hooks = Arc::new(RecordingHooks::aborting_at(Hook::AfterResult, 0));

    let (run, tool) = run_counting(
        transport,
        Arc::new(InMemorySink::new()),
        hooks.clone(),
        counting_request(),
    )
    .await;

    assert_aborted_by(&run.result, Hook::AfterResult);
    assert_eq!(tool.calls(), 1, "c2 must never run");
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1, c2".to_string(),
            format!("result c1: {COUNTED}"),
            format!("result c2: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    let reported: Vec<String> = hooks.results().into_iter().map(|(id, _)| id).collect();
    assert_eq!(reported, ["c1"]);
}

#[tokio::test]
async fn summary_request_fires_before_llm_call_summary() {
    // Two 600-byte tool turns overflow a 1000-byte cap, so a summary call
    // runs between the second tool turn and the answer.
    let long_call = |id: &str| tool_calls_response(&[(id, "LongOutputTool", json!({}))]);
    let transport = scripted(vec![
        long_call("c1"),
        long_call("c2"),
        text_response("read c1, nothing found"),
        text_response("done"),
    ]);
    let hooks = Arc::new(RecordingHooks::default());
    let tool: Arc<dyn ToolHandler> = Arc::new(LongOutputTool::new(600));
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), vec![tool])
        .with_hooks(hooks.clone());
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.policy.max_message_history_bytes = Some(1000);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
    req.allowed_tools = vec!["LongOutputTool".into()];

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    let kinds: Vec<&str> = hooks
        .log()
        .iter()
        .filter_map(|e| match e.seen {
            Seen::BeforeLlmCall(kind) => Some(kind),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["turn", "turn", "summary", "turn"]);
    assert_eq!(transport.prompts_seen().len(), kinds.len());
}

fn depth_denial() -> (Vec<LlmResponse>, AgentRequest) {
    let script = vec![
        tool_calls_response(&[("c1", "subagent_child", json!({}))]),
        text_response("acknowledging denial"),
    ];
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_subagent_depth = 0;
    req.allowed_tools = vec!["subagent.child".into()];
    (script, req)
}

fn respond_acceptance() -> (Vec<LlmResponse>, AgentRequest) {
    let script = vec![tool_calls_response(&[
        counted("c1"),
        ("c2", "Respond", json!({ "verdict": "ok" })),
        counted("c3"),
    ])];
    let mut req = counting_request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 4;
    req.output_schema = Some(verdict_schema());
    (script, req)
}

/// The turn before the last carries the final-turn notice on its last result.
fn final_turn_notice_case() -> (Vec<LlmResponse>, AgentRequest) {
    let script = vec![
        tool_calls_response(&[counted("c1")]),
        tool_calls_response(&[("c2", "Respond", json!({ "verdict": "ok" }))]),
    ];
    let mut req = counting_request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 3;
    req.output_schema = Some(verdict_schema());
    (script, req)
}

#[rstest]
#[case::depth_denial(depth_denial(), &["c1"], "exceeding max_subagent_depth".to_string())]
#[case::respond_acceptance(respond_acceptance(), &["c1", "c2"], RESPOND_ACCEPTED_RESULT.to_string())]
#[case::final_turn_notice(final_turn_notice_case(), &["c1", "c2"], final_turn_notice())]
#[tokio::test]
async fn after_result_sees_the_recorded_result(
    #[case] scenario: (Vec<LlmResponse>, AgentRequest),
    #[case] reported_ids: &[&str],
    #[case] marker: String,
) {
    let (script, req) = scenario;
    let hooks = Arc::new(RecordingHooks::default());

    let (run, _) = run_counting(
        scripted(script),
        Arc::new(InMemorySink::new()),
        hooks.clone(),
        req,
    )
    .await;

    run.result.expect("the run must finish");
    let reported = hooks.results();
    let ids: Vec<&str> = reported.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, reported_ids);
    assert_eq!(reported, transcript_results(&run.transcript));
    // Pins that each case reaches the result it is named for.
    let results: Vec<String> = reported.iter().map(|(_, m)| m.to_string()).collect();
    assert!(
        results.iter().any(|r| r.contains(&marker)),
        "{marker:?} missing from {results:?}",
    );
}

const LEAKED_REASON: &str = "sk-LEAK-42";
const LEAK_NODE: &str = "n_leak12";

#[expect(
    clippy::await_holding_lock,
    reason = "TRACE_CAPTURE_LOCK guards a `()` and only serializes capture tests; the `current_thread` runtime has no other task to contend for it."
)]
#[tokio::test(flavor = "current_thread")]
async fn hook_abort_logs_reason_length_not_reason() {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buf = install_global_capture();
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 0, 0);
    answer
        .send(Err(HookAbort::new(LEAKED_REASON)))
        .expect("the receiver is held by the hooks");
    let (agent, _) = gated_counting_agent(scripted(vec![text_response("never")]), hooks);

    // A node id of its own: parallel hook-abort tests log into the same global capture.
    let run = agent.run("run_test", LEAK_NODE, counting_request()).await;

    match &run.result {
        Err(AgentError::HookAborted { hook, reason }) => {
            assert_eq!(hook, "before_llm_call");
            assert_eq!(reason, LEAKED_REASON, "the caller still gets the reason");
        },
        other => panic!("expected HookAborted, got {other:?}"),
    }
    let logs = capture_drain(&buf);
    assert!(
        !logs.contains(LEAKED_REASON),
        "the reason must never be logged: {logs}"
    );
    let record: Value = logs
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|r| r["fields"]["node.id"] == LEAK_NODE && r["fields"]["hook.name"].is_string())
        .unwrap_or_else(|| panic!("no hook record for {LEAK_NODE}: {logs}"));
    assert_eq!(record["level"], "WARN", "{record}");
    let fields = &record["fields"];
    assert_eq!(fields["hook.reason_len"], json!(10), "{record}");
    assert_eq!(fields["hook.name"], "before_llm_call", "{record}");
    assert_eq!(fields["agent.depth"], json!(0), "{record}");
}
