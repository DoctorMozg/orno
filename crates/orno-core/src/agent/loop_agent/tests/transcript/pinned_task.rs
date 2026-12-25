//! The task stays pinned while history is compacted.

use super::*;

const SUMMARY_PREFIX: &str = "[orno: summary of earlier turns";
const HISTORY_CAP: usize = 1000;
const SEED_LEN: usize = 100;
const TASK_LEN: usize = 400;
const OUTPUT_LEN: usize = 600;
/// Each of two seeded messages alone stays under `HISTORY_CAP`; both together pass it.
const OVER_CAP_SEED_LEN: usize = 600;
const BUDGET_SEED_LEN: usize = 16_000;
const BUDGET_TASK_LEN: usize = 24_000;
const PAIRED_RESULT_LEN: usize = 300;

/// Seed and task under the cap; one `LongOutputTool` turn (16 + 2 + 600 bytes)
/// pushes the history to 1118, and evicting the seed alone leaves 1018.
fn pinned_task_request(strategy: OnHistoryOverflow) -> AgentRequest {
    let mut req = seeded_request(vec![OrnoChatMessage::user("a".repeat(SEED_LEN))]);
    req.initial_prompt = Arc::from("t".repeat(TASK_LEN));
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.policy.max_message_history_bytes = Some(HISTORY_CAP);
    req.policy.on_history_overflow = strategy;
    req.allowed_tools = vec!["LongOutputTool".into()];
    req
}

/// The pinned task followed by the `c1` `LongOutputTool` turn, as `turns` lines.
fn pinned_task_then_turn(task: &str, output: &str) -> Vec<String> {
    vec![
        format!("user: {task}"),
        "calls: c1=LongOutputTool".to_string(),
        format!("result c1: {output}"),
    ]
}

#[tokio::test]
async fn pinned_task_survives_truncation() {
    let transport = scripted(vec![long_call("c1"), text_response("done")]);
    let agent = long_output_agent(transport.clone(), OUTPUT_LEN);

    let run = agent
        .run(
            "run_test",
            "n",
            pinned_task_request(OnHistoryOverflow::Truncate),
        )
        .await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    // The seed goes; the task stays even though the history is still over the cap.
    assert_eq!(
        turns(&transport.messages_seen()[1]),
        pinned_task_then_turn(&"t".repeat(TASK_LEN), &"a".repeat(OUTPUT_LEN)),
    );
}

#[tokio::test]
async fn pinned_task_follows_the_summary() {
    let transport = scripted(vec![
        long_call("c1"),
        text_response("seed digest"),
        text_response("done"),
    ]);
    let agent = long_output_agent(transport.clone(), OUTPUT_LEN);
    let task = "t".repeat(TASK_LEN);
    let output = "a".repeat(OUTPUT_LEN);

    let run = agent
        .run(
            "run_test",
            "n",
            pinned_task_request(OnHistoryOverflow::Summarize),
        )
        .await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    let after_summary = &transport.messages_seen()[2];
    assert!(
        matches!(
            after_summary.first(),
            Some(OrnoChatMessage::User { content, .. }) if content.starts_with(SUMMARY_PREFIX)
        ),
        "{after_summary:?}",
    );
    assert_eq!(
        turns(&after_summary[1..]),
        pinned_task_then_turn(&task, &output)
    );
    let mut expected = pinned_task_then_turn(&task, &output);
    expected.push("assistant: done".to_string());
    assert_eq!(turns(&run.transcript), expected);
}

/// Seed (~4000 tokens) and task (~6000) under 12000 input tokens: a 13000
/// window minus a 1000 completion reserve. A turn that overflows evicts toward 9000.
fn budgeted_pinned_task_request() -> AgentRequest {
    let mut req = seeded_request(vec![OrnoChatMessage::user("s".repeat(BUDGET_SEED_LEN))]);
    req.initial_prompt = Arc::from("p".repeat(BUDGET_TASK_LEN));
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.policy.max_total_tokens = 1_000_000;
    req.allowed_tools = vec!["LongOutputTool".into()];
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 13_000,
            completion_reserve: 1_000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });
    req
}

/// Puts a note between the seed and the task of every request.
struct NoteBeforeTaskStage;

#[async_trait]
impl MiddlewareStage for NoteBeforeTaskStage {
    fn name(&self) -> &'static str {
        "task_note"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        Arc::make_mut(&mut stage.request.messages).insert(1, OrnoChatMessage::user("note"));
        StageOutcome::Continue
    }
}

/// The pin survives fitting, and editing its prefix is refused before fitting.
#[rstest]
#[case::no_stage(false)]
#[case::stage_inserts_before_the_task(true)]
#[tokio::test]
async fn pinned_task_survives_context_budget_fitting(#[case] staged: bool) {
    // ~3600 tokens of output: the second turn overflows and evicts the seed,
    // and the task plus the turn still fit at ~9_700. Margins absorb estimator drift.
    const OUTPUT: usize = 14_400;
    let transport = scripted(vec![long_call("c1"), text_response("done")]);
    let mut agent = long_output_agent(transport.clone(), OUTPUT);
    if staged {
        agent = agent.with_middleware_stage(Arc::new(NoteBeforeTaskStage));
    }

    let run = agent
        .run("run_test", "n", budgeted_pinned_task_request())
        .await;

    if staged {
        assert!(
            matches!(&run.result, Err(AgentError::HookAborted { hook, .. })
            if hook == "middleware.request"),
            "{:?}",
            run.result
        );
        assert!(transport.messages_seen().is_empty());
        return;
    }
    run.result.expect("the run must finish");
    assert_eq!(
        turns(&transport.messages_seen()[1]),
        pinned_task_then_turn(&"p".repeat(BUDGET_TASK_LEN), &"a".repeat(OUTPUT)),
    );
}

const MARKERS: [&str; 2] = ["first workflow marker", "second workflow marker"];

#[derive(Default)]
struct AppendNotesStage(Mutex<Vec<Arc<Vec<OrnoChatMessage>>>>);

#[async_trait]
impl MiddlewareStage for AppendNotesStage {
    fn name(&self) -> &'static str {
        "append_task_notes"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        let mut seen = self.0.lock().unwrap();
        seen.push(stage.request.messages.clone());
        // The next turn has room again, so only the saved cut keeps old messages out.
        if seen.len() == 3 {
            stage.request.system = Some("s".repeat(10_400).into());
        }
        Arc::make_mut(&mut stage.request.messages).extend(MARKERS.map(OrnoChatMessage::user));
        StageOutcome::Continue
    }
}

#[tokio::test]
async fn markers_stay_after_the_newest_batch_when_the_cut_crosses_the_pin() {
    const OUTPUT: usize = 2_000;
    let transport = scripted(vec![
        long_call("c1"),
        long_call("c2"),
        long_call("c3"),
        text_response("done"),
    ]);
    let stage = Arc::new(AppendNotesStage::default());
    let agent = long_output_agent(transport.clone(), OUTPUT).with_middleware_stage(stage.clone());
    let mut req = budgeted_pinned_task_request();
    req.policy.max_iterations = 4;
    req.policy.max_tool_calls = 3;
    let task = OrnoChatMessage::user(req.initial_prompt.to_string());

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("every turn fits");
    let sent = transport.messages_seen();
    assert_eq!(sent.len(), 4);
    let markers = MARKERS.map(OrnoChatMessage::user);
    let batch = |id: &str| {
        [
            OrnoChatMessage::tool_calls(long_call(id).tool_calls, Vec::new()),
            OrnoChatMessage::tool_result(id, "a".repeat(OUTPUT)),
        ]
    };
    let older = batch("c1");
    assert!(sent[1].ends_with(&[older.clone(), markers.clone()].concat()));
    assert_eq!(
        sent[2],
        [vec![task.clone()], batch("c2").to_vec(), markers.to_vec()].concat()
    );
    assert_eq!(
        sent[3],
        [
            vec![task],
            batch("c2").to_vec(),
            batch("c3").to_vec(),
            markers.to_vec()
        ]
        .concat()
    );
    let live = stage.0.lock().unwrap();
    assert_eq!(sent[0], [live[0].as_slice(), markers.as_slice()].concat());
    assert!(
        live[2].contains(&older[0]),
        "the old batch is still in live history"
    );
    assert!(!sent[2].contains(&older[0]), "the older batch was evicted");
    assert!(
        !sent[3].contains(&older[0]),
        "the older batch must stay evicted"
    );
    for messages in live
        .iter()
        .map(AsRef::as_ref)
        .chain(std::iter::once(&run.transcript))
    {
        assert!(markers.iter().all(|marker| !messages.contains(marker)));
    }
}

struct EditSeededPrompt;

#[async_trait]
impl MiddlewareStage for EditSeededPrompt {
    fn name(&self) -> &'static str {
        "edit_seeded_prompt"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        stage.request.prompt = Arc::from("out of order");
        StageOutcome::Continue
    }
}

#[tokio::test]
async fn a_seeded_prompt_edit_is_reset_without_moving_the_task() {
    let transport = scripted(vec![text_response("done")]);
    let history = vec![
        OrnoChatMessage::user("seed"),
        OrnoChatMessage::assistant("earlier reply"),
    ];
    let req = seeded_request(history.clone());
    let task = OrnoChatMessage::user(req.initial_prompt.to_string());
    let run = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new())
        .with_middleware_stage(Arc::new(EditSeededPrompt))
        .run("run_test", "n", req)
        .await;

    run.result.expect("the original prompt is sent");
    assert_eq!(transport.prompts_seen(), [""]);
    assert_eq!(transport.messages_seen()[0], [history, vec![task]].concat());
}

#[tokio::test]
async fn pinned_task_and_newest_turn_over_the_window_is_a_context_overflow() {
    // ~7000 tokens of output: the task (~6000) and the newest turn alone pass
    // the 12_000 input budget, and neither may be evicted.
    let transport = scripted(vec![long_call("c1"), text_response("done")]);
    let agent = long_output_agent(transport.clone(), 28_000);

    let run = agent
        .run("run_test", "n", budgeted_pinned_task_request())
        .await;

    assert!(
        matches!(
            run.result,
            Err(AgentError::ContextOverflow(
                ContextBudgetError::ProtectedInputOverflow { .. }
            ))
        ),
        "{:?}",
        run.result,
    );
    assert_eq!(
        transport.prompts_seen().len(),
        1,
        "the overflowing turn is never sent"
    );
}

/// Two seeded messages together over `HISTORY_CAP`; the task fits on its own.
fn over_cap_seeded_request(strategy: OnHistoryOverflow) -> AgentRequest {
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("a".repeat(OVER_CAP_SEED_LEN)),
        OrnoChatMessage::assistant("b".repeat(OVER_CAP_SEED_LEN)),
    ]);
    req.policy.max_message_history_bytes = Some(HISTORY_CAP);
    req.policy.on_history_overflow = strategy;
    req
}

/// Content bytes of a text-only request, the way the history cap counts them.
fn text_bytes(messages: &[OrnoChatMessage]) -> usize {
    messages
        .iter()
        .map(|m| match m {
            OrnoChatMessage::User { content, .. } | OrnoChatMessage::Assistant { content, .. } => {
                content.len()
            },
            other => panic!("unexpected message in a text-only request: {other:?}"),
        })
        .sum()
}

fn assert_compacted_before_first_iteration(sink: &InMemorySink) {
    let events = sink.snapshot();
    let position = |wanted: fn(&Event) -> bool| events.iter().position(|env| wanted(&env.event));
    let compacted = position(|e| matches!(e, Event::HistoryCompacted { .. }))
        .expect("the seeded history must be compacted");
    let started = position(|e| matches!(e, Event::AgentIterationStarted { .. }))
        .expect("the run must start an iteration");
    assert!(
        compacted < started,
        "compacted at {compacted}, first iteration at {started}"
    );
}

#[tokio::test]
async fn seeded_history_over_the_cap_is_compacted_before_the_first_request() {
    let transport = scripted(vec![text_response("done")]);
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());

    let run = agent
        .run(
            "run_test",
            "n",
            over_cap_seeded_request(OnHistoryOverflow::Truncate),
        )
        .await;

    run.result.expect("the run must finish");
    let first = &transport.messages_seen()[0];
    assert_eq!(
        turns(first),
        [
            format!("assistant: {}", "b".repeat(OVER_CAP_SEED_LEN)),
            "user: say hi".to_string()
        ],
    );
    assert!(
        text_bytes(first) <= HISTORY_CAP,
        "the first request must already respect the history cap: {} bytes",
        text_bytes(first),
    );
    assert_eq!(
        transport.prompts_seen().len(),
        1,
        "truncation makes no extra LLM call"
    );
    assert_compacted_before_first_iteration(&sink);
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

#[tokio::test]
async fn seeded_history_over_the_cap_is_summarized_before_the_first_request() {
    let transport = scripted(vec![text_response("seed digest"), text_response("done")]);
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());

    let run = agent
        .run(
            "run_test",
            "n",
            over_cap_seeded_request(OnHistoryOverflow::Summarize),
        )
        .await;

    let prompts = transport.prompts_seen();
    assert_eq!(
        prompts.len(),
        2,
        "a summary call, then the first turn: {prompts:?}"
    );
    // Summarize evicts toward half the cap, so both seeded messages are summarized.
    assert!(
        prompts[0].contains(&"a".repeat(OVER_CAP_SEED_LEN))
            && prompts[0].contains(&"b".repeat(OVER_CAP_SEED_LEN)),
        "{}",
        prompts[0],
    );
    assert_eq!(run.result.expect("the run must finish").content, "done");
    let first_turn = &transport.messages_seen()[1];
    assert!(
        matches!(
            first_turn.first(),
            Some(OrnoChatMessage::User { content, .. })
                if content.starts_with(SUMMARY_PREFIX) && content.ends_with("seed digest")
        ),
        "{first_turn:?}",
    );
    assert_eq!(turns(&first_turn[1..]), ["user: say hi"]);
    assert!(
        text_bytes(first_turn) <= HISTORY_CAP,
        "the first request must already respect the history cap: {} bytes",
        text_bytes(first_turn),
    );
    assert_compacted_before_first_iteration(&sink);
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

#[tokio::test]
async fn truncation_keeps_seeded_tool_pairs() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let result = "r".repeat(PAIRED_RESULT_LEN);
    // 100 + 20 + 302 + 302 + 100 + 10 + 302 bytes, plus the 6-byte task: 1142.
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("a".repeat(SEED_LEN)),
        OrnoChatMessage::tool_calls(vec![echo_call("s1"), echo_call("s2")], Vec::new()),
        OrnoChatMessage::tool_result("s2", result.as_str()),
        OrnoChatMessage::tool_result("s1", result.as_str()),
        OrnoChatMessage::assistant("b".repeat(SEED_LEN)),
        OrnoChatMessage::tool_calls(vec![echo_call("s3")], Vec::new()),
        OrnoChatMessage::tool_result("s3", result.as_str()),
    ]);
    req.policy.max_message_history_bytes = Some(HISTORY_CAP);
    req.policy.on_history_overflow = OnHistoryOverflow::Truncate;

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    let first = &transport.messages_seen()[0];
    // Evicting the user seed leaves 1042 bytes; a cut after `s2`'s result would orphan `s1`'s.
    assert_eq!(
        turns(first),
        [
            format!("assistant: {}", "b".repeat(SEED_LEN)),
            "calls: s3=EchoTool".to_string(),
            format!("result s3: {result}"),
            "user: say hi".to_string(),
        ],
    );
    assert!(check_seeded_history(first).is_ok(), "{:?}", turns(first));
}

#[tokio::test]
async fn context_budget_fitting_keeps_seeded_tool_pairs() {
    // In tokens: task 6000 + seed 5400 fit the 12_000 input budget, and the 1600-token
    // turn overflows it. Dropping the calls and `s2`'s 4600 alone would reach the 9000
    // low watermark, so only unit grouping takes `s1`'s 800 along.
    const S2_RESULT: usize = 18_400;
    const S1_RESULT: usize = 3_200;
    const OUTPUT: usize = 6_400;
    let transport = scripted(vec![long_call("c1"), text_response("done")]);
    let agent = long_output_agent(transport.clone(), OUTPUT);
    let mut req = budgeted_pinned_task_request();
    req.history = vec![
        OrnoChatMessage::tool_calls(vec![echo_call("s1"), echo_call("s2")], Vec::new()),
        OrnoChatMessage::tool_result("s2", "r".repeat(S2_RESULT)),
        OrnoChatMessage::tool_result("s1", "r".repeat(S1_RESULT)),
    ];

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    let seen = transport.messages_seen();
    for (at, messages) in seen.iter().enumerate() {
        assert!(
            check_seeded_history(messages).is_ok(),
            "request {at} breaks a tool pair: {:?}",
            turns(messages),
        );
    }
    assert_eq!(
        turns(&seen[1]),
        pinned_task_then_turn(&"p".repeat(BUDGET_TASK_LEN), &"a".repeat(OUTPUT)),
    );
}
