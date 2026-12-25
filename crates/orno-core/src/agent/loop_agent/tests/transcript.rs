//! `AgentRequest.history` in, `AgentRun.transcript` out: what a call adds to
//! the conversation, on success and on failure.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use crate::agent::loop_agent::turns::check_seeded_history;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::output_schema::missing_respond_feedback;
use crate::agent::{Agent, AgentRequest, INTERRUPTED_TOOL_RESULT, RESPOND_ACCEPTED_RESULT};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink, Redactor};
use crate::llm::{LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, ReasoningPart};
use crate::middleware::budget::{ContextBudgetError, ContextBudgetSettings, wire_input_bytes};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::middleware::{MiddlewareStage, ResolvedMiddleware, StageOutcome, StageRequest};
use crate::pipeline::OnHistoryOverflow;
use crate::test_support::agent::{
    EchoTool, FailingTransport, LongOutputTool, RecordingScriptedTransport, agent_with_tools,
    request, text_response, tool_calls_response,
};
use crate::tool::{ToolEffect, ToolHandler};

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

/// One line per message, so whole conversations compare with `assert_eq!`.
fn turns(messages: &[OrnoChatMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|m| match m {
            OrnoChatMessage::User { content, .. } => format!("user: {content}"),
            OrnoChatMessage::Assistant { content, .. } => format!("assistant: {content}"),
            OrnoChatMessage::ToolCalls { calls, .. } => {
                let calls: Vec<String> = calls
                    .iter()
                    .map(|c| format!("{}={}", c.call_id, c.fn_name))
                    .collect();
                format!("calls: {}", calls.join(", "))
            },
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } => format!("result {call_id}: {content}"),
        })
        .collect()
}

fn interrupted(call_id: &str) -> String {
    format!("result {call_id}: {INTERRUPTED_TOOL_RESULT}")
}

fn echo_call(call_id: &str) -> OrnoChatToolCall {
    OrnoChatToolCall {
        call_id: call_id.into(),
        fn_name: "EchoTool".into(),
        fn_arguments: json!({}),
    }
}

fn echo(call_id: &str) -> (&str, &'static str, Value) {
    (call_id, "EchoTool", json!({}))
}

fn echo_agent(transport: Arc<dyn LlmTransport>, sink: Arc<InMemorySink>) -> impl Agent {
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    agent_with_tools(transport, sink, vec![tool])
}

fn echo_request(max_iterations: u32, max_tool_calls: u32) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = max_iterations;
    req.policy.max_tool_calls = max_tool_calls;
    req.allowed_tools = vec!["EchoTool".into()];
    req
}

fn seeded_request(history: Vec<OrnoChatMessage>) -> AgentRequest {
    let mut req = request();
    req.history = history;
    req
}

fn scripted(script: Vec<LlmResponse>) -> Arc<RecordingScriptedTransport> {
    Arc::new(RecordingScriptedTransport::new(script))
}

fn assert_tool_call_budget_exceeded<T: std::fmt::Debug>(result: &Result<T, AgentError>) {
    assert!(
        matches!(
            result,
            Err(AgentError::BudgetExceeded {
                kind: BudgetKind::ToolCalls
            })
        ),
        "{result:?}",
    );
}

#[tokio::test]
async fn transcript_records_prompt_tool_turn_and_answer() {
    let transport = scripted(vec![
        tool_calls_response(&[echo("c1")]),
        text_response("done"),
    ]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", echo_request(2, 1)).await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi",
            "calls: c1=EchoTool",
            "result c1: echoed",
            "assistant: done"
        ],
    );
}

#[tokio::test]
async fn seeded_history_precedes_new_prompt() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let req = seeded_request(vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::assistant("b"),
    ]);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    assert_eq!(transport.prompts_seen()[0], "");
    assert_eq!(
        turns(&transport.messages_seen()[0]),
        ["user: a", "assistant: b", "user: say hi"],
    );
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

#[tokio::test]
async fn seeded_run_reports_the_new_prompt_as_excerpt() {
    let transport = scripted(vec![text_response("done")]);
    let sink = Arc::new(InMemorySink::new());
    let agent = echo_agent(transport, sink.clone());
    let req = seeded_request(vec![OrnoChatMessage::user("a")]);

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the run must finish");

    let excerpts: Vec<String> = sink
        .snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::LlmRequestStarted { prompt_excerpt, .. } => Some(prompt_excerpt),
            _ => None,
        })
        .collect();
    assert_eq!(excerpts, ["say hi"]);
}

#[tokio::test]
async fn history_less_request_is_unchanged() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));

    agent
        .run("run_test", "n", request())
        .await
        .result
        .expect("the run must finish");

    assert!(transport.messages_seen()[0].is_empty());
    assert_eq!(transport.prompts_seen(), ["say hi"]);
}

#[tokio::test]
async fn dangling_seeded_calls_are_closed_interrupted() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    // EchoTool is not in `allowed_tools`: the allowlist applies to new calls only.
    let req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "first"),
    ]);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    assert_eq!(
        turns(&transport.messages_seen()[0]),
        [
            "user: task".to_string(),
            "calls: c1=EchoTool, c2=EchoTool".to_string(),
            "result c1: first".to_string(),
            interrupted("c2"),
            "user: say hi".to_string(),
        ],
    );
    assert_eq!(
        turns(&run.transcript),
        [
            interrupted("c2"),
            "user: say hi".to_string(),
            "assistant: done".to_string()
        ],
    );
}

#[tokio::test]
async fn closed_seeded_turn_is_sent_as_is_and_charges_nothing() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    // The default policy allows one iteration and no tool calls.
    let req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "first"),
    ]);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("seeded tool calls must not spend the tool-call budget");
    assert_eq!(
        turns(&transport.messages_seen()[0]),
        [
            "user: task",
            "calls: c1=EchoTool",
            "result c1: first",
            "user: say hi"
        ],
    );
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

#[tokio::test]
async fn failure_mid_batch_returns_closed_transcript() {
    let transport = scripted(vec![tool_calls_response(&[echo("c1"), echo("c2")])]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", echo_request(2, 1)).await;

    assert_tool_call_budget_exceeded(&run.result);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=EchoTool".to_string(),
            "result c1: echoed".to_string(),
            interrupted("c2"),
        ],
    );
}

#[tokio::test]
async fn failure_before_any_reply_keeps_the_prompt() {
    let agent = echo_agent(
        Arc::new(FailingTransport::auth()),
        Arc::new(InMemorySink::new()),
    );

    let run = agent.run("run_test", "n", request()).await;

    assert!(
        matches!(
            run.result,
            Err(AgentError::Llm(LlmError::AuthFailed { .. }))
        ),
        "{:?}",
        run.result,
    );
    assert_eq!(turns(&run.transcript), ["user: say hi"]);
}

#[tokio::test]
async fn respond_finish_records_accepted_result() {
    let answer = json!({ "verdict": "ok" });
    let transport = scripted(vec![tool_calls_response(&[
        echo("c1"),
        ("c2", "Respond", answer.clone()),
        echo("c3"),
    ])]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(3, 4);
    req.output_schema = Some(json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
    }));

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(
        run.result
            .expect("a valid Respond must finish the run")
            .json,
        Some(answer),
    );
    // c3 came after `Respond` in the batch and never ran.
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=Respond".to_string(),
            "result c1: echoed".to_string(),
            format!("result c2: {RESPOND_ACCEPTED_RESULT}"),
        ],
    );
}

#[tokio::test]
async fn compaction_does_not_shrink_transcript() {
    // Two 600-byte tool turns overflow a 1000-byte cap, so the second turn
    // triggers a summary call between the tool turns and the answer.
    let long_call = |id: &str| tool_calls_response(&[(id, "LongOutputTool", json!({}))]);
    let transport = scripted(vec![
        long_call("c1"),
        long_call("c2"),
        text_response("read c1, nothing found"),
        text_response("done"),
    ]);
    let sink = Arc::new(InMemorySink::new());
    let tool: Arc<dyn ToolHandler> = Arc::new(LongOutputTool::new(600));
    let agent = agent_with_tools(transport.clone(), sink.clone(), vec![tool]);
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.policy.max_message_history_bytes = Some(1000);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
    req.allowed_tools = vec!["LongOutputTool".into()];

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    let compacted = sink
        .snapshot()
        .iter()
        .filter(|env| matches!(env.event, Event::HistoryCompacted { .. }))
        .count();
    assert_eq!(compacted, 1, "the run must actually compact its history");
    let output = "a".repeat(600);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=LongOutputTool".to_string(),
            format!("result c1: {output}"),
            "calls: c2=LongOutputTool".to_string(),
            format!("result c2: {output}"),
            "assistant: done".to_string(),
        ],
    );
}

#[tokio::test]
async fn empty_prompt_without_history_is_invalid() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = request();
    req.initial_prompt = Arc::from("");

    let run = agent.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(_))),
        "{:?}",
        run.result,
    );
    assert!(
        transport.prompts_seen().is_empty(),
        "an invalid request must not reach the model"
    );
}

#[tokio::test]
async fn empty_prompt_with_history_continues_the_conversation() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![OrnoChatMessage::user("a")]);
    req.initial_prompt = Arc::from("");

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("history alone is a valid conversation to continue");
    assert_eq!(transport.prompts_seen(), [""]);
    assert_eq!(turns(&transport.messages_seen()[0]), ["user: a"]);
    assert_eq!(turns(&run.transcript), ["assistant: done"]);
}

fn long_call(call_id: &str) -> LlmResponse {
    tool_calls_response(&[(call_id, "LongOutputTool", json!({}))])
}

fn long_output_agent(transport: Arc<dyn LlmTransport>, len: usize) -> LoopAgent {
    let tool: Arc<dyn ToolHandler> = Arc::new(LongOutputTool::new(len));
    agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool])
}

/// Like `agent_with_tools`, but the redactor knows `secret` as a credential.
fn agent_redacting(
    secret: &str,
    transport: Arc<dyn LlmTransport>,
    tools: Vec<Arc<dyn ToolHandler>>,
) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::new(&BTreeMap::from([(
            "K".to_string(),
            secret.to_string(),
        )]))),
        body_excerpt_max_bytes: 256,
        tools,
    })
}

fn email_privacy(action: PrivacyAction) -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "email".into(),
                action,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}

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

#[test]
fn request_serializes_history_only_when_present() {
    let bare = serde_json::to_value(request()).expect("serialize");
    assert!(bare.get("history").is_none(), "{bare}");
    let back: AgentRequest = serde_json::from_value(bare).expect("deserialize");
    assert!(back.history.is_empty());

    let seeded = seeded_request(vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::assistant("b"),
    ]);
    let json = serde_json::to_value(&seeded).expect("serialize");
    assert_eq!(
        json["history"],
        json!([{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}]),
    );
    let back: AgentRequest = serde_json::from_value(json).expect("deserialize");
    assert_eq!(turns(&back.history), ["user: a", "assistant: b"]);
}

fn verdict_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
    })
}

#[tokio::test]
async fn missing_respond_retry_turns_are_recorded() {
    let transport = scripted(vec![
        text_response("let me think"),
        tool_calls_response(&[("c1", "Respond", json!({ "verdict": "ok" }))]),
    ]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(3, 2);
    req.output_schema = Some(verdict_schema());

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the retried Respond must finish the run");
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "assistant: let me think".to_string(),
            format!("user: {}", missing_respond_feedback()),
            "calls: c1=Respond".to_string(),
            format!("result c1: {RESPOND_ACCEPTED_RESULT}"),
        ],
    );
}

#[tokio::test]
async fn truncated_tool_output_is_recorded_truncated() {
    let transport = scripted(vec![long_call("c1"), text_response("done")]);
    let agent = long_output_agent(transport, 1000);
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.policy.max_tool_output_bytes = Some(10);
    req.allowed_tools = vec!["LongOutputTool".into()];

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    // The 3-byte ellipsis counts against the 10-byte cap: 7 bytes of 'a' + '…'.
    assert_eq!(turns(&run.transcript)[2], "result c1: aaaaaaa…");
}

#[tokio::test]
async fn unrun_call_arguments_are_redacted_in_the_transcript() {
    const SECRET: &str = "sk-live-0123456789abcdef";
    let transport = scripted(vec![tool_calls_response(&[
        echo("c1"),
        ("c2", "EchoTool", json!({ "token": SECRET })),
    ])]);
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    let agent = agent_redacting(SECRET, transport, vec![tool]);

    let run = agent.run("run_test", "n", echo_request(2, 1)).await;

    assert_tool_call_budget_exceeded(&run.result);
    let unrun = run
        .transcript
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolCalls { calls, .. } => calls.get(1),
            _ => None,
        })
        .expect("the transcript must record the tool-call turn");
    assert_eq!(unrun.call_id, "c2");
    assert!(
        !unrun.fn_arguments.to_string().contains(SECRET),
        "{:?}",
        unrun.fn_arguments,
    );
    assert_eq!(turns(&run.transcript).last(), Some(&interrupted("c2")));
}

#[tokio::test]
async fn privacy_block_exit_closes_the_batch() {
    let transport = scripted(vec![tool_calls_response(&[echo("c1"), echo("c2")])]);
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(
        ToolEffect::ReadOnly,
        "reach me at bob@example.com",
    ));
    let agent = agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool]);
    let mut req = echo_request(2, 2);
    req.middleware = email_privacy(PrivacyAction::Block);

    let run = agent.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::PrivacyBlocked { .. })),
        "{:?}",
        run.result,
    );
    // c1 ran, but its result was withheld, so it is closed like c2.
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=EchoTool".to_string(),
            interrupted("c1"),
            interrupted("c2"),
        ],
    );
}

#[tokio::test]
async fn unknown_tool_exit_closes_the_batch() {
    let transport = scripted(vec![tool_calls_response(&[
        echo("c1"),
        ("c2", "Nope", json!({})),
    ])]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", echo_request(2, 0)).await;

    assert!(
        matches!(&run.result, Err(AgentError::UnknownToolCalled { name }) if name == "Nope"),
        "{:?}",
        run.result,
    );
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=Nope".to_string(),
            "result c1: echoed".to_string(),
            interrupted("c2"),
        ],
    );
}

#[tokio::test]
async fn early_validation_failure_returns_closures_and_prompt() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
    ]);
    req.policy.max_iterations = 0;

    let run = agent.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(_))),
        "{:?}",
        run.result,
    );
    assert!(transport.prompts_seen().is_empty());
    assert_eq!(
        turns(&run.transcript),
        [interrupted("c1"), "user: say hi".to_string()],
    );
}

fn signature(value: &str) -> ReasoningPart {
    ReasoningPart::Signature {
        signature: value.into(),
    }
}

fn thought(text: &str) -> ReasoningPart {
    ReasoningPart::Text { text: text.into() }
}

/// Signed thinking where only the first text matches the email recognizer.
fn reasoning_with_email() -> Vec<ReasoningPart> {
    vec![
        signature("sig-1"),
        thought("mail bob@example.com"),
        signature("sig-2"),
        thought("read the file first"),
    ]
}

/// `reasoning_with_email` minus the changed text: signatures and the unchanged text stay.
fn reasoning_without_email() -> Vec<ReasoningPart> {
    vec![
        signature("sig-1"),
        signature("sig-2"),
        thought("read the file first"),
    ]
}

fn with_email_reasoning(mut response: LlmResponse) -> LlmResponse {
    response.reasoning = reasoning_with_email();
    response
}

fn recorded_reasoning(transcript: &[OrnoChatMessage]) -> Vec<ReasoningPart> {
    transcript
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolCalls { reasoning, .. } => Some(reasoning.clone()),
            _ => None,
        })
        .expect("the transcript must record the tool-call turn")
}

#[rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn reasoning_changed_by_privacy_is_dropped_from_the_transcript(
    #[case] action: PrivacyAction,
) {
    let transport = scripted(vec![
        with_email_reasoning(tool_calls_response(&[echo("c1")])),
        text_response("done"),
    ]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("reasoning the policy would change must not fail the run");
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
    // The provider gets its own reasoning back unaltered.
    let second = &transport.messages_seen()[1];
    assert!(
        matches!(&second[0], OrnoChatMessage::ToolCalls { reasoning: sent, .. } if *sent == reasoning_with_email()),
        "{second:?}",
    );
}

#[tokio::test]
async fn reasoning_changed_by_privacy_is_dropped_when_the_batch_is_interrupted() {
    let transport = scripted(vec![with_email_reasoning(tool_calls_response(&[
        echo("c1"),
        echo("c2"),
    ]))]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    assert_tool_call_budget_exceeded(&run.result);
    assert_eq!(turns(&run.transcript).last(), Some(&interrupted("c2")));
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
}

#[tokio::test]
async fn reasoning_changed_by_privacy_is_dropped_when_respond_finishes() {
    let answer = json!({ "verdict": "ok" });
    let transport = scripted(vec![with_email_reasoning(tool_calls_response(&[(
        "c1",
        "Respond",
        answer.clone(),
    )]))]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 2);
    req.output_schema = Some(verdict_schema());
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(
        run.result
            .expect("a valid Respond must finish the run")
            .json,
        Some(answer),
    );
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
}

#[tokio::test]
async fn reasoning_left_unchanged_by_privacy_is_recorded_verbatim() {
    let mut response = tool_calls_response(&[echo("c1")]);
    response.reasoning = reasoning_without_email();
    let transport = scripted(vec![response, text_response("done")]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
}

fn block(data: Value) -> ReasoningPart {
    ReasoningPart::Block { data }
}

/// A `reasoning.text` detail as `OpenRouter` sends it, with readable text.
fn openrouter_text(text: &str) -> ReasoningPart {
    block(json!({
        "type": "reasoning.text",
        "text": text,
        "signature": null,
        "id": "rs_1",
        "format": "openai-responses-v1",
        "index": 0,
    }))
}

/// Blocks holding only encrypted data, with no text a policy could check.
fn opaque_blocks() -> Vec<ReasoningPart> {
    vec![
        block(json!({"type": "redacted_thinking", "data": "EuYBCkQYAiJA"})),
        block(json!({"type": "reasoning.encrypted", "data": "gAAAAABo", "id": "rs_3", "index": 1})),
    ]
}

#[rstest]
#[case::openrouter_text_with_email(
    PrivacyAction::Redact,
    vec![openrouter_text("mail bob@example.com"), thought("mail bob@example.com")],
    Vec::new(),
)]
#[case::openrouter_text_blocked(
    PrivacyAction::Block,
    vec![openrouter_text("mail bob@example.com"), thought("mail bob@example.com")],
    Vec::new(),
)]
#[case::thinking_block_with_email(
    PrivacyAction::Redact,
    vec![block(json!({"type": "thinking", "thinking": "mail bob@example.com", "signature": "sig-1"}))],
    Vec::new(),
)]
#[case::summary_block_with_email(
    PrivacyAction::Redact,
    vec![block(json!({"type": "reasoning.summary", "summary": "mail bob@example.com", "id": "rs_2", "index": 0}))],
    Vec::new(),
)]
#[case::text_under_an_unknown_key(
    PrivacyAction::Redact,
    vec![block(json!({"type": "reasoning.note", "content": "mail bob@example.com", "id": "rs_9", "index": 0}))],
    Vec::new(),
)]
// The block alone is clean, but it repeats reasoning whose text twin the policy changed.
#[case::clean_text_block_goes_with_changed_text(
    PrivacyAction::Redact,
    vec![
        openrouter_text("read the file first"),
        thought("read the file first; mail bob@example.com"),
    ],
    Vec::new(),
)]
#[case::opaque_blocks_are_kept(
    PrivacyAction::Redact,
    [opaque_blocks(), vec![thought("mail bob@example.com")]].concat(),
    opaque_blocks(),
)]
#[case::unchanged_reasoning_is_kept_verbatim(
    PrivacyAction::Redact,
    vec![openrouter_text("read the file first"), thought("read the file first")],
    vec![openrouter_text("read the file first"), thought("read the file first")],
)]
#[tokio::test]
async fn reasoning_blocks_follow_the_privacy_check(
    #[case] action: PrivacyAction,
    #[case] reasoning: Vec<ReasoningPart>,
    #[case] expected: Vec<ReasoningPart>,
) {
    let mut response = tool_calls_response(&[echo("c1")]);
    response.reasoning = reasoning.clone();
    let transport = scripted(vec![response, text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("reasoning the policy would change must not fail the run");
    assert_eq!(recorded_reasoning(&run.transcript), expected);
    let serialized = serde_json::to_string(&run.transcript).expect("serialize the transcript");
    assert!(!serialized.contains("bob@example.com"), "{serialized}");
    let second = &transport.messages_seen()[1];
    assert!(
        matches!(&second[0], OrnoChatMessage::ToolCalls { reasoning: sent, .. } if *sent == reasoning),
        "the provider must get its reasoning back unaltered: {second:?}",
    );
}

#[rstest]
#[case::orphan_result(
    vec![OrnoChatMessage::user("a"), OrnoChatMessage::tool_result("orphan-7", "r")],
    "orphan-7"
)]
#[case::orphan_after_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r"),
        OrnoChatMessage::tool_result("c9", "r"),
    ],
    "c9"
)]
#[case::open_batch_not_last(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r"),
        OrnoChatMessage::tool_calls(vec![echo_call("c3")], Vec::new()),
        OrnoChatMessage::tool_result("c3", "r"),
    ],
    "c2"
)]
#[case::late_result_for_an_earlier_closed_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::tool_calls(vec![echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c2", "r2"),
        OrnoChatMessage::tool_result("c1", "late"),
    ],
    "c1"
)]
#[case::duplicate_result_in_a_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::tool_result("c1", "again"),
        OrnoChatMessage::tool_result("c2", "r2"),
    ],
    "c1"
)]
#[case::result_after_a_message(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::user("b"),
        OrnoChatMessage::tool_result("c1", "late"),
    ],
    "c1"
)]
#[case::user_after_open_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::user("x"),
    ],
    "c2"
)]
#[case::assistant_after_open_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::assistant("b"),
    ],
    "c1"
)]
#[tokio::test]
async fn invalid_seeded_history_is_rejected(
    #[case] history: Vec<OrnoChatMessage>,
    #[case] offending_id: &str,
) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", seeded_request(history)).await;

    assert!(
        matches!(&run.result, Err(AgentError::InvalidPolicy(msg)) if msg.contains(offending_id)),
        "{:?}",
        run.result,
    );
    assert!(
        transport.prompts_seen().is_empty(),
        "an invalid history must not reach the model"
    );
    assert_eq!(turns(&run.transcript), ["user: say hi"]);
}

#[rstest]
#[case::results_out_of_order_then_open_last_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c2", "r2"),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::tool_calls(vec![echo_call("c3")], Vec::new()),
        OrnoChatMessage::tool_result("c3", "r3"),
        OrnoChatMessage::tool_calls(vec![echo_call("c4")], Vec::new()),
    ],
    vec![
        "user: a".to_string(),
        "calls: c1=EchoTool, c2=EchoTool".to_string(),
        "result c2: r2".to_string(),
        "result c1: r1".to_string(),
        "calls: c3=EchoTool".to_string(),
        "result c3: r3".to_string(),
        "calls: c4=EchoTool".to_string(),
        interrupted("c4"),
        "user: say hi".to_string(),
    ],
    vec![interrupted("c4"), "user: say hi".to_string(), "assistant: done".to_string()],
)]
#[case::messages_between_closed_batches(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::assistant("b"),
        OrnoChatMessage::user("c"),
        OrnoChatMessage::tool_calls(vec![echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c2", "r2"),
    ],
    vec![
        "user: a".to_string(),
        "calls: c1=EchoTool".to_string(),
        "result c1: r1".to_string(),
        "assistant: b".to_string(),
        "user: c".to_string(),
        "calls: c2=EchoTool".to_string(),
        "result c2: r2".to_string(),
        "user: say hi".to_string(),
    ],
    vec!["user: say hi".to_string(), "assistant: done".to_string()],
)]
#[tokio::test]
async fn valid_seeded_history_is_accepted(
    #[case] history: Vec<OrnoChatMessage>,
    #[case] first_request: Vec<String>,
    #[case] transcript: Vec<String>,
) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", seeded_request(history)).await;

    assert_eq!(
        run.result.expect("a valid history must run").content,
        "done"
    );
    // Only the open last batch gets a closure; answered calls are sent as they are.
    assert_eq!(turns(&transport.messages_seen()[0]), first_request);
    assert_eq!(turns(&run.transcript), transcript);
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

/// Provider, prompt and messages of one request.
type SeenRequest = (String, String, Vec<OrnoChatMessage>);

/// An embedder's transport serving only its own provider name.
#[derive(Default)]
struct MycorpTransport {
    seen: Mutex<Vec<SeenRequest>>,
}

#[async_trait::async_trait]
impl LlmTransport for MycorpTransport {
    async fn complete(&self, req: crate::llm::LlmRequest) -> Result<LlmResponse, LlmError> {
        if &*req.provider != "mycorp" {
            return Err(LlmError::ConfigError(format!(
                "mycorp transport got `{}`",
                req.provider
            )));
        }
        self.seen.lock().unwrap().push((
            req.provider.to_string(),
            req.prompt.to_string(),
            (*req.messages).clone(),
        ));
        Ok(text_response("done"))
    }
}

#[tokio::test]
async fn seeded_history_reaches_a_custom_provider_transport_with_one_new_user_turn() {
    let transport = Arc::new(MycorpTransport::default());
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::assistant("b"),
    ]);
    req.provider = Arc::from("mycorp");
    req.model = Arc::from("house-model");

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    let seen = transport.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    let (provider, prompt, messages) = &seen[0];
    assert_eq!(provider, "mycorp");
    assert_eq!(prompt, "");
    assert_eq!(turns(messages), ["user: a", "assistant: b", "user: say hi"]);
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

/// A transport whose wire format costs `surcharge` extra bytes per message.
struct SurchargedTransport {
    surcharge: usize,
    seen: Mutex<Vec<Vec<OrnoChatMessage>>>,
}

#[async_trait::async_trait]
impl LlmTransport for SurchargedTransport {
    async fn complete(&self, req: crate::llm::LlmRequest) -> Result<LlmResponse, LlmError> {
        self.seen.lock().unwrap().push((*req.messages).clone());
        Ok(text_response("done"))
    }

    fn estimate_input_bytes(&self, req: &crate::llm::LlmRequest) -> usize {
        wire_input_bytes(req) + self.surcharge * req.messages.len()
    }
}

/// The messages of the first request a transport with this per-message surcharge receives.
async fn first_request_under_budget(surcharge: usize) -> Vec<String> {
    let transport = Arc::new(SurchargedTransport {
        surcharge,
        seen: Mutex::new(Vec::new()),
    });
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(
        ["s0", "s1", "s2", "s3"]
            .iter()
            .enumerate()
            .map(|(at, text)| {
                if at % 2 == 0 {
                    OrnoChatMessage::user(*text)
                } else {
                    OrnoChatMessage::assistant(*text)
                }
            })
            .collect(),
    );
    req.policy.max_total_tokens = 1_000_000;
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 13_000,
            completion_reserve: 1_000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the run must finish");
    let seen = transport.seen.lock().unwrap();
    turns(&seen[0])
}

// Five messages at 11_000 surcharged bytes each exceed the 12_000-token input budget, while the
// generic estimate of the same messages is tiny; only the transport's estimate can evict.
#[tokio::test]
async fn context_budget_measures_with_the_transport_estimate() {
    const SURCHARGE: usize = 11_000;

    let generic = first_request_under_budget(0).await;
    let surcharged = first_request_under_budget(SURCHARGE).await;

    assert_eq!(
        generic,
        [
            "user: s0",
            "assistant: s1",
            "user: s2",
            "assistant: s3",
            "user: say hi"
        ]
    );
    assert!(
        !surcharged.contains(&"user: s0".to_string()),
        "the oldest seeded turn was kept: {surcharged:?}"
    );
    assert_eq!(surcharged.last().map(String::as_str), Some("user: say hi"));
}

const PROSE: &str = "Let me check the notes first.";
const ANSWER: &str = "Готово ✓ — ship on Friday";
const FOLLOW_UP: &str = "And the week after?";

fn tool_reasoning() -> Vec<ReasoningPart> {
    vec![thought("I should open the notes"), signature("sig-tool")]
}

fn final_reasoning() -> Vec<ReasoningPart> {
    vec![thought("the notes say Friday"), signature("sig-final")]
}

fn anthropic_block(data: Value) -> crate::llm::RawBlock {
    crate::llm::RawBlock {
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        data,
    }
}

fn search_call_block() -> crate::llm::RawBlock {
    anthropic_block(json!({
        "type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "q"},
    }))
}

fn search_result_block() -> crate::llm::RawBlock {
    anthropic_block(
        json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1", "content": []}),
    )
}

/// A tool turn with prose, reasoning and a raw block, then a reasoned UTF-8 answer.
fn conversation_script() -> Vec<LlmResponse> {
    let mut tool = tool_calls_response(&[echo("c1")]);
    tool.content = PROSE.into();
    tool.reasoning = tool_reasoning();
    tool.raw_blocks = vec![search_call_block()];
    let mut answer = text_response(ANSWER);
    answer.reasoning = final_reasoning();
    answer.raw_blocks = vec![search_result_block()];
    vec![tool, answer]
}

fn expected_transcript() -> Value {
    json!([
        {"role": "user", "content": "say hi"},
        {
            "role": "tool_calls",
            "calls": [{"call_id": "c1", "fn_name": "EchoTool", "fn_arguments": {}}],
            "content": PROSE,
            "reasoning": tool_reasoning(),
            "raw": [search_call_block()],
        },
        {"role": "tool_result", "call_id": "c1", "content": "echoed"},
        {
            "role": "assistant",
            "content": ANSWER,
            "reasoning": final_reasoning(),
            "raw": [search_result_block()],
        },
    ])
}

/// An embedder's own transport: `complete` only, so `stream` is the trait default.
struct HouseTransport(crate::llm::ScriptedTransport);

#[async_trait::async_trait]
impl LlmTransport for HouseTransport {
    async fn complete(&self, req: crate::llm::LlmRequest) -> Result<LlmResponse, LlmError> {
        self.0.complete(req).await
    }
}

#[derive(Debug, Clone, Copy)]
enum Provider {
    Scripted,
    House,
}

/// The transport and the directory its request sink writes to.
fn content_transport(
    provider: Provider,
    script: Vec<LlmResponse>,
) -> (Arc<dyn LlmTransport>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let scripted = crate::llm::ScriptedTransport::new(script)
        .with_request_sink(dir.path().join("requests.jsonl"));
    let transport: Arc<dyn LlmTransport> = match provider {
        Provider::Scripted => Arc::new(scripted),
        Provider::House => Arc::new(HouseTransport(scripted)),
    };
    (transport, dir)
}

/// Every request the transport received, in order.
fn seen_requests(dir: &tempfile::TempDir) -> Vec<crate::llm::LlmRequest> {
    std::fs::read_to_string(dir.path().join("requests.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn content_request(provider: Provider) -> AgentRequest {
    let mut req = echo_request(3, 1);
    if matches!(provider, Provider::House) {
        req.provider = Arc::from("mycorp");
        req.model = Arc::from("house-model");
    }
    req
}

fn observe(req: &mut AgentRequest) -> Arc<crate::test_support::observer::RecordingObserver> {
    let observer = Arc::new(crate::test_support::observer::RecordingObserver::default());
    let as_dyn: Arc<dyn crate::llm::StreamObserver> = observer.clone();
    req.stream = Some(as_dyn);
    observer
}

#[rstest]
#[tokio::test]
async fn transcript_keeps_reasoning_tool_turn_prose_and_raw_blocks(
    #[values(Provider::Scripted, Provider::House)] provider: Provider,
    #[values(false, true)] streamed: bool,
) {
    let (transport, sink) = content_transport(provider, conversation_script());
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = content_request(provider);
    let observer = streamed.then(|| observe(&mut req));

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, ANSWER);
    assert_eq!(
        serde_json::to_value(&run.transcript).unwrap(),
        expected_transcript()
    );
    let seen = seen_requests(&sink);
    assert_eq!(
        serde_json::to_value(&seen[1].messages[0]).unwrap(),
        expected_transcript()[1],
        "the next request carries the tool turn's prose, reasoning and raw blocks"
    );
    if let (Some(observer), Provider::Scripted) = (observer, provider) {
        assert_eq!(observer.texts().concat(), format!("{PROSE}{ANSWER}"));
        assert_eq!(
            observer.reasoning().concat(),
            "I should open the notesthe notes say Friday"
        );
    }
}

#[rstest]
#[tokio::test]
async fn resumed_call_sends_history_then_one_new_user_turn(
    #[values(Provider::Scripted, Provider::House)] provider: Provider,
    #[values(false, true)] streamed: bool,
) {
    let mut script = conversation_script();
    script.push(text_response("Ok, noted."));
    let (transport, sink) = content_transport(provider, script);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut first_req = content_request(provider);
    let mut second_req = content_request(provider);
    if streamed {
        observe(&mut first_req);
        observe(&mut second_req);
    }

    let first = agent.run("run_test", "n", first_req).await;
    first.result.expect("the first call must finish");
    assert_eq!(
        serde_json::to_value(&first.transcript).unwrap(),
        expected_transcript()
    );
    second_req.history = first.transcript.clone();
    second_req.initial_prompt = Arc::from(FOLLOW_UP);
    let second = agent.run("run_test", "n", second_req).await;

    second.result.expect("the resumed call must finish");
    let seen = seen_requests(&sink);
    assert_eq!(seen.len(), 3, "two turns, then one resumed request");
    let (prompt, messages) = (&*seen[2].prompt, &*seen[2].messages);
    assert_eq!(
        prompt, "",
        "the new turn travels in messages when history is supplied"
    );
    let mut expected = serde_json::to_value(&first.transcript).unwrap();
    expected
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": FOLLOW_UP}));
    assert_eq!(serde_json::to_value(messages).unwrap(), expected);
    let follow_ups = messages
        .iter()
        .filter(|m| matches!(m, OrnoChatMessage::User { content, .. } if content == FOLLOW_UP))
        .count();
    assert_eq!(follow_ups, 1);
    assert_eq!(
        serde_json::to_value(&second.transcript).unwrap(),
        json!([
            {"role": "user", "content": FOLLOW_UP},
            {"role": "assistant", "content": "Ok, noted."},
        ])
    );
}

fn final_reasoning_in(transcript: &[OrnoChatMessage]) -> Vec<ReasoningPart> {
    transcript
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::Assistant { reasoning, .. } => Some(reasoning.clone()),
            _ => None,
        })
        .expect("the transcript must record the answer")
}

fn tool_turn_prose_in(messages: &[OrnoChatMessage]) -> String {
    messages
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolCalls { content, .. } => Some(content.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no tool-call turn in {messages:?}"))
}

#[rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn final_reasoning_changed_by_privacy_is_dropped_from_the_transcript(
    #[case] action: PrivacyAction,
) {
    let transport = scripted(vec![with_email_reasoning(text_response("done"))]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = request();
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("reasoning the policy would change must not fail the run");
    assert_eq!(
        final_reasoning_in(&run.transcript),
        reasoning_without_email()
    );
}

#[tokio::test]
async fn tool_turn_prose_is_redacted_in_the_transcript_and_the_next_request() {
    let mut tool = tool_calls_response(&[echo("c1")]);
    tool.content = "mail bob@example.com first".into();
    let transport = scripted(vec![tool, text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("redacted prose must not fail the run");
    assert_eq!(
        tool_turn_prose_in(&run.transcript),
        "mail [REDACTED:EMAIL] first"
    );
    assert_eq!(
        tool_turn_prose_in(&transport.messages_seen()[1]),
        "mail [REDACTED:EMAIL] first"
    );
}

#[rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn seeded_tool_turn_prose_is_protected_on_the_provider_copy(#[case] action: PrivacyAction) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::ToolCalls {
            calls: vec![echo_call("c1")],
            content: "mail bob@example.com".into(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        },
        OrnoChatMessage::tool_result("c1", "echoed"),
    ]);
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    match action {
        PrivacyAction::Redact => {
            run.result.expect("redacted prose must not fail the run");
            assert_eq!(
                tool_turn_prose_in(&transport.messages_seen()[0]),
                "mail [REDACTED:EMAIL]"
            );
        },
        PrivacyAction::Block => {
            assert!(
                matches!(run.result, Err(AgentError::PrivacyBlocked { .. })),
                "{:?}",
                run.result
            );
            assert!(transport.messages_seen().is_empty());
        },
    }
}
