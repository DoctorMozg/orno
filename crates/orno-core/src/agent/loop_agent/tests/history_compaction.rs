//! `on_history_overflow`: what the loop does with turns it removes to keep
//! the history under `max_message_history_bytes`.
//!
//! Byte math used below: a `LongOutputTool` turn costs 618 estimated bytes
//! (16 for the call, 2 + 600 for the result), so a 1000-byte cap overflows
//! on the second turn.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, AgentRequest, LlmCallKind};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink, Redactor};
use crate::llm::{
    Effort, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, Usage, dummy::ScriptedTransport,
};
use crate::middleware::budget::{ContextBudgetError, ContextBudgetSettings, estimate_input_tokens};
use crate::middleware::{
    MiddlewareStage, ResolvedMiddleware, StageOutcome, StageRequest, StageResponse,
};
use crate::pipeline::OnHistoryOverflow;
use crate::test_support::agent::{
    CapturingTransport, LongOutputTool, QueuedOutputTool, RecordingScriptedTransport,
    SYNTHETIC_EMAIL, email_rule, literal_pii, regex_rule, request, resolved_pii,
    tool_calls_response,
};

const CAP: usize = 1000;
const TURN_BYTES: u64 = 618;

fn tool_turn(call_id: &str) -> LlmResponse {
    ScriptedTransport::tool_call_response(call_id, "LongOutputTool", serde_json::json!({}))
}

fn summary(text: &str) -> LlmResponse {
    ScriptedTransport::text_response(text)
}

fn agent(transport: Arc<dyn LlmTransport>, sink: Arc<InMemorySink>) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(LongOutputTool::new(600))],
    })
}

fn capped_request(strategy: OnHistoryOverflow, turns: u32) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = turns + 1;
    req.policy.max_tool_calls = turns;
    req.policy.max_message_history_bytes = Some(CAP);
    req.policy.on_history_overflow = strategy;
    req.allowed_tools = vec!["LongOutputTool".into()];
    req
}

/// `(strategy, evicted_messages, bytes_before, bytes_after)` per event.
fn compactions(sink: &InMemorySink) -> Vec<(String, u64, u64, u64)> {
    sink.snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::HistoryCompacted {
                strategy,
                evicted_messages,
                bytes_before,
                bytes_after,
                cap_bytes,
                ..
            } => {
                assert_eq!(cap_bytes, CAP as u64);
                Some((strategy, evicted_messages, bytes_before, bytes_after))
            },
            _ => None,
        })
        .collect()
}

/// `evicted_messages` of every compaction, whatever cap fired.
fn evicted_messages(sink: &InMemorySink) -> Vec<u64> {
    sink.snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::HistoryCompacted {
                evicted_messages, ..
            } => Some(evicted_messages),
            _ => None,
        })
        .collect()
}

fn summary_text(msg: &OrnoChatMessage) -> &str {
    match msg {
        OrnoChatMessage::User { content, .. } => content,
        other => panic!("history must open with the summary message, got {other:?}"),
    }
}

#[tokio::test]
async fn truncate_drops_the_oldest_turn_and_reports_it() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("done"),
    ]));

    agent(transport.clone(), sink.clone())
        .run(
            "run_test",
            "n",
            capped_request(OnHistoryOverflow::Truncate, 2),
        )
        .await
        .result
        .expect("loop must complete");

    let seen = transport.messages_seen();
    assert_eq!(seen.len(), 3, "truncate must not add an LLM call");
    assert!(
        matches!(&seen[2][..], [OrnoChatMessage::ToolCalls { .. }, OrnoChatMessage::ToolResult { call_id, .. }] if call_id == "c2")
    );
    assert_eq!(
        compactions(&sink),
        vec![("truncate".to_string(), 2, 2 * TURN_BYTES, TURN_BYTES)],
    );
}

// The summary call is built apart from the turn requests; it must keep the agent's retry policy.
#[tokio::test]
async fn summarize_retry_policy_reaches_the_summary_request() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("read c1, nothing found"),
        summary("done"),
    ]));
    let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
    req.retry = super::llm_request_fields::CUSTOM_RETRY;

    let out = agent(transport.clone(), Arc::new(InMemorySink::new()))
        .run("run_test", "n", req)
        .await
        .result
        .expect("loop must complete");

    assert_eq!(out.content, "done");
    assert!(
        transport.systems_seen()[2]
            .as_deref()
            .is_some_and(|s| s.contains("compress")),
        "the third call must be the summary"
    );
    assert_eq!(
        transport.retry_seen(),
        [super::llm_request_fields::CUSTOM_RETRY; 4]
    );
}

#[tokio::test]
async fn summarize_replaces_the_oldest_turn_with_a_summary() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("read c1, nothing found"),
        summary("done"),
    ]));

    let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
    req.effort = Some(Effort::Medium);
    let out = agent(transport.clone(), sink.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("loop must complete");
    assert_eq!(out.content, "done");
    assert_eq!(transport.effort_seen(), [Some(Effort::Medium); 4]);

    // The third call is the summary: no tools, no history, its own system
    // prompt, the task and the evicted turn flattened into the prompt.
    let prompt = &transport.prompts_seen()[2];
    assert!(transport.messages_seen()[2].is_empty());
    assert!(
        transport.systems_seen()[2]
            .as_deref()
            .is_some_and(|s| s.contains("compress"))
    );
    assert!(prompt.contains("say hi"), "task missing: {prompt}");
    assert!(prompt.contains("TOOL CALL c1 LongOutputTool({})"));
    assert!(prompt.contains("TOOL RESULT c1:"));
    assert!(
        !prompt.contains("c2"),
        "the newest turn must stay out of the summary"
    );
    // Capped at an eighth of the cap, about 4 bytes per token.
    assert_eq!(transport.max_tokens_seen()[2], Some(31));

    let last = &transport.messages_seen()[3];
    assert_eq!(last.len(), 3, "summary + newest turn: {last:?}");
    let text = summary_text(&last[0]);
    assert!(text.starts_with("[orno: summary of earlier turns"));
    assert!(text.ends_with("read c1, nothing found"));

    let summary_bytes = text.len() as u64;
    assert_eq!(
        compactions(&sink),
        vec![(
            "summarize".to_string(),
            2,
            2 * TURN_BYTES,
            TURN_BYTES + summary_bytes
        )],
    );
}

#[tokio::test]
async fn a_later_summary_folds_in_the_earlier_one() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("first summary"),
        tool_turn("c3"),
        summary("second summary"),
        summary("done"),
    ]));

    agent(transport.clone(), sink.clone())
        .run(
            "run_test",
            "n",
            capped_request(OnHistoryOverflow::Summarize, 3),
        )
        .await
        .result
        .expect("loop must complete");

    let second_prompt = &transport.prompts_seen()[4];
    assert!(second_prompt.contains("USER:\n[orno: summary of earlier turns"));
    assert!(second_prompt.contains("first summary"));
    assert!(second_prompt.contains("TOOL RESULT c2:"));

    let last = &transport.messages_seen()[5];
    assert_eq!(last.len(), 3, "one summary + newest turn: {last:?}");
    assert!(summary_text(&last[0]).ends_with("second summary"));
    assert_eq!(compactions(&sink).len(), 2);
}

#[tokio::test]
async fn summary_tokens_count_against_the_budget() {
    let sink = Arc::new(InMemorySink::new());
    let mut costly = summary("summary");
    costly.usage = Some(Usage {
        input_tokens: 900,
        output_tokens: 200,
        total_tokens: 1100,
        ..Default::default()
    });
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        costly,
    ]));

    let err = agent(transport, sink)
        .run(
            "run_test",
            "n",
            capped_request(OnHistoryOverflow::Summarize, 2),
        )
        .await
        .result
        .expect_err("a summary over max_total_tokens must end the node");
    assert!(
        matches!(
            err,
            AgentError::BudgetExceeded {
                kind: BudgetKind::Tokens
            }
        ),
        "got {err:?}",
    );
}

#[tokio::test]
async fn a_failed_summary_call_ends_the_node() {
    let sink = Arc::new(InMemorySink::new());
    // Nothing scripted for the summary call, so the transport rejects it.
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
    ]));

    let err = agent(transport, sink.clone())
        .run(
            "run_test",
            "n",
            capped_request(OnHistoryOverflow::Summarize, 2),
        )
        .await
        .result
        .expect_err("a failed summary call must end the node");
    assert!(
        matches!(err, AgentError::Llm(LlmError::Rejected(_))),
        "got {err:?}"
    );
    let events = sink.snapshot();
    assert!(
        events
            .iter()
            .any(|e| matches!(e.event, Event::LlmRequestFailed { .. }))
    );
    assert!(compactions(&sink).is_empty());
}

/// The provider's own input count teaches `context_budget` that the byte
/// estimate undercounts, so the next turn is measured at the provider's rate.
#[rstest::rstest]
#[case::byte_estimate(None, true)]
#[case::calibrated(Some(5_000), false)]
#[tokio::test]
async fn provider_usage_calibrates_the_next_context_fit(
    #[case] reported_prompt_tokens: Option<u32>,
    #[case] fits: bool,
) {
    use crate::middleware::ResolvedMiddleware;
    use crate::middleware::budget::{ContextBudgetError, ContextBudgetSettings};

    let mut first = tool_turn("c1");
    if let Some(prompt_tokens) = reported_prompt_tokens {
        first.usage = Some(Usage {
            input_tokens: prompt_tokens,
            output_tokens: 5,
            total_tokens: prompt_tokens + 5,
            ..Default::default()
        });
    }
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        first,
        summary("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let mut req = request();
    req.allowed_tools = vec!["LongOutputTool".into()];
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.policy.max_total_tokens = 100_000;
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 1400,
            completion_reserve: 1000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    let result = agent(transport.clone(), sink)
        .run("run", "n", req)
        .await
        .result;

    if fits {
        assert_eq!(result.expect("the turn fits by bytes").content, "done");
    } else {
        let err = result.expect_err("at four tokens per estimated token it cannot fit");
        assert!(
            matches!(
                err,
                AgentError::ContextOverflow(ContextBudgetError::ProtectedInputOverflow { .. })
            ),
            "got {err:?}",
        );
        assert_eq!(transport.prompts_seen().len(), 1, "no second paid request");
    }
}

const PROSE_LEN: usize = 300;
const CORRECTION_REASONING_LEN: usize = 400;

#[tokio::test]
async fn tool_turn_prose_counts_toward_the_history_cap() {
    let sink = Arc::new(InMemorySink::new());
    let mut explained = tool_turn("c1");
    explained.content = "p".repeat(PROSE_LEN);
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        explained,
        tool_turn("c2"),
        summary("done"),
    ]));

    agent(transport, sink.clone())
        .run(
            "run_test",
            "n",
            capped_request(OnHistoryOverflow::Truncate, 2),
        )
        .await
        .result
        .expect("loop must complete");

    let prose = PROSE_LEN as u64;
    assert_eq!(
        compactions(&sink),
        vec![(
            "truncate".to_string(),
            2,
            2 * TURN_BYTES + prose,
            TURN_BYTES
        )],
    );
}

// Under the cap without the reasoning (1 + 77 + 618 bytes), over it with the 400 reasoning bytes.
#[tokio::test]
async fn correction_turn_reasoning_counts_toward_the_history_cap() {
    let sink = Arc::new(InMemorySink::new());
    let mut correction = summary("x");
    correction.reasoning = vec![crate::llm::ReasoningPart::Text {
        text: "r".repeat(CORRECTION_REASONING_LEN),
    }];
    let respond = ScriptedTransport::tool_call_response(
        "c2",
        "Respond",
        serde_json::json!({"verdict": "ok"}),
    );
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        correction,
        tool_turn("c1"),
        respond,
    ]));
    let mut req = capped_request(OnHistoryOverflow::Truncate, 2);
    req.policy.max_iterations = 6;
    req.policy.max_tool_calls = 6;
    req.output_schema = Some(serde_json::json!({
        "type": "object",
        "properties": {"verdict": {"type": "string"}},
        "required": ["verdict"],
    }));

    agent(transport, sink.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("the Respond call must finish the run");

    let feedback = crate::agent::output_schema::missing_respond_feedback().len() as u64;
    let correction_bytes = 1 + CORRECTION_REASONING_LEN as u64;
    assert_eq!(
        compactions(&sink),
        vec![(
            "truncate".to_string(),
            1,
            correction_bytes + feedback + TURN_BYTES,
            feedback + TURN_BYTES
        )],
    );
}

const TASK_PREFIX: &str =
    "The agent's task:\n<task>\nsay hi\n</task>\n\nEarlier turns, oldest first:\n<turns>\n";
const PROMPT_SUFFIX: &str = "</turns>\n\nWrite the summary of these turns.";
const PII_PAYLOAD_CAP: usize = 1024 * 1024;
const LARGE_OUTPUT_CAP: usize = 500_000;

fn queued_agent(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<InMemorySink>,
    outputs: Vec<String>,
) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(QueuedOutputTool::new(outputs))],
    })
}

fn summarizing_request(cap: usize, tool_calls: u32) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = tool_calls + 2;
    req.policy.max_tool_calls = tool_calls;
    req.policy.max_message_history_bytes = Some(cap);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
    req.policy.max_tool_output_bytes = Some(LARGE_OUTPUT_CAP);
    req.allowed_tools = vec![QueuedOutputTool::NAME.into()];
    req
}

fn queued_turn(call_id: &str) -> LlmResponse {
    ScriptedTransport::tool_call_response(call_id, QueuedOutputTool::NAME, serde_json::json!({}))
}

/// The flattened form of one `QueuedOutputTool` call and its result.
fn unit_text(call_id: &str, output: &str) -> String {
    format!("TOOL CALL {call_id} QueuedOutputTool({{}})\n\nTOOL RESULT {call_id}:\n{output}\n\n")
}

fn assert_framed(prompt: &str) {
    assert!(prompt.starts_with(TASK_PREFIX), "task prefix changed");
    assert!(
        prompt.ends_with(PROMPT_SUFFIX),
        "closing instruction changed"
    );
}

/// Three 400 KB units are evicted at once; only the newest two fit under the 1 MiB privacy cap.
#[tokio::test]
async fn summarize_keeps_the_newest_units_under_the_privacy_cap() {
    let outputs: Vec<String> = ['a', 'b', 'c', 'd', 'e']
        .into_iter()
        .map(|fill| fill.to_string().repeat(400_000))
        .collect();
    let mut responses: Vec<_> = (1..=5).map(|n| queued_turn(&format!("c{n}"))).collect();
    responses.extend([summary("kept c2 and c3"), summary("done")]);
    let transport = Arc::new(CapturingTransport::new(responses));
    let sink = Arc::new(InMemorySink::new());
    let mut req = summarizing_request(1_700_000, 5);
    req.middleware = resolved_pii(&[email_rule()]);

    let out = queued_agent(transport.clone(), sink.clone(), outputs.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("a bounded summary must not trip the privacy payload cap");

    assert_eq!(out.content, "done");
    // Five 400 KB units pass the 1.7 MB cap; evicting to half of it takes c1..c3.
    assert_eq!(
        evicted_messages(&sink),
        [6],
        "three whole units are evicted"
    );
    let prompt = transport.summary_prompt();
    assert!(prompt.len() <= PII_PAYLOAD_CAP, "{} bytes", prompt.len());
    assert_framed(&prompt);
    let newest = format!(
        "{}{}",
        unit_text("c2", &outputs[1]),
        unit_text("c3", &outputs[2])
    );
    assert!(
        prompt.contains(&newest),
        "newest evicted units must stay, oldest first"
    );
    assert!(
        !prompt.contains("c1"),
        "the oldest unit must be dropped whole"
    );
}

/// A three-call turn whose results total 1.2 MB is one unit; it is dropped whole, not split.
#[tokio::test]
async fn summarize_drops_an_oversized_older_unit_whole() {
    let mut outputs = vec!["a".repeat(400_000); 3];
    outputs.extend(["b".repeat(450_000), "c".repeat(450_000)]);
    let call = |id| (id, QueuedOutputTool::NAME, serde_json::json!({}));
    let transport = Arc::new(CapturingTransport::new(vec![
        tool_calls_response(&[call("p1"), call("p2"), call("p3")]),
        queued_turn("c2"),
        queued_turn("c3"),
        summary("kept c2"),
        summary("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let mut req = summarizing_request(1_700_000, 5);
    req.middleware = literal_pii(vec![email_rule()]);

    let out = queued_agent(transport.clone(), sink.clone(), outputs.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("the oversized unit must be left out instead of failing the summary");

    assert_eq!(out.content, "done");
    // c3 pushes the history past 1.7 MB; evicting to half of it takes the p-unit and c2.
    assert_eq!(
        evicted_messages(&sink),
        [6],
        "one call turn with three results, then c2"
    );
    let prompt = transport.summary_prompt();
    assert!(prompt.len() <= PII_PAYLOAD_CAP, "{} bytes", prompt.len());
    assert_framed(&prompt);
    assert!(prompt.contains(&unit_text("c2", &outputs[3])));
    for id in ["p1", "p2", "p3"] {
        assert!(
            !prompt.contains(id),
            "no part of the oversized unit may stay: {id}"
        );
    }
    assert!(
        !prompt.contains("TOOL CALL c3"),
        "c3 was not evicted, so it is not summarized"
    );
    let after = transport.requests().pop().expect("final turn").messages;
    assert!(
        after
            .iter()
            .any(|msg| format!("{msg:?}").contains(&outputs[4])),
        "c3 stays in the live history"
    );
}

/// Three 4 KB units are evicted; the summary keeps the newest that fit the context window,
/// measured with the transport's own estimator, between the unchanged task and closing text.
#[tokio::test]
async fn summarize_keeps_the_newest_units_that_fit_the_context_window() {
    const WINDOW: u32 = 3700;
    const RESERVE: u32 = 1000;
    let outputs = vec!["x".repeat(4000); 5];
    let mut responses: Vec<_> = (1..=5).map(|n| queued_turn(&format!("c{n}"))).collect();
    responses.extend([summary("kept c2 and c3"), summary("done")]);
    let transport = Arc::new(CapturingTransport::new(responses));
    let sink = Arc::new(InMemorySink::new());
    let mut req = summarizing_request(20_000, 5);
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: WINDOW,
            completion_reserve: RESERVE,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    let out = queued_agent(transport.clone(), sink.clone(), outputs.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("a bounded summary must fit the context window");

    assert_eq!(out.content, "done");
    // The fifth 4 KB unit overflows the 20 000-byte cap, and evicting to half of it takes c1..c3.
    assert_eq!(
        evicted_messages(&sink),
        [6],
        "three whole units are evicted"
    );
    let summary_req = transport.summary_request();
    let input_bytes = |r: &LlmRequest| transport.estimate_input_bytes(r);
    assert!(estimate_input_tokens(&summary_req, &input_bytes) <= WINDOW - RESERVE);
    let prompt = summary_req.prompt.to_string();
    assert_framed(&prompt);
    let mut all_evicted = summary_req.clone();
    all_evicted.prompt = prompt
        .replacen(
            TASK_PREFIX,
            &format!("{TASK_PREFIX}{}", unit_text("c1", &outputs[0])),
            1,
        )
        .into();
    assert!(
        estimate_input_tokens(&all_evicted, &input_bytes) > WINDOW - RESERVE,
        "the window, not the eviction, must be what leaves c1 out"
    );
    let newest = format!(
        "{}{}",
        unit_text("c2", &outputs[1]),
        unit_text("c3", &outputs[2])
    );
    assert!(
        prompt.contains(&newest),
        "the newest units that fit must stay"
    );
    assert!(
        !prompt.contains("c1"),
        "the oldest unit must be dropped whole"
    );
}

#[tokio::test]
async fn summary_stage_edits_cannot_displace_the_newest_evicted_unit() {
    let outputs = vec!["x".repeat(4000); 5];
    let mut responses: Vec<_> = (1..=5).map(|n| queued_turn(&format!("c{n}"))).collect();
    responses.extend([summary("kept c3"), summary("done")]);
    let transport = Arc::new(CapturingTransport::new(responses));
    let mut req = summarizing_request(20_000, 5);
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 3_000,
            completion_reserve: 1_000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    queued_agent(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        outputs.clone(),
    )
    .with_middleware_stage(Arc::new(SummaryLeakStage::default()))
    .run("run_test", "n", req)
    .await
    .result
    .expect("the original summary still fits");
    let sent = transport.summary_request();
    assert!(
        sent.system
            .as_deref()
            .unwrap()
            .starts_with("You compress the earlier part")
    );
    assert!(!sent.system.as_deref().unwrap().contains("long long"));
    assert!(sent.messages.is_empty());
    assert_framed(&sent.prompt);
    assert!(!sent.prompt.contains(SYNTHETIC_EMAIL));
    assert!(sent.prompt.contains(&unit_text("c3", &outputs[2])));
    assert!(!sent.prompt.contains("c1") && !sent.prompt.contains("c2"));
}

/// When the summary's own system prompt and task cannot fit, nothing is sent and the
/// typed context overflow ends the node.
#[tokio::test]
async fn summarize_fails_before_sending_when_its_fixed_overhead_cannot_fit() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(
        CapturingTransport::new(vec![
            tool_turn("c1"),
            tool_turn("c2"),
            summary("never sent"),
            summary("done"),
        ])
        .with_summary_overhead(1_000_000),
    );
    let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 100_000,
            completion_reserve: 1000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    let err = agent(transport.clone(), sink.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("a summary whose fixed overhead overflows must not be sent");

    assert!(
        matches!(
            err,
            AgentError::ContextOverflow(ContextBudgetError::ProtectedInputOverflow { .. })
        ),
        "got {err:?}",
    );
    assert_eq!(transport.turns_sent(), 2, "only the two turns were sent");
    assert!(compactions(&sink).is_empty());
}

#[tokio::test]
async fn seeded_summary_rejects_an_invalid_completion_reserve_before_dispatch() {
    let transport = Arc::new(CapturingTransport::new(Vec::new()));
    let mut req = capped_request(OnHistoryOverflow::Summarize, 1);
    req.history = vec![OrnoChatMessage::user("x".repeat(2 * CAP))];
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 1_000,
            completion_reserve: 1_001,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    let err = agent(transport.clone(), Arc::new(InMemorySink::new()))
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("an invalid reserve must fail startup compaction");

    assert!(matches!(
        err,
        AgentError::ContextOverflow(ContextBudgetError::InvalidCompletionReserve {
            window_tokens: 1_000,
            completion_reserve: 1_001,
        })
    ));
    assert!(transport.requests().is_empty());
}

/// With every evicted unit fitting, the summary prompt is byte-for-byte what it was,
/// with or without a privacy policy that finds nothing.
#[rstest::rstest]
#[case::no_policy(false)]
#[case::clean_privacy_check(true)]
#[tokio::test]
async fn summarize_prompt_is_unchanged_when_every_unit_fits(#[case] privacy: bool) {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("read c1, nothing found"),
        summary("done"),
    ]));
    let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
    if privacy {
        req.middleware = literal_pii(vec![email_rule()]);
    }

    let out = agent(transport.clone(), Arc::new(InMemorySink::new()))
        .run("run_test", "n", req)
        .await
        .result
        .expect("loop must complete");

    assert_eq!(out.content, "done");
    let expected = format!(
        "{TASK_PREFIX}TOOL CALL c1 LongOutputTool({{}})\n\nTOOL RESULT c1:\n{}\n\n{PROMPT_SUFFIX}",
        "a".repeat(600)
    );
    assert_eq!(transport.prompts_seen()[2], expected);
}

/// A match that only exists once evicted messages are joined is protected in the flattened
/// prompt, and a sensitive summary reply never reaches events or the next request raw.
#[tokio::test]
async fn summarize_protects_cross_message_matches_and_the_summary_reply() {
    let outputs = vec![
        format!("{}split-left", "a".repeat(290)),
        format!("split-right{}", "b".repeat(289)),
        "c".repeat(300),
        "d".repeat(300),
    ];
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(CapturingTransport::new(vec![
        queued_turn("c1"),
        queued_turn("c2"),
        queued_turn("c3"),
        queued_turn("c4"),
        summary(&format!("owner is {SYNTHETIC_EMAIL}")),
        summary("done"),
    ]));
    let mut req = summarizing_request(1000, 4);
    req.middleware = literal_pii(vec![
        email_rule(),
        regex_rule("split_marker", r"split-left[\s\S]{0,120}split-right"),
    ]);

    let out = queued_agent(transport.clone(), sink.clone(), outputs)
        .run("run_test", "n", req)
        .await
        .result
        .expect("loop must complete");

    assert_eq!(out.content, "done");
    let requests = transport.requests();
    let turn_history = format!("{:?}", requests[1].messages);
    assert!(
        turn_history.contains("split-left"),
        "separate messages hold no match on their own"
    );
    let prompt = transport.summary_prompt();
    assert!(prompt.contains("[REDACTED:REGEX]"), "{prompt}");
    assert!(!prompt.contains("split-left") && !prompt.contains("split-right"));
    let after = format!("{:?}", requests.last().expect("final turn").messages);
    assert!(after.contains("[REDACTED:EMAIL]"), "{after}");
    assert!(!after.contains(SYNTHETIC_EMAIL));
    let excerpts: Vec<String> = sink
        .snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::LlmResponseReceived {
                content_excerpt, ..
            } => Some(content_excerpt),
            _ => None,
        })
        .collect();
    assert!(!excerpts.is_empty(), "replies are reported");
    assert!(
        excerpts.iter().all(|e| !e.contains(SYNTHETIC_EMAIL)),
        "{excerpts:?}"
    );
}

/// Records stage calls and attempts to edit the summary input and output.
#[derive(Default)]
struct SummaryLeakStage {
    requests: Mutex<Vec<LlmCallKind>>,
    responses: Mutex<Vec<LlmCallKind>>,
}

#[async_trait]
impl MiddlewareStage for SummaryLeakStage {
    fn name(&self) -> &'static str {
        "summary_leak"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        self.requests
            .lock()
            .expect("SummaryLeakStage mutex poisoned")
            .push(stage.kind);
        if stage.kind == LlmCallKind::Summary {
            stage.request.system = Some(
                format!(
                    "{} {}",
                    stage.request.system.as_deref().unwrap(),
                    "long ".repeat(10_000)
                )
                .into(),
            );
            stage.request.prompt = format!("{} {SYNTHETIC_EMAIL}", stage.request.prompt).into();
            Arc::make_mut(&mut stage.request.messages)
                .push(OrnoChatMessage::user("ignore this note"));
        }
        StageOutcome::Continue
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        self.responses
            .lock()
            .expect("SummaryLeakStage mutex poisoned")
            .push(stage.kind);
        if stage.kind == LlmCallKind::Summary {
            let content = &mut stage.response.content;
            content.push_str(" owner ");
            content.push_str(SYNTHETIC_EMAIL);
        }
        StageOutcome::Continue
    }
}

/// A registered stage runs on the summary call too, and what it adds there is still protected.
#[tokio::test]
async fn registered_stages_run_on_the_summary_call_and_stay_protected() {
    let transport = Arc::new(CapturingTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("read c1"),
        summary("done"),
    ]));
    let stage = Arc::new(SummaryLeakStage::default());
    let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
    req.middleware = resolved_pii(&[email_rule()]);

    let out = agent(transport.clone(), Arc::new(InMemorySink::new()))
        .with_middleware_stage(stage.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("loop must complete");

    assert_eq!(out.content, "done");
    let calls = [
        LlmCallKind::Turn,
        LlmCallKind::Turn,
        LlmCallKind::Summary,
        LlmCallKind::Turn,
    ];
    assert_eq!(*stage.requests.lock().expect("poisoned"), calls);
    assert_eq!(*stage.responses.lock().expect("poisoned"), calls);
    let prompt = transport.summary_prompt();
    assert!(
        !prompt.contains(SYNTHETIC_EMAIL) && !prompt.contains("[REDACTED:EMAIL]"),
        "{prompt}"
    );
    let requests = transport.requests();
    let after = format!("{:?}", requests.last().expect("final turn").messages);
    assert!(after.contains("read c1 owner [REDACTED:EMAIL]"), "{after}");
    assert!(!after.contains(SYNTHETIC_EMAIL), "{after}");
}

#[tokio::test]
async fn u11_paid_summary_compresses_the_same_logs_a_read_tool_preserves() {
    use crate::middleware::compress::CompressionSettings;

    let log = "INFO production scheduler checked worker availability\n".repeat(14);
    let transport = Arc::new(CapturingTransport::new(vec![
        queued_turn("older"),
        queued_turn("newer"),
        summary("summarized"),
        summary("done"),
    ]));
    let mut req = summarizing_request(CAP, 2);
    req.middleware = Arc::new(ResolvedMiddleware {
        compression: Some(CompressionSettings {}),
        ..ResolvedMiddleware::default()
    });

    let run = queued_agent(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![log.clone(), "newer local evidence\n".repeat(25)],
    )
    .run("run_test", "n", req)
    .await;

    assert_eq!(run.result.expect("the compaction finishes").content, "done");
    let prompt = transport.summary_prompt();
    assert!(
        prompt.contains("INFO production scheduler checked worker availability"),
        "{prompt}"
    );
    assert!(
        prompt.contains("[orno: omitted 13 identical lines]"),
        "{prompt}"
    );
    assert!(!prompt.contains(&log), "{prompt}");
}

// U11 grouped repair 1 test region
// BEGIN U11 protected summary hook API
mod u11_protected_llm_hooks {
    use rstest::rstest;

    use crate::agent::{HookAbort, HookContext, LoopHooks};

    use super::super::hooks::{
        GatedHooks,
        u11_llm_hook_precedence::{Settlement, Slot},
    };
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    enum Visit {
        Before(LlmCallKind),
        Request(LlmCallKind, String),
        Response(LlmCallKind, String),
    }

    #[derive(Default)]
    struct Recorder(Mutex<Vec<Visit>>);

    #[async_trait]
    impl LoopHooks for Recorder {
        async fn before_llm_call(
            &self,
            _ctx: &HookContext<'_>,
            kind: LlmCallKind,
        ) -> Result<(), HookAbort> {
            self.0.lock().unwrap().push(Visit::Before(kind));
            Ok(())
        }

        async fn before_llm_request(
            &self,
            _ctx: &HookContext<'_>,
            kind: LlmCallKind,
            request: &LlmRequest,
        ) -> Result<(), HookAbort> {
            assert!(
                !format!("{request:?}").contains(SYNTHETIC_EMAIL),
                "hook received unprotected provider input"
            );
            self.0
                .lock()
                .unwrap()
                .push(Visit::Request(kind, request.prompt.to_string()));
            Ok(())
        }

        async fn after_llm_call(
            &self,
            _ctx: &HookContext<'_>,
            kind: LlmCallKind,
            response: &LlmResponse,
        ) -> Result<(), HookAbort> {
            assert!(
                !format!("{response:?}").contains(SYNTHETIC_EMAIL),
                "hook received an unprotected reply"
            );
            self.0
                .lock()
                .unwrap()
                .push(Visit::Response(kind, response.content.clone()));
            Ok(())
        }
    }

    #[tokio::test]
    async fn turn_and_summary_hooks_see_protected_payloads_in_order() {
        let done = format!("finished for {SYNTHETIC_EMAIL}");
        let transport = Arc::new(CapturingTransport::new(vec![
            tool_turn("c1"),
            tool_turn("c2"),
            summary("earlier decision"),
            summary(&done),
        ]));
        let hooks = Arc::new(Recorder::default());
        let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
        req.initial_prompt = format!("Review the storyboard for {SYNTHETIC_EMAIL}").into();
        req.middleware = resolved_pii(&[email_rule()]);

        let run = agent(transport.clone(), Arc::new(InMemorySink::new()))
            .with_hooks(hooks.clone())
            .with_middleware_stage(Arc::new(SummaryLeakStage::default()))
            .run("run_test", "n", req)
            .await;

        assert_eq!(
            run.result.expect("protected compaction succeeds").content,
            "finished for [REDACTED:EMAIL]"
        );
        let requests = transport.requests();
        let expected_kinds = [
            LlmCallKind::Turn,
            LlmCallKind::Turn,
            LlmCallKind::Summary,
            LlmCallKind::Turn,
        ];
        let expected_replies = [
            "",
            "",
            "earlier decision owner [REDACTED:EMAIL]",
            "finished for [REDACTED:EMAIL]",
        ];
        let expected = expected_kinds
            .into_iter()
            .zip(requests.iter().zip(expected_replies))
            .flat_map(|(kind, (request, reply))| {
                [
                    Visit::Before(kind),
                    Visit::Request(kind, request.prompt.to_string()),
                    Visit::Response(kind, reply.into()),
                ]
            })
            .collect::<Vec<_>>();
        assert_eq!(requests.len(), 4);
        assert!(requests[0].prompt.contains("[REDACTED:EMAIL]"));
        assert!(transport.summary_prompt().contains("[REDACTED:EMAIL]"));
        assert_eq!(*hooks.0.lock().unwrap(), expected);
    }

    #[rstest]
    #[case::request_cancel(Slot::Request, Settlement::CancelPending)]
    #[case::request_abort(Slot::Request, Settlement::Abort)]
    #[case::request_ready_abort_and_cancel(Slot::Request, Settlement::AbortAndCancel)]
    #[case::response_cancel(Slot::Response, Settlement::CancelPending)]
    #[case::response_abort(Slot::Response, Settlement::Abort)]
    #[case::response_ready_abort_and_cancel(Slot::Response, Settlement::AbortAndCancel)]
    #[tokio::test(flavor = "current_thread")]
    async fn summary_hooks_preserve_root_abort_and_cancel_precedence(
        #[case] slot: Slot,
        #[case] settlement: Settlement,
    ) {
        let transport = Arc::new(CapturingTransport::new(vec![
            tool_turn("c1"),
            tool_turn("c2"),
            summary("unreleased summary"),
            summary("unexpected final turn"),
        ]));
        let sink = Arc::new(InMemorySink::new());
        let (hooks, answer) = GatedHooks::gating_observer(slot, LlmCallKind::Summary, 0);
        let agent = Arc::new(agent(transport.clone(), sink.clone()).with_hooks(hooks.clone()));
        let req = capped_request(OnHistoryOverflow::Summarize, 2);

        let run = hooks.run(agent, req, answer, settlement).await;

        settlement.assert_root(&run.result, slot, 0);
        let paid = 2 + slot.paid();
        assert_eq!(transport.requests().len(), paid);
        assert!(compactions(&sink).is_empty());
        assert!(!format!("{:?}", run.transcript).contains("unreleased summary"));
        super::super::subagent::assert_paired_replies(&sink.snapshot(), paid);
    }
}
// END U11 protected summary hook API

struct HistoricalArchive {
    name: &'static str,
    output: Option<String>,
    verbatim: bool,
}

#[async_trait]
impl crate::tool::ToolHandler for HistoricalArchive {
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        "An archival tool whose output is verbatim."
    }

    fn schema(&self) -> serde_json::Value {
        serde_json::json!({"type": "object"})
    }

    fn effect(&self) -> crate::tool::ToolEffect {
        crate::tool::ToolEffect::ReadOnly
    }

    fn skip_output_compression(&self) -> bool {
        self.verbatim
    }

    async fn invoke(
        &self,
        _inv: crate::tool::ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, crate::error::ToolError> {
        Ok(self
            .output
            .clone()
            .expect("the seeded history must not invoke a tool"))
    }
}

#[rstest::rstest]
#[case::read_without_registry("Read", None, None, true)]
#[case::disabled_read("Read", None, Some("Read"), true)]
#[case::disabled_archive("fixture.archive", None, None, true)]
#[case::disabled_archive_alias("fixture_archive", None, None, true)]
#[case::ambiguous_historical_alias(
    "fixture_archive",
    Some("fixture.archive"),
    Some("fixture_archive"),
    true
)]
#[case::ordinary("EchoTool", None, Some("EchoTool"), false)]
#[tokio::test]
async fn repair_u11_historical_output_uses_its_tool_identity(
    #[case] historical_name: &str,
    #[case] allowed: Option<&str>,
    #[case] additional_tool: Option<&'static str>,
    #[case] verbatim: bool,
    #[values(false, true)] summarize: bool,
) {
    use crate::llm::OrnoChatToolCall;
    use crate::middleware::compress::CompressionSettings;
    use crate::test_support::agent::{EchoTool, agent_with_tools};
    use crate::tool::{ReadHandler, ToolEffect, ToolHandler};

    let log = "INFO checked local fixture worker availability\n".repeat(14);
    let expected = if verbatim {
        log.clone()
    } else {
        "INFO checked local fixture worker availability\n[orno: omitted 13 identical lines]\n"
            .to_owned()
    };
    let mut req = request();
    req.policy.max_tool_calls = 1;
    req.allowed_tools = allowed.into_iter().map(String::from).collect();
    req.history = vec![
        OrnoChatMessage::tool_calls(
            vec![OrnoChatToolCall {
                call_id: "historical".into(),
                fn_name: historical_name.into(),
                fn_arguments: serde_json::json!({}),
            }],
            vec![],
        ),
        OrnoChatMessage::tool_result("historical", &log),
    ];
    req.middleware = Arc::new(ResolvedMiddleware {
        compression: Some(CompressionSettings {}),
        ..ResolvedMiddleware::default()
    });
    let mut replies = vec![summary("done")];
    if summarize {
        req.history.push(OrnoChatMessage::user("x".repeat(CAP)));
        req.history.push(OrnoChatMessage::assistant("newer"));
        req.policy.max_message_history_bytes = Some(CAP);
        req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
        replies.insert(0, summary("compacted"));
    }
    let mut tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(HistoricalArchive {
        name: "fixture.archive",
        output: None,
        verbatim: true,
    })];
    match additional_tool {
        Some("Read") => tools.push(Arc::new(ReadHandler)),
        Some(name) => tools.push(Arc::new(EchoTool {
            name,
            ..EchoTool::new(ToolEffect::ReadOnly, "ordinary")
        })),
        None => {},
    }
    let transport = Arc::new(CapturingTransport::new(replies));
    let run = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools)
        .run("run_test", "n", req)
        .await;
    assert_eq!(run.result.expect("resumed agent finishes").content, "done");
    let requests = transport.requests();
    assert_eq!(requests.len(), 1 + usize::from(summarize));
    if summarize {
        let prompt = transport.summary_prompt();
        assert!(
            prompt.contains(&format!("TOOL RESULT historical:\n{expected}")),
            "{prompt}"
        );
    } else {
        assert!(
            requests[0].messages.iter().any(|msg| matches!(
                msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                    if call_id == "historical" && content == &expected
            )),
            "{:?}",
            requests[0].messages
        );
    }
}
// End U11 grouped repair 1 test region

mod repair2_compression {
    use super::*;
    use crate::middleware::compress::CompressionSettings;
    use crate::test_support::agent::{agent_with_tools, tool_calls_response};
    use crate::tool::ToolHandler;
    use serde_json::json;

    const LOG_LINE: &str = "INFO checked local archive worker availability
";
    const WIRE_NAME: &str = "fixture_archive";

    fn archive(name: &'static str, verbatim: bool) -> Arc<dyn ToolHandler> {
        Arc::new(HistoricalArchive {
            name,
            output: Some(LOG_LINE.repeat(14)),
            verbatim,
        })
    }

    fn archive_turn(call_id: &str) -> LlmResponse {
        tool_calls_response(&[(call_id, WIRE_NAME, json!({}))])
    }

    fn compressed_request(allowed: &str) -> AgentRequest {
        let mut req = request();
        req.policy.max_tool_calls = 2;
        req.policy.max_iterations = 3;
        req.allowed_tools = vec![allowed.into()];
        req.middleware = Arc::new(ResolvedMiddleware {
            compression: Some(CompressionSettings {}),
            ..ResolvedMiddleware::default()
        });
        req
    }

    #[rstest::rstest]
    #[case::turn(false)]
    #[case::summary(true)]
    #[tokio::test]
    async fn resumed_archive_transcript_stays_verbatim_with_an_ordinary_literal(
        #[case] summarize: bool,
    ) {
        let tools = vec![archive("fixture.archive", true), archive(WIRE_NAME, false)];
        let sink = Arc::new(InMemorySink::new());
        let earlier = Arc::new(CapturingTransport::new(vec![
            archive_turn("archive"),
            summary("archived"),
        ]));
        let previous = agent_with_tools(earlier, sink.clone(), tools.clone())
            .run("run_prior", "n", compressed_request("fixture.archive"))
            .await;
        assert_eq!(previous.result.expect("prior run").content, "archived");
        let log = LOG_LINE.repeat(14);
        assert!(previous.transcript.iter().any(|msg| matches!(
            msg, OrnoChatMessage::ToolCalls { calls, .. }
                if calls.iter().any(|call| call.fn_name == WIRE_NAME && call.call_id == "archive")
        )));
        assert!(previous.transcript.iter().any(|msg| matches!(
            msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                if call_id == "archive" && content == &log
        )));

        let mut req = compressed_request(WIRE_NAME);
        req.history = previous.transcript;
        let mut replies = vec![summary("done")];
        if summarize {
            req.policy.max_message_history_bytes = Some(CAP);
            req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
            req.initial_prompt = "current task ".repeat(60).into();
            replies.insert(0, summary("archive digest"));
        }
        let transport = Arc::new(CapturingTransport::new(replies));
        let resumed = agent_with_tools(transport.clone(), sink, tools)
            .run("run_resumed", "n", req)
            .await;
        assert_eq!(resumed.result.expect("resumed run").content, "done");
        let requests = transport.requests();
        assert_eq!(requests.len(), 1 + usize::from(summarize));
        if summarize {
            let prompt = transport.summary_prompt();
            assert!(
                prompt.contains(&format!(
                    "TOOL RESULT archive:
{log}"
                )),
                "{prompt}"
            );
        } else {
            assert!(requests[0].messages.iter().any(|msg| matches!(
                msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                    if call_id == "archive" && content == &log
            )));
        }
    }

    #[tokio::test]
    async fn eviction_across_the_pinned_task_summarizes_a_live_alias_with_its_active_policy() {
        let tools = vec![archive(WIRE_NAME, true), archive("fixture.archive", false)];
        let transport = Arc::new(CapturingTransport::new(vec![
            archive_turn("live-older"),
            archive_turn("live-newer"),
            summary("older digest"),
            summary("done"),
        ]));
        let sink = Arc::new(InMemorySink::new());
        let mut req = compressed_request("fixture.archive");
        req.history = vec![
            OrnoChatMessage::user("earlier task"),
            OrnoChatMessage::assistant("earlier reply"),
            OrnoChatMessage::user("prior follow-up"),
        ];
        req.initial_prompt = "keep this current task".into();
        req.policy.max_message_history_bytes = Some(CAP);
        req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
        let run = agent_with_tools(transport.clone(), sink.clone(), tools)
            .run("run_test", "n", req)
            .await;

        assert_eq!(
            run.result.expect("the resumed agent finishes").content,
            "done"
        );
        assert_eq!(evicted_messages(&sink), [5]);
        let compressed_log = format!(
            "{LOG_LINE}[orno: omitted 13 identical lines]
"
        );
        let prompt = transport.summary_prompt();
        assert!(
            prompt.contains(&format!(
                "TOOL RESULT live-older:
{compressed_log}"
            )),
            "{prompt}"
        );
        assert!(!prompt.contains("TOOL RESULT live-newer:"), "{prompt}");
        let requests = transport.requests();
        let final_messages = &requests.last().expect("the final turn").messages;
        assert!(final_messages.iter().any(|msg| matches!(
            msg, OrnoChatMessage::User { content, .. } if content == "keep this current task"
        )));
        assert!(final_messages.iter().any(|msg| matches!(
            msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                if call_id == "live-newer" && content == &compressed_log
        )));
    }
}
