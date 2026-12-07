//! `AgentRequest.history` in, `AgentRun.transcript` out: what a call adds to
//! the conversation, on success and on failure.

use std::sync::Arc;

use serde_json::{Value, json};

use super::helpers::{
    EchoTool, FailingTransport, LongOutputTool, RecordingScriptedTransport, agent_with_tools,
    request, text_response, tool_calls_response,
};
use crate::agent::{Agent, AgentRequest, INTERRUPTED_TOOL_RESULT, RESPOND_ACCEPTED_RESULT};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink};
use crate::llm::{LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall};
use crate::pipeline::OnHistoryOverflow;
use crate::tool::{ToolEffect, ToolHandler};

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

    assert!(
        matches!(
            run.result,
            Err(AgentError::BudgetExceeded {
                kind: BudgetKind::ToolCalls
            })
        ),
        "{:?}",
        run.result,
    );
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
