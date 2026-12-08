//! `LoopHooks`: what an embedder sees before each model call, before a batch
//! of tool calls runs and after each tool result, and what an abort leaves.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use super::helpers::{
    DottedEchoTool, LongOutputTool, RecordingScriptedTransport, agent_with_tools, request,
    text_response, tool_calls_response,
};
use super::subagent::child_agent_config;
use crate::agent::loop_agent::LoopAgent;
use crate::agent::output_schema::final_turn_notice;
use crate::agent::{
    Agent, AgentRequest, AgentRun, AssistantTurn, HookAbort, HookContext, INTERRUPTED_TOOL_RESULT,
    LlmCallKind, LoopHooks, RESPOND_ACCEPTED_RESULT,
};
use crate::error::{AgentError, ToolError};
use crate::events::{Event, EventSink, InMemorySink};
use crate::llm::{LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, ReasoningPart};
use crate::pipeline::{AgentConfig, OnHistoryOverflow};
use crate::tool::{SubagentHandler, ToolEffect, ToolHandler, ToolInvocation};

const ABORT_REASON: &str = "spend ledger refused";
const COUNTED: &str = "counted";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hook {
    BeforeLlmCall,
    BeforeDispatch,
    AfterResult,
}

impl Hook {
    /// The name `AgentError::HookAborted` reports for this hook.
    fn name(self) -> &'static str {
        match self {
            Self::BeforeLlmCall => "before_llm_call",
            Self::BeforeDispatch => "before_dispatch",
            Self::AfterResult => "after_result",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Seen {
    BeforeLlmCall(&'static str),
    BeforeDispatch {
        content: String,
        call_ids: Vec<String>,
        reasoning: Vec<ReasoningPart>,
    },
    /// `message` is the serialized result, since `OrnoChatMessage` has no `PartialEq`.
    AfterResult {
        call_id: String,
        message: Value,
    },
}

impl Seen {
    fn hook(&self) -> Hook {
        match self {
            Self::BeforeLlmCall(_) => Hook::BeforeLlmCall,
            Self::BeforeDispatch { .. } => Hook::BeforeDispatch,
            Self::AfterResult { .. } => Hook::AfterResult,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Entry {
    seen: Seen,
    run_id: String,
    node_id: String,
    agent_name: String,
    depth: u32,
    iteration: u32,
}

/// Logs every hook call and aborts at the `n`th (zero-based) call of one hook.
#[derive(Default)]
struct RecordingHooks {
    log: Mutex<Vec<Entry>>,
    abort_at: Option<(Hook, usize)>,
}

impl RecordingHooks {
    fn aborting_at(hook: Hook, nth: usize) -> Self {
        Self {
            log: Mutex::default(),
            abort_at: Some((hook, nth)),
        }
    }

    fn log(&self) -> Vec<Entry> {
        self.log
            .lock()
            .expect("RecordingHooks mutex poisoned")
            .clone()
    }

    fn hooks(&self) -> Vec<Hook> {
        self.log().iter().map(|e| e.seen.hook()).collect()
    }

    fn results(&self) -> Vec<(String, Value)> {
        self.log()
            .into_iter()
            .filter_map(|e| match e.seen {
                Seen::AfterResult { call_id, message } => Some((call_id, message)),
                _ => None,
            })
            .collect()
    }

    fn observe(&self, ctx: &HookContext<'_>, seen: Seen) -> Result<(), HookAbort> {
        let hook = seen.hook();
        let mut log = self.log.lock().expect("RecordingHooks mutex poisoned");
        let nth = log.iter().filter(|e| e.seen.hook() == hook).count();
        log.push(Entry {
            seen,
            run_id: ctx.run_id.to_owned(),
            node_id: ctx.node_id.to_owned(),
            agent_name: ctx.agent_name.to_owned(),
            depth: ctx.depth,
            iteration: ctx.iteration,
        });
        if self.abort_at == Some((hook, nth)) {
            return Err(HookAbort::new(ABORT_REASON.to_owned()));
        }
        Ok(())
    }
}

#[async_trait]
impl LoopHooks for RecordingHooks {
    async fn before_llm_call(
        &self,
        ctx: &HookContext<'_>,
        kind: LlmCallKind,
    ) -> Result<(), HookAbort> {
        let kind = match kind {
            LlmCallKind::Turn => "turn",
            LlmCallKind::Summary => "summary",
        };
        self.observe(ctx, Seen::BeforeLlmCall(kind))
    }

    async fn before_dispatch(
        &self,
        ctx: &HookContext<'_>,
        turn: &AssistantTurn<'_>,
    ) -> Result<(), HookAbort> {
        let seen = Seen::BeforeDispatch {
            content: turn.content.to_owned(),
            call_ids: turn.calls.iter().map(|c| c.call_id.clone()).collect(),
            reasoning: turn.reasoning.to_vec(),
        };
        self.observe(ctx, seen)
    }

    async fn after_result(
        &self,
        ctx: &HookContext<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        let seen = Seen::AfterResult {
            call_id: call.call_id.clone(),
            message: serde_json::to_value(result).expect("a tool result serializes"),
        };
        self.observe(ctx, seen)
    }
}

/// Read-only tool that counts its invocations.
#[derive(Default)]
struct CountingTool {
    calls: AtomicUsize,
}

impl CountingTool {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ToolHandler for CountingTool {
    fn name(&self) -> &str {
        "CountingTool"
    }
    fn description(&self) -> &str {
        "Counts its calls."
    }
    fn schema(&self) -> Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(COUNTED.to_owned())
    }
}

/// One line per message, so transcripts compare with `assert_eq!`.
fn turns(messages: &[OrnoChatMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|m| match m {
            OrnoChatMessage::User { content, .. } => format!("user: {content}"),
            OrnoChatMessage::Assistant { content, .. } => format!("assistant: {content}"),
            OrnoChatMessage::ToolCalls { calls, .. } => {
                let ids: Vec<&str> = calls.iter().map(|c| c.call_id.as_str()).collect();
                format!("calls: {}", ids.join(", "))
            },
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } => format!("result {call_id}: {content}"),
        })
        .collect()
}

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

fn counted(call_id: &str) -> (&str, &'static str, Value) {
    (call_id, "CountingTool", json!({}))
}

fn scripted(script: Vec<LlmResponse>) -> Arc<RecordingScriptedTransport> {
    Arc::new(RecordingScriptedTransport::new(script))
}

fn counting_request() -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 2;
    req.allowed_tools = vec!["CountingTool".into()];
    req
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

fn assert_aborted_by(result: &Result<impl std::fmt::Debug, AgentError>, hook: Hook) {
    match result {
        Err(AgentError::HookAborted { hook: name, reason }) => {
            assert_eq!(name, hook.name());
            assert_eq!(reason, ABORT_REASON);
        },
        other => panic!("expected HookAborted at {}, got {other:?}", hook.name()),
    }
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

#[tokio::test]
async fn subagent_hooks_carry_depth() {
    let sink = Arc::new(InMemorySink::new());
    let transport = scripted(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({"prompt": "do thing"}))]),
        text_response("child done"),
        text_response("all done"),
    ]);
    let hooks = Arc::new(RecordingHooks::default());
    let agent = hooked_subagents(
        transport,
        sink,
        hooks.clone(),
        vec![("child", child_agent_config())],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, "all done");
    let observed: Vec<(Hook, String, u32)> = hooks
        .log()
        .into_iter()
        .map(|e| (e.seen.hook(), e.agent_name, e.depth))
        .collect();
    let at = |hook: Hook, agent: &str, depth: u32| (hook, agent.to_string(), depth);
    assert_eq!(
        observed,
        [
            at(Hook::BeforeLlmCall, "greeter", 0),
            at(Hook::BeforeDispatch, "greeter", 0),
            at(Hook::BeforeLlmCall, "child", 1),
            at(Hook::AfterResult, "greeter", 0),
            at(Hook::BeforeLlmCall, "greeter", 0),
        ],
    );
}

/// Parent loop with `hooks` and one `SubagentHandler` per child; the children
/// run on this same loop, so they share the hooks.
fn hooked_subagents(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<dyn EventSink>,
    hooks: Arc<RecordingHooks>,
    children: Vec<(&'static str, AgentConfig)>,
    extra: Vec<Arc<dyn ToolHandler>>,
) -> Arc<LoopAgent> {
    Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let mut tools = extra;
        for (name, config) in children {
            tools.push(Arc::new(SubagentHandler::new(
                format!("subagent.{name}"),
                name.into(),
                config,
                weak.clone(),
                sink.clone(),
            )));
        }
        agent_with_tools(transport, sink, tools).with_hooks(hooks)
    })
}

#[rstest]
#[case::child(1)]
#[case::grandchild(2)]
#[tokio::test]
async fn subagent_hook_abort_ends_the_root_run(#[case] depth: u32) {
    // The nth count is shared across depths, so nth == depth aborts the
    // first model call made at `depth`.
    let hooks = Arc::new(RecordingHooks::aborting_at(
        Hook::BeforeLlmCall,
        depth as usize,
    ));
    let mut child = child_agent_config();
    let mut children = Vec::new();
    let mut script = vec![tool_calls_response(&[
        ("c1", "subagent_child", json!({"prompt": "go"})),
        counted("c2"),
    ])];
    if depth == 2 {
        child.allowed_tools = vec!["subagent.grandchild".into()];
        child.policy.max_subagent_depth = 1;
        children.push(("grandchild", child_agent_config()));
        script.push(tool_calls_response(&[(
            "g1",
            "subagent_grandchild",
            json!({"prompt": "deeper"}),
        )]));
    }
    children.push(("child", child));
    script.push(text_response("never requested"));
    let transport = scripted(script);
    let sink = Arc::new(InMemorySink::new());
    let counting = Arc::new(CountingTool::default());
    let agent = hooked_subagents(
        transport.clone(),
        sink.clone(),
        hooks.clone(),
        children,
        vec![counting.clone()],
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = depth;
    req.allowed_tools = vec!["subagent.child".into(), "CountingTool".into()];

    let run = agent.run("run_test", "n", req).await;

    assert_aborted_by(&run.result, Hook::BeforeLlmCall);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1, c2".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
            format!("result c2: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(counting.calls(), 0, "c2 must never run");
    assert_eq!(
        transport.prompts_seen().len(),
        depth as usize,
        "no model call may follow the abort",
    );
    let observed: Vec<(Hook, u32)> = hooks
        .log()
        .into_iter()
        .map(|e| (e.seen.hook(), e.depth))
        .collect();
    let (llm, dispatch) = (Hook::BeforeLlmCall, Hook::BeforeDispatch);
    let expected: &[(Hook, u32)] = match depth {
        1 => &[(llm, 0), (dispatch, 0), (llm, 1)],
        2 => &[(llm, 0), (dispatch, 0), (llm, 1), (dispatch, 1), (llm, 2)],
        _ => unreachable!("no case for depth {depth}"),
    };
    assert_eq!(observed, expected);
    let events = sink.snapshot();
    let failures: Vec<&str> = events
        .iter()
        .filter_map(|env| match &env.event {
            Event::SubagentFailed { error, .. } => Some(error.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(failures.len(), depth as usize, "{failures:?}");
    assert!(
        failures.iter().all(|e| e.contains("before_llm_call")),
        "{failures:?}",
    );
    assert!(
        !events
            .iter()
            .any(|env| matches!(env.event, Event::SubagentCompleted { .. })),
        "no subagent may complete",
    );
}

fn verdict_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
    })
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
