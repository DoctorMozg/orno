//! `LoopHooks`: what an embedder sees before each model call, before a batch
//! of tool calls runs and after each tool result, and what an abort leaves.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

use super::helpers::{
    DottedEchoTool, LongOutputTool, RecordingScriptedTransport, agent_with_tools, request,
    text_response, tool_calls_response,
};
use super::subagent::child_agent_config;
use crate::agent::loop_agent::LoopAgent;
use crate::agent::output_schema::final_turn_notice;
use crate::agent::{
    Agent, AgentRequest, AgentRun, AssistantTurn, CancelHandle, HookAbort, HookContext,
    INTERRUPTED_TOOL_RESULT, LlmCallKind, LoopHooks, RESPOND_ACCEPTED_RESULT, cancel_pair,
};
use crate::error::{AgentError, ToolError};
use crate::events::{Event, EventSink, InMemorySink};
use crate::llm::{LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, ReasoningPart};
use crate::pipeline::{AgentConfig, OnHistoryOverflow};
use crate::tool::{SubagentHandler, ToolEffect, ToolHandler, ToolInvocation};
use crate::util::trace_capture::{TRACE_CAPTURE_LOCK, capture_drain, install_global_capture};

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
    hooks: Arc<dyn LoopHooks>,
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
    let children = &["child", "grandchild"][..depth as usize];
    super::subagent::assert_failed_descendants(&events, children);
    super::subagent::assert_paired_replies(&events, children.len());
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

/// Generous bound so a hook await that ignores the cancel fails instead of hanging.
const DEADLINE: Duration = Duration::from_secs(10);
const LEAKED_REASON: &str = "sk-LEAK-42";
const LEAK_NODE: &str = "n_leak12";

type Answer = Result<(), HookAbort>;

/// Logs every hook call it enters and parks one chosen call until the test answers it.
/// A dropped answer sender leaves the parked hook pending for good.
struct GatedHooks {
    entries: Mutex<Vec<(Hook, u32)>>,
    /// Taken by the call it parks, so later calls pass straight through.
    gate: Mutex<Option<Gate>>,
    entered: Notify,
}

/// The zero-based `nth` call of `hook` at `depth` waits for `answer`.
struct Gate {
    hook: Hook,
    depth: u32,
    nth: usize,
    answer: oneshot::Receiver<Answer>,
}

impl GatedHooks {
    fn open() -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::default(),
            gate: Mutex::default(),
            entered: Notify::new(),
        })
    }

    fn gating(hook: Hook, depth: u32, nth: usize) -> (Arc<Self>, oneshot::Sender<Answer>) {
        let (tx, answer) = oneshot::channel();
        let hooks = Arc::new(Self {
            entries: Mutex::default(),
            gate: Mutex::new(Some(Gate {
                hook,
                depth,
                nth,
                answer,
            })),
            entered: Notify::new(),
        });
        (hooks, tx)
    }

    fn entries(&self) -> Vec<(Hook, u32)> {
        self.entries
            .lock()
            .expect("GatedHooks mutex poisoned")
            .clone()
    }

    async fn wait_entered(&self) {
        tokio::time::timeout(DEADLINE, self.entered.notified())
            .await
            .expect("the run must reach the gated hook");
    }

    async fn pass(&self, ctx: &HookContext<'_>, hook: Hook) -> Answer {
        let answer = {
            let mut entries = self.entries.lock().expect("GatedHooks mutex poisoned");
            let nth = entries.iter().filter(|e| **e == (hook, ctx.depth)).count();
            entries.push((hook, ctx.depth));
            let mut gate = self.gate.lock().expect("GatedHooks mutex poisoned");
            match gate.take() {
                Some(g) if (g.hook, g.depth, g.nth) == (hook, ctx.depth, nth) => g.answer,
                other => {
                    *gate = other;
                    return Ok(());
                },
            }
        };
        self.entered.notify_one();
        match answer.await {
            Ok(answer) => answer,
            Err(_) => std::future::pending().await,
        }
    }
}

#[async_trait]
impl LoopHooks for GatedHooks {
    async fn before_llm_call(&self, ctx: &HookContext<'_>, _kind: LlmCallKind) -> Answer {
        self.pass(ctx, Hook::BeforeLlmCall).await
    }

    async fn before_dispatch(&self, ctx: &HookContext<'_>, _turn: &AssistantTurn<'_>) -> Answer {
        self.pass(ctx, Hook::BeforeDispatch).await
    }

    async fn after_result(
        &self,
        ctx: &HookContext<'_>,
        _call: &OrnoChatToolCall,
        _result: &OrnoChatMessage,
    ) -> Answer {
        self.pass(ctx, Hook::AfterResult).await
    }
}

/// How the test settles a parked hook against the cancel.
#[derive(Debug, Clone, Copy)]
enum Race {
    /// Cancel while the hook is still pending.
    Pending,
    /// Allow, then cancel before the agent task runs again.
    Allow,
    /// Abort, then cancel before the agent task runs again.
    Abort,
}

impl Race {
    /// No `.await` between the answer and the cancel: on the current-thread test runtime the
    /// agent task cannot run in between, so both are set when the loop next polls.
    fn settle(self, answer: oneshot::Sender<Answer>, handle: &CancelHandle) {
        match self {
            Self::Pending => drop(answer),
            Self::Allow => answer.send(Ok(())).expect("the hook is waiting"),
            Self::Abort => answer
                .send(Err(HookAbort::new(ABORT_REASON)))
                .expect("the hook is waiting"),
        }
        handle.cancel();
    }
}

#[derive(Debug, Clone, Copy)]
enum Outcome {
    Cancelled,
    Aborted(Hook),
}

impl Outcome {
    fn assert(self, result: &Result<impl std::fmt::Debug, AgentError>) {
        match self {
            Self::Cancelled => {
                assert!(matches!(result, Err(AgentError::Cancelled)), "{result:?}");
            },
            Self::Aborted(hook) => assert_aborted_by(result, hook),
        }
    }
}

fn spawn_run(agent: Arc<LoopAgent>, req: AgentRequest) -> JoinHandle<AgentRun> {
    tokio::spawn(async move { agent.run("run_test", "n", req).await })
}

async fn join(task: JoinHandle<AgentRun>) -> AgentRun {
    tokio::time::timeout(DEADLINE, task)
        .await
        .expect("the run must end within DEADLINE once cancelled")
        .expect("the agent task must not panic")
}

/// Parks on the gated hook, settles it per `race`, and returns the finished run.
async fn race_run(
    agent: Arc<LoopAgent>,
    mut req: AgentRequest,
    hooks: &GatedHooks,
    answer: oneshot::Sender<Answer>,
    race: Race,
) -> AgentRun {
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);
    let task = spawn_run(agent, req);
    hooks.wait_entered().await;
    race.settle(answer, &handle);
    join(task).await
}

fn gated_counting_agent(
    transport: Arc<RecordingScriptedTransport>,
    hooks: Arc<GatedHooks>,
) -> (Arc<LoopAgent>, Arc<CountingTool>) {
    let tool = Arc::new(CountingTool::default());
    let agent = agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool.clone()])
        .with_hooks(hooks);
    (Arc::new(agent), tool)
}

/// One `Respond` call answering the verdict schema.
fn respond_turn() -> (Vec<LlmResponse>, AgentRequest) {
    let script = vec![tool_calls_response(&[(
        "c1",
        "Respond",
        json!({ "verdict": "ok" }),
    )])];
    let mut req = counting_request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 4;
    req.output_schema = Some(verdict_schema());
    (script, req)
}

#[rstest]
#[case::cancel_while_pending(Race::Pending, Outcome::Cancelled)]
#[case::allow_then_cancel(Race::Allow, Outcome::Cancelled)]
#[case::abort_then_cancel(Race::Abort, Outcome::Aborted(Hook::BeforeLlmCall))]
#[tokio::test]
async fn root_before_llm_call_against_cancel(#[case] race: Race, #[case] expected: Outcome) {
    let transport = scripted(vec![text_response("never requested")]);
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 0, 0);
    let sink = Arc::new(InMemorySink::new());
    let agent =
        agent_with_tools(transport.clone(), sink.clone(), Vec::new()).with_hooks(hooks.clone());

    let run = race_run(Arc::new(agent), request(), &hooks, answer, race).await;

    expected.assert(&run.result);
    assert!(
        transport.prompts_seen().is_empty(),
        "no request may be sent"
    );
    // The completion's own cancel check hides a late stop from the transport, not from the stream.
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|env| matches!(env.event, Event::LlmRequestStarted { .. })),
        "no request may start",
    );
}

#[tokio::test]
async fn root_cancel_while_before_dispatch_pending_runs_no_tool() {
    let transport = scripted(vec![
        tool_calls_response(&[counted("c1"), counted("c2")]),
        text_response("never requested"),
    ]);
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeDispatch, 0, 0);
    let (agent, tool) = gated_counting_agent(transport.clone(), hooks.clone());

    let run = race_run(agent, counting_request(), &hooks, answer, Race::Pending).await;

    Outcome::Cancelled.assert(&run.result);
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
    assert_eq!(transport.prompts_seen().len(), 1);
}

#[tokio::test]
async fn root_before_dispatch_allow_then_cancel_accepts_no_respond() {
    let (script, req) = respond_turn();
    let transport = scripted(script);
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeDispatch, 0, 0);
    let (agent, _) = gated_counting_agent(transport, hooks.clone());

    let run = race_run(agent, req, &hooks, answer, Race::Allow).await;

    Outcome::Cancelled.assert(&run.result);
    let transcript = turns(&run.transcript);
    assert!(
        !transcript
            .iter()
            .any(|t| t.contains(RESPOND_ACCEPTED_RESULT)),
        "no answer may be accepted: {transcript:?}",
    );
    assert_eq!(
        transcript,
        [
            "user: say hi".to_string(),
            "calls: c1".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(
        hooks.entries(),
        [(Hook::BeforeLlmCall, 0), (Hook::BeforeDispatch, 0)]
    );
}

#[tokio::test]
async fn root_cancel_while_after_result_pending_keeps_the_result() {
    let transport = scripted(vec![
        tool_calls_response(&[counted("c1"), counted("c2")]),
        text_response("never requested"),
    ]);
    let (hooks, answer) = GatedHooks::gating(Hook::AfterResult, 0, 0);
    let (agent, tool) = gated_counting_agent(transport.clone(), hooks.clone());

    let run = race_run(agent, counting_request(), &hooks, answer, Race::Pending).await;

    Outcome::Cancelled.assert(&run.result);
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
    assert_eq!(transport.prompts_seen().len(), 1);
}

#[tokio::test]
async fn root_accepted_respond_survives_allow_then_cancel() {
    let (script, req) = respond_turn();
    let (hooks, answer) = GatedHooks::gating(Hook::AfterResult, 0, 0);
    let (agent, _) = gated_counting_agent(scripted(script), hooks.clone());

    let run = race_run(agent, req, &hooks, answer, Race::Allow).await;

    let output = run.result.expect("the accepted answer must be returned");
    let answer: Value = serde_json::from_str(&output.content).expect("the answer is JSON");
    assert_eq!(answer, json!({ "verdict": "ok" }));
}

#[tokio::test]
async fn root_cancel_while_respond_after_result_pending() {
    let (script, req) = respond_turn();
    let (hooks, answer) = GatedHooks::gating(Hook::AfterResult, 0, 0);
    let (agent, _) = gated_counting_agent(scripted(script), hooks.clone());

    let run = race_run(agent, req, &hooks, answer, Race::Pending).await;

    Outcome::Cancelled.assert(&run.result);
}

/// Cancels its own call from inside `invoke`, so the loop meets the cancel at `after_result`.
struct SelfCancellingTool(CancelHandle);

#[async_trait]
impl ToolHandler for SelfCancellingTool {
    fn name(&self) -> &str {
        "SelfCancellingTool"
    }
    fn description(&self) -> &str {
        "Cancels the call that invoked it."
    }
    fn schema(&self) -> Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        self.0.cancel();
        Ok("cancelled itself".to_owned())
    }
}

#[tokio::test]
async fn root_cancel_from_a_tool_skips_after_result() {
    let transport = scripted(vec![
        tool_calls_response(&[("c1", "SelfCancellingTool", json!({}))]),
        text_response("never requested"),
    ]);
    let hooks = GatedHooks::open();
    let (handle, signal) = cancel_pair();
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(SelfCancellingTool(handle))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools)
        .with_hooks(hooks.clone());
    let mut req = counting_request();
    req.allowed_tools = vec!["SelfCancellingTool".into()];
    req.cancel = Some(signal);

    let run = join(spawn_run(Arc::new(agent), req)).await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(
        hooks.entries(),
        [(Hook::BeforeLlmCall, 0), (Hook::BeforeDispatch, 0)],
        "after_result must not be called once the call is cancelled",
    );
    assert_eq!(
        turns(&run.transcript),
        ["user: say hi", "calls: c1", "result c1: cancelled itself"],
    );
    assert_eq!(transport.prompts_seen().len(), 1);
}

/// A parent whose only call is the `child` subagent, with `hooks` shared by both loops.
fn gated_parent(
    transport: Arc<RecordingScriptedTransport>,
    hooks: Arc<GatedHooks>,
    sink: Arc<dyn EventSink>,
) -> (Arc<LoopAgent>, AgentRequest) {
    let agent = hooked_subagents(
        transport,
        sink,
        hooks,
        vec![("child", child_agent_config())],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];
    (agent, req)
}

fn child_script() -> Arc<RecordingScriptedTransport> {
    scripted(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({"prompt": "go"}))]),
        text_response("child done"),
        text_response("all done"),
    ])
}

#[rstest]
#[case::cancel_while_pending(Race::Pending)]
#[case::allow_then_cancel(Race::Allow)]
#[case::abort_then_cancel(Race::Abort)]
#[tokio::test]
async fn child_hook_against_cancel_ends_cancelled(#[case] race: Race) {
    let transport = child_script();
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 1, 0);
    let (agent, req) = gated_parent(
        transport.clone(),
        hooks.clone(),
        Arc::new(InMemorySink::new()),
    );

    let run = race_run(agent, req, &hooks, answer, race).await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(
        transport.prompts_seen().len(),
        1,
        "only the parent's first turn may be sent",
    );
}

#[tokio::test]
async fn child_abort_reaches_root_as_hook_aborted() {
    let transport = child_script();
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 1, 0);
    let sink = Arc::new(InMemorySink::new());
    let (agent, mut req) = gated_parent(transport, hooks.clone(), sink.clone());
    // Held but never fired: the run must end on the abort alone.
    let (_handle, signal) = cancel_pair();
    req.cancel = Some(signal);
    let task = spawn_run(agent, req);
    hooks.wait_entered().await;

    answer
        .send(Err(HookAbort::new(ABORT_REASON)))
        .expect("the hook is waiting");
    let run = join(task).await;

    assert_aborted_by(&run.result, Hook::BeforeLlmCall);
    let events = sink.snapshot();
    super::subagent::assert_failed_descendants(&events, &["child"]);
    super::subagent::assert_paired_replies(&events, 1);
}

#[derive(Default)]
struct PausedSubagentFailure(Notify);

#[async_trait]
impl EventSink for PausedSubagentFailure {
    async fn record(&self, event: Event) {
        if let Event::SubagentFailed { error, .. } = event {
            assert!(
                error.contains(ABORT_REASON),
                "unexpected child error: {error}"
            );
            self.0.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

#[tokio::test]
async fn root_cancel_before_child_abort_reaches_dispatch() {
    let transport = child_script();
    let sink = Arc::new(PausedSubagentFailure::default());
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 1, 0);
    let (agent, mut req) = gated_parent(transport.clone(), hooks.clone(), sink.clone());
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);
    let task = spawn_run(agent, req);
    hooks.wait_entered().await;
    answer
        .send(Err(HookAbort::new(ABORT_REASON)))
        .expect("the hook is waiting");
    tokio::time::timeout(DEADLINE, sink.0.notified())
        .await
        .expect("the child abort must reach failure publication");
    handle.cancel();

    let run = join(task).await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(transport.prompts_seen().len(), 1);
}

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

// BEGIN U11 LLM hook precedence API
pub(super) mod u11_llm_hook_precedence {
    use crate::llm::LlmRequest;

    use super::*;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(in crate::agent::loop_agent::tests) enum Slot {
        Request,
        Response,
    }

    impl Slot {
        fn name(self) -> &'static str {
            match self {
                Self::Request => "before_llm_request",
                Self::Response => "after_llm_call",
            }
        }

        pub(in crate::agent::loop_agent::tests) fn paid(self) -> usize {
            usize::from(matches!(self, Self::Response))
        }
    }

    #[derive(Clone, Copy)]
    pub(in crate::agent::loop_agent::tests) enum Settlement {
        CancelPending,
        Abort,
        AbortAndCancel,
    }

    impl Settlement {
        pub(in crate::agent::loop_agent::tests) fn assert_root(
            self,
            result: &Result<impl std::fmt::Debug, AgentError>,
            slot: Slot,
            depth: u32,
        ) {
            if matches!(self, Self::Abort) || (matches!(self, Self::AbortAndCancel) && depth == 0) {
                assert!(
                    matches!(result, Err(AgentError::HookAborted { hook, reason })
                        if hook == slot.name() && reason == ABORT_REASON),
                    "{result:?}"
                );
            } else {
                Outcome::Cancelled.assert(result);
            }
        }
    }

    pub(in crate::agent::loop_agent::tests) struct Parked {
        slot: Slot,
        kind: LlmCallKind,
        depth: u32,
        entered: Notify,
        answer: Mutex<Option<oneshot::Receiver<Answer>>>,
    }

    impl Parked {
        pub(in crate::agent::loop_agent::tests) fn new(
            slot: Slot,
            kind: LlmCallKind,
            depth: u32,
        ) -> (Arc<Self>, oneshot::Sender<Answer>) {
            let (answer, waiting) = oneshot::channel();
            let hooks = Arc::new(Self {
                slot,
                kind,
                depth,
                entered: Notify::new(),
                answer: Mutex::new(Some(waiting)),
            });
            (hooks, answer)
        }

        async fn wait(&self, ctx: &HookContext<'_>, kind: LlmCallKind, slot: Slot) -> Answer {
            if (ctx.depth, kind, slot) != (self.depth, self.kind, self.slot) {
                return Ok(());
            }
            let answer = self.answer.lock().unwrap().take().expect("hook runs once");
            self.entered.notify_one();
            match answer.await {
                Ok(answer) => answer,
                Err(_) => std::future::pending().await,
            }
        }

        pub(in crate::agent::loop_agent::tests) async fn run(
            &self,
            agent: Arc<LoopAgent>,
            mut req: AgentRequest,
            answer: oneshot::Sender<Answer>,
            settlement: Settlement,
        ) -> AgentRun {
            let (handle, signal) = cancel_pair();
            req.cancel = Some(signal);
            let task = spawn_run(agent, req);
            tokio::time::timeout(DEADLINE, self.entered.notified())
                .await
                .expect("hook must be entered before settlement");

            // Sending the answer and cancelling cannot interleave on the current-thread runtime.
            match settlement {
                Settlement::CancelPending => Race::Pending.settle(answer, &handle),
                Settlement::AbortAndCancel => Race::Abort.settle(answer, &handle),
                Settlement::Abort => answer
                    .send(Err(HookAbort::new(ABORT_REASON)))
                    .expect("hook was parked"),
            }
            join(task).await
        }
    }

    #[async_trait]
    impl LoopHooks for Parked {
        async fn before_llm_request(
            &self,
            ctx: &HookContext<'_>,
            kind: LlmCallKind,
            _req: &LlmRequest,
        ) -> Answer {
            self.wait(ctx, kind, Slot::Request).await
        }

        async fn after_llm_call(
            &self,
            ctx: &HookContext<'_>,
            kind: LlmCallKind,
            _res: &LlmResponse,
        ) -> Answer {
            self.wait(ctx, kind, Slot::Response).await
        }
    }

    #[rstest]
    #[case::pending_request(Slot::Request, Settlement::CancelPending)]
    #[case::ready_request_abort(Slot::Request, Settlement::AbortAndCancel)]
    #[case::pending_response(Slot::Response, Settlement::CancelPending)]
    #[case::ready_response_abort(Slot::Response, Settlement::AbortAndCancel)]
    #[tokio::test(flavor = "current_thread")]
    async fn root_hook_readiness_wins_only_when_an_answer_is_ready(
        #[case] slot: Slot,
        #[case] settlement: Settlement,
    ) {
        let (hooks, answer) = Parked::new(slot, LlmCallKind::Turn, 0);
        let transport = scripted(vec![text_response("provider reply")]);
        let sink = Arc::new(InMemorySink::new());
        let agent = Arc::new(
            agent_with_tools(transport.clone(), sink.clone(), vec![]).with_hooks(hooks.clone()),
        );

        let run = hooks.run(agent, request(), answer, settlement).await;

        settlement.assert_root(&run.result, slot, 0);
        assert_eq!(transport.prompts_seen().len(), slot.paid());
        assert!(
            turns(&run.transcript)
                .iter()
                .all(|entry| !entry.contains("provider reply"))
        );
        super::super::subagent::assert_paired_replies(&sink.snapshot(), slot.paid());
    }

    #[rstest]
    #[case::request_cancel(Slot::Request, Settlement::CancelPending)]
    #[case::request_abort(Slot::Request, Settlement::Abort)]
    #[case::request_ready_abort_and_cancel(Slot::Request, Settlement::AbortAndCancel)]
    #[case::response_cancel(Slot::Response, Settlement::CancelPending)]
    #[case::response_abort(Slot::Response, Settlement::Abort)]
    #[case::response_ready_abort_and_cancel(Slot::Response, Settlement::AbortAndCancel)]
    #[tokio::test(flavor = "current_thread")]
    async fn child_turn_hooks_settle_before_the_root_returns(
        #[case] slot: Slot,
        #[case] settlement: Settlement,
    ) {
        let (hooks, answer) = Parked::new(slot, LlmCallKind::Turn, 1);
        let transport = child_script();
        let sink = Arc::new(InMemorySink::new());
        let agent = hooked_subagents(
            transport.clone(),
            sink.clone(),
            hooks.clone(),
            vec![("child", child_agent_config())],
            Vec::new(),
        );
        let mut req = request();
        req.policy.max_iterations = 3;
        req.policy.max_tool_calls = 1;
        req.policy.max_subagent_depth = 1;
        req.policy.allow_context_writes = true;
        req.allowed_tools = vec!["subagent.child".into()];

        let run = hooks.run(agent, req, answer, settlement).await;

        settlement.assert_root(&run.result, slot, 1);
        let paid = 1 + slot.paid();
        assert_eq!(transport.prompts_seen().len(), paid);
        assert!(
            turns(&run.transcript)
                .iter()
                .all(|entry| !entry.contains("child done"))
        );
        let events = sink.snapshot();
        super::super::subagent::assert_paired_replies(&events, paid);
        super::super::subagent::assert_failed_descendants(&events, &["child"]);
    }
}
// END U11 LLM hook precedence API
