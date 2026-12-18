//! Embedder cancellation through `AgentRequest.cancel`: what a cancelled call
//! leaves in the transcript and the event stream, and that it can be resumed.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::helpers::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
    tool_calls_response,
};
use super::subagent::{agent_with_subagents, child_agent_config};
use crate::agent::{
    Agent, AgentRun, CancelHandle, HookAbort, HookContext, INTERRUPTED_TOOL_RESULT, LoopHooks,
    cancel_pair,
};
use crate::error::{AgentError, LlmError, ToolError};
use crate::events::{Event, InMemorySink, LlmFailure};
use crate::llm::{
    LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, PreparedCompletion,
};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::tool::{ToolEffect, ToolHandler, ToolInvocation};

/// Generous bound so a loop that ignores cancellation fails instead of hanging.
const DEADLINE: Duration = Duration::from_secs(10);
const ECHOED: &str = "echoed";

/// Transport whose every request parks forever after signaling that it started.
#[derive(Default)]
struct ParkedTransport {
    started: Notify,
    calls: AtomicUsize,
}

#[async_trait]
impl LlmTransport for ParkedTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        std::future::pending().await
    }
}

/// Sets its flag when the future holding it is dropped.
struct DropFlag<'a>(&'a AtomicBool);

impl Drop for DropFlag<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Tool that parks forever once invoked, like a handler awaiting a human gate.
#[derive(Default)]
struct ParkedTool {
    started: Notify,
    invocations: AtomicUsize,
    dropped: AtomicBool,
}

impl ParkedTool {
    fn invocations(&self) -> usize {
        self.invocations.load(Ordering::SeqCst)
    }

    fn was_dropped(&self) -> bool {
        self.dropped.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ToolHandler for ParkedTool {
    fn name(&self) -> &str {
        "ParkedTool"
    }
    fn description(&self) -> &str {
        "Waits until cancelled."
    }
    fn schema(&self) -> Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        let _flag = DropFlag(&self.dropped);
        self.started.notify_one();
        std::future::pending().await
    }
}

/// Logs the call id of every result `after_result` sees.
#[derive(Default)]
struct ResultLog(Mutex<Vec<String>>);

impl ResultLog {
    fn call_ids(&self) -> Vec<String> {
        self.0.lock().expect("ResultLog mutex poisoned").clone()
    }
}

#[async_trait]
impl LoopHooks for ResultLog {
    async fn after_result(
        &self,
        _ctx: &HookContext<'_>,
        call: &OrnoChatToolCall,
        _result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        self.0
            .lock()
            .expect("ResultLog mutex poisoned")
            .push(call.call_id.clone());
        Ok(())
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

fn interrupted(call_id: &str) -> String {
    format!("result {call_id}: {INTERRUPTED_TOOL_RESULT}")
}

fn assert_cancelled(result: &Result<impl std::fmt::Debug, AgentError>) {
    assert!(matches!(result, Err(AgentError::Cancelled)), "{result:?}");
}

/// Drives `run` and cancels once `started` fires; fails if the run outlives `DEADLINE`.
async fn cancel_once_started<F>(run: F, started: &Notify, handle: CancelHandle) -> F::Output
where
    F: Future,
    F::Output: std::fmt::Debug,
{
    let drive = async {
        tokio::pin!(run);
        tokio::select! {
            output = &mut run => panic!("the run ended before the parked step started: {output:?}"),
            () = started.notified() => {},
        }
        handle.cancel();
        run.await
    };
    tokio::time::timeout(DEADLINE, drive)
        .await
        .expect("the run must park and then end on cancel within DEADLINE")
}

struct MidBatch {
    run: AgentRun,
    transport: Arc<RecordingScriptedTransport>,
    parked: Arc<ParkedTool>,
    hooks: Arc<ResultLog>,
}

/// Three calls; `c1` answers, `c2` parks until cancelled, `c3` never runs.
async fn cancelled_mid_batch() -> MidBatch {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[
            ("c1", "EchoTool", json!({})),
            ("c2", "ParkedTool", json!({})),
            ("c3", "ParkedTool", json!({})),
        ]),
        text_response("never requested"),
    ]));
    let parked = Arc::new(ParkedTool::default());
    let hooks = Arc::new(ResultLog::default());
    let tools: Vec<Arc<dyn ToolHandler>> = vec![
        Arc::new(EchoTool::new(ToolEffect::ReadOnly, ECHOED)),
        parked.clone(),
    ];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools)
        .with_hooks(hooks.clone());
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 3;
    req.allowed_tools = vec!["EchoTool".into(), "ParkedTool".into()];
    req.cancel = Some(signal);

    let run = cancel_once_started(agent.run("run_test", "n", req), &parked.started, handle).await;
    MidBatch {
        run,
        transport,
        parked,
        hooks,
    }
}

#[tokio::test]
async fn cancel_during_llm_call() {
    let transport = Arc::new(ParkedTransport::default());
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.cancel = Some(signal);

    let run =
        cancel_once_started(agent.run("run_test", "n", req), &transport.started, handle).await;

    assert_cancelled(&run.result);
    assert_eq!(turns(&run.transcript), ["user: say hi"]);
    assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    let llm_events: Vec<Event> = sink
        .snapshot()
        .into_iter()
        .map(|env| env.event)
        .filter(|event| {
            matches!(
                event,
                Event::LlmRequestStarted { .. }
                    | Event::LlmRequestFailed { .. }
                    | Event::LlmResponseReceived { .. }
            )
        })
        .collect();
    match llm_events.as_slice() {
        [
            Event::LlmRequestStarted { .. },
            Event::LlmRequestFailed {
                failure: LlmFailure::Other { message },
                ..
            },
        ] => assert_eq!(message, "cancelled"),
        other => panic!("expected a started request paired by a cancelled failure, got {other:?}"),
    }
}

/// Transport whose capability discovery parks forever; its completion answers at once.
#[derive(Default)]
struct ParkedEffortTransport {
    started: Notify,
}

#[async_trait]
impl LlmTransport for ParkedEffortTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        Ok(text_response("never sent"))
    }

    async fn resolve_effort(
        &self,
        _req: &LlmRequest,
        _policy: &crate::llm::DestinationPolicy,
    ) -> Option<crate::llm::EffortResolution> {
        self.started.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn cancel_during_effort_resolution_returns_promptly() {
    let transport = Arc::new(ParkedEffortTransport::default());
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.effort = Some(crate::llm::Effort::High);
    req.cancel = Some(signal);

    let run =
        cancel_once_started(agent.run("run_test", "n", req), &transport.started, handle).await;

    assert_cancelled(&run.result);
    let events: Vec<Event> = sink.snapshot().into_iter().map(|env| env.event).collect();
    let started = events
        .iter()
        .filter(|event| matches!(event, Event::LlmRequestStarted { .. }))
        .count();
    let settled = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                Event::LlmRequestFailed { .. } | Event::LlmResponseReceived { .. }
            )
        })
        .count();
    assert_eq!(
        started, settled,
        "every started request is paired: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, Event::LlmResponseReceived { .. })),
        "a cancelled discovery sends no completion: {events:?}"
    );
}

/// Transport whose protected preparation, like a pii capability probe, parks forever.
#[derive(Default)]
struct ParkedPrepareTransport {
    started: Notify,
}

#[async_trait]
impl LlmTransport for ParkedPrepareTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        Ok(text_response("never sent"))
    }

    async fn prepare_protected(
        &self,
        _req: LlmRequest,
        _policy: &crate::llm::DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        self.started.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn cancel_during_pii_prepare_returns_promptly() {
    let transport = Arc::new(ParkedPrepareTransport::default());
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.middleware = Arc::new(crate::middleware::ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "cancel_email".into(),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..crate::middleware::ResolvedMiddleware::default()
    });
    req.cancel = Some(signal);

    // Far below DEADLINE, so an unraced preparation fails here instead of waiting it out.
    let run = tokio::time::timeout(
        Duration::from_secs(2),
        cancel_once_started(agent.run("run_test", "n", req), &transport.started, handle),
    )
    .await
    .expect("a cancel during protected preparation must end the run promptly");

    assert_cancelled(&run.result);
    let events: Vec<Event> = sink.snapshot().into_iter().map(|env| env.event).collect();
    let started = events
        .iter()
        .filter(|event| matches!(event, Event::LlmRequestStarted { .. }))
        .count();
    let settled = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                Event::LlmRequestFailed { .. } | Event::LlmResponseReceived { .. }
            )
        })
        .count();
    assert_eq!(
        started, settled,
        "every started request is paired: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, Event::LlmResponseReceived { .. })),
        "a cancelled preparation sends no completion: {events:?}"
    );
}

#[tokio::test]
async fn cancel_mid_batch_closes_remaining_calls() {
    let MidBatch {
        run,
        transport,
        parked,
        hooks,
    } = cancelled_mid_batch().await;

    assert_cancelled(&run.result);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1, c2, c3".to_string(),
            format!("result c1: {ECHOED}"),
            interrupted("c2"),
            interrupted("c3"),
        ],
    );
    assert_eq!(
        hooks.call_ids(),
        ["c1"],
        "interrupted closures never reach after_result"
    );
    assert_eq!(parked.invocations(), 1, "c3 must never run");
    assert!(
        parked.was_dropped(),
        "the cancelled tool future must be dropped"
    );
    assert_eq!(
        transport.prompts_seen().len(),
        1,
        "no model call may follow the cancel"
    );
}

#[rstest]
#[case::fresh(Vec::new(), vec!["user: say hi".to_string()])]
#[case::resumed(
    vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::tool_calls(
            vec![OrnoChatToolCall {
                call_id: "s1".into(),
                fn_name: "EchoTool".into(),
                fn_arguments: json!({}),
            }],
            Vec::new(),
        ),
    ],
    vec![interrupted("s1"), "user: say hi".to_string()],
)]
#[tokio::test]
async fn cancel_before_start_makes_no_llm_call(
    #[case] history: Vec<OrnoChatMessage>,
    #[case] expected: Vec<String>,
) {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response(
        "never requested",
    )]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (handle, signal) = cancel_pair();
    handle.cancel();
    let mut req = request();
    req.history = history;
    req.cancel = Some(signal);

    let run = tokio::time::timeout(DEADLINE, agent.run("run_test", "n", req))
        .await
        .expect("a cancelled call must return at once");

    assert_cancelled(&run.result);
    assert!(
        transport.prompts_seen().is_empty(),
        "no request may be sent"
    );
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|env| matches!(env.event, Event::LlmRequestStarted { .. })),
        "no request may start",
    );
    assert_eq!(turns(&run.transcript), expected);
}

#[tokio::test]
async fn cancel_during_subagent_drops_child() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({"prompt": "go"}))]),
        tool_calls_response(&[("g1", "ParkedTool", json!({}))]),
        text_response("never requested"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let parked = Arc::new(ParkedTool::default());
    let mut child = child_agent_config();
    child.allowed_tools = vec!["ParkedTool".into()];
    child.policy.max_tool_calls = 1;
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("child", child)],
        vec![parked.clone()],
    );
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];
    req.cancel = Some(signal);

    let run = cancel_once_started(agent.run("run_test", "n", req), &parked.started, handle).await;

    assert_cancelled(&run.result);
    assert!(
        parked.was_dropped(),
        "the child's parked tool must be dropped"
    );
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1".to_string(),
            interrupted("c1")
        ],
    );
    assert_eq!(
        transport.prompts_seen().len(),
        2,
        "no model call may follow the cancel"
    );
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|env| matches!(env.event, Event::SubagentCompleted { .. })),
        "the dropped child must not complete",
    );
}

#[tokio::test]
async fn resume_from_cancelled_transcript() {
    let cancelled = cancelled_mid_batch().await.run;
    assert_cancelled(&cancelled.result);
    // The mid-batch call had no seeded history, so its transcript is the whole conversation.
    let history = cancelled.transcript;
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response(
        "resumed",
    )]));
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new());
    let mut req = request();
    req.initial_prompt = Arc::from("continue");
    req.history = history;

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(
        run.result.expect("the resumed run must finish").content,
        "resumed"
    );
    let first = transport
        .messages_seen()
        .into_iter()
        .next()
        .expect("the resumed run must send a request");
    assert_eq!(
        turns(&first),
        [
            "user: say hi".to_string(),
            "calls: c1, c2, c3".to_string(),
            format!("result c1: {ECHOED}"),
            interrupted("c2"),
            interrupted("c3"),
            "user: continue".to_string(),
        ],
    );
    // Nothing was left open, so the resumed call adds no closures of its own.
    assert_eq!(
        turns(&run.transcript),
        ["user: continue", "assistant: resumed"]
    );
}

#[tokio::test]
async fn a_dropped_handle_never_cancels() {
    let (handle, signal) = cancel_pair();
    drop(handle);
    assert!(!signal.is_cancelled());
    // One poll: a `watch` receiver resolves at once when its sender is gone.
    tokio::select! {
        biased;
        () = signal.cancelled() => panic!("a dropped handle must leave cancelled() pending"),
        () = std::future::ready(()) => {},
    }
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "EchoTool", json!({}))]),
        text_response("done"),
    ]));
    let tools: Vec<Arc<dyn ToolHandler>> =
        vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, ECHOED))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut req = request();
    req.policy.max_iterations = 2;
    req.allowed_tools = vec!["EchoTool".into()];
    req.cancel = Some(signal);

    let run = tokio::time::timeout(DEADLINE, agent.run("run_test", "n", req))
        .await
        .expect("an uncancelled run must finish");

    assert_eq!(
        run.result.expect("an uncancelled run must succeed").content,
        "done"
    );
    assert_eq!(transport.prompts_seen().len(), 2);
}

#[tokio::test]
async fn every_signal_clone_observes_cancel() {
    let (handle, signal) = cancel_pair();
    let clone = signal.clone();
    assert!(!clone.is_cancelled());

    handle.cancel();

    assert!(signal.is_cancelled());
    assert!(clone.is_cancelled());
    tokio::time::timeout(DEADLINE, clone.cancelled())
        .await
        .expect("cancelled() must resolve on a clone once cancelled");
}

struct ParkedDescendantTransport {
    ancestors: RecordingScriptedTransport,
    entered: Notify,
    dropped: AtomicBool,
}

#[async_trait]
impl LlmTransport for ParkedDescendantTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        if req.system.as_deref() != Some("parked leaf") {
            return self.ancestors.complete(req).await;
        }
        let _drop = DropFlag(&self.dropped);
        self.entered.notify_one();
        std::future::pending().await
    }
}

#[rstest]
#[case::child(&["leaf"])]
#[case::grandchild(&["middle", "leaf"])]
#[tokio::test]
async fn u11_cancel_pairs_every_started_descendant_and_llm_request(#[case] names: &[&'static str]) {
    let mut responses = Vec::new();
    let mut children = Vec::new();
    for (i, name) in names.iter().enumerate() {
        responses.push(tool_calls_response(&[(
            &format!("delegate-{i}"),
            &format!("subagent_{name}"),
            json!({"prompt":"go"}),
        )]));
        let mut config = child_agent_config();
        if let Some(next) = names.get(i + 1) {
            config.allowed_tools = vec![format!("subagent.{next}")];
            config.policy.max_subagent_depth = 1;
            config.policy.max_tool_calls = 1;
        } else {
            config.system = Some("parked leaf".into());
            config.model = "fixture-leaf".into();
        }
        children.push((*name, config));
    }
    let transport = Arc::new(ParkedDescendantTransport {
        ancestors: RecordingScriptedTransport::new(responses),
        entered: Notify::new(),
        dropped: AtomicBool::new(false),
    });
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(transport.clone(), sink.clone(), children, vec![]);
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.allowed_tools = vec![format!("subagent.{}", names[0])];
    req.policy.max_subagent_depth = u32::try_from(names.len()).expect("short fixture");
    req.policy.max_tool_calls = 3;
    req.policy.max_iterations = 2;
    req.cancel = Some(signal);

    let run =
        cancel_once_started(agent.run("run_test", "n", req), &transport.entered, handle).await;

    assert_cancelled(&run.result);
    assert!(transport.dropped.load(Ordering::SeqCst));
    let events = sink.snapshot();
    super::subagent::assert_failed_descendants(&events, names);
    let llm: Vec<_> = events
        .iter()
        .filter_map(|env| match &env.event {
            Event::LlmRequestStarted {
                run_id,
                node_id,
                model,
                ..
            } => {
                assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "n"));
                Some(if model == "fixture-leaf" {
                    "leaf start"
                } else {
                    "start"
                })
            },
            Event::LlmResponseReceived { .. } => Some("response"),
            Event::LlmRequestFailed {
                run_id,
                node_id,
                model,
                failure,
                ..
            } => {
                assert_eq!(
                    (run_id.as_str(), node_id.as_str(), model.as_str()),
                    ("run_test", "n", "fixture-leaf")
                );
                assert!(
                    matches!(failure, LlmFailure::Other { message } if message.contains("cancel"))
                );
                Some("leaf failure")
            },
            _ => None,
        })
        .collect();
    let mut expected = ["start", "response"].repeat(names.len());
    expected.extend(["leaf start", "leaf failure"]);
    assert_eq!(llm, expected);
}
