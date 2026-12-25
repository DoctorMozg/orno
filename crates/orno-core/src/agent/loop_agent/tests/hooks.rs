//! `LoopHooks`: what an embedder sees before each model call, before a batch
//! of tool calls runs and after each tool result, and what an abort leaves.

mod cancel_races;
pub(super) mod llm_hook_precedence;
mod order;
mod subagents;

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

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
use crate::test_support::agent::{COUNTED, CountingTool, turns};
use crate::test_support::agent::{
    DottedEchoTool, LongOutputTool, RecordingScriptedTransport, agent_with_tools, request,
    text_response, tool_calls_response,
};
use crate::test_support::trace_capture::{
    TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
};
use crate::tool::{SubagentHandler, ToolEffect, ToolHandler, ToolInvocation};

use llm_hook_precedence::{Settlement, Slot};

const ABORT_REASON: &str = "spend ledger refused";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hook {
    BeforeLlmCall,
    BeforeDispatch,
    AfterResult,
    Observer(Slot, LlmCallKind),
}

impl Hook {
    /// The name `AgentError::HookAborted` reports for this hook.
    fn name(self) -> &'static str {
        match self {
            Self::BeforeLlmCall => "before_llm_call",
            Self::BeforeDispatch => "before_dispatch",
            Self::AfterResult => "after_result",
            Self::Observer(slot, _) => slot.name(),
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

fn assert_aborted_by(result: &Result<impl std::fmt::Debug, AgentError>, hook: Hook) {
    match result {
        Err(AgentError::HookAborted { hook: name, reason }) => {
            assert_eq!(name, hook.name());
            assert_eq!(reason, ABORT_REASON);
        },
        other => panic!("expected HookAborted at {}, got {other:?}", hook.name()),
    }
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

fn verdict_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
    })
}

/// Generous bound so a hook await that ignores the cancel fails instead of hanging.
const DEADLINE: Duration = Duration::from_secs(10);

type Answer = Result<(), HookAbort>;

/// Logs every hook call it enters and parks one chosen call until the test answers it.
/// A dropped answer sender leaves the parked hook pending for good.
pub(in crate::agent::loop_agent::tests) struct GatedHooks {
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

    pub(in crate::agent::loop_agent::tests) fn gating_observer(
        slot: Slot,
        kind: LlmCallKind,
        depth: u32,
    ) -> (Arc<Self>, oneshot::Sender<Answer>) {
        Self::gating(Hook::Observer(slot, kind), depth, 0)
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
        self.wait_entered().await;
        settlement.settle(answer, &handle);
        join(task).await
    }

    fn entries(&self) -> Vec<(Hook, u32)> {
        self.entries
            .lock()
            .expect("GatedHooks mutex poisoned")
            .iter()
            .copied()
            .filter(|(hook, _)| !matches!(hook, Hook::Observer(..)))
            .collect()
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

    async fn before_llm_request(
        &self,
        ctx: &HookContext<'_>,
        kind: LlmCallKind,
        _req: &crate::llm::LlmRequest,
    ) -> Answer {
        self.pass(ctx, Hook::Observer(Slot::Request, kind)).await
    }

    async fn after_llm_call(
        &self,
        ctx: &HookContext<'_>,
        kind: LlmCallKind,
        _res: &LlmResponse,
    ) -> Answer {
        self.pass(ctx, Hook::Observer(Slot::Response, kind)).await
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

fn gated_counting_agent(
    transport: Arc<RecordingScriptedTransport>,
    hooks: Arc<GatedHooks>,
) -> (Arc<LoopAgent>, Arc<CountingTool>) {
    let tool = Arc::new(CountingTool::default());
    let agent = agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool.clone()])
        .with_hooks(hooks);
    (Arc::new(agent), tool)
}

fn child_script() -> Arc<RecordingScriptedTransport> {
    scripted(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({"prompt": "go"}))]),
        text_response("child done"),
        text_response("all done"),
    ])
}
