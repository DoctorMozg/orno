//! Host decisions for the loop hooks requested by an SDK session.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use orno_core::agent::loop_agent::{AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopHooks};
use orno_core::llm::{OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use super::{sdk, sdk_out::SdkOut};

const HOST_DISCONNECTED: &str = "the SDK host disconnected";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum HookKind {
    BeforeLlmCall,
    BeforeDispatch,
    AfterResult,
}

#[derive(Serialize)]
struct HookFrame<'a> {
    #[serde(rename = "type")]
    frame_type: &'static str,
    id: u64,
    node_id: &'a str,
    agent_name: &'a str,
    depth: u32,
    iteration: u32,
    #[serde(flatten)]
    payload: HookPayload<'a>,
}

#[derive(Serialize)]
#[serde(tag = "hook", rename_all = "snake_case")]
enum HookPayload<'a> {
    BeforeLlmCall {
        llm_call: &'static str,
    },
    BeforeDispatch {
        turn: Turn<'a>,
    },
    AfterResult {
        call: &'a OrnoChatToolCall,
        result: &'a OrnoChatMessage,
    },
}

impl HookPayload<'_> {
    fn kind(&self) -> HookKind {
        match self {
            Self::BeforeLlmCall { .. } => HookKind::BeforeLlmCall,
            Self::BeforeDispatch { .. } => HookKind::BeforeDispatch,
            Self::AfterResult { .. } => HookKind::AfterResult,
        }
    }
}

#[derive(Serialize)]
struct Turn<'a> {
    content: &'a str,
    calls: &'a [OrnoChatToolCall],
    reasoning: &'a [ReasoningPart],
    raw: &'a [RawBlock],
}

type HookReply = oneshot::Sender<Option<String>>;

struct PendingHook {
    node_id: String,
    reply: HookReply,
}

#[derive(Default)]
struct HubState {
    admission: HookAdmission,
    active: HashMap<u64, PendingHook>,
    held: HashMap<u64, HookReply>,
    cancelled_nodes: HashSet<String>,
}

#[derive(Default, PartialEq, Eq)]
enum HookAdmission {
    #[default]
    Open,
    Settling,
    Disconnected,
}

pub(super) struct SdkHooks {
    registered: Vec<HookKind>,
    out: SdkOut,
    next_id: AtomicU64,
    state: Mutex<HubState>,
}

impl SdkHooks {
    pub(super) fn new(registered: Vec<HookKind>, out: SdkOut) -> Self {
        Self {
            registered,
            out,
            next_id: AtomicU64::new(1),
            state: Mutex::default(),
        }
    }

    pub(super) fn resolve(&self, id: u64, abort: Option<String>) {
        let Some(pending) = self.lock().active.remove(&id) else {
            tracing::debug!(hook.id = id, "ignoring a result for no active SDK hook");
            return;
        };
        if pending.reply.send(abort).is_err() {
            tracing::debug!(hook.id = id, "the SDK hook stopped waiting for a result");
        }
    }

    pub(super) fn cancel_node(&self, node_id: &str) {
        let mut state = self.lock();
        let HubState {
            active,
            held,
            cancelled_nodes,
            ..
        } = &mut *state;
        // The core may have checked its cancel signal before reaching hook registration.
        cancelled_nodes.insert(node_id.to_owned());
        held.extend(
            active
                .extract_if(|_, pending| pending.node_id == node_id)
                .map(|(id, pending)| (id, pending.reply)),
        );
    }

    /// Keep pending hooks parked when terminal input stops the bridge reading answers.
    pub(super) fn stop_dispatch(&self) {
        let mut state = self.lock();
        if state.admission == HookAdmission::Open {
            state.admission = HookAdmission::Settling;
        }
    }

    pub(super) fn close(&self) {
        let mut state = self.lock();
        if state.admission == HookAdmission::Open {
            state.admission = HookAdmission::Disconnected;
            // Cancelled and settling waiters keep their senders until runner teardown.
            state.active.clear();
        }
    }

    #[cfg(test)]
    fn waiter_count(&self) -> usize {
        let state = self.lock();
        state.active.len() + state.held.len()
    }

    fn lock(&self) -> MutexGuard<'_, HubState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[tracing::instrument(level = "debug", skip_all, fields(
        hook.name = ?payload.kind(), node.id = %ctx.node_id, agent.depth = ctx.depth
    ))]
    async fn ask(&self, ctx: &HookContext<'_>, payload: HookPayload<'_>) -> Result<(), HookAbort> {
        if !self.registered.contains(&payload.kind()) {
            return Ok(());
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply, answer) = oneshot::channel();
        {
            let mut state = self.lock();
            if state.admission == HookAdmission::Settling
                || state.cancelled_nodes.contains(ctx.node_id)
            {
                state.held.insert(id, reply);
            } else {
                if state.admission == HookAdmission::Disconnected {
                    return Err(HookAbort::new(HOST_DISCONNECTED));
                }
                let frame = HookFrame {
                    frame_type: "hook",
                    id,
                    node_id: ctx.node_id,
                    agent_name: ctx.agent_name,
                    depth: ctx.depth,
                    iteration: ctx.iteration,
                    payload,
                };
                // Admit and register under one lock so close and incoming answers see both.
                let receipt =
                    sdk::send(&self.out, &frame).map_err(|_| HookAbort::new(HOST_DISCONNECTED))?;
                state.active.insert(
                    id,
                    PendingHook {
                        node_id: ctx.node_id.to_owned(),
                        reply,
                    },
                );
                // A host answer can arrive while the writer is still flushing the frame.
                drop(receipt);
            }
        }
        let _waiter = HookWaiter { hub: self, id };
        match answer.await {
            Ok(None) => Ok(()),
            Ok(Some(reason)) => Err(HookAbort::new(reason)),
            Err(_) => Err(HookAbort::new(HOST_DISCONNECTED)),
        }
    }
}

struct HookWaiter<'a> {
    hub: &'a SdkHooks,
    id: u64,
}

impl Drop for HookWaiter<'_> {
    fn drop(&mut self) {
        let mut state = self.hub.lock();
        state.active.remove(&self.id);
        state.held.remove(&self.id);
    }
}

#[async_trait]
impl LoopHooks for SdkHooks {
    async fn before_llm_call(
        &self,
        ctx: &HookContext<'_>,
        kind: LlmCallKind,
    ) -> Result<(), HookAbort> {
        let llm_call = match kind {
            LlmCallKind::Turn => "turn",
            LlmCallKind::Summary => "summary",
            _ => "other",
        };
        self.ask(ctx, HookPayload::BeforeLlmCall { llm_call }).await
    }

    async fn before_dispatch(
        &self,
        ctx: &HookContext<'_>,
        turn: &AssistantTurn<'_>,
    ) -> Result<(), HookAbort> {
        let turn = Turn {
            content: turn.content,
            calls: turn.calls,
            reasoning: turn.reasoning,
            raw: turn.raw,
        };
        self.ask(ctx, HookPayload::BeforeDispatch { turn }).await
    }

    async fn after_result(
        &self,
        ctx: &HookContext<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        self.ask(ctx, HookPayload::AfterResult { call, result })
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};
    use std::io::{self, Write};
    use std::pin::Pin;
    use std::sync::mpsc;
    use std::task::Poll;
    use std::time::Duration;

    use orno_core::agent::loop_agent::{HookAbort, HookContext, LlmCallKind, LoopHooks};
    use serde_json::Value;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::{HookKind, SdkHooks};
    use crate::commands::run::sdk::tests::{CapturedFrames, drain_captured_frames};
    use crate::commands::run::sdk_out::{Drain, SdkOut};

    const ROOT: HookContext<'static> = HookContext {
        run_id: "run_test",
        node_id: "helper#1",
        agent_name: "helper",
        depth: 0,
        iteration: 0,
    };
    const DISCONNECTED: &str = "the SDK host disconnected";
    type HookWaiter<'a> = Pin<Box<dyn Future<Output = Result<(), HookAbort>> + Send + 'a>>;

    async fn poll_hook(waiter: &mut HookWaiter<'_>) -> Poll<Result<(), HookAbort>> {
        tokio::select! {
            biased;
            result = waiter => Poll::Ready(result),
            () = ready(()) => Poll::Pending,
        }
    }

    fn fixture() -> (SdkHooks, SdkOut, CapturedFrames) {
        let capture = CapturedFrames::default();
        let out = SdkOut::new(capture.clone(), 4096).expect("start SDK writer");
        let hooks = SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone());
        (hooks, out, capture)
    }

    fn hook_id(frame: &Value) -> u64 {
        assert_eq!(frame["type"], "hook", "{frame}");
        frame["id"].as_u64().expect("hook id")
    }

    #[tokio::test]
    async fn unregistered_kind_allows_without_writing_a_frame() {
        let capture = CapturedFrames::default();
        let out = SdkOut::new(capture.clone(), 4096).expect("start SDK writer");
        let hooks = SdkHooks::new(vec![HookKind::AfterResult], out.clone());
        let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);

        assert_eq!(poll_hook(&mut waiter).await, Poll::Ready(Ok(())));
        assert!(drain_captured_frames(&out, &capture).is_empty());
    }

    #[tokio::test]
    async fn resolves_allow_and_abort_and_ignores_an_unknown_id() {
        let (hooks, out, capture) = fixture();
        let mut turn = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
        let mut summary = hooks.before_llm_call(&ROOT, LlmCallKind::Summary);
        assert_eq!(poll_hook(&mut turn).await, Poll::Pending);
        assert_eq!(poll_hook(&mut summary).await, Poll::Pending);
        let frames = drain_captured_frames(&out, &capture);
        let [turn_frame, summary_frame] = frames.as_slice() else {
            panic!("expected the turn and summary hooks: {frames:?}");
        };
        assert_eq!(turn_frame["llm_call"], "turn");
        assert_eq!(summary_frame["llm_call"], "summary");

        hooks.resolve(u64::MAX, Some("unknown".to_owned()));
        assert_eq!(poll_hook(&mut turn).await, Poll::Pending);
        assert_eq!(poll_hook(&mut summary).await, Poll::Pending);
        hooks.resolve(hook_id(turn_frame), None);
        hooks.resolve(hook_id(summary_frame), Some("stop here".to_owned()));

        assert_eq!(poll_hook(&mut turn).await, Poll::Ready(Ok(())));
        assert_eq!(
            poll_hook(&mut summary).await,
            Poll::Ready(Err(HookAbort::new("stop here")))
        );
    }

    #[tokio::test]
    async fn close_aborts_pending_and_future_hooks() {
        let (hooks, out, capture) = fixture();
        let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
        assert_eq!(poll_hook(&mut waiter).await, Poll::Pending);
        hooks.close();

        let closed = || Poll::Ready(Err(HookAbort::new(DISCONNECTED)));
        assert_eq!(poll_hook(&mut waiter).await, closed());
        let mut after_close = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
        assert_eq!(poll_hook(&mut after_close).await, closed());
        assert_eq!(drain_captured_frames(&out, &capture).len(), 1);
    }

    #[tokio::test]
    async fn settling_holds_both_admitted_and_late_hooks_until_teardown() {
        let (hooks, out, capture) = fixture();
        let mut admitted = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
        assert_eq!(poll_hook(&mut admitted).await, Poll::Pending);
        hooks.stop_dispatch();
        let mut late = hooks.before_llm_call(&ROOT, LlmCallKind::Summary);
        assert_eq!(poll_hook(&mut late).await, Poll::Pending);

        hooks.close();
        assert_eq!(poll_hook(&mut admitted).await, Poll::Pending);
        assert_eq!(poll_hook(&mut late).await, Poll::Pending);
        let frames = drain_captured_frames(&out, &capture);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["llm_call"], "turn");

        drop(admitted);
        drop(late);
        assert_eq!(hooks.waiter_count(), 0);
    }

    #[tokio::test]
    async fn a_hook_that_cannot_enqueue_its_frame_fails_closed() {
        let out = SdkOut::new(io::sink(), 1).expect("start SDK writer");
        let hooks = SdkHooks::new(vec![HookKind::BeforeLlmCall], out);
        let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);

        assert_eq!(
            poll_hook(&mut waiter).await,
            Poll::Ready(Err(HookAbort::new(DISCONNECTED)))
        );
    }

    #[tokio::test]
    async fn dropping_an_active_or_cancelled_waiter_removes_its_entry() {
        let (hooks, _out, _capture) = fixture();
        let mut active = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
        let child = HookContext {
            node_id: "other#1",
            ..ROOT
        };
        let mut cancelled = hooks.before_llm_call(&child, LlmCallKind::Turn);
        assert_eq!(poll_hook(&mut active).await, Poll::Pending);
        assert_eq!(poll_hook(&mut cancelled).await, Poll::Pending);
        assert_eq!(hooks.waiter_count(), 2);

        hooks.cancel_node(child.node_id);
        assert_eq!(hooks.waiter_count(), 2);

        drop(active);
        assert_eq!(hooks.waiter_count(), 1);
        drop(cancelled);
        assert_eq!(hooks.waiter_count(), 0);
    }

    #[tokio::test]
    async fn cancel_then_answer_leaves_the_node_pending_even_on_close() {
        let (hooks, out, capture) = fixture();
        let descendant = HookContext {
            agent_name: "leaf",
            depth: 1,
            ..ROOT
        };
        let sibling = HookContext {
            node_id: "helper#2",
            ..ROOT
        };
        let mut child_waiter = hooks.before_llm_call(&descendant, LlmCallKind::Turn);
        let mut sibling_waiter = hooks.before_llm_call(&sibling, LlmCallKind::Turn);
        assert_eq!(poll_hook(&mut child_waiter).await, Poll::Pending);
        assert_eq!(poll_hook(&mut sibling_waiter).await, Poll::Pending);
        let frames = drain_captured_frames(&out, &capture);
        let [child_frame, sibling_frame] = frames.as_slice() else {
            panic!("expected the cancelled node and sibling hooks: {frames:?}");
        };

        hooks.cancel_node(ROOT.node_id);
        hooks.resolve(hook_id(child_frame), Some("late".to_owned()));
        assert_eq!(poll_hook(&mut child_waiter).await, Poll::Pending);
        hooks.resolve(hook_id(sibling_frame), None);
        assert_eq!(poll_hook(&mut sibling_waiter).await, Poll::Ready(Ok(())));
        hooks.close();
        assert_eq!(poll_hook(&mut child_waiter).await, Poll::Pending);
    }

    struct HeldReceipt {
        frame: Option<oneshot::Sender<u64>>,
        release: mpsc::Receiver<()>,
    }

    impl Write for HeldReceipt {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let frame = serde_json::from_slice(bytes).expect("SDK frame");
            self.frame
                .take()
                .expect("one hook frame")
                .send(hook_id(&frame))
                .expect("receive the hook id");
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.release
                .recv()
                .map_err(|_| io::ErrorKind::BrokenPipe.into())
        }
    }

    #[tokio::test]
    async fn an_answer_is_ready_while_the_stdout_receipt_is_held() {
        let (frame, written) = oneshot::channel();
        let (resume, release) = mpsc::channel();
        let out = SdkOut::new(
            HeldReceipt {
                frame: Some(frame),
                release,
            },
            4096,
        )
        .expect("start SDK writer");
        let hooks = SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone());
        let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
        assert_eq!(poll_hook(&mut waiter).await, Poll::Pending);
        let id = timeout(Duration::from_secs(5), written)
            .await
            .expect("write the hook frame")
            .expect("receive the hook id");

        hooks.resolve(id, Some("stop before flush".to_owned()));
        assert_eq!(
            poll_hook(&mut waiter).await,
            Poll::Ready(Err(HookAbort::new("stop before flush")))
        );
        resume.send(()).expect("release the write receipt");
        assert_eq!(out.shutdown(Duration::from_secs(5)), Drain::Clean);
    }
}
