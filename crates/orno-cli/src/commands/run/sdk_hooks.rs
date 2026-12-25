//! Host decisions for the loop hooks requested by an SDK session.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use orno_core::agent::loop_agent::{AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopHooks};
use orno_core::execution::sdk_protocol::{EngineFrame, HookKind, HookPayload, Turn};
use orno_core::llm::{OrnoChatMessage, OrnoChatToolCall};
use tokio::sync::oneshot;

use super::sdk_out::SdkOut;

const HOST_DISCONNECTED: &str = "the SDK host disconnected";

type HookReply = oneshot::Sender<Option<String>>;

struct PendingHook {
    node_id: String,
    reply: HookReply,
}

#[derive(Default)]
struct HubState {
    admission: HookAdmission,
    active: HashMap<NonZeroU64, PendingHook>,
    held: HashMap<NonZeroU64, HookReply>,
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

    pub(super) fn resolve(&self, id: NonZeroU64, abort: Option<String>) {
        let Some(pending) = self.lock().active.remove(&id) else {
            tracing::debug!(hook.id = %id, "ignoring a result for no active SDK hook");
            return;
        };
        if pending.reply.send(abort).is_err() {
            tracing::debug!(hook.id = %id, "the SDK hook stopped waiting for a result");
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
        let id = self
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or_else(|| HookAbort::new("SDK hook IDs exhausted"))?;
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
                let frame = EngineFrame::Hook {
                    id,
                    node_id: ctx.node_id,
                    agent_name: ctx.agent_name,
                    depth: ctx.depth,
                    iteration: ctx.iteration,
                    payload,
                };
                // Admit and register under one lock so close and incoming answers see both.
                let receipt = self
                    .out
                    .send_json(&frame)
                    .map_err(|_| HookAbort::new(HOST_DISCONNECTED))?;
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
    id: NonZeroU64,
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
mod tests;
