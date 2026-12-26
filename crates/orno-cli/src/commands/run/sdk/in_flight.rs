//! In-flight SDK call registry, cancellation, immediate replies, and callback writes.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use anyhow::Context;
use orno_core::agent::CancelHandle;
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::execution::sdk_host::{
    DiagnosticPolicy, ReplyTarget, StructuredReply, encode_original_reply, encode_privacy_failure,
    protect_protocol_failure,
};
use orno_core::script::{ExternalReply, ExternalSettlement, HostKind};
use orno_core::tool::{CallbackCall, CallbackHub};
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::super::sdk_hooks::SdkHooks;
use super::super::sdk_out::SdkOut;
use super::super::stdout_frame::{FrameGate, StdoutFrame};
use super::channels::{BridgeReply, ReplyReceiver};
use super::common::{protocol_error, stdout_stopped, wait_for_flush};
use super::deltas::{SdkDeltas, callback_frame};

macro_rules! sdk_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk", tracing::Level::DEBUG, $($tt)*)
    };
}

pub(super) enum CommitError {
    ProtocolFailure(String),
    Other(anyhow::Error),
}

/// Calls whose replies have yet to be written, keyed by call id.
#[derive(Default)]
pub(super) struct InFlight {
    pub(super) calls: HashMap<NonZeroU64, PendingCall>,
    /// Calls the host cancelled whose `reply` is not written yet.
    pub(super) cancelled: BTreeSet<NonZeroU64>,
    pub(super) writing: Option<BridgeWrite>,
    pub(super) settling: Option<ExternalSettlement>,
    pub(super) reply_window: Arc<ReplyWindow>,
    pub(super) diag: Arc<DiagnosticPolicy>,
}

pub(super) struct PendingCall {
    pub(super) kind: HostKind,
    pub(super) node_id: Arc<str>,
    pub(super) structured_reply: Option<Arc<StructuredReply>>,
    pub(super) agent: Option<AgentCall>,
}

impl PendingCall {
    pub(super) fn reply_target(&self) -> ReplyTarget<'_> {
        ReplyTarget {
            kind: self.kind,
            structured_reply: self.structured_reply.as_deref(),
        }
    }
}

pub(super) struct AgentCall {
    pub(super) cancel: CancelHandle,
    pub(super) deltas: Option<Arc<SdkDeltas>>,
}

pub(super) struct BridgeWrite {
    pub(super) reply_id: Option<NonZeroU64>,
    pub(super) flushed: oneshot::Receiver<io::Result<bool>>,
}

#[derive(Default)]
pub(super) struct ReplyWindow(Mutex<ReplyPhase>);

#[derive(Default)]
enum ReplyPhase {
    #[default]
    Live,
    Grace(Instant),
    Retired,
}

impl ReplyWindow {
    fn lock(&self) -> MutexGuard<'_, ReplyPhase> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(super) fn hold_lock(&self) -> impl Drop + '_ {
        self.lock()
    }

    pub(super) fn begin_grace(&self, deadline: Instant) {
        *self.lock() = ReplyPhase::Grace(deadline);
    }

    pub(super) fn retire_grace(&self) {
        let mut phase = self.lock();
        if matches!(*phase, ReplyPhase::Grace(_)) {
            *phase = ReplyPhase::Retired;
        }
    }

    pub(super) fn is_open(&self) -> bool {
        match *self.lock() {
            ReplyPhase::Live => true,
            ReplyPhase::Grace(deadline) => Instant::now() < deadline,
            ReplyPhase::Retired => false,
        }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        // Signal-driven teardown can abort the bridge without polling settlement again.
        self.reply_window.retire_grace();
    }
}

impl InFlight {
    pub(super) fn with_diagnostic_policy(diag: Arc<DiagnosticPolicy>) -> Self {
        Self {
            calls: HashMap::new(),
            cancelled: BTreeSet::new(),
            writing: None,
            settling: None,
            reply_window: Arc::default(),
            diag,
        }
    }

    pub(super) fn cancel(&mut self, id: NonZeroU64, hub: &CallbackHub, hooks: Option<&SdkHooks>) {
        let Some(PendingCall {
            agent: Some(AgentCall { cancel, .. }),
            node_id,
            ..
        }) = self.calls.get(&id)
        else {
            sdk_debug!(
                sdk.call_id = id,
                "ignoring a cancel for no in-flight agent call"
            );
            return;
        };
        // The agent loop rechecks this signal if the hub reports callback retirement.
        cancel.cancel();
        hub.cancel_node(node_id);
        if let Some(hooks) = hooks {
            hooks.cancel_node(node_id);
        }
        self.cancelled.insert(id);
        sdk_debug!(sdk.call_id = id, "SDK agent call cancelled");
    }

    pub(super) fn receive_reply(
        &mut self,
        out: &SdkOut,
        redactor: &Redactor,
        reply: BridgeReply,
    ) -> Result<(), ScriptError> {
        match reply {
            BridgeReply::Settlement(candidate) if !candidate.has_terminal_event() => {
                self.queue_reply(out, redactor, candidate.into_reply())
            },
            BridgeReply::Settlement(candidate) => {
                self.settling = Some(candidate);
                Ok(())
            },
            BridgeReply::Immediate(reply) => self.queue_reply(out, redactor, reply),
        }
    }

    pub(super) fn retire_candidates(&mut self, replies: &mut ReplyReceiver<'_>) {
        self.reply_window.retire_grace();
        drop(self.settling.take());
        replies.retire_candidates();
    }

    fn encode_immediate_frame(
        call: &PendingCall,
        diag: &DiagnosticPolicy,
        redactor: &Redactor,
        mut reply: ExternalReply,
        deltas_safe: bool,
    ) -> Result<StdoutFrame, CommitError> {
        redactor.with_snapshot(|snapshot| {
            let target = call.reply_target();
            let line = match encode_original_reply(target, snapshot, &mut reply, deltas_safe, true)
                .context("encoding SDK frame")
                .map_err(CommitError::Other)?
            {
                Some(line) => line,
                None => match encode_privacy_failure(target, snapshot, reply, &call.node_id)
                    .context("encoding SDK privacy failure")
                    .map_err(CommitError::Other)?
                {
                    Some(wire) => wire.line,
                    None => {
                        return Err(CommitError::ProtocolFailure(protect_protocol_failure(
                            diag,
                            snapshot,
                            "SDK reply blocked by privacy rules",
                        )));
                    },
                },
            };
            Ok(StdoutFrame::new(line, FrameGate::None))
        })
    }

    pub(super) fn queue_reply(
        &mut self,
        out: &SdkOut,
        redactor: &Redactor,
        reply: ExternalReply,
    ) -> Result<(), ScriptError> {
        let id = reply.id;
        let call = self.reply_call(id)?;
        let deltas_safe = call
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.as_deref())
            .map_or(Ok(true), SdkDeltas::finish)
            .map_err(|err| protocol_error(&err))?;
        let frame =
            Self::encode_immediate_frame(call, self.diag.as_ref(), redactor, reply, deltas_safe)
                .map_err(|error| match error {
                    CommitError::ProtocolFailure(message) => {
                        ScriptError::ProtocolFailure { message }
                    },
                    CommitError::Other(err) => protocol_error(&err),
                })?;
        let flushed = out.enqueue_frame(frame).map_err(|error| {
            if out.is_broken() {
                stdout_stopped()
            } else {
                protocol_error(&error.into())
            }
        })?;
        self.writing = Some(BridgeWrite {
            reply_id: Some(id),
            flushed,
        });
        Ok(())
    }

    pub(super) fn drain_immediate_replies(
        &mut self,
        out: &SdkOut,
        replies: &mut ReplyReceiver<'_>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        let mut protocol_failure = None;
        while let Some(reply) = replies.try_recv_immediate() {
            let id = reply.id;
            let Ok(call) = self.reply_call(id) else {
                sdk_debug!(sdk.call_id = %id, "skipping immediate reply with no in-flight call");
                continue;
            };
            let deltas_safe = match call
                .agent
                .as_ref()
                .and_then(|agent| agent.deltas.as_deref())
                .map_or(Ok(true), SdkDeltas::finish)
            {
                Ok(safe) => safe,
                Err(error) => {
                    sdk_debug!(sdk.call_id = %id, %error, "SDK delta finish failed during cutoff drain");
                    break;
                },
            };
            match Self::encode_immediate_frame(
                call,
                self.diag.as_ref(),
                redactor,
                reply,
                deltas_safe,
            ) {
                Ok(frame) => {
                    if let Err(error) = out.enqueue_line(frame) {
                        sdk_debug!(sdk.call_id = %id, %error, "SDK stdout closed during immediate reply drain");
                        break;
                    }
                    self.calls.remove(&id);
                    self.cancelled.remove(&id);
                },
                Err(CommitError::ProtocolFailure(message)) => {
                    self.calls.remove(&id);
                    self.cancelled.remove(&id);
                    if protocol_failure.is_none() {
                        protocol_failure = Some(ScriptError::ProtocolFailure { message });
                    }
                },
                Err(CommitError::Other(error)) => {
                    sdk_debug!(sdk.call_id = %id, %error, "encoding immediate reply failed during cutoff drain");
                    break;
                },
            }
        }
        match protocol_failure {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    pub(super) fn reply_call(&self, id: NonZeroU64) -> Result<&PendingCall, ScriptError> {
        let call = self
            .calls
            .get(&id)
            .ok_or_else(|| ScriptError::Engine("SDK reply has no in-flight call".to_string()))?;
        if !matches!(
            call.kind,
            HostKind::Agent | HostKind::Cmd | HostKind::Worktree | HostKind::Merge
        ) {
            return Err(ScriptError::Engine(format!(
                "unsupported SDK reply kind `{}`",
                call.kind.as_str()
            )));
        }
        Ok(call)
    }

    pub(super) fn queue_callback(
        &mut self,
        out: &SdkOut,
        hub: &Arc<CallbackHub>,
        call: CallbackCall,
    ) -> Result<(), ScriptError> {
        let id = call.id;
        if let Some(message) = callback_frame(hub, call) {
            let frame = StdoutFrame::json(
                &message,
                FrameGate::Callback {
                    id,
                    hub: Arc::clone(hub),
                },
            )
            .map_err(|error| protocol_error(&error.into()))?;
            let flushed = out
                .enqueue_frame(frame)
                .map_err(|error| protocol_error(&error.into()))?;
            self.writing = Some(BridgeWrite {
                reply_id: None,
                flushed,
            });
        }
        Ok(())
    }

    pub(super) async fn wait_written(&mut self) -> Result<bool, ScriptError> {
        let write = self.writing.as_mut().expect("a bridge frame is pending");
        let written = wait_for_flush(&mut write.flushed)
            .await
            .map_err(|err| protocol_error(&err))?;
        if written && let Some(id) = write.reply_id {
            self.calls.remove(&id);
            self.cancelled.remove(&id);
        }
        self.writing = None;
        Ok(written)
    }
}
