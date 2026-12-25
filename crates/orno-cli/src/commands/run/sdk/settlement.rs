//! External settlement commit, tape handoff, and cancel-grace reply draining.

use std::io;

use anyhow::Result;
use orno_core::error::ScriptError;
use orno_core::events::{Event, EventEnvelope, RedactionSnapshot, Redactor};
use orno_core::execution::{CallResult, RecordedCall};
use orno_core::script::{ExternalReply, ExternalSettlement, SettlementDisposition};
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout_at};

use super::super::sdk_out::{SdkOut, SettlementAdmission, SettlementFrames};
use super::super::stdout_frame::{FrameGate, StdoutFrame};
use super::channels::ReplyReceiver;
use super::in_flight::{BridgeWrite, CommitError, InFlight, PendingCall, ReplyPhase, ReplyWindow};
use super::session::{DiagnosticPolicy, Session};
use super::sink::{SdkEventSink, SettlementSlot, reserve_settlement};
use super::{CANCEL_SETTLE_GRACE, protocol_error, stdout_stopped};

macro_rules! sdk_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk", tracing::Level::WARN, $($tt)*)
    };
}

pub(super) struct EncodedSettlement {
    pub(super) disposition: SettlementDisposition,
    pub(super) outcome: EncodedReply,
}

pub(super) enum EncodedReply {
    Wire { line: Vec<u8>, reply: ExternalReply },
    ProtocolFailure { message: String },
}

struct SettlementSnapshot<'a> {
    tail: Result<(bool, Option<StdoutFrame>)>,
    snapshot: &'a RedactionSnapshot<'a>,
    diag: &'a DiagnosticPolicy,
}

pub(super) struct BridgeContext<'a> {
    pub(super) session: &'a mut Session,
    pub(super) redactor: &'a Redactor,
    pub(super) cutoff: Option<oneshot::Receiver<()>>,
}

pub(super) enum SettleExit {
    Done(std::result::Result<(), ScriptError>),
    Cutoff,
}

pub(super) async fn await_cutoff(cutoff: &mut Option<oneshot::Receiver<()>>) {
    match cutoff {
        Some(rx) => {
            let _ = rx.await;
            *cutoff = None;
        },
        None => std::future::pending::<()>().await,
    }
}

fn prepare_settlement_frames(
    envelope: &EventEnvelope,
    tail: Option<StdoutFrame>,
    outcome: EncodedReply,
) -> serde_json::Result<(SettlementFrames, CallResult, Option<String>)> {
    let event = SdkEventSink::encode_event(envelope)?;
    let (tail, reply, recorded_result, protocol_failure) = match outcome {
        EncodedReply::Wire { line, mut reply } => {
            let result = if reply.ok {
                CallResult::Resolved(reply.value)
            } else {
                if let Some(obj) = reply.value.as_object_mut() {
                    obj.remove("node_id");
                }
                CallResult::Rejected(reply.value)
            };
            (
                tail,
                Some(StdoutFrame::new(line, FrameGate::None)),
                result,
                None,
            )
        },
        EncodedReply::ProtocolFailure { message } => (
            None,
            None,
            CallResult::ProtocolFailure {
                message: message.clone(),
            },
            Some(message),
        ),
    };
    Ok((
        SettlementFrames { event, tail, reply },
        recorded_result,
        protocol_failure,
    ))
}

fn build_recorded_call(
    event: &Event,
    candidate: &ExternalSettlement,
    result: CallResult,
) -> Option<RecordedCall> {
    let Event::NodeFinished {
        node_id,
        metadata,
        failure,
        ..
    } = event
    else {
        return None;
    };
    let request_hash = candidate.request_hash()?.to_owned();
    Some(RecordedCall {
        node_id: node_id.clone(),
        metadata: metadata.clone(),
        request_hash,
        failure: failure.clone(),
        result,
        usage: candidate.usage(),
    })
}

impl InFlight {
    pub(super) fn commit_reply(
        &mut self,
        slot: SettlementSlot<'_>,
        redactor: &Redactor,
        candidate: ExternalSettlement,
    ) -> Result<(), ScriptError> {
        let id = candidate.reply().id;
        let call = self.reply_call(id)?;
        let sink_out = slot.sink.out.clone();
        let deltas = call
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.as_deref());
        let diag = self.diag.as_ref();
        let commit = |tail, snapshot: &RedactionSnapshot<'_>| {
            Self::commit_settlement_under_snapshot(
                &self.reply_window,
                call,
                slot,
                candidate,
                SettlementSnapshot {
                    tail,
                    snapshot,
                    diag,
                },
            )
        };
        let result = if let Some(deltas) = deltas {
            deltas.finish_for_settlement(redactor, commit)
        } else {
            redactor.with_snapshot(|snapshot| commit(Ok((true, None)), snapshot))
        };
        let receipt = result.map_err(|error| match error {
            CommitError::ProtocolFailure(message) => ScriptError::ProtocolFailure { message },
            CommitError::Other(error) => {
                if sink_out.is_broken() {
                    stdout_stopped()
                } else {
                    protocol_error(&error)
                }
            },
        })?;
        self.writing = receipt.map(|flushed| BridgeWrite {
            reply_id: Some(id),
            flushed,
        });
        Ok(())
    }

    fn commit_settlement_under_snapshot(
        reply_window: &ReplyWindow,
        call: &PendingCall,
        slot: SettlementSlot<'_>,
        candidate: ExternalSettlement,
        input: SettlementSnapshot<'_>,
    ) -> std::result::Result<Option<oneshot::Receiver<io::Result<bool>>>, CommitError> {
        let SettlementSnapshot {
            tail,
            snapshot,
            diag,
        } = input;
        let SettlementSlot {
            sink,
            mut seq,
            permit,
        } = slot;
        let (deltas_safe, tail) = tail.map_err(CommitError::Other)?;
        let encoded = call
            .encode_settlement_reply(snapshot, diag, &candidate, deltas_safe)
            .map_err(CommitError::Other)?;
        let mut event = candidate.node_finished(encoded.disposition);
        ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
        let envelope = EventEnvelope::new(*seq + 1, event);
        let (frames, recorded_result, protocol_failure) =
            prepare_settlement_frames(&envelope, tail, encoded.outcome)
                .map_err(|err| CommitError::Other(err.into()))?;
        let recorded_call = build_recorded_call(&envelope.event, &candidate, recorded_result);
        let admission = SettlementAdmission { permit, frames };
        let (admitted, receipt) = sink
            .out
            .enqueue_settlement_with_hook(
                admission,
                |push| {
                    if reply_window.is_open() {
                        candidate.commit(|_| push().map(|()| encoded.disposition))
                    } else {
                        Ok(false)
                    }
                },
                || {
                    if let Some(recorded) = recorded_call {
                        sink.record_settlement_to_tape(&envelope.event, recorded);
                    }
                },
            )
            .map_err(|err| CommitError::Other(err.into()))?;
        if admitted {
            *seq += 1;
            sink.note_terminal(envelope.event);
            if let Some(message) = protocol_failure {
                return Err(CommitError::ProtocolFailure(message));
            }
        }
        Ok(receipt)
    }

    /// Stops callback dispatch and gives cancelled calls time to reply before failing
    /// callbacks whose frames have already been written.
    pub(super) async fn settle_replies(
        &mut self,
        ctx: &mut BridgeContext<'_>,
        replies: &mut ReplyReceiver<'_>,
    ) -> SettleExit {
        if let Some(hooks) = &ctx.session.hooks {
            hooks.stop_dispatch();
        }
        let publication_deadline = ctx.session.out.deadline();
        let deadline = Instant::now() + CANCEL_SETTLE_GRACE;
        let deadline = publication_deadline.map_or(deadline, |limit| deadline.min(limit));
        // The bridge stops reading host frames after `finish` or `fail`, while the host still
        // reads ours, so a `tool_call` written now would run a host function for nothing.
        // Offline replay never dispatches callbacks, so skip callback cutoff waiting there.
        let cutoff =
            (!ctx.session.is_offline_replay()).then(|| ctx.session.callbacks.close_dispatch());
        *self.reply_window.lock() = ReplyPhase::Grace(deadline);
        let drained = tokio::select! {
            biased;
            () = await_cutoff(&mut ctx.cutoff) => {
                self.retire_candidates(replies);
                if let Some(cutoff) = cutoff {
                    cutoff.seal_admission();
                    ctx.session.callbacks.finish_dispatch();
                }
                return SettleExit::Cutoff;
            },
            result = timeout_at(deadline, self.drain_replies(&ctx.session.out, replies, ctx.redactor)) => {
                result.unwrap_or(Ok(()))
            },
            () = ctx.session.out.broken() => Err(stdout_stopped()),
        };
        self.retire_candidates(replies);
        let drained = drained.and_then(|()| {
            if ctx.session.out.is_broken() {
                Err(stdout_stopped())
            } else {
                Ok(())
            }
        });
        if drained.is_err()
            && let Some(cutoff) = &cutoff
        {
            // Preserve accepted failures without enrolling work on a failed writer.
            cutoff.seal_admission();
        }
        if !self.cancelled.is_empty() {
            sdk_warn!(
                sdk.call_ids = ?self.cancelled,
                "cancelled SDK calls did not reply before the run ended"
            );
        }
        if let Some(cutoff) = cutoff {
            // Closing sent callbacks earlier could free their agents' slots ahead of earlier cancels.
            ctx.session.callbacks.finish_dispatch();
            // Issued refusals keep publication open, up to the run's absolute deadline.
            tokio::select! {
                biased;
                () = await_cutoff(&mut ctx.cutoff) => return SettleExit::Cutoff,
                _ = timeout_at(publication_deadline.unwrap_or(deadline), cutoff.release()) => {},
            }
        }
        SettleExit::Done(drained)
    }

    async fn drain_replies(
        &mut self,
        out: &SdkOut,
        replies: &mut ReplyReceiver<'_>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        let queued = replies.len();
        self.flush_reply(replies.sink, redactor).await?;
        for _ in 0..queued {
            let Some(reply) = replies.try_recv() else {
                break;
            };
            self.receive_reply(out, redactor, reply)?;
            if !self.flush_reply(replies.sink, redactor).await? {
                return Ok(());
            }
        }
        while !self.cancelled.is_empty()
            && let Some(reply) = replies.recv().await
        {
            self.receive_reply(out, redactor, reply)?;
            if !self.flush_reply(replies.sink, redactor).await? {
                break;
            }
        }
        Ok(())
    }

    pub(super) async fn flush_reply(
        &mut self,
        sink: &SdkEventSink,
        redactor: &Redactor,
    ) -> Result<bool, ScriptError> {
        if self.settling.is_some() {
            let slot = reserve_settlement(sink).await?;
            let candidate = self.settling.take().expect("reserved for a settlement");
            self.commit_reply(slot, redactor, candidate)?;
        }
        if self.writing.is_some() {
            self.wait_written().await
        } else {
            Ok(true)
        }
    }
}
