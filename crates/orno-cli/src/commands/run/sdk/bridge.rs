//! Main SDK bridge event loop dispatching host frames, callbacks, and replies.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::execution::sdk_protocol::{ClientFrame as Incoming, EngineFrame};
use orno_core::script::{ScriptEvent, ScriptRun};
use orno_core::tool::CallbackReply;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::super::sdk_out::SdkOut;
use super::super::stdout_frame::{FrameGate, StdoutFrame};
use super::calls::prepare_call;
use super::channels::{ReplyChannels, ReplyReceiver, ReplySender};
use super::common::{CANCEL_SETTLE_GRACE, REPLY_BATCH, protocol_error, stdout_stopped};
use super::in_flight::InFlight;
use super::session::Session;
use super::settlement::{BridgeContext, SettleExit, await_cutoff};
use super::sink::{SdkEventSink, reserve_settlement};

macro_rules! sdk_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk", tracing::Level::DEBUG, $($tt)*)
    };
}

pub(in crate::commands::run) struct BridgeHandle {
    pub(super) cutoff: Option<oneshot::Sender<()>>,
    pub(super) task: tokio::task::JoinHandle<()>,
    out: SdkOut,
}

impl BridgeHandle {
    /// Signal bridge cutoff and await bounded drain (`min(now + CANCEL_SETTLE_GRACE, shutdown_deadline)`),
    /// observing signal deadline updates immediately while waiting.
    pub(in crate::commands::run) async fn drain(mut self) {
        if let Some(cutoff) = self.cutoff.take() {
            let _ = cutoff.send(());
        }
        let fallback = Instant::now() + CANCEL_SETTLE_GRACE;
        let mut shutdown_rx = self.out.subscribe_shutdown_deadline();
        loop {
            let effective =
                (*shutdown_rx.borrow_and_update()).map_or(fallback, |dl| fallback.min(dl));
            tokio::select! {
                biased;
                res = &mut self.task => {
                    drop(res);
                    return;
                },
                changed = shutdown_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                },
                () = tokio::time::sleep_until(effective) => {
                    tracing::warn!(
                        target: "orno::commands::run::sdk",
                        "SDK bridge did not exit within cutoff drain grace; aborting"
                    );
                    self.task.abort();
                    drop((&mut self.task).await);
                    return;
                },
            }
        }
    }
}

impl Drop for BridgeHandle {
    fn drop(&mut self) {
        if let Some(cutoff) = self.cutoff.take() {
            let _ = cutoff.send(());
        }
        if !self.task.is_finished() {
            self.task.abort();
        }
    }
}

impl Session {
    pub(in crate::commands::run) fn start_managed(
        self,
        redactor: Arc<Redactor>,
        sink: Arc<SdkEventSink>,
    ) -> Result<(ScriptRun, BridgeHandle)> {
        let started = StdoutFrame::json(&EngineFrame::Started, FrameGate::None)?;
        self.out
            .enqueue_line(started)
            .context("queuing the SDK started frame")?;
        let out = self.out.clone();
        let (events, receiver) = mpsc::unbounded_channel();
        let (cutoff_tx, cutoff_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            self.run_bridge_task(events, redactor, sink, cutoff_rx)
                .await;
        });
        let handle = BridgeHandle {
            cutoff: Some(cutoff_tx),
            task,
            out,
        };
        Ok((ScriptRun::external(receiver), handle))
    }

    async fn run_bridge_task(
        mut self,
        events: mpsc::UnboundedSender<ScriptEvent>,
        redactor: Arc<Redactor>,
        sink: Arc<SdkEventSink>,
        cutoff: oneshot::Receiver<()>,
    ) {
        let ReplyChannels {
            sender,
            mut candidates,
            mut immediate,
        } = std::mem::take(&mut self.replies);
        let channels = BridgeChannels {
            events,
            sender,
            redactor: Arc::clone(&redactor),
        };
        let mut ctx = BridgeContext {
            session: &mut self,
            redactor: redactor.as_ref(),
            cutoff: Some(cutoff),
        };
        let mut replies = ReplyReceiver {
            sink: &sink,
            candidates: &mut candidates,
            immediate: &mut immediate,
        };
        run_bridge(&mut ctx, &channels, &mut replies).await;
    }
}

pub(super) struct BridgeChannels {
    pub(super) events: mpsc::UnboundedSender<ScriptEvent>,
    pub(super) sender: ReplySender,
    pub(super) redactor: Arc<Redactor>,
}

enum BridgeExit {
    Cutoff,
    Finished(Result<Option<Value>, ScriptError>),
}

enum NextStep {
    Request(Incoming),
    Cutoff,
}

pub(super) async fn run_bridge(
    ctx: &mut BridgeContext<'_>,
    channels: &BridgeChannels,
    replies: &mut ReplyReceiver<'_>,
) {
    let mut in_flight = InFlight::with_diagnostic_policy(ctx.session.diagnostic_policy());
    match drive_bridge(ctx, channels, replies, &mut in_flight).await {
        BridgeExit::Cutoff => {},
        BridgeExit::Finished(mut result) => {
            if ctx.session.out.is_broken()
                && ctx
                    .session
                    .out
                    .deadline()
                    .is_some_and(|limit| Instant::now() >= limit)
            {
                await_cutoff(&mut ctx.cutoff).await;
                ctx.session.callbacks.close();
                ctx.session.close_hooks();
                return;
            }
            in_flight.retire_candidates(replies);
            if let Err(err) =
                in_flight.drain_immediate_replies(&ctx.session.out, replies, ctx.redactor)
                && !ctx.session.out.is_broken()
                && !matches!(result, Err(ScriptError::ProtocolFailure { .. }))
            {
                result = Err(err);
            }
            ctx.session.callbacks.close();
            ctx.session.close_hooks();
            if channels.events.send(ScriptEvent::Finished(result)).is_err() {
                tracing::debug!(
                    target: "orno::commands::run::sdk",
                    "the SDK run ended before its callback settled"
                );
            }
            if ctx.cutoff.is_some() {
                await_cutoff(&mut ctx.cutoff).await;
            }
        },
    }
    in_flight.retire_candidates(replies);
    if let Err(err) = in_flight.drain_immediate_replies(&ctx.session.out, replies, ctx.redactor) {
        tracing::warn!(
            target: "orno::commands::run::sdk",
            %err,
            "immediate reply blocked by privacy rules during teardown drain"
        );
    }
    ctx.session.callbacks.close();
    ctx.session.close_hooks();
}

enum IncomingAction {
    Continue,
    Finish(Result<Option<Value>, ScriptError>),
}

async fn drive_bridge(
    ctx: &mut BridgeContext<'_>,
    channels: &BridgeChannels,
    replies: &mut ReplyReceiver<'_>,
    in_flight: &mut InFlight,
) -> BridgeExit {
    let mut seq = HashMap::new();
    let mut reply_count = 0;
    let terminal = loop {
        let step = match next_request(ctx, in_flight, replies, &mut reply_count).await {
            Ok(NextStep::Request(request)) => request,
            Ok(NextStep::Cutoff) => return BridgeExit::Cutoff,
            Err(err) => return BridgeExit::Finished(Err(err)),
        };
        match handle_incoming(step, ctx, channels, &mut seq, in_flight) {
            Ok(IncomingAction::Finish(terminal)) => break terminal,
            Ok(IncomingAction::Continue) => {},
            Err(err) => return BridgeExit::Finished(Err(err)),
        }
    };
    match in_flight.settle_replies(ctx, replies).await {
        SettleExit::Cutoff => BridgeExit::Cutoff,
        SettleExit::Done(Ok(())) => BridgeExit::Finished(terminal),
        SettleExit::Done(Err(err)) => BridgeExit::Finished(Err(err)),
    }
}

fn handle_incoming(
    request: Incoming,
    ctx: &mut BridgeContext<'_>,
    channels: &BridgeChannels,
    seq: &mut HashMap<String, u32>,
    in_flight: &mut InFlight,
) -> Result<IncomingAction, ScriptError> {
    match request {
        Incoming::Call(call) => {
            let id = call.id;
            let (call, pending) = prepare_call(
                call,
                seq,
                channels.sender.for_call(id),
                ctx.session,
                &channels.redactor,
            )
            .map_err(|err| protocol_error(&err))?;
            in_flight.calls.insert(id, pending);
            channels
                .events
                .send(ScriptEvent::Call(call))
                .map_err(|_| ScriptError::Cancelled)?;
            Ok(IncomingAction::Continue)
        },
        Incoming::Finish { output } => Ok(IncomingAction::Finish(Ok(output))),
        Incoming::Fail {
            message,
            error_type,
            stack,
        } => {
            let message = if error_type.is_empty() {
                message
            } else {
                format!("{error_type}: {message}")
            };
            Ok(IncomingAction::Finish(Err(ScriptError::Exception {
                message,
                stack,
            })))
        },
        Incoming::ToolResult { id, ok, content } => {
            ctx.session
                .callbacks
                .resolve(id.get(), CallbackReply { ok, content });
            Ok(IncomingAction::Continue)
        },
        Incoming::HookResult { id, abort } => {
            ctx.session.resolve_hook(id, abort);
            Ok(IncomingAction::Continue)
        },
        Incoming::Cancel { id } => {
            if ctx.session.is_offline_replay() {
                sdk_debug!(
                    sdk.call_id = id,
                    "ignoring cancel during offline SDK replay"
                );
            } else {
                in_flight.cancel(id, &ctx.session.callbacks, ctx.session.hooks.as_deref());
            }
            Ok(IncomingAction::Continue)
        },
        Incoming::Start(_) => Err(ScriptError::Engine(
            "SDK run was already started".to_string(),
        )),
        _ => Err(ScriptError::Engine("unsupported SDK request".to_owned())),
    }
}

async fn next_request(
    ctx: &mut BridgeContext<'_>,
    in_flight: &mut InFlight,
    replies: &mut ReplyReceiver<'_>,
    reply_count: &mut usize,
) -> Result<NextStep, ScriptError> {
    let request = loop {
        // Raw hosts can flood commands. Give inbound traffic a turn between reply batches,
        // and keep reading input while the single bridge frame in stdout is blocked.
        if *reply_count == REPLY_BATCH {
            *reply_count = 0;
            match ctx.session.incoming.try_recv() {
                Ok(request) => break request,
                Err(mpsc::error::TryRecvError::Disconnected) => return Err(ScriptError::Cancelled),
                Err(mpsc::error::TryRecvError::Empty) => {},
            }
        }
        let writing = in_flight.writing.is_some();
        let settling = in_flight.settling.is_some();
        let sink = replies.sink;
        tokio::select! {
            biased;
            () = ctx.session.out.broken() => return Err(stdout_stopped()),
            () = await_cutoff(&mut ctx.cutoff) => return Ok(NextStep::Cutoff),
            result = in_flight.wait_written(), if writing => { result?; }
            capacity = reserve_settlement(sink), if settling => {
                let candidate = in_flight.settling.take().expect("reserved for a settlement");
                in_flight.commit_reply(capacity?, ctx.redactor, candidate)?;
            },
            Some(reply) = replies.recv(), if !writing && !settling => {
                in_flight.receive_reply(&ctx.session.out, ctx.redactor, reply)?;
                *reply_count += 1;
            },
            request = ctx.session.incoming.recv() => break request.ok_or(ScriptError::Cancelled)?,
            Some(call) = ctx.session.callback_calls.recv(), if !writing && !settling => {
                in_flight.queue_callback(&ctx.session.out, &ctx.session.callbacks, call)?;
                *reply_count = 0;
            },
        }
    };
    request
        .map(NextStep::Request)
        .map_err(|err| protocol_error(&err))
}
