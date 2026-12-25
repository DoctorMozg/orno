//! SDK session handshake, stdin reader thread, and bridge handle drain.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufRead};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::thread;

use anyhow::{Context, Result, anyhow};
use orno_core::agent::CancelSignal;
use orno_core::events::Redactor;
use orno_core::execution::RunnerConfig;
use orno_core::execution::sdk_protocol::{
    CAPABILITIES, ClientFrame as Incoming, EngineFrame, PROTOCOL, StartRequest,
};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::pipeline::PipelineSpec;
use orno_core::script::{ScriptEvent, ScriptRun};
use orno_core::tool::{CallbackCall, CallbackHub};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::super::sdk_hooks::SdkHooks;
use super::super::sdk_out::SdkOut;
use super::bridge::{BridgeChannels, BridgeContext, run_bridge};
use super::channels::{ReplyChannels, ReplyReceiver};
use super::frame::{FrameGate, StdoutFrame};
use super::reply_privacy::StructuredReply;
use super::sink::SdkEventSink;
use super::{CANCEL_SETTLE_GRACE, INPUT_QUEUE_CAPACITY, STDOUT_STOPPED, send};

macro_rules! sdk_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk", tracing::Level::DEBUG, $($tt)*)
    };
}

#[derive(Debug)]
pub(in crate::commands::run) enum SessionOpenError {
    Interrupted,
    Disconnected,
    BrokenOutput(anyhow::Error),
    InvalidStart(anyhow::Error),
}

pub(in crate::commands::run) struct SessionOpen<'a> {
    pub(in crate::commands::run) out: SdkOut,
    pub(in crate::commands::run) callbacks: Arc<CallbackHub>,
    pub(in crate::commands::run) callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    pub(in crate::commands::run) cancel: &'a CancelSignal,
    pub(in crate::commands::run) run_id: String,
    pub(in crate::commands::run) ready_env: Option<&'a BTreeMap<String, String>>,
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

pub(in crate::commands::run) struct Session {
    pub(in crate::commands::run) run_id: String,
    pub(in crate::commands::run) disconnected: oneshot::Receiver<()>,
    pub(in crate::commands::run) out: SdkOut,
    pub(in crate::commands::run) hooks: Option<Arc<SdkHooks>>,
    pub(super) incoming: mpsc::Receiver<Result<Incoming>>,
    pub(super) callbacks: Arc<CallbackHub>,
    pub(super) callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    pub(super) structured_replies: HashMap<String, Arc<StructuredReply>>,
    pub(super) diag: Arc<DiagnosticPolicy>,
    pub(super) offline_replay: bool,
    pub(super) replies: ReplyChannels,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("run_id", &self.run_id)
            .finish_non_exhaustive()
    }
}

pub(super) struct DiagnosticPolicy {
    pub(super) default_middleware: ResolvedMiddleware,
    pub(super) metadata_only: bool,
    pub(super) max_output_bytes: usize,
}

impl Default for DiagnosticPolicy {
    fn default() -> Self {
        Self {
            default_middleware: ResolvedMiddleware::default(),
            metadata_only: false,
            max_output_bytes: RunnerConfig::default().max_output_bytes,
        }
    }
}

impl Session {
    /// Opens the session; callback tool calls sent through `callbacks` reach the host
    /// once the run starts, and the hub closes when the host goes away.
    pub(in crate::commands::run) async fn open_with(
        inputs: SessionOpen<'_>,
    ) -> std::result::Result<(Self, StartRequest), SessionOpenError> {
        if inputs.cancel.is_cancelled() {
            return Err(SessionOpenError::Interrupted);
        }
        let (receiver, disconnected) = spawn_stdin_reader(Arc::clone(&inputs.callbacks))
            .map_err(SessionOpenError::BrokenOutput)?;
        let mut session = Self {
            run_id: inputs.run_id,
            disconnected,
            out: inputs.out,
            hooks: None,
            incoming: receiver,
            callbacks: inputs.callbacks,
            callback_calls: inputs.callback_calls,
            structured_replies: HashMap::new(),
            diag: Arc::new(DiagnosticPolicy::default()),
            offline_replay: false,
            replies: ReplyChannels::default(),
        };
        let ready = EngineFrame::Ready {
            run_id: &session.run_id,
            version: env!("CARGO_PKG_VERSION"),
            protocol: PROTOCOL,
            capabilities: CAPABILITIES,
            env: inputs.ready_env,
        };
        let receipt = send(&session.out, &ready).map_err(SessionOpenError::BrokenOutput)?;
        tokio::select! {
            biased;
            () = inputs.cancel.cancelled() => return Err(SessionOpenError::Interrupted),
            res = session.out.wait_for_flush(receipt) => {
                res.context("SDK stdout did not write ready before the startup deadline")
                    .map_err(SessionOpenError::BrokenOutput)?;
            },
        }
        let request = tokio::select! {
            biased;
            () = inputs.cancel.cancelled() => return Err(SessionOpenError::Interrupted),
            () = session.out.broken() => {
                return Err(SessionOpenError::BrokenOutput(anyhow!(STDOUT_STOPPED)));
            },
            request = session.incoming.recv() => request,
        };
        match request {
            None => Err(SessionOpenError::Disconnected),
            Some(Err(err)) => Err(SessionOpenError::InvalidStart(err)),
            Some(Ok(Incoming::Start(request))) => Ok((session, request)),
            Some(Ok(_)) => Err(SessionOpenError::InvalidStart(anyhow!(
                "expected an SDK run plan"
            ))),
        }
    }

    /// Populates structured schemas, per-agent policies, and `DiagnosticPolicy`.
    pub(in crate::commands::run) fn set_structured_replies(
        &mut self,
        spec: &PipelineSpec,
        max_output_bytes: usize,
    ) {
        let default_middleware = spec.default_middleware();
        self.diag = Arc::new(DiagnosticPolicy {
            metadata_only: spec.has_any_pii() && default_middleware.pii.is_none(),
            default_middleware,
            max_output_bytes,
        });
        self.structured_replies.clear();
        for (name, agent) in &spec.agents {
            let policy = spec.resolved_middleware(name).expect("declared agent");
            self.structured_replies.insert(
                name.clone(),
                Arc::new(StructuredReply {
                    schema: agent.output_schema.clone(),
                    policy,
                }),
            );
        }
    }

    pub(in crate::commands::run) fn set_offline_replay(&mut self) {
        self.offline_replay = true;
    }

    pub(super) fn is_offline_replay(&self) -> bool {
        self.offline_replay
    }

    pub(super) fn diagnostic_policy(&self) -> Arc<DiagnosticPolicy> {
        Arc::clone(&self.diag)
    }

    pub(super) fn agent_structured_reply(&self, name: &str) -> Option<Arc<StructuredReply>> {
        self.structured_replies.get(name).map(Arc::clone)
    }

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

    pub(super) fn resolve_hook(&self, id: NonZeroU64, abort: Option<String>) {
        if let Some(hooks) = &self.hooks {
            hooks.resolve(id, abort);
        } else {
            sdk_debug!(
                hook.id = %id,
                "ignoring a result with no SDK hooks registered"
            );
        }
    }

    pub(super) fn close_hooks(&mut self) {
        if let Some(hooks) = self.hooks.take() {
            hooks.close();
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.close_hooks();
    }
}

type StdinChannels = (mpsc::Receiver<Result<Incoming>>, oneshot::Receiver<()>);

/// Spawns the `orno-sdk-stdin` reader thread.
fn spawn_stdin_reader(callbacks: Arc<CallbackHub>) -> Result<StdinChannels> {
    let (incoming, receiver) = mpsc::channel(INPUT_QUEUE_CAPACITY);
    let (connection, disconnected) = oneshot::channel();
    // A blocked stdin read cannot delay Tokio shutdown on a budget breach.
    thread::Builder::new()
        .name("orno-sdk-stdin".to_string())
        .spawn(move || {
            // After a terminal frame, the bridge owns shutdown. The host can close stdin
            // and still be reading replies from stdout.
            // Startup watches `disconnected` while MCP servers spawn; the running bridge
            // sees the closed `incoming` channel instead.
            if !read_requests(&incoming) {
                // Nothing can answer a pending callback once stdin is gone.
                callbacks.close();
            }
            drop(connection);
        })
        .context("starting the SDK protocol reader")?;
    Ok((receiver, disconnected))
}

/// Forwards host frames until stdin ends; true when a `finish` or `fail` was queued.
fn read_requests(incoming: &mpsc::Sender<Result<Incoming>>) -> bool {
    let mut terminal = false;
    for line in io::stdin().lock().lines() {
        let message = line
            .context("reading an SDK run request")
            .and_then(|line| Incoming::decode(&line).map_err(Into::into));
        let invalid = message.is_err();
        let ends_run = matches!(message, Ok(Incoming::Finish { .. } | Incoming::Fail { .. }));
        if incoming.blocking_send(message).is_err() || invalid {
            break;
        }
        terminal |= ends_run;
    }
    terminal
}
