//! Sequenced [`EventSink`] forwarding pipeline events and settlements to [`SdkOut`].

use std::io;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use async_trait::async_trait;
use orno_core::error::ScriptError;
use orno_core::events::{Event, EventEnvelope, EventSink, Redactor};
use orno_core::execution::sdk_protocol::EngineFrame;
use orno_core::execution::{RecordedCall, TapeRecorder};
use orno_core::script::ExternalSettlement;
use tokio::sync::OwnedSemaphorePermit;

use super::super::sdk_out::SdkOut;
use super::super::stdout_frame::{FrameGate, StdoutFrame};
use super::common::stdout_stopped;
use crate::commands::INTERRUPTED_FAILED_NODE;

pub(in crate::commands::run) struct SdkEventSink {
    pub(super) out: SdkOut,
    redactor: Option<Arc<Redactor>>,
    recorder: OnceLock<Arc<TapeRecorder>>,
    pub(super) seq: tokio::sync::Mutex<u64>,
    terminal: Mutex<TerminalEvents>,
}

#[derive(Default)]
struct TerminalEvents {
    finished: bool,
    failed_nodes: Vec<String>,
}

pub(super) struct SettlementSlot<'a> {
    pub(super) sink: &'a SdkEventSink,
    pub(super) seq: tokio::sync::MutexGuard<'a, u64>,
    pub(super) permit: OwnedSemaphorePermit,
}

pub(super) async fn reserve_settlement(
    sink: &SdkEventSink,
) -> Result<SettlementSlot<'_>, ScriptError> {
    let seq = sink.seq.lock().await;
    let permit = sink
        .out
        .reserve_event()
        .await
        .map_err(|_| stdout_stopped())?;
    Ok(SettlementSlot { sink, seq, permit })
}

impl SdkEventSink {
    pub(in crate::commands::run) fn new(out: SdkOut, redactor: Option<Arc<Redactor>>) -> Arc<Self> {
        Arc::new(Self {
            out,
            redactor,
            recorder: OnceLock::new(),
            seq: tokio::sync::Mutex::new(0),
            terminal: Mutex::new(TerminalEvents::default()),
        })
    }

    pub(in crate::commands::run) fn attach_recorder(&self, recorder: Arc<TapeRecorder>) {
        assert!(
            self.recorder.set(recorder).is_ok(),
            "one tape recorder per SDK event sink"
        );
    }

    pub(in crate::commands::run) fn record_settlement_to_tape(
        &self,
        event: &Event,
        call: RecordedCall,
    ) {
        if let Some(recorder) = self.recorder.get() {
            recorder.capture_event(event);
            recorder.record_settled_call(call);
        }
    }

    pub(super) fn encode_event(envelope: &EventEnvelope) -> serde_json::Result<StdoutFrame> {
        let event = serde_json::value::to_raw_value(envelope)?;
        StdoutFrame::json(&EngineFrame::Event { event: &event }, FrameGate::None)
    }

    fn terminal(&self) -> MutexGuard<'_, TerminalEvents> {
        self.terminal.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn note_terminal(&self, event: Event) {
        match event {
            Event::NodeFinished {
                node_id, ok: false, ..
            } => {
                self.terminal().failed_nodes.push(node_id);
            },
            Event::RunFinished { .. } => self.terminal().finished = true,
            _ => {},
        }
    }

    pub(in crate::commands::run) fn failed_nodes(&self) -> Vec<String> {
        self.terminal().failed_nodes.clone()
    }
}

#[async_trait]
impl EventSink for SdkEventSink {
    async fn record(&self, mut event: Event) {
        // Keep sequence assignment and enqueue ordered across concurrent producers.
        let mut seq = self.seq.lock().await;
        if let Event::RunFinished {
            ok,
            error,
            failed_nodes,
            ..
        } = &mut event
        {
            let terminal = self.terminal();
            if terminal.finished {
                return;
            }
            let interrupted = !*ok
                && error.is_none()
                && failed_nodes.iter().any(|id| id == INTERRUPTED_FAILED_NODE);
            failed_nodes.clone_from(&terminal.failed_nodes);
            if interrupted {
                failed_nodes.retain(|id| id != INTERRUPTED_FAILED_NODE);
                failed_nodes.push(INTERRUPTED_FAILED_NODE.to_owned());
            }
        }
        let result = async {
            let permit = self.out.reserve_event().await?;
            let enqueue = |event| {
                let envelope = EventEnvelope::new(*seq + 1, event);
                let frame = Self::encode_event(&envelope)?;
                self.out
                    .enqueue_reserved_event_with_hook(permit, frame, || {
                        if let Some(recorder) = self.recorder.get() {
                            recorder.capture_event(&envelope.event);
                        }
                    })?;
                Ok::<_, io::Error>(envelope.event)
            };
            let event = if let Some(redactor) = &self.redactor
                && matches!(event, Event::NodeFinished { .. })
            {
                redactor.with_snapshot(|snapshot| {
                    ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
                    enqueue(event)
                })?
            } else {
                enqueue(event)?
            };
            *seq += 1;
            self.note_terminal(event);
            Ok::<_, io::Error>(())
        }
        .await;
        if let Err(error) = result {
            tracing::debug!(target: "orno::commands::run::sdk", %error, "SDK event publication stopped");
        }
    }
}
