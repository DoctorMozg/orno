//! Streaming text delta observer and callback frame shaping.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use orno_core::events::{DeltaRedactor, RedactionSnapshot, Redactor};
use orno_core::execution::sdk_host::encode_frame;
use orno_core::execution::sdk_protocol::EngineFrame;
use orno_core::llm::{StreamDelta, StreamObserver};
use orno_core::middleware::privacy::Boundary;
use orno_core::tool::{CallbackCall, CallbackHub};
use serde_json::Value;

use super::super::sdk_out::SdkOut;
use super::super::stdout_frame::{FrameGate, StdoutFrame};
use super::common::STDOUT_STOPPED;

macro_rules! sdk_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk", tracing::Level::DEBUG, $($tt)*)
    };
}

pub(super) struct SdkDeltas {
    id: NonZeroU64,
    node_id: Arc<str>,
    out: SdkOut,
    redactor: Mutex<Option<DeltaRedactor>>,
}

impl SdkDeltas {
    pub(super) fn new(
        id: NonZeroU64,
        node_id: Arc<str>,
        out: SdkOut,
        redactor: Arc<Redactor>,
    ) -> Self {
        Self {
            id,
            node_id,
            out,
            redactor: Mutex::new(Some(DeltaRedactor::new(redactor))),
        }
    }

    fn send_text(&self, snapshot: &RedactionSnapshot<'_>, text: &str) -> Result<bool> {
        if text.is_empty() {
            return Ok(true);
        }
        let Some(frame) = self.encode_text(snapshot, text)? else {
            return Ok(false);
        };
        self.out.enqueue_line(frame).context(STDOUT_STOPPED)?;
        Ok(true)
    }

    fn encode_text(
        &self,
        snapshot: &RedactionSnapshot<'_>,
        text: &str,
    ) -> Result<Option<StdoutFrame>> {
        let mut node_id = Value::String(self.node_id.to_string());
        if !snapshot.protect_json(&mut node_id, Boundary::Identity) {
            return Ok(None);
        }
        let line = encode_frame(
            snapshot,
            &EngineFrame::text_delta(self.id, &self.node_id, text),
            &["id", "kind", "text", "node_id", "type", "delta"],
        )
        .context("encoding SDK frame")?;
        Ok(line.map(|line| StdoutFrame::new(line, FrameGate::None)))
    }

    pub(super) fn finish(&self) -> Result<bool> {
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        redactor.take().map_or(Ok(false), |mut stream| {
            stream.finish_with_snapshot(|text, snapshot| self.send_text(snapshot, &text))
        })
    }

    pub(super) fn finish_for_settlement<T>(
        &self,
        redactor: &Redactor,
        commit: impl FnOnce(Result<(bool, Option<StdoutFrame>)>, &RedactionSnapshot<'_>) -> T,
    ) -> T {
        let stream = self
            .redactor
            .lock()
            .expect("SDK delta redactor poisoned")
            .take();
        let Some(mut stream) = stream else {
            return redactor.with_snapshot(|snapshot| commit(Ok((false, None)), snapshot));
        };
        stream.finish_with_snapshot(|text, snapshot| {
            let tail = if text.is_empty() {
                Ok((true, None))
            } else {
                self.encode_text(snapshot, &text)
                    .map(|frame| (frame.is_some(), frame))
            };
            commit(tail, snapshot)
        })
    }
}

impl StreamObserver for SdkDeltas {
    fn on_delta(&self, delta: &StreamDelta) {
        let StreamDelta::Text { text } = delta else {
            return;
        };
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        let Some(stream) = redactor.as_mut() else {
            return;
        };
        let admitted =
            stream.push_with_snapshot(text, |text, snapshot| self.send_text(snapshot, &text));
        if !matches!(admitted, Ok(true)) {
            // The redactor already counted these bytes; a later delta could join a different suffix.
            *redactor = None;
        }
        if let Err(err) = admitted {
            sdk_debug!(sdk.call_id = %self.id, error = %err, "SDK delta encoding failed");
        }
    }
}

/// The `tool_call` frame for `call`; `None` when nothing waits for it any more, as after
/// its agent call was cancelled.
pub(super) fn callback_frame(
    hub: &CallbackHub,
    call: CallbackCall,
) -> Option<EngineFrame<'static>> {
    if !hub.is_pending(call.id) {
        sdk_debug!(
            callback.id = call.id,
            "skipping a callback nothing waits for"
        );
        return None;
    }
    Some(EngineFrame::ToolCall {
        id: NonZeroU64::new(call.id).expect("callback hub issues positive IDs"),
        tool: call.tool,
        args: call.args,
        agent_node_id: call.agent_node_id,
    })
}
