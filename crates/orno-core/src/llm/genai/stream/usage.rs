//! Per-attempt stream usage frame accumulation and live observer reporting.

use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use futures_core::Stream;
use genai::adapter::AdapterKind;
use genai::chat::{ChatFrameSink, FrameCtx, RawFrameRef};
use serde_json::{Map, Value};

use super::super::convert::{OLLAMA_USAGE_KEYS, WireUsage, convert_usage_snapshot};
use crate::llm::{StreamObserver, Usage};

/// Merges usage independently of native blocks. Only telemetry keeps the raw values.
pub(super) struct UsageFrames {
    state: Mutex<UsageFrameState>,
    fresh: AtomicBool,
}

enum UsageFrameState {
    Counts(WireUsage),
    Raw(Value),
}

impl UsageFrames {
    pub(super) fn new(telemetry: bool) -> Self {
        Self {
            state: Mutex::new(if telemetry {
                UsageFrameState::Raw(Value::Object(Map::new()))
            } else {
                UsageFrameState::Counts(WireUsage::default())
            }),
            fresh: AtomicBool::new(false),
        }
    }

    pub(super) fn record(&self, adapter: AdapterKind, frame: &Value) {
        let usage = frame
            .pointer("/message/usage")
            .or_else(|| frame.get("usage"))
            .and_then(Value::as_object);
        let mut state = self
            .state
            .lock()
            .expect("usage sink lock is never held across a panic");
        let changed = match &mut *state {
            UsageFrameState::Counts(counts) => counts.record_frame(adapter, usage, frame),
            UsageFrameState::Raw(Value::Object(body)) => {
                let mut changed = false;
                // Gateways send null for fields they did not count.
                if let Some(usage) = usage {
                    let merged = body
                        .entry("usage")
                        .or_insert_with(|| Value::Object(Map::new()));
                    if let Value::Object(merged) = merged {
                        for (key, value) in usage.iter().filter(|(_, value)| !value.is_null()) {
                            merged.insert(key.clone(), value.clone());
                            changed = true;
                        }
                    }
                }
                for key in OLLAMA_USAGE_KEYS {
                    if let Some(value) = frame.get(key).filter(|value| !value.is_null()) {
                        body.insert(key.to_string(), value.clone());
                        changed = true;
                    }
                }
                changed
            },
            UsageFrameState::Raw(_) => unreachable!("raw usage is a JSON object"),
        };
        if changed {
            self.fresh.store(true, Ordering::Release);
        }
    }

    /// The usage merged so far, when a frame changed it since the last call.
    pub(super) fn take_snapshot(&self, adapter: AdapterKind) -> Option<Usage> {
        if !self.fresh.swap(false, Ordering::AcqRel) {
            return None;
        }
        let state = self
            .state
            .lock()
            .expect("usage sink lock is never held across a panic");
        match &*state {
            UsageFrameState::Counts(counts) => counts.into_usage(adapter),
            UsageFrameState::Raw(body) => convert_usage_snapshot(adapter, body),
        }
    }

    pub(super) fn take_body(&self) -> Option<Value> {
        let mut state = self
            .state
            .lock()
            .expect("usage sink lock is never held across a panic");
        match &mut *state {
            UsageFrameState::Raw(Value::Object(body)) if !body.is_empty() => {
                Some(Value::Object(std::mem::take(body)))
            },
            _ => None,
        }
    }
}

impl ChatFrameSink for UsageFrames {
    fn on_frame(&self, ctx: &FrameCtx, frame: RawFrameRef<'_>) {
        // Frames without a usage key skip the JSON parse; OpenAI chunks that carry
        // `"usage": null` still pass the check and are parsed.
        if !(frame.data.contains("usage") || frame.data.contains("eval_count")) {
            return;
        }
        // A frame that is not JSON surfaces as a stream error on genai's side.
        if let Some(value) = frame.json() {
            self.record(ctx.model_iden.adapter_kind, &value);
        }
    }
}

/// Hands the observer the attempt's usage after each poll whose frames changed it, pending
/// ones included, so a failed, timed-out or dropped attempt has still reported what it spent.
pub(super) struct UsageReporting<'a, S> {
    pub(super) inner: S,
    pub(super) frames: &'a UsageFrames,
    pub(super) adapter: AdapterKind,
    pub(super) observer: &'a dyn StreamObserver,
}

impl<S> Stream for UsageReporting<'_, S>
where
    S: Stream + Unpin,
{
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = Pin::new(&mut self.inner).poll_next(cx);
        // A usage frame can arrive in a poll that yields no event, as OpenAI's before `[DONE]`.
        if let Some(usage) = self.frames.take_snapshot(self.adapter) {
            self.observer.on_usage(&usage);
        }
        polled
    }
}
