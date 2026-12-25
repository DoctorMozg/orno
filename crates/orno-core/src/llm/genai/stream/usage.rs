//! Per-attempt stream usage frame accumulation and live observer reporting.

use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use futures_core::Stream;
use genai::adapter::AdapterKind;
use genai::chat::{ChatFrameSink, FrameCtx, RawFrameRef};
use serde_json::{Map, Value};

use super::super::convert::convert_usage_snapshot;
use crate::llm::{StreamObserver, Usage};

/// Ollama reports usage as top-level fields of its final `done` line.
const OLLAMA_USAGE_KEYS: [&str; 3] = [
    "prompt_eval_count",
    "eval_count",
    "prompt_eval_cached_count",
];

/// Merges usage independently of native blocks. Only telemetry keeps the raw values.
pub(super) struct UsageFrames {
    state: Mutex<UsageFrameState>,
    fresh: AtomicBool,
}

enum UsageFrameState {
    Counts(UsageCounts),
    Raw(Value),
}

impl UsageFrames {
    pub(super) fn new(telemetry: bool) -> Self {
        Self {
            state: Mutex::new(if telemetry {
                UsageFrameState::Raw(Value::Object(Map::new()))
            } else {
                UsageFrameState::Counts(UsageCounts::default())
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
            UsageFrameState::Counts(counts) => counts.record(adapter, usage, frame),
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
            UsageFrameState::Counts(counts) => counts.snapshot(adapter),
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

/// Numeric fields used by the charging snapshot. Some invalid wire values must remain
/// distinguishable from absent counts, since Anthropic totals sum input and cache fields.
#[derive(Default)]
struct UsageCounts {
    input: Option<u32>,
    output: Option<u32>,
    total: Option<u32>,
    read: Option<Result<u32, ()>>,
    write: Option<Result<u32, ()>>,
}

impl UsageCounts {
    fn record(
        &mut self,
        adapter: AdapterKind,
        usage: Option<&Map<String, Value>>,
        frame: &Value,
    ) -> bool {
        let count = |value: &Value| value.as_u64().and_then(|n| u32::try_from(n).ok()).ok_or(());
        let wire = |key| usage.and_then(|u| u.get(key)).filter(|v| !v.is_null());
        let updated = |value: Option<&Value>| value.map(count);
        if let Some(total) = updated(wire("total_tokens")) {
            self.total = total.ok();
        }
        let (input, output) = match adapter {
            AdapterKind::OpenAI => {
                if let Some(details) = wire("prompt_tokens_details") {
                    self.read = details.get("cached_tokens").map(count);
                    self.write = details
                        .get("cache_creation_tokens")
                        .or_else(|| details.get("cache_write_tokens"))
                        .map(count);
                }
                (wire("prompt_tokens"), wire("completion_tokens"))
            },
            AdapterKind::Anthropic => {
                self.read = updated(wire("cache_read_input_tokens")).or(self.read);
                self.write = updated(wire("cache_creation_input_tokens")).or(self.write);
                (wire("input_tokens"), wire("output_tokens"))
            },
            AdapterKind::Ollama => {
                let top = |key| frame.get(key).filter(|v| !v.is_null());
                self.read = updated(top("prompt_eval_cached_count")).or(self.read);
                (top("prompt_eval_count"), top("eval_count"))
            },
            _ => return false,
        };
        if let Some(input) = updated(input) {
            self.input = input.ok();
        }
        if let Some(output) = updated(output) {
            self.output = output.ok();
        }
        usage.is_some_and(|fields| fields.values().any(|value| !value.is_null()))
            || OLLAMA_USAGE_KEYS
                .iter()
                .any(|key| frame.get(key).is_some_and(|value| !value.is_null()))
    }

    fn snapshot(&self, adapter: AdapterKind) -> Option<Usage> {
        let read = self.read.and_then(Result::ok);
        let write = self.write.and_then(Result::ok);
        let input = if adapter == AdapterKind::Anthropic {
            self.input.and_then(|uncached| {
                uncached
                    .checked_add(self.read.unwrap_or(Ok(0)).ok()?)?
                    .checked_add(self.write.unwrap_or(Ok(0)).ok()?)
            })
        } else {
            self.input
        };
        if [input, self.output, read, write]
            .iter()
            .all(Option::is_none)
        {
            return None;
        }
        let input_tokens = input.unwrap_or(0);
        let output_tokens = self.output.unwrap_or(0);
        Some(Usage {
            input_tokens,
            output_tokens,
            total_tokens: self
                .total
                .unwrap_or(0)
                .max(input_tokens.saturating_add(output_tokens)),
            cache_read_tokens: read.filter(|&n| n > 0),
            cache_write_tokens: write.filter(|&n| n > 0),
            cache_write_1h_tokens: None,
        })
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
