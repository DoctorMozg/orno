//! Streaming counterpart of `exec_chat_with_retry`: the same request, retry
//! policy and reply conversion, with reply text forwarded as it arrives.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use genai::adapter::AdapterKind;
use genai::chat::{
    ChatFrameSink, ChatOptions, ChatResponse, ChatStreamEvent, FrameCtx, RawFrameRef, StreamEnd,
};
use genai::{Client, ModelIden, ModelSpec};
use serde_json::{Map, Value};
use tokio::time::Instant;
use tracing::Dispatch;
use tracing::instrument::WithSubscriber;

use super::convert::{
    convert_usage_snapshot, is_spend_limit, is_transient_genai_error, is_transient_status,
    map_genai_error_redacted,
};
use super::retry::{LLM_REQUEST_TIMEOUT, backoff, within};
use super::routes::query_route;
use super::{build_chat, chat_model, chat_response_to_llm_response};
use crate::error::LlmError;
use crate::events::Redactor;
use crate::events::redactor::Keep;
use crate::llm::{LlmRequest, LlmResponse, RawBlock, StreamDelta, StreamObserver, Usage};

/// Ollama reports usage as top-level fields of its final `done` line.
const OLLAMA_USAGE_KEYS: [&str; 3] = [
    "prompt_eval_count",
    "eval_count",
    "prompt_eval_cached_count",
];

/// Most native blocks one streamed attempt keeps; later ones are left out.
const MAX_STREAMED_BLOCKS: usize = 64;

/// Most bytes the native blocks of one streamed attempt may hold; a block past it is left out.
const MAX_STREAMED_BLOCK_BYTES: usize = 4 * 1024 * 1024;

/// Longest silence between two stream events; reasoning models can go quiet for minutes mid-reply.
const LLM_STREAM_IDLE_TIMEOUT: Duration = Duration::from_mins(5);

/// Per-event bounds of one streamed attempt.
#[derive(Clone, Copy, Debug)]
pub(super) struct StreamTimeouts {
    /// Bound on connect plus the stream's first event.
    pub(super) first_event: Duration,
    /// Bound on each later wait for the next event; any event resets it.
    pub(super) idle: Duration,
}

impl StreamTimeouts {
    /// [`LLM_REQUEST_TIMEOUT`] for the first event, [`LLM_STREAM_IDLE_TIMEOUT`] between events.
    pub(super) const DEFAULT: Self = Self {
        first_event: LLM_REQUEST_TIMEOUT,
        idle: LLM_STREAM_IDLE_TIMEOUT,
    };
}

/// Stream `req` with `options` under [`StreamTimeouts::DEFAULT`].
pub(super) async fn exec_chat_stream_with_retry(
    client: &Client,
    req: &LlmRequest,
    options: ChatOptions,
    observer: &dyn StreamObserver,
    redactor: &Redactor,
) -> Result<LlmResponse, LlmError> {
    exec_chat_stream_with_timeouts(
        client,
        req,
        options,
        observer,
        redactor,
        StreamTimeouts::DEFAULT,
    )
    .await
}

/// Stream `req` with `options`, retrying transient failures only until the
/// first delta reaches `observer`; after that a retry would repeat text.
#[expect(
    clippy::too_many_arguments,
    reason = "the retry entry point's inputs plus the injectable bounds"
)]
async fn exec_chat_stream_with_timeouts(
    client: &Client,
    req: &LlmRequest,
    options: ChatOptions,
    observer: &dyn StreamObserver,
    redactor: &Redactor,
    timeouts: StreamTimeouts,
) -> Result<LlmResponse, LlmError> {
    let provider = req.provider.as_ref();
    let (model, legacy_effort) = chat_model(req);
    let mut options = options
        .with_capture_usage(true)
        .with_capture_content(true)
        .with_capture_tool_calls(true)
        // Without it the streamer drops thinking signatures, which a tool-call turn must replay.
        .with_capture_reasoning_content(true);
    if let Some(effort) = legacy_effort {
        options = options.with_reasoning_effort(effort);
    }
    let target: ModelSpec = query_route(client, req)
        .await?
        .map_or_else(|| model.into(), Into::into);
    let mut attempt: u32 = 1;
    loop {
        let mut forwarded = false;
        observer.on_attempt();
        let call = stream_once(
            client,
            req,
            &target,
            &options,
            timeouts,
            observer,
            &mut forwarded,
        );
        let err = match call.await? {
            Ok(attempt) => return stream_end_to_llm_response(req, attempt),
            Err(err) => unbox_stream_error(err),
        };
        if forwarded {
            tracing::warn!(
                llm.provider = %provider,
                llm.model = %model,
                "LLM stream failed after delivering output; not retrying",
            );
            return Err(map_stream_error(provider, model, err, redactor));
        }
        let transient = is_transient(&err);
        if let Err(err) = backoff(req, attempt, err, transient).await {
            return Err(map_stream_error(provider, model, err, redactor));
        }
        attempt += 1;
    }
}

/// What a streamed attempt that reached its end event leaves behind.
struct StreamedAttempt {
    model_iden: ModelIden,
    end: StreamEnd,
    /// The wire usage merged from the attempt's frames.
    raw_usage: Option<Value>,
    /// Completed native blocks genai's streamer skips, in index order.
    blocks: Vec<Value>,
}

/// One streamed attempt, up to its end event, with the wire usage and native blocks it carried.
/// The outer error is a missed wait; `forwarded` turns true once the observer has seen a
/// delta. Each attempt gets its own usage sink, so a failed attempt's usage never reaches the reply.
#[expect(
    clippy::too_many_arguments,
    reason = "the attempt's request and target, its bounds and the observer with its forwarded flag"
)]
async fn stream_once(
    client: &Client,
    req: &LlmRequest,
    target: &ModelSpec,
    options: &ChatOptions,
    timeouts: StreamTimeouts,
    observer: &dyn StreamObserver,
    forwarded: &mut bool,
) -> Result<Result<StreamedAttempt, genai::Error>, LlmError> {
    let frames = Arc::new(AttemptFrames {
        usage: UsageFrames::new(req.cache_telemetry),
        blocks: Mutex::default(),
    });
    let options = options
        .clone()
        .with_raw_frame_sink_arc(Arc::clone(&frames) as Arc<dyn ChatFrameSink>);
    let started = Instant::now();
    // genai's streamers log raw SSE payloads, error bodies included, so every
    // SDK call and poll runs without a subscriber.
    let connect = client
        .exec_chat_stream(target.clone(), build_chat(req), Some(&options))
        .with_subscriber(Dispatch::none());
    let response = match within(timeouts.first_event, connect).await? {
        Ok(response) => response,
        Err(err) => return Ok(Err(err)),
    };
    let remaining = StreamTimeouts {
        first_event: timeouts.first_event.saturating_sub(started.elapsed()),
        ..timeouts
    };
    let model_iden = response.model_iden;
    let mut stream = UsageReporting {
        inner: response.stream,
        frames: &frames.usage,
        adapter: model_iden.adapter_kind,
        observer,
    };
    let end = read_stream(&mut stream, remaining, observer, forwarded, &model_iden).await?;
    Ok(end.map(|end| StreamedAttempt {
        raw_usage: frames.usage.take_body(),
        blocks: frames.take_blocks(&model_iden),
        model_iden,
        end,
    }))
}

/// Drive an opened stream to its End event. The outer error is a missed wait; the inner one
/// is the stream's own error, or `NoChatResponse` when it ends without End.
async fn read_stream<S>(
    stream: &mut S,
    timeouts: StreamTimeouts,
    observer: &dyn StreamObserver,
    forwarded: &mut bool,
    model_iden: &ModelIden,
) -> Result<Result<StreamEnd, genai::Error>, LlmError>
where
    S: Stream<Item = Result<ChatStreamEvent, genai::Error>> + Unpin,
{
    // genai logs raw SSE payloads from inside its poll.
    let quiet = Dispatch::none();
    let first_event_by = Instant::now() + timeouts.first_event;
    let mut past_first_event = false;
    loop {
        let (by, limit, awaited) = if past_first_event {
            (
                Instant::now() + timeouts.idle,
                timeouts.idle,
                "stream event",
            )
        } else {
            (first_event_by, timeouts.first_event, "response")
        };
        let next = std::future::poll_fn(|cx| {
            tracing::dispatcher::with_default(&quiet, || Pin::new(&mut *stream).poll_next(cx))
        });
        let event = tokio::time::timeout_at(by, next)
            .await
            .map_err(|_| missed_wait(model_iden, limit, awaited))?;
        // genai yields Start before the reply head arrives, so it cannot end the first-event wait.
        past_first_event |= !matches!(event, Some(Ok(ChatStreamEvent::Start)));
        match event {
            // An empty chunk carries nothing and must not end the retry window.
            Some(Ok(ChatStreamEvent::Chunk(chunk))) if !chunk.content.is_empty() => {
                *forwarded = true;
                observer.on_delta(&StreamDelta::Text {
                    text: chunk.content,
                });
            },
            Some(Ok(ChatStreamEvent::ReasoningChunk(chunk))) if !chunk.content.is_empty() => {
                *forwarded = true;
                observer.on_delta(&StreamDelta::Reasoning {
                    text: chunk.content,
                });
            },
            Some(Ok(ChatStreamEvent::End(end))) => return Ok(Ok(end)),
            Some(Ok(_)) => {},
            Some(Err(err)) => return Ok(Err(err)),
            None => {
                return Ok(Err(genai::Error::NoChatResponse {
                    model_iden: model_iden.clone(),
                }));
            },
        }
    }
}

/// A stream wait that ran out, as the same transport failure a non-streamed timeout is.
fn missed_wait(model_iden: &ModelIden, limit: Duration, awaited: &str) -> LlmError {
    let timeout_secs = limit.as_secs();
    tracing::warn!(
        llm.provider = model_iden.adapter_kind.as_lower_str(),
        llm.model = %model_iden.model_name,
        timeout_secs,
        awaited,
        "LLM stream timed out",
    );
    LlmError::Transport(Box::new(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("no {awaited} within {timeout_secs}s"),
    )))
}

/// Build the reply through the same conversion `complete` uses, so text,
/// tool calls, reasoning and usage come out identical. The stream's wire usage
/// stands in for the raw body, so `reported_usage` comes from the same converter.
fn stream_end_to_llm_response(
    req: &LlmRequest,
    attempt: StreamedAttempt,
) -> Result<LlmResponse, LlmError> {
    let StreamedAttempt {
        model_iden,
        end,
        raw_usage,
        blocks,
    } = attempt;
    let response = ChatResponse {
        content: end.captured_content.unwrap_or_default(),
        reasoning_content: end.captured_reasoning_content,
        provider_model_iden: model_iden.clone(),
        model_iden,
        stop_reason: end.captured_stop_reason,
        usage: end.captured_usage.unwrap_or_default(),
        captured_raw_body: raw_usage,
        response_id: end.captured_response_id,
    };
    let mut reply = chat_response_to_llm_response(response, req)?;
    // The streamer skips blocks it does not model; the frames rebuilt them, tagged as `complete` does.
    reply.raw_blocks = blocks
        .into_iter()
        .map(|data| RawBlock {
            provider: req.provider.to_string(),
            model: req.model.to_string(),
            data,
        })
        .collect();
    Ok(reply)
}

/// The frame sink of one streamed attempt: its usage, and the native blocks it rebuilds.
struct AttemptFrames {
    usage: UsageFrames,
    blocks: Mutex<NativeBlocks>,
}

impl AttemptFrames {
    /// The completed blocks in index order. Logged here, as frames arrive without a subscriber.
    fn take_blocks(&self, model_iden: &ModelIden) -> Vec<Value> {
        let blocks = std::mem::take(
            &mut *self
                .blocks
                .lock()
                .expect("block sink lock is never held across a panic"),
        );
        let left_out = blocks.left_out_at_end();
        if left_out > 0 {
            tracing::warn!(
                llm.provider = model_iden.adapter_kind.as_lower_str(),
                llm.model = %model_iden.model_name,
                left_out,
                kept = blocks.done.len(),
                "streamed native blocks that were unfinished, malformed or over the cap were left out",
            );
        }
        blocks.done.into_values().collect()
    }
}

impl ChatFrameSink for AttemptFrames {
    fn on_frame(&self, ctx: &FrameCtx, frame: RawFrameRef<'_>) {
        self.usage.on_frame(ctx, frame);
        if ctx.model_iden.adapter_kind != AdapterKind::Anthropic
            || !frame.data.contains("content_block_")
        {
            return;
        }
        let mut blocks = self
            .blocks
            .lock()
            .expect("block sink lock is never held across a panic");
        // Text and thinking deltas dominate a stream; skip their parse while no block is open.
        if blocks.open.is_empty() && !frame.data.contains("content_block_start") {
            return;
        }
        if let Some(value) = frame.json() {
            blocks.record(&value);
        }
    }
}

/// An Anthropic content block that has started streaming but not stopped yet.
struct OpenBlock {
    block: Value,
    /// `input_json_delta` fragments, joined; parsed into `input` at the stop frame.
    input_json: String,
}

/// Rebuilds the Anthropic content blocks genai's streamer does not model, such
/// as server tool use, from `content_block_*` frames keyed by their index.
#[derive(Default)]
struct NativeBlocks {
    open: BTreeMap<u64, OpenBlock>,
    done: BTreeMap<u64, Value>,
    /// Indices refused this attempt; they never open again. Bounded apart from the block cap.
    closed: BTreeSet<u64>,
    bytes: usize,
    left_out: usize,
}

impl NativeBlocks {
    fn record(&mut self, frame: &Value) {
        let Some(index) = frame.get("index").and_then(Value::as_u64) else {
            return;
        };
        match frame.get("type").and_then(Value::as_str) {
            Some("content_block_start") => self.start(index, frame.get("content_block")),
            Some("content_block_delta") => self.delta(index, frame.get("delta")),
            Some("content_block_stop") => self.stop(index),
            _ => {},
        }
    }

    /// Every refused start counts once, and so does an open block a repeated start drops.
    fn start(&mut self, index: u64, block: Option<&Value>) {
        // A repeated start makes its index ambiguous whatever its type; a done block stays as it was.
        if self.open.contains_key(&index) {
            self.drop_open(index);
            self.left_out += 1;
            return;
        }
        if self.done.contains_key(&index) || self.closed.contains(&index) {
            self.left_out += 1;
            return;
        }
        let Some(block) = block.filter(|block| is_typed_object(block)) else {
            self.refuse(index);
            return;
        };
        if is_modeled_block(block) {
            return;
        }
        let size = crate::util::json_bytes::byte_len(block);
        if self.open.len() + self.done.len() >= MAX_STREAMED_BLOCKS
            || self.closed.len() >= MAX_STREAMED_BLOCKS
            || self.bytes + size > MAX_STREAMED_BLOCK_BYTES
        {
            self.refuse(index);
            return;
        }
        self.bytes += size;
        self.open.insert(
            index,
            OpenBlock {
                block: block.clone(),
                input_json: String::new(),
            },
        );
    }

    fn delta(&mut self, index: u64, delta: Option<&Value>) {
        let Some(open) = self.open.get_mut(&index) else {
            return;
        };
        let partial = delta
            .filter(|delta| delta.get("type").and_then(Value::as_str) == Some("input_json_delta"))
            .and_then(|delta| delta.get("partial_json"))
            .and_then(Value::as_str);
        // Any other delta kind would change the block in a way this cannot rebuild.
        match partial {
            Some(partial) if self.bytes + partial.len() <= MAX_STREAMED_BLOCK_BYTES => {
                self.bytes += partial.len();
                open.input_json.push_str(partial);
            },
            _ => self.drop_open(index),
        }
    }

    fn stop(&mut self, index: u64) {
        let Some(OpenBlock {
            mut block,
            input_json,
        }) = self.open.remove(&index)
        else {
            return;
        };
        if !input_json.is_empty() {
            let Ok(input @ Value::Object(_)) = serde_json::from_str::<Value>(&input_json) else {
                self.refuse(index);
                return;
            };
            block["input"] = input;
        }
        self.done.insert(index, block);
    }

    fn drop_open(&mut self, index: u64) {
        self.open.remove(&index);
        self.refuse(index);
    }

    /// Leaves `index` out and closes it. Once `closed` is full a refusal goes unrecorded,
    /// but `start` then admits nothing, so that index cannot open again either.
    fn refuse(&mut self, index: u64) {
        self.left_out += 1;
        if self.closed.len() < MAX_STREAMED_BLOCKS {
            self.closed.insert(index);
        }
    }

    /// Blocks left out by the end of the attempt, the ones still open included.
    fn left_out_at_end(&self) -> usize {
        self.left_out + self.open.len()
    }
}

/// A content block shape the stop frame can fill in: an object with a string `type`.
fn is_typed_object(block: &Value) -> bool {
    block.is_object() && block.get("type").is_some_and(Value::is_string)
}

/// Blocks genai's Anthropic streamer turns into text, reasoning or tool calls itself.
fn is_modeled_block(block: &Value) -> bool {
    matches!(
        block.get("type").and_then(Value::as_str),
        Some("text" | "thinking" | "redacted_thinking" | "tool_use")
    )
}

/// Merges usage independently of native blocks. Only telemetry keeps the raw values.
struct UsageFrames {
    state: Mutex<UsageFrameState>,
    fresh: AtomicBool,
}

enum UsageFrameState {
    Counts(UsageCounts),
    Raw(Value),
}

impl UsageFrames {
    fn new(telemetry: bool) -> Self {
        Self {
            state: Mutex::new(if telemetry {
                UsageFrameState::Raw(Value::Object(Map::new()))
            } else {
                UsageFrameState::Counts(UsageCounts::default())
            }),
            fresh: AtomicBool::new(false),
        }
    }

    fn record(&self, adapter: AdapterKind, frame: &Value) {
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
    fn take_snapshot(&self, adapter: AdapterKind) -> Option<Usage> {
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

    fn take_body(&self) -> Option<Value> {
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
struct UsageReporting<'a, S> {
    inner: S,
    frames: &'a UsageFrames,
    adapter: AdapterKind,
    observer: &'a dyn StreamObserver,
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

/// genai boxes a failed status of a stream request inside `WebStream`; take
/// it out so it is classified and mapped like the same status from `complete`.
fn unbox_stream_error(err: genai::Error) -> genai::Error {
    match err {
        genai::Error::WebStream {
            model_iden,
            cause,
            error,
        } => match error.downcast::<genai::Error>() {
            Ok(inner) => *inner,
            Err(error) => genai::Error::WebStream {
                model_iden,
                cause,
                error,
            },
        },
        other => other,
    }
}

/// An in-band error event is classified by the status it stands for; it
/// has no headers, so only its body can veto a retry.
fn is_transient(err: &genai::Error) -> bool {
    match err {
        genai::Error::ChatResponse { body, .. } => error_event_status(body).is_some_and(|status| {
            is_transient_status(status) && !(status == 429 && is_spend_limit(body))
        }),
        other => is_transient_genai_error(other),
    }
}

/// HTTP status an error event stands for. Reads Anthropic's whole frame and
/// the `OpenAI` dialect's inner error object (openai, openrouter).
fn error_event_status(body: &Value) -> Option<u16> {
    let error = body.get("error").filter(|e| e.is_object()).unwrap_or(body);
    let code = error.get("code");
    // OpenAI puts the specific reason in `code` (`rate_limit_exceeded` under type `requests`).
    code.and_then(numeric_status)
        .or_else(|| code.and_then(Value::as_str).and_then(status_for_error_name))
        .or_else(|| {
            error
                .get("type")
                .and_then(Value::as_str)
                .and_then(status_for_error_name)
        })
}

/// `OpenRouter`'s numeric `code`, as a number or a numeric string.
fn numeric_status(code: &Value) -> Option<u16> {
    let status = match code {
        Value::Number(number) => u16::try_from(number.as_u64()?).ok()?,
        Value::String(text) => text.parse().ok()?,
        _ => return None,
    };
    (100..=599).contains(&status).then_some(status)
}

/// HTTP status of the error names Anthropic, `OpenAI` and `OpenRouter` document.
fn status_for_error_name(name: &str) -> Option<u16> {
    let status = match name {
        "invalid_request_error" => 400,
        "authentication_error" | "invalid_api_key" => 401,
        "insufficient_quota" | "credit_balance_exhausted" | "billing_error" => 402,
        "permission_error" => 403,
        "not_found_error" => 404,
        "request_too_large" => 413,
        "rate_limit_error" | "rate_limit_exceeded" | "slow_down" => 429,
        "api_error" | "server_error" => 500,
        "server_is_overloaded" => 503,
        "timeout_error" => 504,
        "overloaded_error" => 529,
        _ => return None,
    };
    Some(status)
}

/// Longest excerpt of an error event whose status is unknown.
const MAX_REJECTED_EXCERPT_BYTES: usize = 512;

fn map_stream_error(
    provider: &str,
    model: &str,
    err: genai::Error,
    redactor: &Redactor,
) -> LlmError {
    let err = match err {
        // Events map like their HTTP status, so a script sees the kind `complete` gives, except
        // quota (402 here, never retried; 429 there) and `slow_down` (429 here; OpenAI sends 503).
        genai::Error::ChatResponse { body, .. } => match error_event_status(&body) {
            Some(status) => error_event_as_http(status, body),
            None => return statusless_event(provider, &body, redactor),
        },
        other => other,
    };
    map_genai_error_redacted(provider, model, err, redactor)
}

/// An error event whose status cannot be told: the reply's 200 says nothing
/// about the failure, so it is a rejection with a redacted, bounded excerpt.
fn statusless_event(provider: &str, body: &Value, redactor: &Redactor) -> LlmError {
    tracing::warn!(llm.provider = %provider, "provider stream sent an error event without a status");
    let text = match body {
        Value::String(text) => Cow::Borrowed(text.as_str()),
        other => Cow::Owned(other.to_string()),
    };
    let excerpt = redactor.redact_bounded(&text, MAX_REJECTED_EXCERPT_BYTES, Keep::Head);
    LlmError::Rejected(format!(
        "provider `{provider}` sent a stream error event: {excerpt}"
    ))
}

/// The HTTP error an in-band error event with a known status stands for, so
/// the shared mapper applies its typed variants and body truncation.
fn error_event_as_http(status: u16, body: Value) -> genai::Error {
    let body = match body {
        Value::String(text) => text,
        other => other.to_string(),
    };
    genai::Error::HttpError {
        status: reqwest::StatusCode::from_u16(status).expect("event statuses lie in 100..=599"),
        canonical_reason: String::new(),
        body,
        headers: Box::default(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fmt::Write;
    use std::sync::Arc;

    use rstest::rstest;
    use serde_json::{Value, json};
    use wiremock::matchers::{body_partial_json, method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    use crate::error::LlmError;
    use crate::llm::genai::test_support::{
        block_delta, block_start, block_stop, message_end, message_start, sse, text_block,
        thinking_block, tool_block,
    };
    use crate::llm::stream::tests::RecordingObserver;
    use crate::llm::{
        Effort, EndpointOverride, GenAiTransport, LlmRequest, LlmResponse, LlmTransport,
        OrnoChatTool, ReasoningPart, StreamDelta, StreamObserver, Usage,
    };
    use crate::middleware::cache::{PromptCacheSettings, ReportedUsage};

    use super::{MAX_STREAMED_BLOCK_BYTES, NativeBlocks};

    const MODEL: &str = "claude-sonnet-4-6";
    const ENDPOINT_HEADER: (&str, &str) = ("x-orno-team", "qa");
    const OPENAI_MODEL: &str = "gpt-5";
    const ANTHROPIC_ROUTE: &str = "/v1/messages";
    const OPENAI_ROUTE: &str = "/v1/chat/completions";
    // Over the shared 512-byte API-error cap with room for the marker, so a cut body is shorter.
    const LONG_MESSAGE_BYTES: usize = 600;

    /// Prompt, completion, total, cache reads, cache writes and the 1h share of writes.
    type UsageCounts = (u32, u32, u32, Option<u32>, Option<u32>, Option<u32>);
    type ReportedCounts = (Option<u32>, Option<u32>, Option<u32>, Option<u32>);

    fn provider_transport(provider: &str) -> GenAiTransport {
        crate::llm::genai::test_support::transport_for(provider)
    }

    fn transport() -> GenAiTransport {
        provider_transport("anthropic")
    }

    fn provider_request(server: &MockServer, provider: &str, model: &str) -> LlmRequest {
        let mut request = LlmRequest::from_prompt(provider, model, "hi");
        request.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));
        request
    }

    fn request(server: &MockServer) -> LlmRequest {
        provider_request(server, "anthropic", MODEL)
    }

    fn text_stream(chunks: &[&str], start_usage: Value, end_usage: Value) -> String {
        let mut frames = vec![message_start(start_usage)];
        frames.extend(text_block(0, chunks));
        frames.extend(message_end("end_turn", end_usage));
        sse(&frames)
    }

    fn hello_stream() -> String {
        text_stream(
            &["Good", "bye"],
            json!({"input_tokens": 4, "output_tokens": 1}),
            json!({"output_tokens": 2}),
        )
    }

    fn error_frame(error_type: &str, message: &str) -> (&'static str, Value) {
        let error = json!({"type": error_type, "message": message});
        ("error", json!({"type": "error", "error": error}))
    }

    fn long_message() -> String {
        "x".repeat(LONG_MESSAGE_BYTES)
    }

    fn openai_sse(frames: &[Value]) -> String {
        frames.iter().fold(String::new(), |mut body, frame| {
            writeln!(body, "data: {frame}\n").unwrap();
            body
        })
    }

    fn openai_chunk(delta: Value, finish_reason: Option<&str>) -> Value {
        let mut chunk = json!({
            "id": "c1", "object": "chat.completion.chunk", "model": OPENAI_MODEL,
            "choices": [{"index": 0, "finish_reason": finish_reason}],
        });
        chunk["choices"][0]["delta"] = delta;
        chunk
    }

    fn openai_text_stream(chunks: &[&str], usage: Option<Value>) -> String {
        let mut frames = vec![openai_chunk(
            json!({"role": "assistant", "content": ""}),
            None,
        )];
        frames.extend(
            chunks
                .iter()
                .map(|chunk| openai_chunk(json!({"content": chunk}), None)),
        );
        frames.push(openai_chunk(json!({}), Some("stop")));
        if let Some(usage) = usage {
            frames.push(json!({
                "id": "c1", "object": "chat.completion.chunk", "model": OPENAI_MODEL,
                "choices": [], "usage": usage,
            }));
        }
        let mut body = openai_sse(&frames);
        body.push_str("data: [DONE]\n\n");
        body
    }

    fn sse_reply(body: String) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
    }

    // Matching `stream: true` proves the request went out on the streaming endpoint.
    async fn mount_stream_at(
        server: &MockServer,
        route: &str,
        body: String,
        limit: Option<u64>,
        count: u64,
    ) {
        let mut mock = Mock::given(method("POST"))
            .and(path(route))
            .and(body_partial_json(json!({"stream": true})))
            .respond_with(sse_reply(body));
        if let Some(limit) = limit {
            mock = mock.up_to_n_times(limit);
        }
        mock.expect(count).mount(server).await;
    }

    async fn mount_stream(server: &MockServer, body: String, count: u64) {
        mount_stream_at(server, ANTHROPIC_ROUTE, body, None, count).await;
    }

    async fn mount_status(
        server: &MockServer,
        status: u16,
        error_type: &str,
        limit: Option<u64>,
        count: u64,
    ) {
        let error = json!({"type": "error", "error": {"type": error_type, "message": "try later"}});
        let mut mock = Mock::given(method("POST"))
            .and(path(ANTHROPIC_ROUTE))
            .respond_with(ResponseTemplate::new(status).set_body_json(error));
        if let Some(limit) = limit {
            mock = mock.up_to_n_times(limit);
        }
        mock.expect(count).mount(server).await;
    }

    async fn stream_with(
        server: &MockServer,
        provider: &str,
        model: &str,
    ) -> (Result<LlmResponse, LlmError>, Vec<String>) {
        let observer = RecordingObserver::default();
        let mut request = provider_request(server, provider, model);
        // The parity checks compare the provider's report, which only telemetry keeps.
        request.cache_telemetry = true;
        let result = provider_transport(provider)
            .stream(request, &observer)
            .await;
        (result, observer.texts())
    }

    async fn stream_from(server: &MockServer) -> (Result<LlmResponse, LlmError>, Vec<String>) {
        stream_with(server, "anthropic", MODEL).await
    }

    async fn streamed(body: String) -> (LlmResponse, Vec<String>) {
        let server = MockServer::start().await;
        mount_stream(&server, body, 1).await;
        let (result, texts) = stream_from(&server).await;
        (result.expect("the mock streams a full message"), texts)
    }

    async fn completed_with(provider: &str, model: &str, route: &str, body: Value) -> LlmResponse {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(route))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
        provider_transport(provider)
            .complete(provider_request(&server, provider, model))
            .await
            .expect("the mock answers")
    }

    async fn completed(body: Value) -> LlmResponse {
        completed_with("anthropic", MODEL, ANTHROPIC_ROUTE, body).await
    }

    async fn openai_completed(usage: Value) -> LlmResponse {
        let body = json!({
            "model": OPENAI_MODEL,
            "choices": [{
                "index": 0, "message": {"role": "assistant", "content": "goodbye"},
                "finish_reason": "stop",
            }],
            "usage": usage,
        });
        completed_with("openai", OPENAI_MODEL, OPENAI_ROUTE, body).await
    }

    fn reported_counts(usage: &ReportedUsage) -> ReportedCounts {
        (
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens,
            usage.cache_write_tokens,
        )
    }

    fn usage_counts(response: &LlmResponse) -> Option<UsageCounts> {
        response.usage.as_ref().map(|usage| {
            (
                usage.input_tokens,
                usage.output_tokens,
                usage.total_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
                usage.cache_write_1h_tokens,
            )
        })
    }

    fn tool_calls_json(response: &LlmResponse) -> Value {
        serde_json::to_value(&response.tool_calls).unwrap()
    }

    // Display and Debug of every source, so the check finds the text on whichever layer keeps it.
    fn error_chain(err: &LlmError) -> String {
        let mut text = format!("{err} {err:?}");
        let mut source = std::error::Error::source(err);
        while let Some(cause) = source {
            write!(text, " {cause} {cause:?}").unwrap();
            source = cause.source();
        }
        text
    }

    #[tokio::test]
    async fn text_deltas_reach_the_observer_in_order_and_join_into_the_reply() {
        let mut frames = vec![
            message_start(json!({"input_tokens": 12, "output_tokens": 1})),
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "Good"})),
            // A heartbeat mid-stream carries no text, so it must not become a delta.
            ("ping", json!({"type": "ping"})),
            block_delta(0, json!({"type": "text_delta", "text": "bye, "})),
            block_delta(0, json!({"type": "text_delta", "text": "world"})),
            block_stop(0),
        ];
        frames.extend(message_end("end_turn", json!({"output_tokens": 5})));

        let (response, texts) = streamed(sse(&frames)).await;

        assert_eq!(texts, ["Good", "bye, ", "world"]);
        assert_eq!(response.content, "Goodbye, world");
        assert_eq!(usage_counts(&response), Some((12, 5, 17, None, None, None)));
        assert_eq!(response.finish_reason.as_deref(), Some("end_turn"));
        assert!(response.tool_calls.is_empty());
    }

    #[rstest]
    #[case::split(&["{\"x\":", "1}"], "{\"x\":1}")]
    #[case::empty(&[], "")]
    #[tokio::test]
    async fn streamed_anthropic_response_keeps_text_and_usage(
        #[case] chunks: &[&str],
        #[case] expected: &str,
    ) {
        let mut frames = vec![message_start(
            json!({"input_tokens": 12, "output_tokens": 1}),
        )];
        for (index, &chunk) in (0..).zip(chunks) {
            frames.extend(text_block(index, &[chunk]));
        }
        frames.extend(message_end("end_turn", json!({"output_tokens": 5})));

        let (response, texts) = streamed(sse(&frames)).await;

        assert_eq!(texts, chunks);
        assert_eq!(response.content, expected);
        assert_eq!(usage_counts(&response), Some((12, 5, 17, None, None, None)));
        assert_eq!(response.finish_reason.as_deref(), Some("end_turn"));
        assert!(response.tool_calls.is_empty());
    }

    #[rstest]
    #[case::before(&["Let me ", "look."], "Let me look.")]
    #[case::around(&["first", " ", "second"], "first second")]
    #[tokio::test]
    async fn streamed_tool_calls_preserve_prose_and_arguments(
        #[case] chunks: &[&str],
        #[case] expected: &str,
    ) {
        let mut frames = vec![message_start(
            json!({"input_tokens": 9, "output_tokens": 1}),
        )];
        frames.extend(text_block(0, &chunks[..2]));
        frames.extend(tool_block(
            1,
            "toolu_1",
            "Bash",
            &[
                "",
                "{\"command\": \"ls -la\", ",
                "\"opts\": {\"timeout\": 5}}",
            ],
        ));
        // A call without input deltas still has object arguments, not a string.
        frames.extend(tool_block(2, "toolu_2", "Respond", &[]));
        if !chunks[2..].is_empty() {
            frames.extend(text_block(3, &chunks[2..]));
        }
        frames.extend(message_end("tool_use", json!({"output_tokens": 20})));

        let (response, texts) = streamed(sse(&frames)).await;

        assert_eq!(
            tool_calls_json(&response),
            json!([
                {
                    "call_id": "toolu_1",
                    "fn_name": "Bash",
                    "fn_arguments": {"command": "ls -la", "opts": {"timeout": 5}},
                },
                {"call_id": "toolu_2", "fn_name": "Respond", "fn_arguments": {}},
            ])
        );
        assert_eq!(response.finish_reason.as_deref(), Some("tool_use"));
        assert_eq!(response.content, expected);
        assert_eq!(texts, chunks);
    }

    #[tokio::test]
    async fn tool_only_replies_keep_calls_without_inventing_prose() {
        let mut frames = vec![message_start(
            json!({"input_tokens": 5, "output_tokens": 1}),
        )];
        frames.extend(tool_block(0, "c1", "Read", &[r#"{"path":"a"}"#]));
        frames.extend(message_end("tool_use", json!({"output_tokens": 2})));
        let (stream_reply, texts) = streamed(sse(&frames)).await;
        let complete_reply = completed(json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 5, "output_tokens": 2},
        }))
        .await;

        assert!(texts.is_empty());
        for reply in [stream_reply, complete_reply] {
            assert!(reply.content.is_empty());
            assert_eq!(
                tool_calls_json(&reply),
                json!([{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}])
            );
        }
    }

    #[tokio::test]
    async fn streamed_thinking_yields_the_same_reasoning_as_the_complete_path() {
        let mut frames = vec![message_start(
            json!({"input_tokens": 5, "output_tokens": 1}),
        )];
        frames.extend(thinking_block(0, &["read it ", "first"], "sig"));
        frames.push(block_start(
            1,
            json!({"type": "redacted_thinking", "data": "opaque-blob"}),
        ));
        frames.push(block_stop(1));
        frames.extend(text_block(2, &["first "]));
        frames.extend(tool_block(3, "c1", "Read", &["{\"path\":", "\"a\"}"]));
        frames.extend(text_block(4, &["second"]));
        frames.extend(message_end("tool_use", json!({"output_tokens": 2})));
        let equivalent = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [
                {"type": "thinking", "thinking": "read it first", "signature": "sig"},
                {"type": "redacted_thinking", "data": "opaque-blob"},
                {"type": "text", "text": "first "},
                {"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}},
                {"type": "text", "text": "second"},
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 5, "output_tokens": 2},
        });

        let (stream_reply, _) = streamed(sse(&frames)).await;
        let complete_reply = completed(equivalent).await;

        // Guards against both paths agreeing on an empty or unsigned reasoning list.
        assert!(
            complete_reply
                .reasoning
                .contains(&ReasoningPart::Signature {
                    signature: "sig".into()
                }),
            "{:?}",
            complete_reply.reasoning
        );
        assert_eq!(stream_reply.reasoning, complete_reply.reasoning);
        assert_eq!(stream_reply.content, "first second");
        assert_eq!(complete_reply.content, "first second");
        assert_eq!(
            tool_calls_json(&stream_reply),
            tool_calls_json(&complete_reply)
        );
    }

    /// The provider's own usage report is kept only with cache telemetry; the per-attempt
    /// usage that charging reads and the native blocks are kept either way.
    #[rstest]
    #[case::telemetry_off(false)]
    #[case::telemetry_on(true)]
    #[tokio::test]
    async fn streamed_usage_report_follows_cache_telemetry(#[case] telemetry: bool) {
        let server = MockServer::start().await;
        mount_stream(&server, searched_answer_stream(), 1).await;
        let mut request = request(&server);
        request.cache_telemetry = telemetry;
        let observer = MeteringObserver::default();

        let reply = provider_transport("anthropic")
            .stream(request, &observer)
            .await
            .expect("the mock streams a full message");

        assert_eq!(reply.reported_usage.is_some(), telemetry);
        assert!(reply.usage.is_some_and(|usage| usage.input_tokens == 5));
        assert!(
            observer.last_usage_per_attempt()[0].is_some(),
            "the attempt still reports usage for charging"
        );
        assert!(
            reply
                .raw_blocks
                .iter()
                .any(|block| block.data["type"] == "server_tool_use"),
            "{:?}",
            reply.raw_blocks
        );
    }

    // Streamed native block preservation tests begin.
    fn search_call_block() -> Value {
        json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "q"}})
    }

    fn search_result_block() -> Value {
        json!({
            "type": "web_search_tool_result",
            "tool_use_id": "srvtoolu_1",
            "content": [{"type": "web_search_result", "url": "https://example.com/q",
                "title": "Q", "encrypted_content": "EqgfCioIARgB"}],
        })
    }

    fn tagged(data: Value) -> crate::llm::RawBlock {
        crate::llm::RawBlock {
            provider: "anthropic".into(),
            model: MODEL.into(),
            data,
        }
    }

    /// Signed thinking and text on both sides of a server search and its result.
    fn searched_answer_stream() -> String {
        let mut frames = vec![message_start(
            json!({"input_tokens": 5, "output_tokens": 1}),
        )];
        frames.extend(thinking_block(0, &["search ", "first"], "sig"));
        frames.extend(text_block(1, &["Found "]));
        frames.push(block_start(
            2,
            json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {}}),
        ));
        frames.push(block_delta(
            2,
            json!({"type": "input_json_delta", "partial_json": "{\"query\": "}),
        ));
        frames.push(block_delta(
            2,
            json!({"type": "input_json_delta", "partial_json": "\"q\"}"}),
        ));
        frames.push(block_stop(2));
        frames.push(block_start(3, search_result_block()));
        frames.push(block_stop(3));
        frames.extend(text_block(4, &["it."]));
        frames.extend(message_end("end_turn", json!({"output_tokens": 4})));
        sse(&frames)
    }

    #[tokio::test]
    async fn streamed_server_tool_blocks_match_the_complete_reply() {
        let equivalent = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [
                {"type": "thinking", "thinking": "search first", "signature": "sig"},
                {"type": "text", "text": "Found "},
                search_call_block(),
                search_result_block(),
                {"type": "text", "text": "it."},
            ],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 4},
        });
        let server = MockServer::start().await;
        mount_stream(&server, searched_answer_stream(), 1).await;

        let (result, observer) = metered_stream(&server, "anthropic", MODEL).await;
        let stream_reply = result.expect("the mock streams a full message");
        let complete_reply = completed(equivalent).await;

        assert_eq!(
            stream_reply.raw_blocks,
            [tagged(search_call_block()), tagged(search_result_block())]
        );
        assert_eq!(stream_reply.raw_blocks, complete_reply.raw_blocks);
        assert!(
            complete_reply.reasoning.contains(&ReasoningPart::Text {
                text: "search first".into()
            }) && complete_reply
                .reasoning
                .contains(&ReasoningPart::Signature {
                    signature: "sig".into()
                }),
            "a final reply keeps its signed thinking: {:?}",
            complete_reply.reasoning
        );
        assert_eq!(stream_reply.reasoning, complete_reply.reasoning);
        assert_eq!(stream_reply.content, "Found it.");
        assert_eq!(stream_reply.content, complete_reply.content);
        assert_eq!(observer.deltas.texts(), ["Found ", "it."]);
        assert_eq!(observer.deltas.reasoning().concat(), "search first");
        assert_eq!(observer.last_usage_per_attempt(), [Some((5, 4, 9))]);
        assert_eq!(usage_counts(&stream_reply), usage_counts(&complete_reply));
        server.verify().await;
    }

    // Block 2 opens and closes while block 1 is still streaming its input, so stop order is 2, 1.
    #[tokio::test]
    async fn interleaved_streamed_blocks_come_back_in_index_order() {
        let mut frames = vec![message_start(
            json!({"input_tokens": 5, "output_tokens": 1}),
        )];
        frames.extend(text_block(0, &["Found ", "it."]));
        frames.push(block_start(
            1,
            json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {}}),
        ));
        frames.push(block_delta(
            1,
            json!({"type": "input_json_delta", "partial_json": "{\"query\": "}),
        ));
        frames.push(block_start(2, search_result_block()));
        frames.push(block_stop(2));
        frames.push(block_delta(
            1,
            json!({"type": "input_json_delta", "partial_json": "\"q\"}"}),
        ));
        frames.push(block_stop(1));
        frames.extend(message_end("end_turn", json!({"output_tokens": 4})));
        let equivalent = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [
                {"type": "text", "text": "Found it."},
                search_call_block(),
                search_result_block(),
            ],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 4},
        });

        let (stream_reply, texts) = streamed(sse(&frames)).await;
        let complete_reply = completed(equivalent).await;

        assert_eq!(texts, ["Found ", "it."]);
        assert_eq!(
            stream_reply.raw_blocks,
            [tagged(search_call_block()), tagged(search_result_block())]
        );
        assert_eq!(stream_reply.raw_blocks, complete_reply.raw_blocks);
    }

    fn search_call_start(id: &str) -> Value {
        json!({"type": "server_tool_use", "id": id, "name": "web_search", "input": {}})
    }

    fn query_delta(partial: &str) -> Value {
        json!({"type": "input_json_delta", "partial_json": partial})
    }

    // Bad or unfinished frames lose only their own block: text, usage and the blocks around
    // them come through. A repeated start counts once, as does the open block it drops.
    #[rstest]
    #[case::input_without_its_stop_frame(
        vec![block_start(1, search_call_start("srvtoolu_2")), block_delta(1, query_delta("{\"query\": \"unfinished"))],
        Vec::new(),
        1,
    )]
    #[case::start_that_is_not_an_object(
        vec![block_start(1, json!(["server_tool_use"])), block_delta(1, query_delta("{}")), block_stop(1)],
        Vec::new(),
        1,
    )]
    #[case::start_without_a_type(
        vec![block_start(1, json!({"id": "srvtoolu_2", "input": {}})), block_stop(1)],
        Vec::new(),
        1,
    )]
    #[case::start_without_a_block(
        vec![("content_block_start", json!({"type": "content_block_start", "index": 1})), block_stop(1)],
        Vec::new(),
        1,
    )]
    #[case::input_that_is_not_an_object(
        vec![block_start(1, search_call_start("srvtoolu_2")), block_delta(1, query_delta("[\"q\"]")), block_stop(1)],
        Vec::new(),
        1,
    )]
    #[case::second_start_on_an_open_block(
        vec![block_start(1, search_call_start("srvtoolu_2")), block_start(1, search_call_start("srvtoolu_3")), block_stop(1)],
        Vec::new(),
        2,
    )]
    #[case::third_start_on_one_index(
        vec![
            block_start(1, search_call_start("srvtoolu_2")), block_start(1, search_call_start("srvtoolu_3")),
            block_start(1, search_call_start("srvtoolu_4")), block_stop(1),
        ],
        Vec::new(),
        3,
    )]
    #[case::modeled_start_on_an_open_native_block(
        vec![block_start(1, search_call_start("srvtoolu_2")), block_start(1, json!({"type": "text", "text": ""})), block_stop(1)],
        Vec::new(),
        2,
    )]
    #[case::second_completion_of_a_done_block(
        vec![
            block_start(1, search_call_start("srvtoolu_2")), block_stop(1),
            block_start(1, search_call_start("srvtoolu_3")), block_stop(1),
        ],
        vec![search_call_start("srvtoolu_2")],
        1,
    )]
    #[tokio::test]
    async fn a_malformed_or_unfinished_streamed_block_is_left_out(
        #[case] bad: Vec<(&'static str, Value)>,
        #[case] kept: Vec<Value>,
        #[case] left_out: usize,
    ) {
        let mut frames = vec![message_start(
            json!({"input_tokens": 5, "output_tokens": 1}),
        )];
        frames.push(block_start(0, search_result_block()));
        frames.push(block_stop(0));
        frames.extend(bad);
        frames.extend(text_block(2, &["Found ", "it."]));
        frames.extend(message_end("end_turn", json!({"output_tokens": 4})));

        let (response, texts) = streamed(sse(&frames)).await;

        assert_eq!(texts, ["Found ", "it."]);
        assert_eq!(response.content, "Found it.");
        let expected: Vec<_> = std::iter::once(search_result_block())
            .chain(kept)
            .map(tagged)
            .collect();
        assert_eq!(response.raw_blocks, expected);
        assert_eq!(usage_counts(&response), Some((5, 4, 9, None, None, None)));
        let mut blocks = NativeBlocks::default();
        for (_, data) in &frames {
            blocks.record(data);
        }
        assert_eq!(blocks.left_out_at_end(), left_out);
    }

    fn recorded(frames: &[(&str, Value)]) -> (usize, usize) {
        let mut blocks = NativeBlocks::default();
        for (_, data) in frames {
            blocks.record(data);
        }
        (blocks.done.len(), blocks.left_out_at_end())
    }

    // A start the byte cap refuses closes its index, so a smaller restart there stays out.
    #[rstest]
    #[case::exact_fit(MAX_STREAMED_BLOCK_BYTES, false, (1, 0))]
    #[case::one_byte_over_then_a_smaller_start(MAX_STREAMED_BLOCK_BYTES + 1, true, (0, 2))]
    fn the_byte_cap_closes_the_index_it_refuses(
        #[case] size: usize,
        #[case] restart: bool,
        #[case] kept_and_left_out: (usize, usize),
    ) {
        let empty = json!({"type": "server_tool_use", "pad": ""})
            .to_string()
            .len();
        let big = json!({"type": "server_tool_use", "pad": "x".repeat(size - empty)});
        let mut frames = vec![block_start(1, big)];
        if restart {
            frames.push(block_start(1, search_call_start("srvtoolu_2")));
        }
        frames.push(block_stop(1));
        assert_eq!(recorded(&frames), kept_and_left_out);
    }

    // Refused indices have their own bound: a bad start costs no valid block its place, and
    // once that bound fills no start is admitted, so an unrecorded refusal stays out too.
    #[test]
    fn refused_indices_are_bounded_apart_from_the_block_cap() {
        let valid = |index| {
            [
                block_start(index, search_call_start("srvtoolu")),
                block_stop(index),
            ]
        };
        let mut frames = vec![block_start(0, json!(["server_tool_use"]))];
        frames.extend((1..=64).flat_map(valid));
        assert_eq!(recorded(&frames), (64, 1));
        frames.extend(valid(65));
        assert_eq!(recorded(&frames), (64, 2));

        let mut frames: Vec<_> = (0..=64)
            .map(|index| block_start(index, json!([])))
            .collect();
        frames.extend(valid(64));
        assert_eq!(recorded(&frames), (0, 66));
    }
    // Streamed native block preservation tests end.

    // Explicit zeros and an absent write are the shapes genai's normalized stream usage gets wrong.
    #[rstest]
    #[case::warm(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), false, (Some(30), Some(10)))]
    #[case::warm_repeated_in_delta(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), true, (Some(30), Some(10)))]
    #[case::read_without_write(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 0}), false, (Some(30), Some(0)))]
    #[case::uncached(json!({}), false, (None, None))]
    #[case::both_zero(json!({"cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}), false, (Some(0), Some(0)))]
    #[case::omitted_write(json!({"cache_read_input_tokens": 30}), false, (Some(30), None))]
    #[tokio::test]
    async fn streamed_cache_usage_matches_the_complete_path(
        #[case] cache: Value,
        #[case] repeat_in_delta: bool,
        #[case] expected_cache: (Option<u32>, Option<u32>),
    ) {
        let with_cache = |mut usage: Value| {
            usage
                .as_object_mut()
                .unwrap()
                .extend(cache.as_object().unwrap().clone());
            usage
        };
        let start_usage = with_cache(json!({"input_tokens": 20, "output_tokens": 1}));
        let end_usage = if repeat_in_delta {
            with_cache(json!({"input_tokens": 20, "output_tokens": 7}))
        } else {
            json!({"output_tokens": 7})
        };
        let equivalent = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "goodbye"}], "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": with_cache(json!({"input_tokens": 20, "output_tokens": 7})),
        });

        let (stream_reply, _) =
            streamed(text_stream(&["good", "bye"], start_usage, end_usage)).await;
        let complete_reply = completed(equivalent).await;

        assert!(complete_reply.reported_usage.is_some());
        assert_eq!(stream_reply.reported_usage, complete_reply.reported_usage);
        // Guards against both paths agreeing on the wrong cache counts.
        assert_eq!(
            stream_reply
                .reported_usage
                .as_ref()
                .map(reported_counts)
                .map(|(_, _, read, write)| (read, write)),
            Some(expected_cache)
        );
        assert_eq!(usage_counts(&stream_reply), usage_counts(&complete_reply));
        assert_eq!(stream_reply.content, "goodbye");
    }

    /// 20 fresh input tokens, 30 cache reads and 50 cache writes, 40 of them for 1h.
    fn anthropic_cache_usage(output_tokens: u32) -> Value {
        json!({
            "input_tokens": 20,
            "output_tokens": output_tokens,
            "cache_read_input_tokens": 30,
            "cache_creation_input_tokens": 50,
            "cache_creation": {"ephemeral_5m_input_tokens": 10, "ephemeral_1h_input_tokens": 40},
        })
    }

    #[tokio::test]
    async fn cache_write_counts_from_an_anthropic_reply_reach_usage() {
        let body = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "goodbye"}], "stop_reason": "end_turn",
            "stop_sequence": null, "usage": anthropic_cache_usage(7),
        });

        let reply = completed(body).await;

        // genai's prompt count is input + reads + writes: 20 + 30 + 50; total adds the 7 output.
        assert_eq!(
            usage_counts(&reply),
            Some((100, 7, 107, Some(30), Some(50), Some(40)))
        );
    }

    // Anthropic repeats the cache totals in `message_delta` without the TTL breakdown.
    #[rstest]
    #[case::totals_repeated_in_delta(json!({
        "input_tokens": 20, "output_tokens": 7,
        "cache_read_input_tokens": 30, "cache_creation_input_tokens": 50,
    }))]
    #[case::output_only_delta(json!({"output_tokens": 7}))]
    #[tokio::test]
    async fn cache_write_counts_from_an_anthropic_stream_reach_usage(#[case] end_usage: Value) {
        let body = text_stream(&["good", "bye"], anthropic_cache_usage(1), end_usage);

        let (reply, _) = streamed(body).await;

        assert_eq!(
            usage_counts(&reply),
            Some((100, 7, 107, Some(30), Some(50), Some(40)))
        );
        assert_eq!(reply.content, "goodbye");
    }

    #[rstest]
    #[case::cached_zero(
        json!({"prompt_tokens": 20, "completion_tokens": 7, "total_tokens": 27, "prompt_tokens_details": {"cached_tokens": 0}}),
        (Some(20), Some(7), Some(0), None),
    )]
    #[case::cached_with_write(
        json!({"prompt_tokens": 20, "completion_tokens": 7, "total_tokens": 27, "prompt_tokens_details": {"cached_tokens": 12, "cache_write_tokens": 5}}),
        (Some(20), Some(7), Some(12), Some(5)),
    )]
    #[case::no_details(
        json!({"prompt_tokens": 20, "completion_tokens": 7, "total_tokens": 27}),
        (Some(20), Some(7), None, None),
    )]
    #[tokio::test]
    async fn openai_streamed_usage_matches_the_complete_path(
        #[case] usage: Value,
        #[case] expected: ReportedCounts,
    ) {
        let server = MockServer::start().await;
        let body = openai_text_stream(&["good", "bye"], Some(usage.clone()));
        mount_stream_at(&server, OPENAI_ROUTE, body, None, 1).await;

        let (result, texts) = stream_with(&server, "openai", OPENAI_MODEL).await;
        let stream_reply = result.expect("the mock streams a full message");
        let complete_reply = openai_completed(usage).await;

        assert_eq!(stream_reply.reported_usage, complete_reply.reported_usage);
        assert_eq!(
            stream_reply.reported_usage.as_ref().map(reported_counts),
            Some(expected)
        );
        assert_eq!(usage_counts(&stream_reply), usage_counts(&complete_reply));
        assert_eq!(stream_reply.content, "goodbye");
        assert_eq!(texts, ["good", "bye"]);
    }

    #[tokio::test]
    async fn usage_from_a_failed_attempt_stays_out_of_the_retried_reply() {
        let server = MockServer::start().await;
        let broken = sse(&[
            message_start(json!({
                "input_tokens": 4, "output_tokens": 1,
                "cache_read_input_tokens": 99, "cache_creation_input_tokens": 5,
            })),
            error_frame("overloaded_error", "Overloaded"),
        ]);
        mount_stream_at(&server, ANTHROPIC_ROUTE, broken, Some(1), 1).await;
        mount_stream(&server, hello_stream(), 1).await;

        let (result, _) = stream_from(&server).await;

        let response = result.expect("the retry reaches the good stream");
        assert_eq!(
            response.reported_usage,
            Some(ReportedUsage {
                input_tokens: Some(4),
                output_tokens: Some(2),
                cache_read_tokens: None,
                cache_write_tokens: None,
            })
        );
        assert_eq!(response.content, "Goodbye");
        server.verify().await;
    }

    #[rstest]
    #[case::overloaded_529(529, "overloaded_error", 1)]
    #[case::rate_limited_429(429, "rate_limit_error", 1)]
    #[case::unavailable_503_twice(503, "api_error", 2)]
    #[tokio::test]
    async fn a_transient_status_before_the_first_chunk_is_retried(
        #[case] status: u16,
        #[case] error_type: &str,
        #[case] failures: u64,
    ) {
        let server = MockServer::start().await;
        mount_status(&server, status, error_type, Some(failures), failures).await;
        mount_stream(&server, hello_stream(), 1).await;

        let (result, texts) = stream_from(&server).await;

        let response = result.expect("the retry reaches the good stream");
        assert_eq!(response.content, "Goodbye");
        assert_eq!(texts, ["Good", "bye"]);
        server.verify().await;
    }

    // Same status mapping as `complete`; the default policy makes 3 attempts in all.
    #[rstest]
    #[case::bad_request_400(400, "invalid_request_error", 1)]
    #[case::unavailable_503_until_retries_run_out(503, "api_error", 3)]
    #[tokio::test]
    async fn a_status_error_is_returned_after_the_expected_attempts(
        #[case] status: u16,
        #[case] error_type: &str,
        #[case] requests: u64,
    ) {
        let server = MockServer::start().await;
        mount_status(&server, status, error_type, None, requests).await;

        let (result, texts) = stream_from(&server).await;

        let err = result.expect_err("every attempt fails");
        assert!(
            matches!(&err, LlmError::ApiError { status: got, body, .. }
                if *got == status && body.contains(error_type)),
            "{err:?}"
        );
        assert!(texts.is_empty(), "{texts:?}");
        server.verify().await;
    }

    #[tokio::test]
    async fn an_error_before_any_delta_is_retried() {
        let server = MockServer::start().await;
        let broken = sse(&[
            message_start(json!({"input_tokens": 4, "output_tokens": 1})),
            error_frame("overloaded_error", "Overloaded"),
        ]);
        mount_stream_at(&server, ANTHROPIC_ROUTE, broken, Some(1), 1).await;
        mount_stream(&server, hello_stream(), 1).await;

        let (result, texts) = stream_from(&server).await;

        let response = result.expect("the retry reaches the good stream");
        assert_eq!(response.content, "Goodbye");
        assert_eq!(texts, ["Good", "bye"]);
        server.verify().await;
    }

    #[rstest]
    #[case::openai_server_error(
        "openai",
        OPENAI_MODEL,
        json!({"error": {"message": "The server had an error", "type": "server_error", "param": null, "code": null}}),
    )]
    #[case::openrouter_upstream_502(
        "openrouter",
        "openai/gpt-5",
        json!({
            "error": {"code": 502, "message": "Provider disconnected unexpectedly"},
            "choices": [{"index": 0, "delta": {"content": ""}, "finish_reason": "error"}],
        }),
    )]
    #[tokio::test]
    async fn an_openai_dialect_error_before_any_delta_is_retried(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] error: Value,
    ) {
        let server = MockServer::start().await;
        // The empty role chunk carries no text, so the retry window stays open.
        let role = openai_chunk(json!({"role": "assistant", "content": ""}), None);
        let broken = openai_sse(&[role, error]);
        mount_stream_at(&server, OPENAI_ROUTE, broken, Some(1), 1).await;
        let good = openai_text_stream(&["good", "bye"], None);
        mount_stream_at(&server, OPENAI_ROUTE, good, None, 1).await;

        let (result, texts) = stream_with(&server, provider, model).await;

        let response = result.expect("the retry reaches the good stream");
        assert_eq!(response.content, "goodbye");
        assert_eq!(texts, ["good", "bye"]);
        server.verify().await;
    }

    // The default policy makes 3 attempts in all, as for an HTTP 429.
    #[rstest]
    #[case::anthropic(
        "anthropic",
        MODEL,
        ANTHROPIC_ROUTE,
        sse(&[
            message_start(json!({"input_tokens": 4, "output_tokens": 1})),
            error_frame("rate_limit_error", "slow down"),
        ]),
    )]
    #[case::openai(
        "openai",
        OPENAI_MODEL,
        OPENAI_ROUTE,
        openai_sse(&[json!({"error": {
            "message": "Rate limit reached", "type": "requests", "param": null,
            "code": "rate_limit_exceeded",
        }})]),
    )]
    #[tokio::test]
    async fn a_rate_limit_event_is_rate_limited_once_retries_run_out(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] route: &str,
        #[case] body: String,
    ) {
        let server = MockServer::start().await;
        mount_stream_at(&server, route, body, None, 3).await;

        let (result, texts) = stream_with(&server, provider, model).await;

        let err = result.expect_err("every attempt is rate-limited");
        assert!(
            matches!(&err, LlmError::RateLimited { provider: got } if got == provider),
            "{err:?}"
        );
        assert!(texts.is_empty(), "{texts:?}");
        server.verify().await;
    }

    // `expected` is the status and the error type the truncated body must still name.
    #[rstest]
    #[case::openai_quota(
        "openai",
        OPENAI_MODEL,
        OPENAI_ROUTE,
        openai_sse(&[json!({"error": {
            "type": "insufficient_quota", "code": "insufficient_quota", "message": long_message(),
        }})]),
        (402, "insufficient_quota"),
    )]
    #[case::anthropic_invalid_request(
        "anthropic",
        MODEL,
        ANTHROPIC_ROUTE,
        sse(&[
            message_start(json!({"input_tokens": 4, "output_tokens": 1})),
            error_frame("invalid_request_error", &long_message()),
        ]),
        (400, "invalid_request_error"),
    )]
    #[tokio::test]
    async fn a_permanent_error_event_is_returned_after_one_attempt(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] route: &str,
        #[case] body: String,
        #[case] expected: (u16, &str),
    ) {
        let (status, error_type) = expected;
        let server = MockServer::start().await;
        mount_stream_at(&server, route, body, None, 1).await;

        let (result, texts) = stream_with(&server, provider, model).await;

        let err = result.expect_err("the event is permanent");
        assert!(
            matches!(&err, LlmError::ApiError { status: got, body, .. }
                if *got == status
                    && body.contains(error_type)
                    && body.contains("bytes truncated]")
                    && body.len() < LONG_MESSAGE_BYTES),
            "{err:?}"
        );
        assert!(texts.is_empty(), "{texts:?}");
        server.verify().await;
    }

    // Transient types are retried before output; after a delta a retry would duplicate text.
    fn partial_then_error_stream(error_type: &str) -> String {
        let mut frames = vec![message_start(
            json!({"input_tokens": 4, "output_tokens": 1}),
        )];
        frames.extend(text_block(0, &["partial "]));
        frames.push(error_frame(error_type, "stream interrupted"));
        sse(&frames)
    }

    #[rstest]
    #[case::anthropic_overloaded(
        "anthropic",
        MODEL,
        ANTHROPIC_ROUTE,
        partial_then_error_stream("overloaded_error"),
        (529, "overloaded_error"),
    )]
    #[case::openai_server_error(
        "openai",
        OPENAI_MODEL,
        OPENAI_ROUTE,
        openai_sse(&[
            openai_chunk(json!({"role": "assistant", "content": "partial "}), None),
            json!({"error": {"type": "server_error", "message": "boom"}}),
        ]),
        (500, "server_error"),
    )]
    #[tokio::test]
    async fn an_error_after_the_first_delta_is_returned_without_a_retry(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] route: &str,
        #[case] body: String,
        #[case] expected: (u16, &str),
    ) {
        let (status, error_type) = expected;
        let server = MockServer::start().await;
        mount_stream_at(&server, route, body, None, 1).await;

        let (result, texts) = stream_with(&server, provider, model).await;

        let err = result.expect_err("the stream broke after a delta");
        // The provider's error type is the diagnosis; "invalid response" alone would hide it.
        assert!(error_chain(&err).contains(error_type), "{err:?}");
        assert!(
            matches!(&err, LlmError::ApiError { status: got, .. } if *got == status),
            "{err:?}"
        );
        assert_eq!(texts, ["partial "]);
        server.verify().await;
    }

    #[tokio::test]
    async fn a_rate_limit_event_after_the_first_delta_is_rate_limited_without_a_retry() {
        let server = MockServer::start().await;
        mount_stream(&server, partial_then_error_stream("rate_limit_error"), 1).await;

        let (result, texts) = stream_from(&server).await;

        let err = result.expect_err("the stream broke after a delta");
        assert!(
            matches!(&err, LlmError::RateLimited { provider } if provider == "anthropic"),
            "{err:?}"
        );
        assert_eq!(texts, ["partial "]);
        server.verify().await;
    }

    fn sampling(req: &mut LlmRequest) {
        req.max_tokens = Some(512);
        req.temperature = Some(0.25);
    }

    fn high_effort(req: &mut LlmRequest) {
        req.effort = Some(Effort::High);
    }

    fn cached_agent(req: &mut LlmRequest) {
        req.system = Some("be brief".into());
        req.prompt_cache = Some(PromptCacheSettings { ttl: None });
        req.tools = Arc::new(
            ["Read", "Edit"]
                .into_iter()
                .map(|name| OrnoChatTool {
                    name: name.into(),
                    description: format!("{name} a file"),
                    schema: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
                })
                .collect(),
        );
    }

    async fn mount_effort_probe(server: &MockServer) {
        let model = json!({
            "id": MODEL,
            "capabilities": {
                "effort": {"high": {"supported": true}, "max": {"supported": true}},
                "thinking": {"types": {"adaptive": {"supported": true}, "disabled": {"supported": true}}},
            },
        });
        Mock::given(method("GET"))
            .and(path(format!("/v1/models/{MODEL}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(model))
            .mount(server)
            .await;
    }

    fn configured(server: &MockServer, configure: fn(&mut LlmRequest)) -> LlmRequest {
        let mut req = request(server);
        configure(&mut req);
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::from([(ENDPOINT_HEADER.0.into(), ENDPOINT_HEADER.1.into())]),
        }));
        req
    }

    async fn completion_request(server: &MockServer) -> Request {
        let seen = server.received_requests().await.unwrap();
        let mut posts = seen
            .into_iter()
            .filter(|seen| seen.url.path() == ANTHROPIC_ROUTE);
        let request = posts.next().expect("one completion request");
        assert!(posts.next().is_none(), "more than one completion request");
        request
    }

    fn body_without_stream(request: &Request) -> Value {
        let mut body: Value = serde_json::from_slice(&request.body).unwrap();
        body.as_object_mut().unwrap().remove("stream");
        body
    }

    #[rstest]
    #[case::sampling(sampling, vec![("/max_tokens", json!(512)), ("/temperature", json!(0.25))])]
    #[case::effort(high_effort, vec![("/output_config/effort", json!("high"))])]
    #[case::prompt_cache_breakpoints(cached_agent, vec![
        ("/system/0/cache_control", json!({"type": "ephemeral"})),
        ("/tools/1/cache_control", json!({"type": "ephemeral"})),
        ("/cache_control", json!({"type": "ephemeral"})),
    ])]
    #[tokio::test]
    async fn stream_sends_the_request_complete_would_send(
        #[case] configure: fn(&mut LlmRequest),
        #[case] markers: Vec<(&str, Value)>,
    ) {
        let complete_server = MockServer::start().await;
        mount_effort_probe(&complete_server).await;
        Mock::given(method("POST"))
            .and(path(ANTHROPIC_ROUTE))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
                "content": [{"type": "text", "text": "Hello"}], "stop_reason": "end_turn",
                "usage": {"input_tokens": 4, "output_tokens": 2},
            })))
            .expect(1)
            .mount(&complete_server)
            .await;
        let stream_server = MockServer::start().await;
        mount_effort_probe(&stream_server).await;
        mount_stream(&stream_server, hello_stream(), 1).await;

        transport()
            .complete(configured(&complete_server, configure))
            .await
            .expect("the mock answers");
        transport()
            .stream(
                configured(&stream_server, configure),
                &RecordingObserver::default(),
            )
            .await
            .expect("the mock streams a full message");

        let completed = completion_request(&complete_server).await;
        let streamed = completion_request(&stream_server).await;
        let complete_body = body_without_stream(&completed);
        for (pointer, expected) in &markers {
            assert_eq!(
                complete_body.pointer(pointer),
                Some(expected),
                "{pointer} in {complete_body}"
            );
        }
        assert_eq!(body_without_stream(&streamed), complete_body);
        for sent in [&completed, &streamed] {
            let header = sent
                .headers
                .get(ENDPOINT_HEADER.0)
                .map(|value| value.to_str().unwrap());
            assert_eq!(header, Some(ENDPOINT_HEADER.1), "{}", sent.url);
        }
    }

    mod event_status_and_usage_frames {
        use genai::ModelIden;
        use genai::adapter::AdapterKind;
        use rstest::rstest;
        use serde_json::{Value, json};

        use super::super::{
            UsageFrames, error_event_status, is_transient, is_transient_status, map_stream_error,
        };
        use super::{MODEL, OPENAI_MODEL, ReportedCounts, error_frame, reported_counts};
        use crate::error::LlmError;
        use crate::llm::genai::convert::convert_reported_usage;

        fn anthropic_event(error_type: &str) -> Value {
            json!({"type": "error", "error": {"type": error_type, "message": "Overloaded"}})
        }

        // Classification reads the body shape only, so the adapter here is irrelevant.
        fn event_error(body: Value) -> genai::Error {
            genai::Error::ChatResponse {
                model_iden: ModelIden::new(AdapterKind::OpenAI, OPENAI_MODEL),
                body,
            }
        }

        #[rstest]
        #[case::anthropic_overloaded(anthropic_event("overloaded_error"), Some(529), true)]
        #[case::anthropic_rate_limit(anthropic_event("rate_limit_error"), Some(429), true)]
        #[case::anthropic_api_error(anthropic_event("api_error"), Some(500), true)]
        #[case::anthropic_timeout(anthropic_event("timeout_error"), Some(504), true)]
        #[case::anthropic_invalid_request(
            anthropic_event("invalid_request_error"),
            Some(400),
            false
        )]
        #[case::anthropic_billing(anthropic_event("billing_error"), Some(402), false)]
        #[case::anthropic_auth(anthropic_event("authentication_error"), Some(401), false)]
        #[case::anthropic_permission(anthropic_event("permission_error"), Some(403), false)]
        #[case::anthropic_not_found(anthropic_event("not_found_error"), Some(404), false)]
        #[case::anthropic_too_large(anthropic_event("request_too_large"), Some(413), false)]
        #[case::openai_invalid_api_key(json!({"code": "invalid_api_key"}), Some(401), false)]
        #[case::openai_credit_exhausted(json!({"code": "credit_balance_exhausted"}), Some(402), false)]
        #[case::openai_server_error(json!({"type": "server_error", "code": null, "message": "m"}), Some(500), true)]
        #[case::openai_rate_limit_code_wins(json!({"type": "requests", "code": "rate_limit_exceeded"}), Some(429), true)]
        #[case::openai_overloaded_code(json!({"type": null, "code": "server_is_overloaded"}), Some(503), true)]
        #[case::openai_slow_down(json!({"code": "slow_down"}), Some(429), true)]
        #[case::openai_quota(json!({"type": "insufficient_quota", "code": "insufficient_quota"}), Some(402), false)]
        #[case::openai_unknown_code_falls_back_to_type(json!({"type": "invalid_request_error", "code": "context_length_exceeded"}), Some(400), false)]
        #[case::openrouter_numeric(json!({"code": 502, "message": "Provider disconnected"}), Some(502), true)]
        #[case::openrouter_numeric_string(json!({"code": "429"}), Some(429), true)]
        #[case::openrouter_wrapped(json!({"error": {"code": 408, "message": "t"}, "choices": []}), Some(408), true)]
        #[case::code_out_of_range_falls_back_to_type(json!({"code": 42, "type": "server_error"}), Some(500), true)]
        #[case::unknown_type(json!({"type": "error", "error": {"type": "mystery_error"}}), None, false)]
        #[case::non_json_frame(Value::String("upstream exploded".into()), None, false)]
        #[case::empty(json!({}), None, false)]
        fn error_event_status_reads_both_body_shapes(
            #[case] body: Value,
            #[case] status: Option<u16>,
            #[case] transient: bool,
        ) {
            assert_eq!(error_event_status(&body), status);
            assert_eq!(is_transient(&event_error(body)), transient);
        }

        #[rstest]
        #[case(408, true)]
        #[case(425, true)]
        #[case(429, true)]
        #[case(500, true)]
        #[case(503, true)]
        #[case(529, true)]
        #[case(599, true)]
        #[case(200, false)]
        #[case(400, false)]
        #[case(401, false)]
        #[case(402, false)]
        #[case(404, false)]
        #[case(413, false)]
        #[case(407, false)]
        #[case(409, true)]
        #[case(499, false)]
        #[case(600, false)]
        fn is_transient_status_matches_the_retry_policy(
            #[case] status: u16,
            #[case] transient: bool,
        ) {
            assert_eq!(is_transient_status(status), transient);
        }

        #[test]
        fn a_non_json_error_event_is_rejected_with_its_text() {
            let err = map_stream_error(
                "anthropic",
                MODEL,
                event_error(Value::String("upstream exploded".into())),
                &crate::events::Redactor::default(),
            );

            assert!(
                matches!(&err, LlmError::Rejected(text) if text.contains("upstream exploded")),
                "{err:?}"
            );
            assert!(!err.to_string().contains("200"), "{err}");
        }

        // Same typed errors `complete` gives for the HTTP 401/403/404-model statuses.
        #[rstest]
        #[case::model_not_found(
            "not_found_error",
            "model: claude-x not found",
            LlmError::ModelNotFound { provider: "anthropic".into(), model: MODEL.into() },
        )]
        #[case::authentication(
            "authentication_error",
            "invalid x-api-key",
            LlmError::AuthFailed { provider: "anthropic".into() },
        )]
        #[case::permission(
            "permission_error",
            "key lacks access",
            LlmError::AuthFailed { provider: "anthropic".into() },
        )]
        fn an_error_event_maps_to_the_typed_error_complete_returns(
            #[case] error_type: &str,
            #[case] message: &str,
            #[case] expected: LlmError,
        ) {
            let (_, frame) = error_frame(error_type, message);

            let err = map_stream_error(
                "anthropic",
                MODEL,
                event_error(frame),
                &crate::events::Redactor::default(),
            );

            assert_eq!(format!("{err:?}"), format!("{expected:?}"));
        }

        #[rstest]
        #[case::anthropic_delta_overrides_start(
            AdapterKind::Anthropic,
            vec![
                json!({"type": "message_start", "message": {"usage": {"input_tokens": 20, "output_tokens": 1, "cache_read_input_tokens": 30}}}),
                json!({"type": "message_delta", "usage": {"output_tokens": 7}}),
            ],
            Some((Some(50), Some(7), Some(30), None)),
        )]
        #[case::nulls_do_not_erase(
            AdapterKind::Anthropic,
            vec![
                json!({"type": "message_start", "message": {"usage": {"input_tokens": 20, "output_tokens": 1, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}}),
                json!({"type": "message_delta", "usage": {"output_tokens": 7, "input_tokens": null, "cache_read_input_tokens": null}}),
            ],
            Some((Some(20), Some(7), Some(0), Some(0))),
        )]
        #[case::openai_nested_details_replaced(
            AdapterKind::OpenAI,
            vec![
                json!({"usage": {"prompt_tokens": 20, "prompt_tokens_details": {"cached_tokens": 5, "cache_write_tokens": 3}}}),
                json!({"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 7, "prompt_tokens_details": {"cached_tokens": 0}}}),
            ],
            Some((Some(20), Some(7), Some(0), None)),
        )]
        #[case::openai_null_usage_chunks_ignored(
            AdapterKind::OpenAI,
            vec![json!({"choices": [{"delta": {"content": "hi"}}], "usage": null})],
            None,
        )]
        #[case::ollama_done_line(
            AdapterKind::Ollama,
            vec![
                json!({"message": {"content": "hi"}, "done": false}),
                json!({"done": true, "prompt_eval_count": 20, "eval_count": 7, "prompt_eval_cached_count": 0}),
            ],
            Some((Some(20), Some(7), Some(0), None)),
        )]
        #[case::no_usage_frames(AdapterKind::Anthropic, vec![json!({"type": "ping"})], None)]
        // Anthropic's prompt total is a sum, so one unreadable part makes it unknown.
        #[case::anthropic_unreadable_cache_read(
            AdapterKind::Anthropic,
            vec![json!({"usage": {"input_tokens": 20, "output_tokens": 7, "cache_read_input_tokens": -1, "cache_creation_input_tokens": 10}})],
            Some((None, Some(7), None, Some(10))),
        )]
        #[case::anthropic_unreadable_count_corrected_later(
            AdapterKind::Anthropic,
            vec![
                json!({"message": {"usage": {"input_tokens": 20, "cache_read_input_tokens": "many"}}}),
                json!({"usage": {"output_tokens": 7, "cache_read_input_tokens": 30}}),
            ],
            Some((Some(50), Some(7), Some(30), None)),
        )]
        #[case::anthropic_sum_too_large(
            AdapterKind::Anthropic,
            vec![json!({"usage": {"input_tokens": u32::MAX, "output_tokens": 7, "cache_read_input_tokens": 1}})],
            Some((None, Some(7), Some(1), None)),
        )]
        #[case::openai_unreadable_count_replaces_a_good_one(
            AdapterKind::OpenAI,
            vec![
                json!({"usage": {"prompt_tokens": 20, "completion_tokens": 1, "total_tokens": 90}}),
                json!({"usage": {"prompt_tokens": 1.5, "completion_tokens": 7, "total_tokens": 4_294_967_396_u64}}),
            ],
            Some((None, Some(7), None, None)),
        )]
        #[case::adapter_without_a_reader(
            AdapterKind::Gemini,
            vec![json!({"usage": {"prompt_tokens": 20, "completion_tokens": 7}})],
            None,
        )]
        fn usage_frames_merge_like_one_raw_body(
            #[case] adapter: AdapterKind,
            #[case] frames: Vec<Value>,
            #[case] expected: Option<ReportedCounts>,
        ) {
            let sink = UsageFrames::new(true);
            let counts = UsageFrames::new(false);
            for frame in &frames {
                sink.record(adapter, frame);
                counts.record(adapter, frame);
                assert_eq!(
                    serde_json::to_value(counts.take_snapshot(adapter)).unwrap(),
                    serde_json::to_value(sink.take_snapshot(adapter)).unwrap(),
                );
            }
            assert!(counts.take_body().is_none());

            let reported = sink
                .take_body()
                .and_then(|body| convert_reported_usage(adapter, &body))
                .as_ref()
                .map(reported_counts);
            assert_eq!(reported, expected);
        }

        /// A total kept from an earlier frame would charge the budget the wrong amount.
        #[rstest]
        #[case::merged_body(true)]
        #[case::counts_only(false)]
        fn an_unreadable_total_falls_back_to_the_parts(#[case] keep_body: bool) {
            let frames = UsageFrames::new(keep_body);
            let total_after = |usage: Value| {
                frames.record(AdapterKind::OpenAI, &json!({ "usage": usage }));
                frames
                    .take_snapshot(AdapterKind::OpenAI)
                    .map(|usage| usage.total_tokens)
            };

            let readable = total_after(
                json!({"prompt_tokens": 20, "completion_tokens": 1, "total_tokens": 90}),
            );
            let unreadable = total_after(
                json!({"prompt_tokens": 1.5, "completion_tokens": 7, "total_tokens": 4_294_967_396_u64}),
            );

            assert_eq!((readable, unreadable), (Some(90), Some(7)));
        }
    }

    /// One attempt or usage callback, in arrival order.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Seen {
        Attempt,
        /// Input, output and total of a usage snapshot.
        Usage(u32, u32, u32),
    }

    /// Logs attempts and usage snapshots in the order they arrive, and text deltas in `deltas`.
    #[derive(Default)]
    struct MeteringObserver {
        seen: std::sync::Mutex<Vec<Seen>>,
        deltas: RecordingObserver,
    }

    impl MeteringObserver {
        fn seen(&self) -> Vec<Seen> {
            self.seen.lock().unwrap().clone()
        }

        /// The last usage snapshot of each attempt, `None` for an attempt that reported none.
        fn last_usage_per_attempt(&self) -> Vec<Option<(u32, u32, u32)>> {
            let seen = self.seen();
            assert_eq!(
                seen.first(),
                Some(&Seen::Attempt),
                "an attempt is announced before anything it reports: {seen:?}"
            );
            let mut attempts = Vec::new();
            for event in seen {
                match event {
                    Seen::Attempt => attempts.push(None),
                    Seen::Usage(input, output, total) => {
                        *attempts.last_mut().unwrap() = Some((input, output, total));
                    },
                }
            }
            attempts
        }
    }

    impl StreamObserver for MeteringObserver {
        fn on_delta(&self, delta: &StreamDelta) {
            self.deltas.on_delta(delta);
        }

        fn on_attempt(&self) {
            self.seen.lock().unwrap().push(Seen::Attempt);
        }

        fn on_usage(&self, usage: &Usage) {
            self.seen.lock().unwrap().push(Seen::Usage(
                usage.input_tokens,
                usage.output_tokens,
                usage.total_tokens,
            ));
        }
    }

    async fn metered_stream(
        server: &MockServer,
        provider: &str,
        model: &str,
    ) -> (Result<LlmResponse, LlmError>, MeteringObserver) {
        let observer = MeteringObserver::default();
        let mut req = provider_request(server, provider, model);
        req.retry = retry_policy::FAST;
        let result = provider_transport(provider).stream(req, &observer).await;
        (result, observer)
    }

    fn overloaded_after_usage() -> String {
        sse(&[
            message_start(json!({"input_tokens": 7, "output_tokens": 3})),
            error_frame("overloaded_error", "Overloaded"),
        ])
    }

    /// Each attempt reports its usage before it fails; the reply's usage is the winner's last
    /// snapshot. `reply` is `None` when the stream fails.
    #[rstest]
    #[case::failed_before_the_retry_starts(
        vec![overloaded_after_usage(), hello_stream()],
        &[Some((7, 3, 10)), Some((4, 2, 6))],
        &["Good", "bye"],
        Some((4, 2, 6)),
    )]
    #[case::failing_after_a_delta(
        vec![partial_then_error_stream("overloaded_error")],
        &[Some((4, 1, 5))],
        &["partial "],
        None,
    )]
    #[tokio::test]
    async fn an_anthropic_attempt_reports_its_usage_even_when_it_fails(
        #[case] bodies: Vec<String>,
        #[case] usage_per_attempt: &[Option<(u32, u32, u32)>],
        #[case] texts: &[&str],
        #[case] reply: Option<(u32, u32, u32)>,
    ) {
        let server = MockServer::start().await;
        for body in bodies {
            mount_stream_at(&server, ANTHROPIC_ROUTE, body, Some(1), 1).await;
        }

        let (result, observer) = metered_stream(&server, "anthropic", MODEL).await;

        assert_eq!(result.is_ok(), reply.is_some(), "{result:?}");
        let reply_usage = result.ok().and_then(|reply| reply.usage);
        let reply_usage =
            reply_usage.map(|usage| (usage.input_tokens, usage.output_tokens, usage.total_tokens));
        assert_eq!(reply_usage, reply);
        assert_eq!(
            observer.last_usage_per_attempt(),
            usage_per_attempt,
            "{:?}",
            observer.seen()
        );
        assert_eq!(observer.deltas.texts(), texts);
        server.verify().await;
    }

    #[tokio::test]
    async fn a_usage_snapshot_without_a_total_synthesizes_it_from_the_split() {
        let server = MockServer::start().await;
        let body = openai_text_stream(
            &["good", "bye"],
            Some(json!({"prompt_tokens": 100, "completion_tokens": 25})),
        );
        mount_stream_at(&server, OPENAI_ROUTE, body, None, 1).await;

        let (result, observer) = metered_stream(&server, "openai", OPENAI_MODEL).await;

        result.expect("the mock streams a full reply");
        assert_eq!(
            observer.last_usage_per_attempt(),
            [Some((100, 25, 125))],
            "{:?}",
            observer.seen()
        );
        assert_eq!(observer.deltas.texts(), ["good", "bye"]);
    }

    mod retry_policy {
        use super::*;
        use crate::pipeline::RetryPolicy;

        pub(super) const FAST: RetryPolicy = RetryPolicy {
            max_attempts: 3,
            base_delay_ms: 1,
            max_delay_ms: 20,
        };

        async fn stream_with_policy(
            server: &MockServer,
            retry: RetryPolicy,
        ) -> (Result<LlmResponse, LlmError>, Vec<String>) {
            stream_with_deadline(server, retry, None).await
        }

        async fn stream_with_deadline(
            server: &MockServer,
            retry: RetryPolicy,
            deadline: Option<std::time::Instant>,
        ) -> (Result<LlmResponse, LlmError>, Vec<String>) {
            let observer = RecordingObserver::default();
            let mut req = request(server);
            req.retry = retry;
            req.deadline = deadline;
            let result = transport().stream(req, &observer).await;
            (result, observer.texts())
        }

        pub(super) async fn mount_reply(
            server: &MockServer,
            reply: ResponseTemplate,
            limit: Option<u64>,
        ) {
            let mut mock = Mock::given(method("POST"))
                .and(path(ANTHROPIC_ROUTE))
                .respond_with(reply);
            if let Some(limit) = limit {
                mock = mock.up_to_n_times(limit);
            }
            mock.mount(server).await;
        }

        fn error_reply(status: u16, error_type: &str) -> ResponseTemplate {
            ResponseTemplate::new(status).set_body_json(
                json!({"type": "error", "error": {"type": error_type, "message": "try later"}}),
            )
        }

        pub(super) async fn requests(server: &MockServer) -> usize {
            server.received_requests().await.unwrap().len()
        }

        #[rstest]
        #[case::overloaded_529(529, "overloaded_error")]
        #[case::conflict_409(409, "invalid_request_error")]
        #[tokio::test]
        async fn stream_retry_after_a_transient_status_succeeds_on_the_second_request(
            #[case] status: u16,
            #[case] error_type: &str,
        ) {
            let server = MockServer::start().await;
            mount_reply(&server, error_reply(status, error_type), Some(1)).await;
            mount_reply(&server, sse_reply(hello_stream()), None).await;

            let (result, texts) = stream_with_policy(&server, FAST).await;

            let response =
                result.unwrap_or_else(|err| panic!("a {status} must be retried: {err:?}"));
            assert_eq!(response.content, "Goodbye");
            assert_eq!(texts, ["Good", "bye"]);
            assert_eq!(requests(&server).await, 2);
        }

        #[tokio::test]
        async fn stream_retry_is_skipped_when_x_should_retry_is_false() {
            let server = MockServer::start().await;
            let reply = error_reply(500, "api_error").insert_header("x-should-retry", "false");
            mount_reply(&server, reply, None).await;

            let (result, texts) = stream_with_policy(&server, FAST).await;

            let err = result.expect_err("the provider said not to retry");
            assert!(
                matches!(err, LlmError::ApiError { status: 500, .. }),
                "{err:?}"
            );
            assert!(texts.is_empty(), "{texts:?}");
            assert_eq!(requests(&server).await, 1);
        }

        #[tokio::test]
        async fn stream_retry_after_header_delays_the_next_attempt() {
            let server = MockServer::start().await;
            let reply = error_reply(503, "api_error").insert_header("retry-after", "1");
            mount_reply(&server, reply, Some(1)).await;
            mount_reply(&server, sse_reply(hello_stream()), None).await;
            let policy = RetryPolicy {
                max_delay_ms: 5_000,
                ..FAST
            };

            let started = std::time::Instant::now();
            let (result, _) = stream_with_policy(&server, policy).await;

            assert_eq!(result.expect("the retry streams").content, "Goodbye");
            assert_eq!(requests(&server).await, 2);
            assert!(
                started.elapsed() >= std::time::Duration::from_secs(1),
                "retry-after was not honored: {:?}",
                started.elapsed()
            );
        }

        #[tokio::test]
        async fn stream_retry_max_attempts_one_sends_a_single_request() {
            let server = MockServer::start().await;
            mount_reply(&server, error_reply(529, "overloaded_error"), None).await;
            let policy = RetryPolicy {
                max_attempts: 1,
                ..FAST
            };

            let (result, _) = stream_with_policy(&server, policy).await;

            result.expect_err("the only attempt fails");
            assert_eq!(requests(&server).await, 1);
        }

        fn spend_limit_body() -> Value {
            json!({"type": "error", "error": {
                "type": "rate_limit_error",
                "message": "You have reached your specified workspace API usage limits.",
                "error_code": "enforced_spend_limit_reached",
            }})
        }

        // An in-band event has no headers, so its body alone must name the spend limit.
        #[rstest]
        #[case::http_429(ResponseTemplate::new(429).set_body_json(spend_limit_body()))]
        #[case::in_band_error_event(sse_reply(sse(&[
            message_start(json!({"input_tokens": 4, "output_tokens": 1})),
            ("error", spend_limit_body()),
        ])))]
        #[tokio::test]
        async fn stream_retry_is_skipped_and_a_spend_limit_429_is_an_api_error(
            #[case] reply: ResponseTemplate,
        ) {
            let server = MockServer::start().await;
            mount_reply(&server, reply, None).await;

            let (result, texts) = stream_with_policy(&server, FAST).await;

            let err = result.expect_err("a spend limit does not lift on retry");
            assert!(
                matches!(&err, LlmError::ApiError { status: 429, body: got, .. }
                    if got.contains("enforced_spend_limit_reached")),
                "{err:?}"
            );
            assert!(texts.is_empty(), "{texts:?}");
            assert_eq!(requests(&server).await, 1);
        }

        #[rstest]
        #[case::http_429(error_reply(429, "rate_limit_error"))]
        #[case::in_band_error_event(sse_reply(sse(&[
            message_start(json!({"input_tokens": 4, "output_tokens": 1})),
            error_frame("rate_limit_error", "slow down"),
        ])))]
        #[tokio::test]
        async fn stream_retry_exhausted_on_an_ordinary_429_stays_rate_limited(
            #[case] reply: ResponseTemplate,
        ) {
            let server = MockServer::start().await;
            mount_reply(&server, reply, None).await;

            let (result, texts) = stream_with_policy(&server, FAST).await;

            let err = result.expect_err("every attempt is rate-limited");
            assert!(
                matches!(&err, LlmError::RateLimited { provider } if provider == "anthropic"),
                "{err:?}"
            );
            assert!(texts.is_empty(), "{texts:?}");
            assert_eq!(requests(&server).await, 3);
        }

        fn is_unavailable(err: &LlmError) -> bool {
            matches!(err, LlmError::ApiError { status: 503, .. })
        }

        fn is_rate_limited(err: &LlmError) -> bool {
            matches!(err, LlmError::RateLimited { .. })
        }

        // max_delay_ms admits the 60 s wait, so only the 1 s deadline can refuse it.
        #[rstest]
        #[case::unavailable_503(error_reply(503, "api_error"), is_unavailable)]
        #[case::rate_limited_429(error_reply(429, "rate_limit_error"), is_rate_limited)]
        #[tokio::test]
        async fn stream_retry_wait_past_the_deadline_returns_the_provider_error_at_once(
            #[case] reply: ResponseTemplate,
            #[case] expected: fn(&LlmError) -> bool,
        ) {
            let server = MockServer::start().await;
            mount_reply(&server, reply.insert_header("retry-after", "60"), Some(1)).await;
            mount_reply(&server, sse_reply(hello_stream()), None).await;
            let policy = RetryPolicy {
                max_delay_ms: 120_000,
                ..FAST
            };
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);

            let started = std::time::Instant::now();
            let call = stream_with_deadline(&server, policy, Some(deadline));
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), call).await;

            let (result, texts) = outcome.expect("a wait beyond the deadline must not be slept");
            let err = result.expect_err("the retry that would stream lies past the deadline");
            assert!(expected(&err), "{err:?}");
            assert!(texts.is_empty(), "{texts:?}");
            assert!(
                started.elapsed() < std::time::Duration::from_millis(500),
                "{:?}",
                started.elapsed()
            );
            assert_eq!(requests(&server).await, 1);
        }

        #[tokio::test]
        async fn stream_retry_within_a_distant_deadline_still_streams_the_answer() {
            let server = MockServer::start().await;
            mount_reply(&server, error_reply(503, "api_error"), Some(1)).await;
            mount_reply(&server, sse_reply(hello_stream()), None).await;
            let deadline = std::time::Instant::now() + std::time::Duration::from_mins(1);

            let (result, texts) = stream_with_deadline(&server, FAST, Some(deadline)).await;

            assert_eq!(
                result
                    .expect("a 20 ms backoff fits a 60 s deadline")
                    .content,
                "Goodbye"
            );
            assert_eq!(texts, ["Good", "bye"]);
            assert_eq!(requests(&server).await, 2);
        }
    }

    mod without_top_level_marker {
        use super::*;
        use crate::llm::GenAiTransportOptions;

        #[tokio::test]
        async fn stream_without_top_level_cache_marker_keeps_the_explicit_breakpoints() {
            let server = MockServer::start().await;
            mount_stream(&server, hello_stream(), 1).await;
            let secrets =
                BTreeMap::from([("ANTHROPIC_API_KEY".to_string(), "loopback-key".to_string())]);
            let options = GenAiTransportOptions {
                top_level_cache_marker: false,
                ..GenAiTransportOptions::default()
            };
            let transport =
                GenAiTransport::from_providers_with_options(["anthropic"], &secrets, options)
                    .unwrap();
            let mut req = request(&server);
            cached_agent(&mut req);

            transport
                .stream(req, &RecordingObserver::default())
                .await
                .expect("the mock streams a full message");

            let body = body_without_stream(&completion_request(&server).await);
            let expected = json!({"type": "ephemeral"});
            assert_eq!(
                body.pointer("/system/0/cache_control"),
                Some(&expected),
                "{body}"
            );
            assert_eq!(
                body.pointer("/tools/1/cache_control"),
                Some(&expected),
                "{body}"
            );
            assert!(body.get("cache_control").is_none(), "{body}");
        }
    }

    mod idle_timeout {
        use std::collections::VecDeque;
        use std::future::Future;
        use std::io::{BufRead, BufReader, Read, Write as _};
        use std::net::{TcpListener, TcpStream};
        use std::pin::Pin;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::task::{Context, Poll};
        use std::thread;
        use std::time::{Duration, Instant};

        use futures_core::Stream;
        use genai::ModelIden;
        use genai::adapter::AdapterKind;
        use genai::chat::{ChatStreamEvent, StreamChunk, StreamEnd};
        use tokio::time::Sleep;

        use super::super::{
            LLM_STREAM_IDLE_TIMEOUT, StreamTimeouts, exec_chat_stream_with_timeouts, read_stream,
        };
        use super::retry_policy::{FAST, mount_reply, requests};
        use super::*;

        // Real clock at ms scale: GAP is at most 1/4 of SHORT, MID sits 200ms from both bounds.
        const GAP: Duration = Duration::from_millis(50);
        const SHORT: Duration = Duration::from_millis(200);
        const MID: Duration = Duration::from_millis(400);
        const LONG: Duration = Duration::from_millis(600);
        const STALL: Duration = Duration::from_millis(1200);
        // Production shape: reasoning models may think long before the first event.
        const TIMEOUTS: StreamTimeouts = StreamTimeouts {
            first_event: LONG,
            idle: SHORT,
        };
        const MIRRORED: StreamTimeouts = StreamTimeouts {
            first_event: SHORT,
            idle: LONG,
        };
        // Loose enough that connect and parse on a loaded runner never trip it.
        const GENEROUS: StreamTimeouts = StreamTimeouts {
            first_event: Duration::from_secs(5),
            idle: Duration::from_secs(5),
        };
        // Spaced GAP apart, this many deltas span over 3x the longest bound.
        const LONG_REPLY_DELTAS: usize = 40;

        type Paced = Vec<(Duration, ChatStreamEvent)>;

        /// Yields each queued event after its gap, then ends; the gap timer lives in the struct.
        struct PacedStream {
            events: VecDeque<(Duration, ChatStreamEvent)>,
            sleep: Option<Pin<Box<Sleep>>>,
        }

        impl Stream for PacedStream {
            type Item = Result<ChatStreamEvent, genai::Error>;

            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                let this = self.get_mut();
                let Some(&(gap, _)) = this.events.front() else {
                    return Poll::Ready(None);
                };
                let sleep = this
                    .sleep
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(gap)));
                if sleep.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                this.sleep = None;
                Poll::Ready(this.events.pop_front().map(|(_, event)| Ok(event)))
            }
        }

        fn text(content: &str) -> ChatStreamEvent {
            ChatStreamEvent::Chunk(StreamChunk {
                content: content.into(),
            })
        }

        fn reasoning(content: &str) -> ChatStreamEvent {
            ChatStreamEvent::ReasoningChunk(StreamChunk {
                content: content.into(),
            })
        }

        fn end() -> ChatStreamEvent {
            ChatStreamEvent::End(StreamEnd::default())
        }

        fn deltas(count: usize) -> Vec<String> {
            (0..count).map(|i| format!("d{i}")).collect()
        }

        fn long_text_stream(count: usize) -> Paced {
            let mut events = vec![(GAP, ChatStreamEvent::Start)];
            events.extend(deltas(count).iter().map(|d| (GAP, text(d))));
            events.push((GAP, end()));
            events
        }

        /// Text deltas framed by `filler` events, so only the filler keeps the stream alive.
        fn filler_stream(filler: fn() -> ChatStreamEvent) -> Paced {
            let mut events = vec![(GAP, text("before"))];
            events.extend((0..20).map(|_| (GAP, filler())));
            events.push((GAP, text("after")));
            events.push((GAP, end()));
            events
        }

        fn slow_start() -> Paced {
            vec![(MID, text("a")), (GAP, text("b")), (GAP, end())]
        }

        fn slow_gap() -> Paced {
            vec![(GAP, text("a")), (MID, text("b")), (GAP, end())]
        }

        // genai yields Start on its first poll, before the reply head, so it cannot end the
        // first-event wait.
        fn start_then_slow_text() -> Paced {
            let mut events = vec![(Duration::ZERO, ChatStreamEvent::Start)];
            events.extend(slow_start());
            events
        }

        struct Outcome {
            result: Result<Result<StreamEnd, genai::Error>, LlmError>,
            texts: Vec<String>,
            forwarded: bool,
            elapsed: Duration,
        }

        async fn drive_paced(timeouts: StreamTimeouts, events: Paced) -> Outcome {
            let mut stream = PacedStream {
                events: events.into(),
                sleep: None,
            };
            let observer = RecordingObserver::default();
            let mut forwarded = false;
            let model_iden = ModelIden::new(AdapterKind::Anthropic, "m");
            let started = Instant::now();
            let result = read_stream(
                &mut stream,
                timeouts,
                &observer,
                &mut forwarded,
                &model_iden,
            )
            .await;
            Outcome {
                result,
                texts: observer.texts(),
                forwarded,
                elapsed: started.elapsed(),
            }
        }

        fn timeout_message(err: &LlmError) -> String {
            let LlmError::Transport(source) = err else {
                panic!("expected Transport, got {err:?}");
            };
            let io = source
                .downcast_ref::<std::io::Error>()
                .expect("the timeout is an io error");
            assert_eq!(io.kind(), std::io::ErrorKind::TimedOut);
            io.to_string()
        }

        fn assert_idle_timeout(err: &LlmError) {
            let message = timeout_message(err);
            assert!(message.contains("no stream event within"), "{message}");
        }

        // The idle message names a gap between events, so a first-event miss must not use it.
        fn assert_first_event_timeout(err: &LlmError) {
            let message = timeout_message(err);
            assert!(message.contains("within"), "{message}");
            assert!(!message.contains("no stream event"), "{message}");
        }

        #[derive(Debug)]
        enum Expect {
            Finishes(&'static [&'static str]),
            FirstEventMissed,
            IdleMissed(&'static [&'static str]),
        }

        #[test]
        fn stream_idle_defaults_are_five_minutes() {
            assert_eq!(LLM_STREAM_IDLE_TIMEOUT, Duration::from_mins(5));
            assert_eq!(StreamTimeouts::DEFAULT.first_event, Duration::from_mins(5));
            assert_eq!(StreamTimeouts::DEFAULT.idle, Duration::from_mins(5));
        }

        // Only silence between events may cut a stream, however long the whole reply runs.
        #[tokio::test]
        async fn stream_idle_long_healthy_stream_outlives_both_bounds() {
            let outcome = drive_paced(TIMEOUTS, long_text_stream(LONG_REPLY_DELTAS)).await;

            let inner = outcome.result.expect("no wait was missed");
            inner.expect("the stream ended with End");
            assert_eq!(outcome.texts, deltas(LONG_REPLY_DELTAS));
            assert!(outcome.forwarded);
            assert!(outcome.elapsed > LONG * 3, "{:?}", outcome.elapsed);
        }

        #[rstest]
        #[case::slow_start_within_first_event(TIMEOUTS, slow_start(), Expect::Finishes(&["a", "b"]))]
        #[case::slow_start_past_short_first_event(MIRRORED, slow_start(), Expect::FirstEventMissed)]
        #[case::slow_gap_within_long_idle(MIRRORED, slow_gap(), Expect::Finishes(&["a", "b"]))]
        #[case::slow_gap_past_short_idle(TIMEOUTS, slow_gap(), Expect::IdleMissed(&["a"]))]
        #[case::start_keeps_first_event_bound(TIMEOUTS, start_then_slow_text(), Expect::Finishes(&["a", "b"]))]
        #[tokio::test]
        async fn stream_idle_each_wait_uses_its_own_bound(
            #[case] timeouts: StreamTimeouts,
            #[case] events: Paced,
            #[case] expect: Expect,
        ) {
            let outcome = drive_paced(timeouts, events).await;

            match expect {
                Expect::Finishes(texts) => {
                    let inner = outcome.result.expect("no wait was missed");
                    inner.expect("the stream ended with End");
                    assert_eq!(outcome.texts, texts);
                },
                Expect::FirstEventMissed => {
                    assert_first_event_timeout(&outcome.result.expect_err("first event late"));
                    assert!(outcome.texts.is_empty());
                },
                Expect::IdleMissed(texts) => {
                    assert_idle_timeout(&outcome.result.expect_err("the idle gap is missed"));
                    assert_eq!(outcome.texts, texts);
                },
            }
            assert_eq!(outcome.forwarded, !outcome.texts.is_empty());
        }

        #[rstest]
        #[case::heartbeat(|| ChatStreamEvent::Heartbeat)]
        #[case::reasoning(|| reasoning("thinking"))]
        #[case::empty_text(|| text(""))]
        #[tokio::test]
        async fn stream_idle_wait_is_reset_by_any_event(#[case] filler: fn() -> ChatStreamEvent) {
            let outcome = drive_paced(TIMEOUTS, filler_stream(filler)).await;

            let inner = outcome.result.expect("every event counts as activity");
            inner.expect("the stream ended with End");
            assert_eq!(outcome.texts, ["before", "after"]);
            assert!(outcome.elapsed > LONG, "{:?}", outcome.elapsed);
        }

        #[rstest]
        #[case::start_late(ChatStreamEvent::Start)]
        #[case::text_late(text("late"))]
        #[tokio::test]
        async fn stream_idle_first_event_past_its_bound_times_out(#[case] first: ChatStreamEvent) {
            let outcome = drive_paced(TIMEOUTS, vec![(STALL, first), (GAP, end())]).await;

            assert_first_event_timeout(&outcome.result.expect_err("the first event is too late"));
            assert!(outcome.texts.is_empty());
            assert!(!outcome.forwarded);
        }

        #[tokio::test]
        async fn stream_idle_stream_ending_without_end_event_is_an_inner_error() {
            let events = vec![(GAP, ChatStreamEvent::Start), (GAP, text("cut"))];
            let outcome = drive_paced(TIMEOUTS, events).await;

            let inner = outcome.result.expect("no wait was missed");
            assert!(
                matches!(inner, Err(genai::Error::NoChatResponse { .. })),
                "{inner:?}"
            );
            assert_eq!(outcome.texts, ["cut"]);
        }

        /// Drives `req` the way `GenAiTransport::stream` does, with injected bounds.
        async fn exec_with(
            mut req: LlmRequest,
            timeouts: StreamTimeouts,
        ) -> (Result<LlmResponse, LlmError>, Vec<String>) {
            req.retry = FAST;
            let t = transport();
            let client = t.client_for(&req).expect("anthropic is registered");
            let options = t.chat_options(&client, &req, None).await;
            let observer = RecordingObserver::default();
            let result = exec_chat_stream_with_timeouts(
                &client,
                &req,
                options,
                &observer,
                &t.redactor,
                timeouts,
            )
            .await;
            (result, observer.texts())
        }

        #[tokio::test]
        async fn stream_idle_first_byte_within_first_event_bound_is_accepted() {
            let server = MockServer::start().await;
            mount_reply(&server, sse_reply(hello_stream()).set_delay(MID), None).await;

            let (result, texts) = exec_with(request(&server), TIMEOUTS).await;

            assert_eq!(
                result.expect("the first byte is in time").content,
                "Goodbye"
            );
            assert_eq!(texts, ["Good", "bye"]);
            assert_eq!(requests(&server).await, 1);
        }

        #[tokio::test]
        async fn stream_idle_slow_first_byte_fails_one_attempt_without_retry() {
            let server = MockServer::start().await;
            mount_reply(&server, sse_reply(hello_stream()).set_delay(STALL), None).await;

            let (result, texts) = exec_with(request(&server), TIMEOUTS).await;

            assert_first_event_timeout(&result.expect_err("the first byte is too late"));
            assert!(texts.is_empty());
            assert_eq!(requests(&server).await, 1);
        }

        #[tokio::test]
        async fn stream_idle_quick_reply_passes_injected_bounds_end_to_end() {
            let server = MockServer::start().await;
            mount_stream(&server, hello_stream(), 1).await;

            let (result, texts) = exec_with(request(&server), GENEROUS).await;

            assert_eq!(result.expect("the reply is quick").content, "Goodbye");
            assert_eq!(texts, ["Good", "bye"]);
        }

        /// An Anthropic SSE frame and the pause before it is written.
        type Frame = (Duration, (&'static str, Value));

        /// Loopback HTTP/1.1 server that paces SSE frames, which wiremock's fixed bodies cannot.
        struct PacedServer {
            port: u16,
            connections: Arc<AtomicUsize>,
            stop: Arc<AtomicBool>,
        }

        impl PacedServer {
            fn start(frames: Vec<Frame>) -> Self {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                // Polled so the accept thread can see `stop` and exit with the test.
                listener.set_nonblocking(true).unwrap();
                let port = listener.local_addr().unwrap().port();
                let connections = Arc::new(AtomicUsize::new(0));
                let stop = Arc::new(AtomicBool::new(false));
                let (count, stopped) = (Arc::clone(&connections), Arc::clone(&stop));
                thread::spawn(move || {
                    while !stopped.load(Ordering::SeqCst) {
                        let Ok((conn, _)) = listener.accept() else {
                            thread::sleep(Duration::from_millis(5));
                            continue;
                        };
                        count.fetch_add(1, Ordering::SeqCst);
                        let frames = frames.clone();
                        thread::spawn(move || serve_paced(conn, &frames));
                    }
                });
                Self {
                    port,
                    connections,
                    stop,
                }
            }

            fn request(&self) -> LlmRequest {
                let mut request = LlmRequest::from_prompt("anthropic", MODEL, "hi");
                request.endpoint = Some(Arc::new(EndpointOverride {
                    base_url: Some(format!("http://127.0.0.1:{}/v1", self.port)),
                    headers: BTreeMap::new(),
                }));
                request
            }

            fn connections(&self) -> usize {
                self.connections.load(Ordering::SeqCst)
            }
        }

        impl Drop for PacedServer {
            fn drop(&mut self) {
                self.stop.store(true, Ordering::SeqCst);
            }
        }

        fn serve_paced(conn: TcpStream, frames: &[Frame]) {
            // An error means the client hung up, as a timed-out attempt does; the script just ends.
            write_paced(conn, frames).ok();
        }

        fn write_paced(mut conn: TcpStream, frames: &[Frame]) -> std::io::Result<()> {
            conn.set_nonblocking(false)?;
            // Draining the body first keeps the final close a FIN, not a reset that drops frames.
            consume_request(&conn)?;
            conn.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
            )?;
            conn.flush()?;
            for (pause, frame) in frames {
                thread::sleep(*pause);
                conn.write_all(sse(std::slice::from_ref(frame)).as_bytes())?;
                conn.flush()?;
            }
            Ok(())
        }

        fn consume_request(conn: &TcpStream) -> std::io::Result<()> {
            let mut reader = BufReader::new(conn);
            let mut length = 0;
            let mut line = String::new();
            while reader.read_line(&mut line)? > 0 && !line.trim_end().is_empty() {
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
                line.clear();
            }
            reader.read_exact(&mut vec![0; length])
        }

        /// One text block of `deltas` after a ping (a Heartbeat, so later silence is idle).
        /// genai yields nothing for the other frames, so they carry no pause of their own.
        fn paced_reply(deltas: &[(Duration, &str)]) -> Vec<Frame> {
            let usage = json!({"input_tokens": 4, "output_tokens": 1});
            let mut frames = vec![
                (GAP, message_start(usage)),
                (Duration::ZERO, ("ping", json!({"type": "ping"}))),
                (
                    Duration::ZERO,
                    block_start(0, json!({"type": "text", "text": ""})),
                ),
            ];
            frames.extend(deltas.iter().map(|&(pause, delta)| {
                let delta = json!({"type": "text_delta", "text": delta});
                (pause, block_delta(0, delta))
            }));
            frames.push((GAP, block_stop(0)));
            let tail = message_end("end_turn", json!({"output_tokens": 2}));
            frames.extend(tail.into_iter().map(|frame| (Duration::ZERO, frame)));
            frames
        }

        // The bug at transport level: a reply streaming past every bound must arrive whole.
        #[tokio::test]
        async fn stream_idle_long_healthy_sse_reply_arrives_whole() {
            let names = deltas(LONG_REPLY_DELTAS);
            let paced: Vec<_> = names.iter().map(|name| (GAP, name.as_str())).collect();
            let server = PacedServer::start(paced_reply(&paced));
            let started = Instant::now();

            let (result, texts) = exec_with(server.request(), TIMEOUTS).await;

            let reply = result.expect("a stream that keeps talking is never cut");
            assert_eq!(reply.content, names.concat());
            assert_eq!(texts, names);
            assert!(started.elapsed() > LONG * 3, "{:?}", started.elapsed());
            assert_eq!(server.connections(), 1);
        }

        #[rstest]
        #[case::after_a_forwarded_delta(&[(GAP, "one"), (STALL, "two")], &["one"])]
        #[case::before_any_delta(&[(STALL, "late")], &[])]
        #[tokio::test]
        async fn stream_idle_sse_stall_fails_one_attempt_without_retry(
            #[case] paced: &[(Duration, &str)],
            #[case] delivered: &[&str],
        ) {
            let server = PacedServer::start(paced_reply(paced));

            let (result, texts) = exec_with(server.request(), TIMEOUTS).await;

            assert_idle_timeout(&result.expect_err("the stall outlasts the idle bound"));
            assert_eq!(texts, delivered);
            assert_eq!(server.connections(), 1);
        }

        /// A reply that stalls after its `message_delta` usage frame, before `message_stop`.
        /// genai yields no event for either frame, so the usage lands in a pending poll.
        fn stall_after_the_final_usage() -> Vec<Frame> {
            let mut frames = paced_reply(&[(GAP, "one")]);
            frames.last_mut().expect("message_stop ends the reply").0 = STALL;
            frames
        }

        #[rstest]
        #[case::after_a_delta(paced_reply(&[(GAP, "one"), (STALL, "two")]), (4, 1, 5))]
        #[case::after_a_usage_only_frame(stall_after_the_final_usage(), (4, 2, 6))]
        #[tokio::test]
        async fn stream_idle_stall_after_a_usage_frame_reports_that_usage(
            #[case] frames: Vec<Frame>,
            #[case] last_usage: (u32, u32, u32),
        ) {
            let server = PacedServer::start(frames);
            let mut req = server.request();
            req.retry = FAST;
            let t = transport();
            let client = t.client_for(&req).expect("anthropic is registered");
            let options = t.chat_options(&client, &req, None).await;
            let observer = MeteringObserver::default();

            let result = exec_chat_stream_with_timeouts(
                &client,
                &req,
                options,
                &observer,
                &t.redactor,
                TIMEOUTS,
            )
            .await;

            assert_idle_timeout(&result.expect_err("the stall outlasts the idle bound"));
            assert_eq!(
                observer.last_usage_per_attempt(),
                [Some(last_usage)],
                "{:?}",
                observer.seen()
            );
            assert_eq!(observer.deltas.texts(), ["one"]);
        }
    }

    // genai turns any non-2xx stream reply into `HttpError` before its SSE check, so a non-SSE
    // reply with an error status is built directly, bare and boxed as genai yields it.
    mod non_sse_status_tests {
        use genai::ModelIden;
        use genai::adapter::AdapterKind;

        use super::super::{is_transient, map_stream_error};
        use super::retry_policy::{FAST, requests};
        use super::*;
        use crate::events::Redactor;
        use crate::llm::genai::test_support::{
            is_auth_failed, is_model_not_found, is_rate_limited, is_spend_limit, is_unavailable,
            is_unprocessable, openai_error, spend_limit,
        };

        const KEY: &str = "sentinel-7c1e2a94-5b3d-4f60-8e21-d9a0b4c6f817";
        const API_ERROR_BODY_CAP: usize = 512;
        /// genai cuts a non-SSE body at 4 KiB and ends it with this marker.
        const GENAI_CUT_AT: usize = 4096;
        const GENAI_CUT_MARKER: &str = "\n[truncated]";
        // The redactor's own floor for derived patterns: a shorter run is too common to call a leak.
        const SECRET_FRAGMENT_BYTES: usize = 8;

        fn not_sse(status: u16, body: &str) -> genai::Error {
            genai::Error::StreamResponseNotSse {
                status: reqwest::StatusCode::from_u16(status).unwrap(),
                content_type: "application/json".into(),
                body: body.into(),
            }
        }

        fn boxed(err: genai::Error) -> genai::Error {
            genai::Error::WebStream {
                model_iden: ModelIden::new(AdapterKind::OpenAI, OPENAI_MODEL),
                cause: "stream response is not server-sent events".into(),
                error: Box::new(err),
            }
        }

        fn shaped(status: u16, body: &str, wrapped: bool) -> genai::Error {
            let err = not_sse(status, body);
            if wrapped { boxed(err) } else { err }
        }

        #[rstest]
        #[case::unavailable_503(503, openai_error("try later"), true)]
        #[case::rate_limited_429(429, openai_error("slow down"), true)]
        #[case::spend_limit_429(429, spend_limit(), false)]
        fn non_sse_reply_is_classified_transient_like_the_same_http_status(
            #[case] status: u16,
            #[case] body: Value,
            #[case] transient: bool,
            #[values(false, true)] wrapped: bool,
        ) {
            let err = shaped(status, &body.to_string(), wrapped);

            assert_eq!(is_transient(&err), transient);
        }

        // By hand: genai maps non-2xx to `HttpError` first, so wiremock can't send a non-SSE error.
        #[rstest]
        #[case::unavailable_503(503, openai_error("try later"), is_unavailable, false)]
        #[case::unavailable_503_boxed(503, openai_error("try later"), is_unavailable, true)]
        #[case::unauthorized_401_boxed(401, openai_error("bad key"), is_auth_failed, true)]
        #[case::forbidden_403_boxed(403, openai_error("no access"), is_auth_failed, true)]
        #[case::rate_limited_429_boxed(429, openai_error("slow down"), is_rate_limited, true)]
        #[case::spend_limit_429_boxed(429, spend_limit(), is_spend_limit, true)]
        #[case::unprocessable_422_boxed(422, openai_error("bad field"), is_unprocessable, true)]
        #[case::model_not_found_404_boxed(
            404,
            openai_error("The model `gpt-5` does not exist"),
            is_model_not_found,
            true
        )]
        fn non_sse_reply_with_an_error_status_maps_like_complete(
            #[case] status: u16,
            #[case] body: Value,
            #[case] expected: fn(&LlmError) -> bool,
            #[case] wrapped: bool,
        ) {
            let err = shaped(status, &body.to_string(), wrapped);

            let mapped = map_stream_error("openai", OPENAI_MODEL, err, &Redactor::default());

            assert!(expected(&mapped), "{mapped:?}");
        }

        /// A body as genai cut it: the key spans byte 512, so a cap taken before
        /// redaction would leave the key's head in the excerpt.
        fn cut_body_with_a_key_across_the_cap() -> String {
            let start = API_ERROR_BODY_CAP - KEY.len() / 2;
            let mut body = String::from(r#"{"error":{"message":""#);
            body.push_str(&"x".repeat(start - body.len()));
            body.push_str(KEY);
            body.push_str(&"y".repeat(GENAI_CUT_AT - body.len()));
            body.push_str(GENAI_CUT_MARKER);
            body
        }

        #[test]
        fn non_sse_error_body_is_redacted_before_the_cap_and_drops_the_cut_marker() {
            let redactor = Redactor::new(&BTreeMap::from([(
                "OPENAI_API_KEY".to_string(),
                KEY.to_string(),
            )]));
            let err = not_sse(400, &cut_body_with_a_key_across_the_cap());

            let mapped = map_stream_error("openai", OPENAI_MODEL, err, &redactor);

            let LlmError::ApiError { status, body, .. } = &mapped else {
                panic!("expected ApiError, got {mapped:?}");
            };
            assert_eq!(*status, 400);
            assert!(!body.contains(GENAI_CUT_MARKER), "{body}");
            let text = format!("{mapped} {mapped:?}");
            for fragment in KEY.as_bytes().windows(SECRET_FRAGMENT_BYTES) {
                let fragment = std::str::from_utf8(fragment).unwrap();
                assert!(!text.contains(fragment), "`{fragment}` survived in {text}");
            }
        }

        fn json_reply(status: u16, body: &Value) -> ResponseTemplate {
            ResponseTemplate::new(status).set_body_raw(body.to_string(), "application/json")
        }

        async fn openai_stream(
            server: &MockServer,
        ) -> (Result<LlmResponse, LlmError>, Vec<String>) {
            let mut req = provider_request(server, "openai", OPENAI_MODEL);
            req.retry = FAST;
            let observer = RecordingObserver::default();
            let result = provider_transport("openai").stream(req, &observer).await;
            (result, observer.texts())
        }

        // A real JSON reply (not SSE) with an error status classifies as `complete` does.
        #[rstest]
        #[case::unauthorized_401(json_reply(401, &openai_error("bad key")), is_auth_failed, 1)]
        #[case::forbidden_403(json_reply(403, &openai_error("no access")), is_auth_failed, 1)]
        #[case::model_not_found_404(
            json_reply(404, &openai_error("The model `gpt-5` does not exist")),
            is_model_not_found,
            1
        )]
        #[case::unprocessable_422(json_reply(422, &openai_error("bad field")), is_unprocessable, 1)]
        #[case::rate_limited_429(json_reply(429, &openai_error("slow down")), is_rate_limited, 3)]
        #[case::spend_limit_429(json_reply(429, &spend_limit()), is_spend_limit, 1)]
        #[tokio::test]
        async fn non_sse_error_status_classifies_and_retries_like_complete(
            #[case] reply: ResponseTemplate,
            #[case] expected: fn(&LlmError) -> bool,
            #[case] attempts: usize,
        ) {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(OPENAI_ROUTE))
                .respond_with(reply)
                .mount(&server)
                .await;

            let (result, texts) = openai_stream(&server).await;

            let err = result.expect_err("every attempt fails");
            assert!(expected(&err), "{err:?}");
            assert_eq!(requests(&server).await, attempts);
            assert!(texts.is_empty());
        }

        #[rstest]
        #[case::unavailable_503(503)]
        #[case::bad_gateway_502(502)]
        #[case::too_many_requests_429(429)]
        #[tokio::test]
        async fn transient_non_sse_reply_is_retried_into_the_stream(#[case] status: u16) {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(OPENAI_ROUTE))
                .respond_with(json_reply(status, &openai_error("try later")))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path(OPENAI_ROUTE))
                .respond_with(sse_reply(openai_text_stream(&["hello"], None)))
                .mount(&server)
                .await;

            let (result, texts) = openai_stream(&server).await;

            let response =
                result.unwrap_or_else(|err| panic!("a {status} must be retried: {err:?}"));
            assert_eq!(response.content, "hello");
            assert_eq!(texts, ["hello"]);
            assert_eq!(requests(&server).await, 2);
        }

        #[tokio::test]
        async fn non_sse_success_reply_stays_a_transport_error_without_retry() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(OPENAI_ROUTE))
                .respond_with(json_reply(200, &openai_error("not a stream")))
                .mount(&server)
                .await;

            let (result, _) = openai_stream(&server).await;

            let err = result.expect_err("a JSON body is not an event stream");
            assert!(matches!(err, LlmError::Transport(_)), "{err:?}");
            assert_eq!(requests(&server).await, 1);
        }
    }

    mod statusless_error_event_tests {
        use super::super::MAX_REJECTED_EXCERPT_BYTES;
        use super::retry_policy::{FAST, requests};
        use super::*;
        use crate::llm::genai::test_support::LOOPBACK_KEY;

        /// A message that echoes the key and runs well past any excerpt cap.
        fn long_echo() -> String {
            format!("echoed {LOOPBACK_KEY} {}", "z".repeat(2000))
        }

        fn anthropic_statusless_stream() -> String {
            sse(&[
                message_start(json!({"input_tokens": 4, "output_tokens": 1})),
                error_frame("mystery_error", &long_echo()),
            ])
        }

        fn openai_statusless_stream() -> String {
            openai_sse(&[json!({"error": {"type": "mystery_error", "message": long_echo()}})])
        }

        #[rstest]
        #[case::anthropic("anthropic", MODEL, ANTHROPIC_ROUTE, anthropic_statusless_stream())]
        #[case::openai("openai", OPENAI_MODEL, OPENAI_ROUTE, openai_statusless_stream())]
        #[tokio::test]
        async fn statusless_error_event_is_rejected_without_a_fake_http_200(
            #[case] provider: &str,
            #[case] model: &str,
            #[case] route: &str,
            #[case] body: String,
        ) {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(route))
                .respond_with(sse_reply(body))
                .mount(&server)
                .await;
            let mut req = provider_request(&server, provider, model);
            req.retry = FAST;
            let observer = RecordingObserver::default();

            let err = provider_transport(provider)
                .stream(req, &observer)
                .await
                .expect_err("the stream carried an error event");

            let LlmError::Rejected(text) = &err else {
                panic!("expected Rejected, got {err:?}");
            };
            assert!(text.contains("mystery_error"), "{text}");
            assert!(!text.contains(LOOPBACK_KEY), "{text}");
            let prefix = format!("provider `{provider}` sent a stream error event: ");
            assert!(text.starts_with(&prefix), "{text}");
            assert!(
                text.len() <= prefix.len() + MAX_REJECTED_EXCERPT_BYTES,
                "the excerpt is not bounded: {}",
                text.len()
            );
            let display = format!("{err} {err:?}");
            assert!(
                !display.contains("HTTP 200") && !display.contains("status 200"),
                "{display}"
            );
            assert!(observer.texts().is_empty());
            assert_eq!(
                requests(&server).await,
                1,
                "a statusless event must not be retried"
            );
        }
    }
}
