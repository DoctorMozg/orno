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
mod tests;
