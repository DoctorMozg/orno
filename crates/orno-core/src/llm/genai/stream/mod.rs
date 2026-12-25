//! Streaming counterpart of `exec_chat_with_retry`: the same request, retry
//! policy and reply conversion, with reply text forwarded as it arrives.

mod blocks;
mod errors;
mod usage;

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_core::Stream;
use genai::adapter::AdapterKind;
use genai::chat::{
    ChatFrameSink, ChatOptions, ChatResponse, ChatStreamEvent, FrameCtx, RawFrameRef, StreamEnd,
};
use genai::{Client, ModelIden, ModelSpec};
use serde_json::Value;
use tokio::time::Instant;
use tracing::Dispatch;
use tracing::instrument::WithSubscriber;

use super::request::{build_chat, chat_model, chat_response_to_llm_response};
use super::retry::{LLM_REQUEST_TIMEOUT, backoff, within};
use super::routes::query_route;
use crate::error::LlmError;
use crate::events::Redactor;
use crate::llm::{LlmRequest, LlmResponse, RawBlock, StreamDelta, StreamObserver};

use blocks::NativeBlocks;
use errors::{is_transient, map_stream_error, unbox_stream_error};
use usage::{UsageFrames, UsageReporting};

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
        if !blocks.has_open() && !frame.data.contains("content_block_start") {
            return;
        }
        if let Some(value) = frame.json() {
            blocks.record(&value);
        }
    }
}

#[cfg(test)]
mod tests;
