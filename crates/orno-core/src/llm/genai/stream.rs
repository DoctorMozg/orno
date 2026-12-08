//! Streaming counterpart of `exec_chat_with_retry`: the same request and retry
//! policy, with reply text forwarded to a [`StreamObserver`] as it arrives.

use std::fmt;
use std::pin::Pin;
use std::time::Duration;

use futures_core::Stream;
use genai::chat::{ChatOptions, ChatResponse, ChatStreamEvent, StreamEnd, Usage};
use genai::{Client, ModelIden};
use serde_json::Value;
use tracing::Dispatch;
use tracing::instrument::WithSubscriber;

use super::convert::{is_transient_genai_error, map_genai_error};
use super::{
    LLM_REQUEST_TIMEOUT, LLM_RETRY_MAX_ATTEMPTS, build_chat, chat_model,
    chat_response_to_llm_response, retry_delay_ms, within,
};
use crate::error::LlmError;
use crate::llm::{LlmRequest, LlmResponse, StreamDelta, StreamObserver};
use crate::middleware::cache::ReportedUsage;

/// Cap on the provider error text an [`ErrorEvent`] keeps.
const MAX_ERROR_EVENT_BYTES: usize = 512;

/// Stream `req` with `options`, retrying transient failures only until the
/// first delta reaches `observer`; after that a retry would repeat text.
pub(super) async fn exec_chat_stream_with_retry(
    client: &Client,
    req: &LlmRequest,
    options: ChatOptions,
    observer: &dyn StreamObserver,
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
    let mut attempt: u32 = 0;
    loop {
        let mut forwarded = false;
        let call = stream_once(client, req, &options, observer, &mut forwarded);
        let err = match within(LLM_REQUEST_TIMEOUT, call).await? {
            Ok((model_iden, end)) => return stream_end_to_llm_response(model_iden, end),
            Err(err) => unbox_stream_error(err),
        };
        if forwarded {
            tracing::warn!(
                llm.provider = %provider,
                llm.model = %model,
                "LLM stream failed after delivering output; not retrying",
            );
        } else if attempt < LLM_RETRY_MAX_ATTEMPTS && is_transient(&err) {
            let status = err.status().map(|status| status.as_u16());
            drop(err);
            let delay_ms = retry_delay_ms(attempt);
            tracing::warn!(
                llm.provider = %provider,
                llm.model = %model,
                attempt = attempt + 1,
                max_attempts = LLM_RETRY_MAX_ATTEMPTS,
                delay_ms,
                http.status_code = status,
                "LLM stream transient error; retrying after backoff",
            );
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            attempt += 1;
            continue;
        }
        return Err(map_stream_error(provider, model, err));
    }
}

/// One streamed attempt, up to its end event. `forwarded` turns true once the
/// observer has seen a delta.
async fn stream_once(
    client: &Client,
    req: &LlmRequest,
    options: &ChatOptions,
    observer: &dyn StreamObserver,
    forwarded: &mut bool,
) -> Result<(ModelIden, StreamEnd), genai::Error> {
    // genai's streamers log raw SSE payloads, error bodies included, so every
    // SDK call and poll runs without a subscriber.
    let quiet = Dispatch::none();
    let (model, _) = chat_model(req);
    let response = client
        .exec_chat_stream(model, build_chat(req), Some(options))
        .with_subscriber(quiet.clone())
        .await?;
    let model_iden = response.model_iden;
    let mut stream = response.stream;
    loop {
        let event = std::future::poll_fn(|cx| {
            tracing::dispatcher::with_default(&quiet, || Pin::new(&mut stream).poll_next(cx))
        })
        .await;
        match event {
            // An empty chunk carries nothing and must not end the retry window.
            Some(Ok(ChatStreamEvent::Chunk(chunk))) if !chunk.content.is_empty() => {
                *forwarded = true;
                observer.on_delta(&StreamDelta::Text {
                    text: chunk.content,
                });
            },
            Some(Ok(ChatStreamEvent::End(end))) => return Ok((model_iden, end)),
            Some(Ok(_)) => {},
            Some(Err(err)) => return Err(err),
            None => return Err(genai::Error::NoChatResponse { model_iden }),
        }
    }
}

/// Build the reply through the same conversion `complete` uses, so text,
/// tool calls, reasoning and usage come out identical.
fn stream_end_to_llm_response(
    model_iden: ModelIden,
    end: StreamEnd,
) -> Result<LlmResponse, LlmError> {
    let reported_usage = end.captured_usage.as_ref().and_then(reported_usage);
    let response = ChatResponse {
        content: end.captured_content.unwrap_or_default(),
        reasoning_content: end.captured_reasoning_content,
        provider_model_iden: model_iden.clone(),
        model_iden,
        stop_reason: end.captured_stop_reason,
        usage: end.captured_usage.unwrap_or_default(),
        captured_raw_body: None,
        response_id: end.captured_response_id,
    };
    let mut reply = chat_response_to_llm_response(response)?;
    reply.reported_usage = reported_usage;
    Ok(reply)
}

/// Streams have no raw body, so cache counts come from genai's captured usage,
/// whose `prompt_tokens` already includes cache reads and writes.
fn reported_usage(usage: &Usage) -> Option<ReportedUsage> {
    let count = |value: Option<i32>| value.and_then(|n| u32::try_from(n).ok());
    let details = usage.prompt_tokens_details.as_ref();
    let reported = ReportedUsage {
        input_tokens: count(usage.prompt_tokens),
        output_tokens: count(usage.completion_tokens),
        cache_read_tokens: count(details.and_then(|d| d.cached_tokens)),
        cache_write_tokens: count(details.and_then(|d| d.cache_creation_tokens)),
    };
    (reported != ReportedUsage::default()).then_some(reported)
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

fn is_transient(err: &genai::Error) -> bool {
    match err {
        // Unlike the shared classifier, any 5xx counts, Anthropic's 529 "overloaded" included.
        genai::Error::HttpError { status, .. } => {
            matches!(status.as_u16(), 408 | 425 | 429 | 500..=599)
        },
        genai::Error::ChatResponse { body, .. } => is_transient_error_event(body),
        other => is_transient_genai_error(other),
    }
}

/// Anthropic error events whose HTTP form (429, 500, 504, 529) would be retried.
fn is_transient_error_event(body: &Value) -> bool {
    matches!(
        body.pointer("/error/type").and_then(Value::as_str),
        Some("rate_limit_error" | "api_error" | "timeout_error" | "overloaded_error")
    )
}

fn map_stream_error(provider: &str, model: &str, err: genai::Error) -> LlmError {
    match err {
        genai::Error::ChatResponse { body, .. } => {
            LlmError::Transport(Box::new(ErrorEvent::new(&body)))
        },
        other => map_genai_error(provider, model, other),
    }
}

/// An `error` event the provider sent mid-stream. Keeps a bounded excerpt of
/// its body, since the error type there is the diagnosis.
#[derive(Debug)]
struct ErrorEvent {
    excerpt: String,
}

impl ErrorEvent {
    fn new(body: &Value) -> Self {
        let text = body.to_string();
        let mut end = text.len().min(MAX_ERROR_EVENT_BYTES);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        Self {
            excerpt: text[..end].to_string(),
        }
    }
}

impl fmt::Display for ErrorEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "provider sent an error event mid-stream: {}",
            self.excerpt
        )
    }
}

impl std::error::Error for ErrorEvent {}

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
    use crate::llm::stream::tests::RecordingObserver;
    use crate::llm::{
        Effort, EndpointOverride, GenAiTransport, LlmRequest, LlmResponse, LlmTransport,
        OrnoChatTool, ReasoningPart, provider_api_key_env,
    };
    use crate::middleware::cache::PromptCacheSettings;

    const MODEL: &str = "claude-sonnet-4-6";
    const ENDPOINT_HEADER: (&str, &str) = ("x-orno-team", "qa");

    type UsageCounts = (u32, u32, u32, Option<u32>);

    fn transport() -> GenAiTransport {
        let secrets = provider_api_key_env("anthropic")
            .map(|key| (key.to_string(), "loopback-key".to_string()))
            .into_iter()
            .collect();
        GenAiTransport::from_providers(["anthropic"], &secrets).unwrap()
    }

    fn request(server: &MockServer) -> LlmRequest {
        let mut request = LlmRequest::from_prompt("anthropic", MODEL, "hi");
        request.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));
        request
    }

    fn sse(frames: &[(&str, Value)]) -> String {
        frames
            .iter()
            .fold(String::new(), |mut body, (event, data)| {
                writeln!(body, "event: {event}\ndata: {data}\n").unwrap();
                body
            })
    }

    fn message_start(usage: Value) -> (&'static str, Value) {
        let mut message = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [], "stop_reason": null, "stop_sequence": null,
        });
        message["usage"] = usage;
        (
            "message_start",
            json!({"type": "message_start", "message": message}),
        )
    }

    fn block_start(index: u32, block: Value) -> (&'static str, Value) {
        let mut data = json!({"type": "content_block_start", "index": index});
        data["content_block"] = block;
        ("content_block_start", data)
    }

    fn block_delta(index: u32, delta: Value) -> (&'static str, Value) {
        let mut data = json!({"type": "content_block_delta", "index": index});
        data["delta"] = delta;
        ("content_block_delta", data)
    }

    fn block_stop(index: u32) -> (&'static str, Value) {
        let data = json!({"type": "content_block_stop", "index": index});
        ("content_block_stop", data)
    }

    fn text_block(index: u32, chunks: &[&str]) -> Vec<(&'static str, Value)> {
        let mut frames = vec![block_start(index, json!({"type": "text", "text": ""}))];
        frames.extend(
            chunks
                .iter()
                .map(|chunk| block_delta(index, json!({"type": "text_delta", "text": chunk}))),
        );
        frames.push(block_stop(index));
        frames
    }

    fn tool_block(
        index: u32,
        id: &str,
        name: &str,
        partials: &[&str],
    ) -> Vec<(&'static str, Value)> {
        let block = json!({"type": "tool_use", "id": id, "name": name, "input": {}});
        let mut frames = vec![block_start(index, block)];
        frames.extend(partials.iter().map(|partial| {
            block_delta(
                index,
                json!({"type": "input_json_delta", "partial_json": partial}),
            )
        }));
        frames.push(block_stop(index));
        frames
    }

    fn message_end(stop_reason: &str, usage: Value) -> Vec<(&'static str, Value)> {
        let mut delta = json!({
            "type": "message_delta",
            "delta": {"stop_reason": stop_reason, "stop_sequence": null},
        });
        delta["usage"] = usage;
        vec![
            ("message_delta", delta),
            ("message_stop", json!({"type": "message_stop"})),
        ]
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

    fn overloaded_frame() -> (&'static str, Value) {
        let error = json!({"type": "overloaded_error", "message": "Overloaded"});
        ("error", json!({"type": "error", "error": error}))
    }

    fn sse_reply(body: String) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
    }

    // Matching `stream: true` proves the request went out on the streaming endpoint.
    async fn mount_stream(server: &MockServer, body: String, count: u64) {
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .and(body_partial_json(json!({"stream": true})))
            .respond_with(sse_reply(body))
            .expect(count)
            .mount(server)
            .await;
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
            .and(path("/v1/messages"))
            .respond_with(ResponseTemplate::new(status).set_body_json(error));
        if let Some(limit) = limit {
            mock = mock.up_to_n_times(limit);
        }
        mock.expect(count).mount(server).await;
    }

    async fn stream_from(server: &MockServer) -> (Result<LlmResponse, LlmError>, Vec<String>) {
        let observer = RecordingObserver::default();
        let result = transport().stream(request(server), &observer).await;
        (result, observer.texts())
    }

    async fn streamed(body: String) -> (LlmResponse, Vec<String>) {
        let server = MockServer::start().await;
        mount_stream(&server, body, 1).await;
        let (result, texts) = stream_from(&server).await;
        (result.expect("the mock streams a full message"), texts)
    }

    async fn completed(body: Value) -> LlmResponse {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
        transport()
            .complete(request(&server))
            .await
            .expect("the mock answers")
    }

    fn usage_counts(response: &LlmResponse) -> Option<UsageCounts> {
        response.usage.as_ref().map(|usage| {
            (
                usage.prompt_tokens,
                usage.completion_tokens,
                usage.total_tokens,
                usage.cache_read_tokens,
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
        assert_eq!(usage_counts(&response), Some((12, 5, 17, None)));
        assert_eq!(response.finish_reason.as_deref(), Some("end_turn"));
        assert!(response.tool_calls.is_empty());
    }

    #[tokio::test]
    async fn streamed_tool_calls_arrive_with_parsed_arguments_after_the_prose() {
        let mut frames = vec![message_start(
            json!({"input_tokens": 9, "output_tokens": 1}),
        )];
        frames.extend(text_block(0, &["Let me ", "look."]));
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
        assert_eq!(response.content, "Let me look.");
        assert_eq!(texts, ["Let me ", "look."]);
    }

    #[tokio::test]
    async fn streamed_thinking_yields_the_same_reasoning_as_the_complete_path() {
        let mut frames = vec![message_start(
            json!({"input_tokens": 5, "output_tokens": 1}),
        )];
        frames.push(block_start(
            0,
            json!({"type": "thinking", "thinking": "", "signature": ""}),
        ));
        frames.push(block_delta(
            0,
            json!({"type": "thinking_delta", "thinking": "read it "}),
        ));
        frames.push(block_delta(
            0,
            json!({"type": "thinking_delta", "thinking": "first"}),
        ));
        frames.push(block_delta(
            0,
            json!({"type": "signature_delta", "signature": "sig"}),
        ));
        frames.push(block_stop(0));
        frames.push(block_start(
            1,
            json!({"type": "redacted_thinking", "data": "opaque-blob"}),
        ));
        frames.push(block_stop(1));
        frames.extend(tool_block(2, "c1", "Read", &["{\"path\":", "\"a\"}"]));
        frames.extend(message_end("tool_use", json!({"output_tokens": 2})));
        let equivalent = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [
                {"type": "thinking", "thinking": "read it first", "signature": "sig"},
                {"type": "redacted_thinking", "data": "opaque-blob"},
                {"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}},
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
        assert_eq!(
            tool_calls_json(&stream_reply),
            tool_calls_json(&complete_reply)
        );
    }

    // Only cache shapes the stream can tell apart: genai's stream usage folds an
    // explicit zero-and-zero cache into "absent" and an absent write into zero.
    #[rstest]
    #[case::warm(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), false)]
    #[case::warm_repeated_in_delta(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), true)]
    #[case::read_without_write(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 0}), false)]
    #[case::uncached(json!({}), false)]
    #[tokio::test]
    async fn streamed_cache_usage_matches_the_complete_path(
        #[case] cache: Value,
        #[case] repeat_in_delta: bool,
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
        assert_eq!(usage_counts(&stream_reply), usage_counts(&complete_reply));
        assert_eq!(stream_reply.content, "goodbye");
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

    // Same status mapping as `complete`; 4 requests are the first try plus 3 retries.
    #[rstest]
    #[case::bad_request_400(400, "invalid_request_error", 1)]
    #[case::unavailable_503_until_retries_run_out(503, "api_error", 4)]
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
            overloaded_frame(),
        ]);
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .and(body_partial_json(json!({"stream": true})))
            .respond_with(sse_reply(broken))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        mount_stream(&server, hello_stream(), 1).await;

        let (result, texts) = stream_from(&server).await;

        let response = result.expect("the retry reaches the good stream");
        assert_eq!(response.content, "Goodbye");
        assert_eq!(texts, ["Good", "bye"]);
        server.verify().await;
    }

    #[tokio::test]
    async fn an_error_after_the_first_delta_is_returned_without_a_retry() {
        let mut frames = vec![message_start(
            json!({"input_tokens": 4, "output_tokens": 1}),
        )];
        frames.extend(text_block(0, &["partial "]));
        // Overloaded is transient before output; after a delta a retry would duplicate text.
        frames.push(overloaded_frame());
        let server = MockServer::start().await;
        mount_stream(&server, sse(&frames), 1).await;

        let (result, texts) = stream_from(&server).await;

        let err = result.expect_err("the stream broke after a delta");
        // The provider's error type is the diagnosis; "invalid response" alone would hide it.
        assert!(error_chain(&err).contains("overloaded_error"), "{err:?}");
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
            .filter(|seen| seen.url.path() == "/v1/messages");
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
            .and(path("/v1/messages"))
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
}
