mod blocks;
mod cache_marker;
mod content;
mod errors;
mod event_status;
mod idle_timeout;
mod non_sse_status;
mod request;
mod retry_policy;
mod statusless_error_event;
mod usage;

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
use crate::llm::{
    Effort, EndpointOverride, GenAiTransport, LlmRequest, LlmResponse, LlmTransport, OrnoChatTool,
    ReasoningPart, StreamDelta, StreamObserver, Usage,
};
use crate::middleware::cache::{PromptCacheSettings, ReportedUsage};
use crate::test_support::observer::RecordingObserver;

use super::blocks::{MAX_STREAMED_BLOCK_BYTES, NativeBlocks};

const MODEL: &str = "claude-sonnet-4-6";

const OPENAI_MODEL: &str = "gpt-5";
const ANTHROPIC_ROUTE: &str = "/v1/messages";
const OPENAI_ROUTE: &str = "/v1/chat/completions";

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

fn search_result_block() -> Value {
    json!({
        "type": "web_search_tool_result",
        "tool_use_id": "srvtoolu_1",
        "content": [{"type": "web_search_result", "url": "https://example.com/q",
            "title": "Q", "encrypted_content": "EqgfCioIARgB"}],
    })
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

// Transient types are retried before output; after a delta a retry would duplicate text.
fn partial_then_error_stream(error_type: &str) -> String {
    let mut frames = vec![message_start(
        json!({"input_tokens": 4, "output_tokens": 1}),
    )];
    frames.extend(text_block(0, &["partial "]));
    frames.push(error_frame(error_type, "stream interrupted"));
    sse(&frames)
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
