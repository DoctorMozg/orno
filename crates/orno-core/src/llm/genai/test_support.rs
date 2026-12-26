use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use serde_json::{Value, json};
use wiremock::MockServer;

use crate::error::LlmError;
use crate::llm::{EndpointOverride, GenAiTransport, LlmRequest, provider_api_key_env};
use crate::pipeline::RetryPolicy;

// Short delays so a retried test stays fast; retry-after cases raise the ceiling.
pub(super) const FAST: RetryPolicy = RetryPolicy {
    max_attempts: 3,
    base_delay_ms: 1,
    max_delay_ms: 20,
};
pub(super) const SONNET: &str = "claude-sonnet-4-6";
pub(super) const SONNET_PROBE: &str = "/v1/models/claude-sonnet-4-6";
/// The provider key `transport_for` holds; tests look for it in echoed errors.
pub(super) const LOOPBACK_KEY: &str = "loopback-key";

/// A transport for one built-in provider, holding a loopback key for it.
pub(super) fn transport_for(provider: &str) -> GenAiTransport {
    let secrets = provider_api_key_env(provider)
        .map(|key| (key.to_string(), LOOPBACK_KEY.to_string()))
        .into_iter()
        .collect();
    GenAiTransport::from_providers([provider], &secrets).unwrap()
}

/// A request to `{server}/v1` with fast retries.
pub(super) fn request_to(server: &MockServer, provider: &str, model: &str) -> LlmRequest {
    let mut req = LlmRequest::from_prompt(provider, model, "hi");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }));
    req.retry = FAST;
    req
}

/// A one-word completion in the provider's own dialect.
pub(super) fn answer(provider: &str) -> Value {
    match provider {
        "anthropic" => json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "hi"}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 3},
        }),
        "ollama" => json!({
            "model": "local", "message": {"role": "assistant", "content": "hi"}, "done": true,
            "done_reason": "stop", "prompt_eval_count": 5, "eval_count": 3,
        }),
        _ => json!({
            "model": "gpt-5", "choices": [{
                "index": 0, "message": {"role": "assistant", "content": "hi"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
        }),
    }
}

/// Capabilities that advertise only `high`, so a probed answer differs from Sonnet's documented `max`.
pub(super) fn high_only_capabilities() -> Value {
    json!({
        "id": SONNET,
        "capabilities": {
            "effort": {"high": {"supported": true}},
            "thinking": {"types": {"adaptive": {"supported": true}}}
        }
    })
}

pub(super) fn openai_error(message: &str) -> Value {
    json!({"error": {"message": message, "type": "invalid_request_error", "code": null}})
}

pub(super) fn spend_limit() -> Value {
    json!({"type": "error", "error": {
        "type": "rate_limit_error",
        "message": "You have reached your specified workspace API usage limits.",
        "error_code": "enforced_spend_limit_reached",
    }})
}

/// Anthropic SSE frames as the wire carries them.
pub(super) fn sse(frames: &[(&str, Value)]) -> String {
    frames
        .iter()
        .fold(String::new(), |mut body, (event, data)| {
            writeln!(body, "event: {event}\ndata: {data}\n").unwrap();
            body
        })
}

pub(super) fn message_start(usage: Value) -> (&'static str, Value) {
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

pub(super) fn block_start(index: u32, block: Value) -> (&'static str, Value) {
    let mut data = json!({"type": "content_block_start", "index": index});
    data["content_block"] = block;
    ("content_block_start", data)
}

pub(super) fn block_delta(index: u32, delta: Value) -> (&'static str, Value) {
    let mut data = json!({"type": "content_block_delta", "index": index});
    data["delta"] = delta;
    ("content_block_delta", data)
}

pub(super) fn block_stop(index: u32) -> (&'static str, Value) {
    let data = json!({"type": "content_block_stop", "index": index});
    ("content_block_stop", data)
}

pub(super) fn text_block(index: u32, chunks: &[&str]) -> Vec<(&'static str, Value)> {
    let mut frames = vec![block_start(index, json!({"type": "text", "text": ""}))];
    frames.extend(
        chunks
            .iter()
            .map(|chunk| block_delta(index, json!({"type": "text_delta", "text": chunk}))),
    );
    frames.push(block_stop(index));
    frames
}

pub(super) fn tool_block(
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

pub(super) fn message_end(stop_reason: &str, usage: Value) -> Vec<(&'static str, Value)> {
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

/// A signed thinking block streamed as `chunks`, then its signature.
pub(super) fn thinking_block(
    index: u32,
    chunks: &[&str],
    signature: &str,
) -> Vec<(&'static str, Value)> {
    let start = json!({"type": "thinking", "thinking": "", "signature": ""});
    let mut frames = vec![block_start(index, start)];
    frames.extend(
        chunks
            .iter()
            .map(|chunk| block_delta(index, json!({"type": "thinking_delta", "thinking": chunk}))),
    );
    frames.push(block_delta(
        index,
        json!({"type": "signature_delta", "signature": signature}),
    ));
    frames.push(block_stop(index));
    frames
}

pub(super) fn is_auth_failed(err: &LlmError) -> bool {
    matches!(err, LlmError::AuthFailed { .. })
}

pub(super) fn is_rate_limited(err: &LlmError) -> bool {
    matches!(err, LlmError::RateLimited { .. })
}

pub(super) fn is_spend_limit(err: &LlmError) -> bool {
    matches!(err, LlmError::ApiError { status: 429, body, .. }
        if body.contains("enforced_spend_limit_reached"))
}

pub(super) fn is_model_not_found(err: &LlmError) -> bool {
    matches!(err, LlmError::ModelNotFound { model, .. } if model == "gpt-5")
}

pub(super) fn is_unprocessable(err: &LlmError) -> bool {
    matches!(err, LlmError::ApiError { status: 422, .. })
}

pub(super) fn is_unavailable(err: &LlmError) -> bool {
    matches!(err, LlmError::ApiError { status: 503, .. })
}
