mod levels;
mod probe_cache;
mod protected_routes;

use std::collections::BTreeMap;
use std::sync::Arc;

use super::test_support::{SONNET, SONNET_PROBE, high_only_capabilities, transport_for};
use crate::error::AgentError;
use crate::llm::{
    DestinationPolicy, Effort, EndpointOverride, GenAiTransport, LlmRequest, LlmTransport,
    provider_api_key_env,
};
use crate::middleware::privacy::{BlockReason, Disposition};
use serde_json::{Value, json};
use wiremock::matchers::{body_partial_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn request(server: &MockServer, provider: &str, model: &str, effort: Option<Effort>) -> LlmRequest {
    let mut request = LlmRequest::from_prompt(provider, model, "hi");
    let base_url = if provider == "ollama" {
        server.uri()
    } else {
        format!("{}/v1", server.uri())
    };
    request.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(base_url),
        headers: BTreeMap::from([("X-Tenant".into(), "test".into())]),
    }));
    request.effort = effort;
    request
}

async fn mount_completion(server: &MockServer, provider: &str, expected: Value, count: u64) {
    let (route, response) = match provider {
        "ollama" => (
            "/api/chat",
            json!({
                "model": "local", "message": {"role": "assistant", "content": "hi"}, "done": true,
                "done_reason": "stop", "prompt_eval_count": 5, "eval_count": 3,
            }),
        ),
        "anthropic" => (
            "/v1/messages",
            json!({
                "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
                "content": [{"type": "text", "text": "hi"}], "stop_reason": "end_turn",
                "stop_sequence": null, "usage": {"input_tokens": 5, "output_tokens": 3},
            }),
        ),
        _ => (
            "/v1/chat/completions",
            json!({
                "model": "upstream", "choices": [{
                    "index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop",
                }],
                "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
            }),
        ),
    };
    Mock::given(method("POST"))
        .and(path(route))
        .and(body_partial_json(expected))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .expect(count)
        .mount(server)
        .await;
}

fn route_policy(pattern: &str) -> DestinationPolicy {
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
        "pii":{"recognizers":[{"id":"route_fixture","kind":"regex","pattern":pattern,"action":"redact"}]}
    }))
    .unwrap();
    DestinationPolicy::from_middleware(Arc::new(config.resolve(None)))
}

async fn resolved_effort(
    transport: &GenAiTransport,
    request: &LlmRequest,
    policy: &DestinationPolicy,
) -> Option<crate::llm::EffortResolution> {
    transport.resolve_effort(request, policy).await
}

async fn probes(server: &MockServer, route: &str) -> usize {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|seen| seen.url.path() == route)
        .count()
}

fn resolution(requested: Effort, resolved: &str) -> Option<crate::llm::EffortResolution> {
    Some(crate::llm::EffortResolution {
        requested,
        resolved: Some(resolved.into()),
    })
}
