use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::test_support::{FAST, SONNET, SONNET_PROBE, answer, request_to, transport_for};
use crate::llm::{Effort, EndpointOverride, LlmRequest, LlmTransport};
use crate::pipeline::RetryPolicy;
use crate::test_support::observer::RecordingObserver;

const QUERY: &str = "api-version=2024-06-01";

fn request(provider: &str, model: &str, base_url: String) -> LlmRequest {
    let mut req = LlmRequest::from_prompt(provider, model, "hi");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(base_url),
        headers: BTreeMap::new(),
    }));
    req.retry = RetryPolicy {
        max_attempts: 1,
        ..FAST
    };
    req
}

fn stream_reply(provider: &str) -> ResponseTemplate {
    let mut body = String::new();
    match provider {
        "anthropic" => {
            for frame in [
                json!({"type": "message_start", "message": {
                    "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
                    "content": [], "stop_reason": null, "stop_sequence": null,
                    "usage": {"input_tokens": 4, "output_tokens": 1}}}),
                json!({"type": "content_block_start", "index": 0,
                    "content_block": {"type": "text", "text": ""}}),
                json!({"type": "content_block_delta", "index": 0,
                    "delta": {"type": "text_delta", "text": "hi"}}),
                json!({"type": "content_block_stop", "index": 0}),
                json!({"type": "message_delta", "delta": {"stop_reason": "end_turn",
                    "stop_sequence": null}, "usage": {"output_tokens": 2}}),
                json!({"type": "message_stop"}),
            ] {
                let event = frame["type"].as_str().unwrap();
                writeln!(body, "event: {event}\ndata: {frame}\n").unwrap();
            }
            ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
        },
        "ollama" => {
            for line in [
                json!({"model": "local", "message": {"role": "assistant", "content": "hi"},
                    "done": false}),
                json!({"model": "local", "message": {"role": "assistant", "content": ""},
                    "done": true, "done_reason": "stop", "prompt_eval_count": 5,
                    "eval_count": 3}),
            ] {
                writeln!(body, "{line}").unwrap();
            }
            ResponseTemplate::new(200).set_body_raw(body, "application/x-ndjson")
        },
        _ => {
            for chunk in [
                json!({"id": "c1", "object": "chat.completion.chunk", "model": "gpt-5",
                    "choices": [{"index": 0, "delta": {"role": "assistant", "content": "hi"},
                    "finish_reason": null}]}),
                json!({"id": "c1", "object": "chat.completion.chunk", "model": "gpt-5",
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}),
            ] {
                writeln!(body, "data: {chunk}\n").unwrap();
            }
            body.push_str("data: [DONE]\n\n");
            ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
        },
    }
}

/// Every POST is answered with `reply` and every metadata probe with a 404, whatever
/// the URL, so only the recorded URLs can tell a lost query apart.
async fn answering(reply: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/show"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(reply)
        .mount(&server)
        .await;
    server
}

async fn assert_reached_with_query(server: &MockServer, verb: &str, route: &str) {
    let seen = server.received_requests().await.unwrap();
    let urls: Vec<String> = seen
        .iter()
        .map(|r| format!("{} {}", r.method, r.url))
        .collect();
    assert!(
        seen.iter().any(|r| r.method.as_str() == verb
            && r.url.path() == route
            && r.url.query() == Some(QUERY)),
        "no {verb} {route}?{QUERY} among {urls:?}"
    );
}

fn base_with_query(server: &MockServer, base_path: &str) -> String {
    format!("{}{base_path}?{QUERY}", server.uri())
}

#[rstest::rstest]
#[case::openai_v1("openai", "gpt-5", "/v1", "/v1/chat/completions")]
#[case::openai_v1_slash("openai", "gpt-5", "/v1/", "/v1/chat/completions")]
#[case::openai_v1_double_slash("openai", "gpt-5", "/v1//", "/v1/chat/completions")]
#[case::anthropic_v1("anthropic", SONNET, "/v1", "/v1/messages")]
#[case::anthropic_v1_slash("anthropic", SONNET, "/v1/", "/v1/messages")]
#[case::anthropic_v1_double_slash("anthropic", SONNET, "/v1//", "/v1/messages")]
#[case::ollama_root("ollama", "local", "", "/api/chat")]
#[tokio::test]
async fn complete_keeps_the_base_url_query_on_the_completion_route(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] base_path: &str,
    #[case] route: &str,
) {
    let server = answering(ResponseTemplate::new(200).set_body_json(answer(provider))).await;

    let outcome = transport_for(provider)
        .complete(request(
            provider,
            model,
            base_with_query(&server, base_path),
        ))
        .await;

    assert_reached_with_query(&server, "POST", route).await;
    assert_eq!(outcome.expect("the mock answers").content, "hi");
}

#[rstest::rstest]
#[case::openai_v1("openai", "gpt-5", "/v1", "/v1/chat/completions")]
#[case::openai_v1_double_slash("openai", "gpt-5", "/v1//", "/v1/chat/completions")]
#[case::anthropic_v1("anthropic", SONNET, "/v1", "/v1/messages")]
#[case::anthropic_v1_slash("anthropic", SONNET, "/v1/", "/v1/messages")]
#[case::ollama_root("ollama", "local", "", "/api/chat")]
#[tokio::test]
async fn stream_keeps_the_base_url_query_on_the_completion_route(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] base_path: &str,
    #[case] route: &str,
) {
    let server = answering(stream_reply(provider)).await;
    let observer = RecordingObserver::default();

    let outcome = transport_for(provider)
        .stream(
            request(provider, model, base_with_query(&server, base_path)),
            &observer,
        )
        .await;

    assert_reached_with_query(&server, "POST", route).await;
    assert_eq!(outcome.expect("the mock streams").content, "hi");
}

#[rstest::rstest]
#[case::openrouter("openrouter", "openai/gpt-5", "/v1", "GET", "/v1/models")]
#[case::anthropic("anthropic", SONNET, "/v1/", "GET", SONNET_PROBE)]
#[case::ollama("ollama", "local", "", "POST", "/api/show")]
#[tokio::test]
async fn effort_probe_keeps_the_base_url_query(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] base_path: &str,
    #[case] verb: &str,
    #[case] probe_route: &str,
) {
    let server = answering(ResponseTemplate::new(200).set_body_json(answer(provider))).await;
    let mut req = request(provider, model, base_with_query(&server, base_path));
    req.effort = Some(Effort::High);

    // The probe's outcome is irrelevant here; only the URL it used is.
    drop(transport_for(provider).complete(req).await);

    assert_reached_with_query(&server, verb, probe_route).await;
}

#[tokio::test]
async fn base_url_without_a_query_still_hits_the_plain_route() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(answer("openai")))
        .expect(1)
        .mount(&server)
        .await;

    transport_for("openai")
        .complete(request_to(&server, "openai", "gpt-5"))
        .await
        .expect("the plain route answers");

    let seen = server.received_requests().await.unwrap();
    assert_eq!(seen[0].url.query(), None, "{}", seen[0].url);
}
