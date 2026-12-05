use super::*;
use crate::llm::Effort;
use serde_json::{Value, json};
use wiremock::matchers::{body_partial_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn transport_for(provider: &str) -> GenAiTransport {
    let config = AgentConfig {
        model: "unused".into(),
        provider: provider.into(),
        effort: None,
        system: None,
        allowed_tools: Vec::new(),
        output_schema: None,
        base_url: None,
        headers: BTreeMap::new(),
        price: None,
        policy: tests::default_policy(),
    };
    GenAiTransport::from_agents(&BTreeMap::from([("test".into(), config)]), &BTreeMap::new())
        .unwrap()
}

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

#[rstest::rstest]
#[case("gpt-5", Effort::None, "minimal")]
#[case("gpt-5", Effort::XHigh, "high")]
#[case("gpt-5.4", Effort::Max, "xhigh")]
#[case("gpt-5.4", Effort::None, "none")]
#[case("gpt-6.2-sol", Effort::Max, "max")]
#[tokio::test]
async fn openai_uses_documented_efforts(
    #[case] model: &str,
    #[case] effort: Effort,
    #[case] expected: &str,
) {
    let server = MockServer::start().await;
    mount_completion(
        &server,
        "openai",
        json!({"model": model, "reasoning_effort": expected}),
        1,
    )
    .await;
    let transport = transport_for("openai");
    transport
        .complete(request(&server, "openai", model, Some(effort)))
        .await
        .unwrap();
}

#[tokio::test]
async fn router_prefers_model_metadata_and_caches_it() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .and(header("X-Tenant", "test"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [
                {"id": "openai/gpt-5", "reasoning": {"mandatory": true, "supported_efforts": ["high", "low"]}}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;
    mount_completion(
        &server,
        "openrouter",
        json!({"model": "openai/gpt-5", "reasoning_effort": "low"}),
        2,
    )
    .await;
    let transport = transport_for("openrouter");
    for effort in [Effort::None, Effort::Medium] {
        transport
            .complete(request(&server, "openrouter", "openai/gpt-5", Some(effort)))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn anthropic_uses_advertised_max_even_without_xhigh() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/models/claude-sonnet-4-6"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "claude-sonnet-4-6",
            "capabilities": {
                "effort": {"high": {"supported": true}, "max": {"supported": true}},
                "thinking": {"types": {"adaptive": {"supported": true}, "disabled": {"supported": true}}}
            }
        })))
        .expect(1)
        .mount(&server)
        .await;
    let transport = transport_for("anthropic");
    let model = "claude-sonnet-4-6";
    for (effort, body) in [
        (
            Effort::XHigh,
            json!({"output_config": {"effort": "high"}, "thinking": {"type": "adaptive"}}),
        ),
        (Effort::Max, json!({"output_config": {"effort": "max"}})),
        (Effort::None, json!({"thinking": {"type": "disabled"}})),
    ] {
        mount_completion(&server, "anthropic", body, 1).await;
        transport
            .complete(request(&server, "anthropic", model, Some(effort)))
            .await
            .unwrap();
    }
}

#[rstest::rstest]
#[case(json!(["low", "medium", "high"]), Effort::None, json!("low"))]
#[case(json!([false, true]), Effort::None, json!(false))]
#[case(json!([false, true]), Effort::Max, json!(true))]
#[tokio::test]
async fn ollama_sends_the_native_thinking_setting(
    #[case] values: Value,
    #[case] effort: Effort,
    #[case] expected: Value,
) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/show"))
        .and(body_partial_json(json!({"model": "local"})))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"thinking": {"values": values}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    mount_completion(
        &server,
        "ollama",
        json!({"model": "local", "think": expected}),
        1,
    )
    .await;
    let transport = transport_for("ollama");
    transport
        .complete(request(&server, "ollama", "local", Some(effort)))
        .await
        .unwrap();
}

#[tokio::test]
async fn unknown_effort_support_uses_default_and_legacy_suffix_still_works() {
    let server = MockServer::start().await;
    mount_completion(&server, "openai", json!({"model": "unknown-custom"}), 1).await;
    mount_completion(
        &server,
        "openai",
        json!({"model": "gpt-5", "reasoning_effort": "xhigh"}),
        1,
    )
    .await;
    let transport = transport_for("openai");
    transport
        .complete(request(
            &server,
            "openai",
            "unknown-custom",
            Some(Effort::High),
        ))
        .await
        .unwrap();
    transport
        .complete(request(&server, "openai", "gpt-5-max", None))
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    let unknown: Value = requests[0].body_json().unwrap();
    assert!(unknown.get("reasoning_effort").is_none());
}

#[tokio::test]
async fn legacy_anthropic_thinking_respects_the_completion_cap() {
    let server = MockServer::start().await;
    mount_completion(
        &server,
        "anthropic",
        json!({"max_tokens": 1024, "model": "claude-sonnet-4-5"}),
        1,
    )
    .await;
    mount_completion(
        &server,
        "anthropic",
        json!({"max_tokens": 2048, "thinking": {"type": "enabled", "budget_tokens": 2047}}),
        1,
    )
    .await;
    let transport = transport_for("anthropic");
    for cap in [1024, 2048] {
        let mut request = request(
            &server,
            "anthropic",
            "claude-sonnet-4-5",
            Some(Effort::High),
        );
        request.max_tokens = Some(cap);
        transport.complete(request).await.unwrap();
    }
    let requests = server.received_requests().await.unwrap();
    let undersized: Value = requests
        .iter()
        .find(|req| req.method == wiremock::http::Method::POST)
        .unwrap()
        .body_json()
        .unwrap();
    assert!(undersized.get("thinking").is_none());
}
