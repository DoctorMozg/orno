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
        retry: None,
        middleware: Default::default(),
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
#[case::default_version(None, "2026-10-21")]
#[case::declared_version(Some("2099-01-01"), "2099-01-01")]
#[tokio::test]
async fn anthropic_effort_probe_sends_the_models_api_version(
    #[case] declared: Option<&str>,
    #[case] expected: &str,
) {
    let server = MockServer::start().await;
    let model = "claude-sonnet-4-6";
    Mock::given(method("GET"))
        .and(path(format!("/v1/models/{model}")))
        .and(header("anthropic-version", expected))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": model,
            "capabilities": {"effort": {"high": {"supported": true}}}
        })))
        .expect(1)
        .mount(&server)
        .await;
    mount_completion(
        &server,
        "anthropic",
        json!({"output_config": {"effort": "high"}}),
        1,
    )
    .await;
    let mut request = request(&server, "anthropic", model, Some(Effort::High));
    if let Some(version) = declared {
        Arc::make_mut(request.endpoint.as_mut().unwrap())
            .headers
            .insert("anthropic-version".into(), version.into());
    }
    transport_for("anthropic").complete(request).await.unwrap();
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

fn route_policy(pattern: &str) -> ResolvedMiddleware {
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
        "pii":{"recognizers":[{"id":"route_fixture","kind":"regex","pattern":pattern,"action":"redact"}]}
    }))
    .unwrap();
    config.resolve(None)
}

#[rstest::rstest]
#[case("openai", "gpt-5", "/v1/chat/completions")]
#[case("openrouter", "openai/gpt-5", "/api/v1/chat/completions")]
#[case("anthropic", "claude-sonnet-4-6", "/v1/messages")]
#[tokio::test]
async fn checked_default_route_is_refused_without_sending(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] route: &str,
) {
    let transport = GenAiTransport::from_providers([provider], &BTreeMap::new()).unwrap();
    let request = LlmRequest::from_prompt(provider, model, "loopback fixture");
    let policy = route_policy(&format!("{route}$"));
    let result = transport.prepare_protected(request, &policy).await;
    assert!(matches!(
        result,
        Err(AgentError::PrivacyBlocked { decision })
            if decision.disposition == crate::middleware::privacy::Disposition::Blocked(
                crate::middleware::privacy::BlockReason::Identity
            ) && decision.rules.iter().any(|rule| rule.rule_id == "route_fixture")
    ));
}

#[rstest::rstest]
#[case("openai", "gpt-5", "aUTHORIZATION", "Bearer fixture-override")]
#[case(
    "openrouter",
    "openai/gpt-5",
    "aUTHORIZATION",
    "Bearer fixture-override"
)]
#[case("anthropic", "claude-sonnet-4-6", "X-aPi-KeY", "fixture-override")]
#[case("ollama", "local", "aUTHORIZATION", "Bearer fixture-override")]
#[tokio::test]
async fn checked_completion_matches_locked_adapter_wire_defaults(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] auth_header: &str,
    #[case] auth_value: &str,
) {
    let server = MockServer::start().await;
    mount_completion(&server, provider, json!({"model":model}), 4).await;
    let secrets = provider_api_key_env(provider)
        .map(|env| (env.to_string(), "fixture-provider-key".into()))
        .into_iter()
        .collect();
    let transport = GenAiTransport::from_providers([provider], &secrets).unwrap();
    let policy = route_policy("never-matching-route-fixture");
    for declared_auth in [false, true] {
        let mut request = request(&server, provider, model, None);
        let endpoint = Arc::make_mut(request.endpoint.as_mut().unwrap());
        if matches!(provider, "openai" | "openrouter") {
            let base = endpoint.base_url.as_mut().unwrap();
            base.push_str("/?fixture=wire-control");
        }
        if declared_auth {
            endpoint
                .headers
                .insert(auth_header.into(), auth_value.into());
        }
        transport.complete(request.clone()).await.unwrap();
        transport
            .prepare_protected(request, &policy)
            .await
            .unwrap()
            .await
            .unwrap();
    }
    let captured = server.received_requests().await.unwrap();
    assert_eq!(captured.len(), 4);
    for pair in captured.as_chunks::<2>().0 {
        assert_eq!(pair[0].method, pair[1].method);
        assert_eq!(pair[0].url, pair[1].url);
        assert_eq!(pair[0].headers, pair[1].headers);
        assert_eq!(pair[0].body, pair[1].body);
    }
    if provider == "anthropic" {
        assert_eq!(captured[0].headers["anthropic-version"], "2023-06-01");
    }
    assert_eq!(captured[3].headers.get(auth_header).unwrap(), auth_value);
}

#[tokio::test]
async fn checked_completion_keeps_redirects_inside_the_privacy_boundary() {
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    let destination = format!("{}/unprepared-route", other.uri());
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(307).insert_header("Location", destination))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/unprepared-route"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "model":"gpt-5","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},
            "finish_reason":"stop"}]
        })))
        .expect(1)
        .mount(&other)
        .await;
    let transport = GenAiTransport::from_providers(["openai"], &BTreeMap::new()).unwrap();
    let request = request(&server, "openai", "gpt-5", None);
    let policy = route_policy("/unprepared-route$");
    let protected = transport
        .prepare_protected(request.clone(), &policy)
        .await
        .unwrap();
    assert!(protected.await.is_err());
    assert!(other.received_requests().await.unwrap().is_empty());
    transport.complete(request).await.unwrap();
    assert_eq!(other.received_requests().await.unwrap().len(), 1);
}

async fn resolved_effort(
    transport: &GenAiTransport,
    request: &LlmRequest,
    middleware: &ResolvedMiddleware,
) -> Option<crate::llm::EffortResolution> {
    transport.resolve_effort(request, middleware).await
}

#[rstest::rstest]
#[case::table_lacks_xhigh("gpt-5", Effort::XHigh, Some("high"))]
#[case::provider_only_level("gpt-5", Effort::None, Some("minimal"))]
#[case::table_lacks_max("gpt-5.4", Effort::Max, Some("xhigh"))]
#[case::supported_as_is("gpt-6.2-sol", Effort::Max, Some("max"))]
#[case::unknown_model("unknown-custom", Effort::High, None)]
#[tokio::test]
async fn resolve_effort_reports_the_level_the_documented_table_selects(
    #[case] model: &str,
    #[case] requested: Effort,
    #[case] resolved: Option<&str>,
) {
    let server = MockServer::start().await;
    let transport = transport_for("openai");

    let resolution = resolved_effort(
        &transport,
        &request(&server, "openai", model, Some(requested)),
        &ResolvedMiddleware::default(),
    )
    .await;

    assert_eq!(
        resolution,
        Some(crate::llm::EffortResolution {
            requested,
            resolved: resolved.map(str::to_string),
        })
    );
}

#[tokio::test]
async fn resolve_effort_is_none_without_a_requested_effort() {
    let server = MockServer::start().await;
    let transport = transport_for("openai");

    let resolution = resolved_effort(
        &transport,
        &request(&server, "openai", "gpt-5", None),
        &ResolvedMiddleware::default(),
    )
    .await;

    assert_eq!(resolution, None);
}

#[tokio::test]
async fn resolve_effort_shares_discovered_capabilities_with_the_completion() {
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
    mount_completion(
        &server,
        "anthropic",
        json!({"output_config": {"effort": "high"}, "thinking": {"type": "adaptive"}}),
        1,
    )
    .await;
    let transport = transport_for("anthropic");
    let req = request(
        &server,
        "anthropic",
        "claude-sonnet-4-6",
        Some(Effort::XHigh),
    );

    let resolution = resolved_effort(&transport, &req, &ResolvedMiddleware::default()).await;
    transport.complete(req).await.unwrap();

    assert_eq!(
        resolution,
        Some(crate::llm::EffortResolution {
            requested: Effort::XHigh,
            resolved: Some("high".into()),
        })
    );
}

#[tokio::test]
async fn protected_resolve_effort_uses_the_prepared_discovery() {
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
    mount_completion(
        &server,
        "anthropic",
        json!({"output_config": {"effort": "high"}}),
        1,
    )
    .await;
    let transport = transport_for("anthropic");
    let policy = route_policy("never-matching-route-fixture");
    let req = request(
        &server,
        "anthropic",
        "claude-sonnet-4-6",
        Some(Effort::XHigh),
    );

    let completion = transport
        .prepare_protected(req.clone(), &policy)
        .await
        .unwrap();
    let probed_before_resolution = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|seen| seen.url.path() == "/v1/models/claude-sonnet-4-6")
        .count();
    let resolution = resolved_effort(&transport, &req, &policy).await;
    completion.await.unwrap();

    // Discovery ran inside `prepare_protected`, through its prepared routes, so
    // `resolve_effort` is a cache hit and sends no probe of its own.
    assert_eq!(probed_before_resolution, 1);
    assert_eq!(
        resolution,
        Some(crate::llm::EffortResolution {
            requested: Effort::XHigh,
            resolved: Some("high".into()),
        })
    );
}
