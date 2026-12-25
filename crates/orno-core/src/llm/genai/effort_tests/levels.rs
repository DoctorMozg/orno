//! The effort each provider and model gets.

use super::*;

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
        &DestinationPolicy::unrestricted(),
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
        &DestinationPolicy::unrestricted(),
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

    let resolution = resolved_effort(&transport, &req, &DestinationPolicy::unrestricted()).await;
    transport.complete(req).await.unwrap();

    assert_eq!(
        resolution,
        Some(crate::llm::EffortResolution {
            requested: Effort::XHigh,
            resolved: Some("high".into()),
        })
    );
}
