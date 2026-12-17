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

fn route_policy(pattern: &str) -> DestinationPolicy {
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
        "pii":{"recognizers":[{"id":"route_fixture","kind":"regex","pattern":pattern,"action":"redact"}]}
    }))
    .unwrap();
    DestinationPolicy::from_middleware(Arc::new(config.resolve(None)))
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
            if decision.disposition == Disposition::Blocked(BlockReason::Identity)
                && decision.rules.iter().any(|rule| rule.rule_id == "route_fixture")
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
    policy: &DestinationPolicy,
) -> Option<crate::llm::EffortResolution> {
    transport.resolve_effort(request, policy).await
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

/// `reply` for the first probe of the Sonnet metadata route, then the high-only capabilities.
async fn mount_probe_then_high(server: &MockServer, reply: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(SONNET_PROBE))
        .respond_with(reply)
        .up_to_n_times(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(SONNET_PROBE))
        .respond_with(ResponseTemplate::new(200).set_body_json(high_only_capabilities()))
        .mount(server)
        .await;
}

// Documented Sonnet 4.6 offers `max`; the probe offers only `high`, so each result names its source.
#[rstest::rstest]
#[case::unavailable_503(503)]
#[case::rate_limited_429(429)]
#[case::request_timeout_408(408)]
#[case::conflict_409(409)]
#[case::too_early_425(425)]
#[tokio::test]
async fn transient_probe_failure_is_not_cached_and_the_next_resolution_probes_again(
    #[case] status: u16,
) {
    let server = MockServer::start().await;
    mount_probe_then_high(&server, ResponseTemplate::new(status)).await;
    let transport = transport_for("anthropic");
    let req = request(&server, "anthropic", SONNET, Some(Effort::Max));
    let unrestricted = DestinationPolicy::unrestricted();

    let first = resolved_effort(&transport, &req, &unrestricted).await;
    let second = resolved_effort(&transport, &req, &unrestricted).await;

    assert_eq!(first, resolution(Effort::Max, "max"), "documented fallback");
    assert_eq!(
        second,
        resolution(Effort::Max, "high"),
        "probed capabilities"
    );
    assert_eq!(probes(&server, SONNET_PROBE).await, 2);
}

#[tokio::test]
async fn transient_failure_of_a_protected_probe_is_not_cached() {
    let server = MockServer::start().await;
    mount_probe_then_high(&server, ResponseTemplate::new(503)).await;
    mount_completion(
        &server,
        "anthropic",
        json!({"output_config": {"effort": "max"}}),
        1,
    )
    .await;
    mount_completion(
        &server,
        "anthropic",
        json!({"output_config": {"effort": "high"}}),
        1,
    )
    .await;
    let transport = transport_for("anthropic");
    let req = request(&server, "anthropic", SONNET, Some(Effort::Max));
    let policy = route_policy("never-matching-route-fixture");

    for _ in 0..2 {
        transport
            .prepare_protected(req.clone(), &policy)
            .await
            .expect("the destinations pass the policy")
            .await
            .expect("the completion is answered");
    }

    assert_eq!(probes(&server, SONNET_PROBE).await, 2);
}

#[tokio::test]
async fn concurrent_resolutions_after_a_transient_failure_share_one_probe() {
    let server = MockServer::start().await;
    mount_probe_then_high(&server, ResponseTemplate::new(503)).await;
    let transport = transport_for("anthropic");
    let req = request(&server, "anthropic", SONNET, Some(Effort::Max));
    let unrestricted = DestinationPolicy::unrestricted();
    resolved_effort(&transport, &req, &unrestricted).await;
    assert_eq!(probes(&server, SONNET_PROBE).await, 1);

    let (left, right) = tokio::join!(
        resolved_effort(&transport, &req, &unrestricted),
        resolved_effort(&transport, &req, &unrestricted),
    );

    assert_eq!(left, resolution(Effort::Max, "high"));
    assert_eq!(right, resolution(Effort::Max, "high"));
    assert_eq!(probes(&server, SONNET_PROBE).await, 2);
}

// A definitive miss is cached once, and the documented capabilities still apply.
#[rstest::rstest]
#[case::anthropic_not_found(
    "anthropic",
    SONNET,
    SONNET_PROBE,
    ResponseTemplate::new(404).set_body_json(json!({"type": "error", "error": {"type": "not_found_error"}})),
    (Effort::Max, "max")
)]
#[case::anthropic_invalid_json(
    "anthropic",
    SONNET,
    SONNET_PROBE,
    ResponseTemplate::new(200).set_body_raw("not json", "application/json"),
    (Effort::Max, "max")
)]
#[case::openrouter_model_absent(
    "openrouter",
    "openai/gpt-5",
    "/v1/models",
    ResponseTemplate::new(200).set_body_json(json!({"data": [{"id": "other/model"}]})),
    (Effort::XHigh, "high")
)]
#[tokio::test]
async fn definitive_probe_miss_is_cached_and_documented_capabilities_apply(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] route: &str,
    #[case] reply: ResponseTemplate,
    #[case] expected: (Effort, &str),
) {
    let (effort, documented) = expected;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(route))
        .respond_with(reply)
        .mount(&server)
        .await;
    let transport = transport_for(provider);
    let req = request(&server, provider, model, Some(effort));
    let unrestricted = DestinationPolicy::unrestricted();

    let first = resolved_effort(&transport, &req, &unrestricted).await;
    let second = resolved_effort(&transport, &req, &unrestricted).await;

    assert_eq!(first, resolution(effort, documented));
    assert_eq!(second, first);
    assert_eq!(probes(&server, route).await, 1);
}

#[tokio::test]
async fn resolve_effort_under_a_pii_policy_sends_no_probe() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(SONNET_PROBE))
        .respond_with(ResponseTemplate::new(200).set_body_json(high_only_capabilities()))
        .mount(&server)
        .await;
    let transport = transport_for("anthropic");
    let req = request(&server, "anthropic", SONNET, Some(Effort::Max));
    let policy = route_policy("never-matching-route-fixture");
    assert!(!policy.allows_unprepared_probe());

    let resolution = resolved_effort(&transport, &req, &policy).await;

    assert_eq!(resolution.map(|r| r.requested), Some(Effort::Max));
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "an unprepared probe reached the provider"
    );
}

/// A probe route that redirects to `other`, which would answer with capabilities.
async fn mount_redirecting_probe(server: &MockServer, other: &MockServer) {
    let destination = format!("{}{SONNET_PROBE}", other.uri());
    Mock::given(method("GET"))
        .and(path(SONNET_PROBE))
        .respond_with(ResponseTemplate::new(307).insert_header("Location", destination))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(SONNET_PROBE))
        .respond_with(ResponseTemplate::new(200).set_body_json(high_only_capabilities()))
        .mount(other)
        .await;
}

#[tokio::test]
async fn unprepared_probe_does_not_follow_a_redirect() {
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    mount_redirecting_probe(&server, &other).await;
    let transport = transport_for("anthropic");
    let req = request(&server, "anthropic", SONNET, Some(Effort::Max));

    let resolved = resolved_effort(&transport, &req, &DestinationPolicy::unrestricted()).await;

    assert_eq!(probes(&server, SONNET_PROBE).await, 1);
    assert!(other.received_requests().await.unwrap().is_empty());
    assert_eq!(
        resolved,
        resolution(Effort::Max, "max"),
        "only the documented fallback may apply"
    );
}

#[tokio::test]
async fn protected_probe_does_not_follow_a_redirect() {
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    mount_redirecting_probe(&server, &other).await;
    mount_completion(&server, "anthropic", json!({"model": SONNET}), 1).await;
    let transport = transport_for("anthropic");
    let req = request(&server, "anthropic", SONNET, Some(Effort::Max));
    let policy = route_policy("never-matching-route-fixture");

    let completion = transport
        .prepare_protected(req, &policy)
        .await
        .expect("the destinations pass the policy");
    completion.await.expect("the completion is answered");

    assert_eq!(probes(&server, SONNET_PROBE).await, 1);
    assert!(other.received_requests().await.unwrap().is_empty());
}

const API_VERSION: (&str, &str) = ("api-version", "2024-06-01");

fn with_query(mut request: LlmRequest, base: String) -> LlmRequest {
    Arc::make_mut(request.endpoint.as_mut().unwrap()).base_url = Some(base);
    request
}

fn keeps_api_version(url: &reqwest::Url) -> bool {
    url.query_pairs()
        .any(|(name, value)| name == API_VERSION.0 && value == API_VERSION.1)
}

#[rstest::rstest]
#[case::openai("openai", "gpt-5", "/v1", "/v1/chat/completions")]
#[case::openrouter("openrouter", "openai/gpt-5", "/v1/", "/v1/chat/completions")]
#[case::anthropic("anthropic", SONNET, "/v1//", "/v1/messages")]
#[case::ollama("ollama", "local", "", "/api/chat")]
#[tokio::test]
async fn protected_completion_keeps_the_base_url_query(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] base_path: &str,
    #[case] route: &str,
) {
    let server = MockServer::start().await;
    mount_completion(&server, provider, json!({"model": model}), 1).await;
    let secrets = provider_api_key_env(provider)
        .map(|env| (env.to_string(), "fixture-provider-key".into()))
        .into_iter()
        .collect();
    let transport = GenAiTransport::from_providers([provider], &secrets).unwrap();
    let base = format!(
        "{}{base_path}?{}={}",
        server.uri(),
        API_VERSION.0,
        API_VERSION.1
    );
    let req = with_query(request(&server, provider, model, None), base);

    transport
        .prepare_protected(req, &route_policy("never-matching-route-fixture"))
        .await
        .expect("the destinations pass the policy")
        .await
        .expect("the completion is answered");

    let seen = server.received_requests().await.unwrap();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].url.path(), route);
    assert!(keeps_api_version(&seen[0].url), "{}", seen[0].url);
}

#[rstest::rstest]
#[case::openrouter("openrouter", "openai/gpt-5", "/v1", "GET", "/v1/models")]
#[case::anthropic("anthropic", SONNET, "/v1/", "GET", SONNET_PROBE)]
#[case::ollama("ollama", "local", "", "POST", "/api/show")]
#[tokio::test]
async fn unprepared_probe_keeps_the_base_url_query(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] base_path: &str,
    #[case] probe_method: &str,
    #[case] probe_route: &str,
) {
    let server = MockServer::start().await;
    Mock::given(method(probe_method))
        .and(path(probe_route))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    let base = format!(
        "{}{base_path}?{}={}",
        server.uri(),
        API_VERSION.0,
        API_VERSION.1
    );
    let req = with_query(request(&server, provider, model, Some(Effort::High)), base);

    transport_for(provider)
        .resolve_effort(&req, &DestinationPolicy::unrestricted())
        .await;

    let seen = server.received_requests().await.unwrap();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].url.path(), probe_route);
    assert!(keeps_api_version(&seen[0].url), "{}", seen[0].url);
}

#[tokio::test]
async fn protected_probe_keeps_the_base_url_query() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(SONNET_PROBE))
        .respond_with(ResponseTemplate::new(200).set_body_json(high_only_capabilities()))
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
    let base = format!("{}/v1?{}={}", server.uri(), API_VERSION.0, API_VERSION.1);
    let req = with_query(
        request(&server, "anthropic", SONNET, Some(Effort::Max)),
        base,
    );

    transport
        .prepare_protected(req, &route_policy("never-matching-route-fixture"))
        .await
        .expect("the destinations pass the policy")
        .await
        .expect("the completion is answered");

    let seen = server.received_requests().await.unwrap();
    let probe = seen
        .iter()
        .find(|seen| seen.url.path() == SONNET_PROBE)
        .expect("the protected path probed");
    assert!(keeps_api_version(&probe.url), "{}", probe.url);
}

/// A gateway credential sent only as an endpoint header, never put in the secrets map.
const HEADER_CREDENTIAL: &str = "gateway-cred-4b7e9d21-c3a6-4f08-9e5b-81d2a7c4f3e6";

/// The refusal of a protected completion, which is never sent.
async fn protected_refusal(provider: &str, req: LlmRequest) -> AgentError {
    let policy = route_policy("never-matching-route-fixture");
    let Err(err) = transport_for(provider)
        .prepare_protected(req, &policy)
        .await
    else {
        panic!("the destination passed the policy");
    };
    err
}

fn blocked_reason(err: &AgentError) -> &Disposition {
    match err {
        AgentError::PrivacyBlocked { decision } => &decision.disposition,
        other => panic!("expected PrivacyBlocked, got {other:?}"),
    }
}

// A route carrying a header credential must be checked with that credential redacted, and the
// redaction changes the route, so the identity boundary refuses it without echoing the value.
#[rstest::rstest]
#[case::azure_api_key("openai", "gpt-5", "api-key", HEADER_CREDENTIAL.to_string())]
#[case::gateway_x_api_key(
    "openrouter",
    "openai/gpt-5",
    "X-Api-Key",
    HEADER_CREDENTIAL.to_string()
)]
#[case::bearer_authorization(
    "openai",
    "gpt-5",
    "Authorization",
    format!("Bearer {HEADER_CREDENTIAL}")
)]
#[tokio::test]
async fn protected_route_carrying_a_header_credential_is_refused_without_echoing_it(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] credential_header: &str,
    #[case] header_value: String,
) {
    let server = MockServer::start().await;
    let mut req = request(&server, provider, model, None);
    let endpoint = Arc::make_mut(req.endpoint.as_mut().unwrap());
    endpoint
        .headers
        .insert(credential_header.into(), header_value);
    endpoint.base_url = Some(format!("{}/v1?tenant={HEADER_CREDENTIAL}", server.uri()));

    let err = protected_refusal(provider, req).await;

    assert_eq!(
        blocked_reason(&err),
        &Disposition::Blocked(BlockReason::Identity)
    );
    let text = format!("{err} {err:?}");
    assert!(!text.contains(HEADER_CREDENTIAL), "{text}");
    assert!(
        !text.contains(&HEADER_CREDENTIAL[..HEADER_CREDENTIAL.len() / 2]),
        "{text}"
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[rstest::rstest]
#[case::ftp_scheme("ftp://127.0.0.1:9/v1")]
#[case::userinfo("http://user:pw@127.0.0.1:9/v1")]
#[case::missing_host("http://")]
#[tokio::test]
async fn protected_completion_to_a_malformed_base_url_is_refused(#[case] base_url: &str) {
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(base_url.into()),
        headers: BTreeMap::new(),
    }));

    let err = protected_refusal("openai", req).await;

    assert_eq!(
        blocked_reason(&err),
        &Disposition::Blocked(BlockReason::Malformed),
        "{base_url}"
    );
    assert!(!format!("{err} {err:?}").contains("user:pw"), "{err:?}");
}
