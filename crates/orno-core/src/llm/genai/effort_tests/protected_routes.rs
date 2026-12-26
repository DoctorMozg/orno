//! Effort probes and completions on routes a privacy policy guards.

use super::*;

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
