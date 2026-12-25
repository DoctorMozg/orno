//! Which capability probes are cached, shared or repeated.

use super::*;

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
