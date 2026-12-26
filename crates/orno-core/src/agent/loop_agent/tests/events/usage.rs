//! Cache telemetry and its price.

use super::*;

#[tokio::test]
async fn cache_telemetry_does_not_invent_a_missing_provider_report() {
    use crate::middleware::cache::ReportedUsage;

    let report = ReportedUsage {
        input_tokens: Some(20),
        output_tokens: Some(2),
        cache_read_tokens: Some(5),
        cache_write_tokens: None,
    };
    for (enabled, reported_usage) in [(false, Some(report)), (true, None), (true, Some(report))] {
        let sink = Arc::new(InMemorySink::new());
        let mut response = ScriptedTransport::text_response("stable answer");
        response.reported_usage = reported_usage;
        let agent = LoopAgent::with_defaults(
            Arc::new(ScriptedTransport::new(vec![response])),
            sink.clone(),
        );
        let mut req = request();
        req.price = Some(FIXTURE_PRICE);
        req.middleware = Arc::new(ResolvedMiddleware {
            cache_telemetry: enabled.then(Default::default),
            ..ResolvedMiddleware::default()
        });
        let output = agent
            .run("run_test", "legacy_usage", req)
            .await
            .result
            .unwrap();
        assert_eq!(output.content, "stable answer");
        assert_eq!(
            (
                output.input_tokens,
                output.output_tokens,
                output.total_tokens
            ),
            (10, 5, 15)
        );
        assert!((output.total_cost_usd.unwrap() - 20.0).abs() < 1e-9);
        let events = sink.snapshot();
        let [response]: [&Event; 1] = events
            .iter()
            .map(|envelope| &envelope.event)
            .filter(|event| matches!(event, Event::LlmResponseReceived { .. }))
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let wire = serde_json::to_value(response).unwrap();
        assert_eq!(wire["node_id"], "legacy_usage");
        assert_eq!(
            wire["usage"],
            serde_json::json!({"input_tokens":10,"output_tokens":5,"total_tokens":15})
        );
        assert_eq!(wire["cost_usd"], 20.0);
        if let (true, Some(report)) = (enabled, reported_usage) {
            assert_eq!(
                wire["reported_usage"],
                serde_json::to_value(report).unwrap()
            );
        } else {
            assert!(wire.get("reported_usage").is_none(), "{wire}");
        }
    }
}

/// Per million tokens: input 1M, output 2M, read 0.1M, 5m write 1.25M, 1h write 2M,
/// so a token costs its price in USD.
const CACHE_PRICE: Price = Price {
    input_usd_per_mtok: 1_000_000.0,
    output_usd_per_mtok: 2_000_000.0,
    cache_read_usd_per_mtok: Some(100_000.0),
    cache_write_usd_per_mtok: Some(1_250_000.0),
    cache_write_1h_usd_per_mtok: Some(2_000_000.0),
};

/// 100 prompt tokens (30 reads, 20 writes) and 5 completion tokens.
fn cache_usage(cached: bool, writes_1h: Option<u32>) -> Usage {
    Usage {
        input_tokens: 100,
        output_tokens: 5,
        total_tokens: 105,
        cache_read_tokens: cached.then_some(30),
        cache_write_tokens: cached.then_some(20),
        cache_write_1h_tokens: writes_1h,
    }
}

/// Runs one priced call that reports `usage` and returns its `llm_response_received` wire form.
async fn response_received_wire(
    usage: Usage,
    middleware: ResolvedMiddleware,
) -> (serde_json::Value, AgentOutput) {
    let sink = Arc::new(InMemorySink::new());
    let mut response = ScriptedTransport::text_response("cached answer");
    response.usage = Some(usage);
    let agent = LoopAgent::with_defaults(
        Arc::new(ScriptedTransport::new(vec![response])),
        sink.clone(),
    );
    let mut req = request();
    req.price = Some(CACHE_PRICE);
    req.middleware = Arc::new(middleware);
    let output = agent
        .run("run_test", "cache_usage", req)
        .await
        .result
        .unwrap();
    let events = sink.snapshot();
    let [received]: [&Event; 1] = events
        .iter()
        .map(|envelope| &envelope.event)
        .filter(|event| matches!(event, Event::LlmResponseReceived { .. }))
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    (serde_json::to_value(received).unwrap(), output)
}

// Cached cost: fresh 50 * 1 + reads 30 * 0.1 + 5m writes 15 * 1.25 + 1h writes 5 * 2 + out 5 * 2
// = 50 + 3 + 18.75 + 10 + 10 = 91.75. Uncached: 100 + 10 = 110.
#[rstest::rstest]
#[case::cached(
    true,
    false,
    serde_json::json!({
        "input_tokens": 100, "output_tokens": 5, "total_tokens": 105,
        "cache_read_tokens": 30, "cache_write_tokens": 20, "cache_write_1h_tokens": 5,
    }),
    91.75,
)]
#[case::uncached(
    false,
    false,
    serde_json::json!({"input_tokens": 100, "output_tokens": 5, "total_tokens": 105}),
    110.0,
)]
// pii hides the cache counts from the event but not from pricing.
#[case::cached_under_pii(
    true,
    true,
    serde_json::json!({"input_tokens": 100, "output_tokens": 5, "total_tokens": 105}),
    91.75,
)]
#[tokio::test]
async fn cache_write_counts_reach_the_response_event_unless_pii_is_active(
    #[case] cached: bool,
    #[case] pii: bool,
    #[case] expected_usage: serde_json::Value,
    #[case] expected_cost: f64,
) {
    let middleware = if pii {
        (*response_privacy(PrivacyAction::Redact)).clone()
    } else {
        ResolvedMiddleware::default()
    };

    let (wire, output) =
        response_received_wire(cache_usage(cached, cached.then_some(5)), middleware).await;

    assert_eq!(output.content, "cached answer");
    assert_eq!(wire["usage"], expected_usage);
    let wire_cost = wire["cost_usd"].as_f64().unwrap();
    assert!(
        (wire_cost - expected_cost).abs() < 1e-9,
        "expected {expected_cost}, got {wire_cost}"
    );
    assert!((output.total_cost_usd.unwrap() - expected_cost).abs() < 1e-9);
}

// Unsplit writes, 20 of them: 5m cost = fresh 50 + reads 3 + 20 * 1.25 + out 10 = 88;
// 1h cost = 50 + 3 + 20 * 2 + 10 = 103. A reported split wins over the TTL: 91.75.
#[rstest::rstest]
#[case::no_prompt_cache(None, None, 88.0)]
#[case::default_ttl(Some(PromptCacheSettings { ttl: None }), None, 88.0)]
#[case::five_minute_ttl(Some(PromptCacheSettings { ttl: Some(CacheTtl::FiveMinutes) }), None, 88.0)]
#[case::one_hour_ttl(Some(PromptCacheSettings { ttl: Some(CacheTtl::OneHour) }), None, 103.0)]
#[case::one_hour_ttl_with_split(Some(PromptCacheSettings { ttl: Some(CacheTtl::OneHour) }), Some(5), 91.75)]
#[tokio::test]
async fn cache_write_without_a_ttl_split_is_priced_at_the_prompt_cache_ttl(
    #[case] prompt_cache: Option<PromptCacheSettings>,
    #[case] writes_1h: Option<u32>,
    #[case] expected_cost: f64,
) {
    let middleware = ResolvedMiddleware {
        prompt_cache,
        ..ResolvedMiddleware::default()
    };

    let (wire, output) = response_received_wire(cache_usage(true, writes_1h), middleware).await;

    let wire_cost = wire["cost_usd"].as_f64().unwrap();
    assert!(
        (wire_cost - expected_cost).abs() < 1e-9,
        "expected {expected_cost}, got {wire_cost}"
    );
    assert!((output.total_cost_usd.unwrap() - expected_cost).abs() < 1e-9);
}

#[tokio::test]
async fn agent_output_carries_run_cumulative_cache_counts() {
    let (_, output) =
        response_received_wire(cache_usage(true, Some(5)), ResolvedMiddleware::default()).await;

    assert_eq!(
        (output.cache_read_tokens, output.cache_write_tokens),
        (30, 20)
    );
    // total_tokens is the raw provider count; budget_tokens is what the cache price
    // charges: 105 raw - 30 cache reads + ceil(30 * 0.1) = 78.
    assert_eq!(
        (
            output.input_tokens,
            output.output_tokens,
            output.total_tokens
        ),
        (100, 5, 105)
    );
    assert_eq!(output.budget_tokens, 78);
}

#[tokio::test]
async fn pii_agent_output_carries_no_cache_counts() {
    let (_, output) = response_received_wire(
        cache_usage(true, Some(5)),
        (*response_privacy(PrivacyAction::Redact)).clone(),
    )
    .await;

    assert_eq!(
        (output.cache_read_tokens, output.cache_write_tokens),
        (0, 0)
    );
    let usage = output.usage.expect("the reply reported usage");
    assert_eq!(
        (
            usage.cache_read_tokens,
            usage.cache_write_tokens,
            usage.cache_write_1h_tokens
        ),
        (None, None, None)
    );
    // Plain token counts stay visible under pii.
    assert_eq!(
        (usage.input_tokens, usage.output_tokens, usage.total_tokens),
        (100, 5, 105)
    );
}
