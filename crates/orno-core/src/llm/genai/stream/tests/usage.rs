//! Token and cache usage reported by a stream.

use super::*;

async fn openai_completed(usage: Value) -> LlmResponse {
    let body = json!({
        "model": OPENAI_MODEL,
        "choices": [{
            "index": 0, "message": {"role": "assistant", "content": "goodbye"},
            "finish_reason": "stop",
        }],
        "usage": usage,
    });
    completed_with("openai", OPENAI_MODEL, OPENAI_ROUTE, body).await
}

/// The provider's own usage report is kept only with cache telemetry; the per-attempt
/// usage that charging reads and the native blocks are kept either way.
#[rstest]
#[case::telemetry_off(false)]
#[case::telemetry_on(true)]
#[tokio::test]
async fn streamed_usage_report_follows_cache_telemetry(#[case] telemetry: bool) {
    let server = MockServer::start().await;
    mount_stream(&server, searched_answer_stream(), 1).await;
    let mut request = request(&server);
    request.cache_telemetry = telemetry;
    let observer = MeteringObserver::default();

    let reply = provider_transport("anthropic")
        .stream(request, &observer)
        .await
        .expect("the mock streams a full message");

    assert_eq!(reply.reported_usage.is_some(), telemetry);
    assert!(reply.usage.is_some_and(|usage| usage.input_tokens == 5));
    assert!(
        observer.last_usage_per_attempt()[0].is_some(),
        "the attempt still reports usage for charging"
    );
    assert!(
        reply
            .raw_blocks
            .iter()
            .any(|block| block.data["type"] == "server_tool_use"),
        "{:?}",
        reply.raw_blocks
    );
}

// Explicit zeros and an absent write are the shapes genai's normalized stream usage gets wrong.
#[rstest]
#[case::warm(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), false, (Some(30), Some(10)))]
#[case::warm_repeated_in_delta(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), true, (Some(30), Some(10)))]
#[case::read_without_write(json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 0}), false, (Some(30), Some(0)))]
#[case::uncached(json!({}), false, (None, None))]
#[case::both_zero(json!({"cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}), false, (Some(0), Some(0)))]
#[case::omitted_write(json!({"cache_read_input_tokens": 30}), false, (Some(30), None))]
#[tokio::test]
async fn streamed_cache_usage_matches_the_complete_path(
    #[case] cache: Value,
    #[case] repeat_in_delta: bool,
    #[case] expected_cache: (Option<u32>, Option<u32>),
) {
    let with_cache = |mut usage: Value| {
        usage
            .as_object_mut()
            .unwrap()
            .extend(cache.as_object().unwrap().clone());
        usage
    };
    let start_usage = with_cache(json!({"input_tokens": 20, "output_tokens": 1}));
    let end_usage = if repeat_in_delta {
        with_cache(json!({"input_tokens": 20, "output_tokens": 7}))
    } else {
        json!({"output_tokens": 7})
    };
    let equivalent = json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [{"type": "text", "text": "goodbye"}], "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": with_cache(json!({"input_tokens": 20, "output_tokens": 7})),
    });

    let (stream_reply, _) = streamed(text_stream(&["good", "bye"], start_usage, end_usage)).await;
    let complete_reply = completed(equivalent).await;

    assert!(complete_reply.reported_usage.is_some());
    assert_eq!(stream_reply.reported_usage, complete_reply.reported_usage);
    // Guards against both paths agreeing on the wrong cache counts.
    assert_eq!(
        stream_reply
            .reported_usage
            .as_ref()
            .map(reported_counts)
            .map(|(_, _, read, write)| (read, write)),
        Some(expected_cache)
    );
    assert_eq!(usage_counts(&stream_reply), usage_counts(&complete_reply));
    assert_eq!(stream_reply.content, "goodbye");
}

/// 20 fresh input tokens, 30 cache reads and 50 cache writes, 40 of them for 1h.
fn anthropic_cache_usage(output_tokens: u32) -> Value {
    json!({
        "input_tokens": 20,
        "output_tokens": output_tokens,
        "cache_read_input_tokens": 30,
        "cache_creation_input_tokens": 50,
        "cache_creation": {"ephemeral_5m_input_tokens": 10, "ephemeral_1h_input_tokens": 40},
    })
}

#[tokio::test]
async fn cache_write_counts_from_an_anthropic_reply_reach_usage() {
    let body = json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [{"type": "text", "text": "goodbye"}], "stop_reason": "end_turn",
        "stop_sequence": null, "usage": anthropic_cache_usage(7),
    });

    let reply = completed(body).await;

    // genai's prompt count is input + reads + writes: 20 + 30 + 50; total adds the 7 output.
    assert_eq!(
        usage_counts(&reply),
        Some((100, 7, 107, Some(30), Some(50), Some(40)))
    );
}

// Anthropic repeats the cache totals in `message_delta` without the TTL breakdown.
#[rstest]
#[case::totals_repeated_in_delta(json!({
    "input_tokens": 20, "output_tokens": 7,
    "cache_read_input_tokens": 30, "cache_creation_input_tokens": 50,
}))]
#[case::output_only_delta(json!({"output_tokens": 7}))]
#[tokio::test]
async fn cache_write_counts_from_an_anthropic_stream_reach_usage(#[case] end_usage: Value) {
    let body = text_stream(&["good", "bye"], anthropic_cache_usage(1), end_usage);

    let (reply, _) = streamed(body).await;

    assert_eq!(
        usage_counts(&reply),
        Some((100, 7, 107, Some(30), Some(50), Some(40)))
    );
    assert_eq!(reply.content, "goodbye");
}

#[rstest]
#[case::cached_zero(
    json!({"prompt_tokens": 20, "completion_tokens": 7, "total_tokens": 27, "prompt_tokens_details": {"cached_tokens": 0}}),
    (Some(20), Some(7), Some(0), None),
)]
#[case::cached_with_write(
    json!({"prompt_tokens": 20, "completion_tokens": 7, "total_tokens": 27, "prompt_tokens_details": {"cached_tokens": 12, "cache_write_tokens": 5}}),
    (Some(20), Some(7), Some(12), Some(5)),
)]
#[case::no_details(
    json!({"prompt_tokens": 20, "completion_tokens": 7, "total_tokens": 27}),
    (Some(20), Some(7), None, None),
)]
#[tokio::test]
async fn openai_streamed_usage_matches_the_complete_path(
    #[case] usage: Value,
    #[case] expected: ReportedCounts,
) {
    let server = MockServer::start().await;
    let body = openai_text_stream(&["good", "bye"], Some(usage.clone()));
    mount_stream_at(&server, OPENAI_ROUTE, body, None, 1).await;

    let (result, texts) = stream_with(&server, "openai", OPENAI_MODEL).await;
    let stream_reply = result.expect("the mock streams a full message");
    let complete_reply = openai_completed(usage).await;

    assert_eq!(stream_reply.reported_usage, complete_reply.reported_usage);
    assert_eq!(
        stream_reply.reported_usage.as_ref().map(reported_counts),
        Some(expected)
    );
    assert_eq!(usage_counts(&stream_reply), usage_counts(&complete_reply));
    assert_eq!(stream_reply.content, "goodbye");
    assert_eq!(texts, ["good", "bye"]);
}

#[tokio::test]
async fn usage_from_a_failed_attempt_stays_out_of_the_retried_reply() {
    let server = MockServer::start().await;
    let broken = sse(&[
        message_start(json!({
            "input_tokens": 4, "output_tokens": 1,
            "cache_read_input_tokens": 99, "cache_creation_input_tokens": 5,
        })),
        error_frame("overloaded_error", "Overloaded"),
    ]);
    mount_stream_at(&server, ANTHROPIC_ROUTE, broken, Some(1), 1).await;
    mount_stream(&server, hello_stream(), 1).await;

    let (result, _) = stream_from(&server).await;

    let response = result.expect("the retry reaches the good stream");
    assert_eq!(
        response.reported_usage,
        Some(ReportedUsage {
            input_tokens: Some(4),
            output_tokens: Some(2),
            cache_read_tokens: None,
            cache_write_tokens: None,
        })
    );
    assert_eq!(response.content, "Goodbye");
    server.verify().await;
}

fn overloaded_after_usage() -> String {
    sse(&[
        message_start(json!({"input_tokens": 7, "output_tokens": 3})),
        error_frame("overloaded_error", "Overloaded"),
    ])
}

/// Each attempt reports its usage before it fails; the reply's usage is the winner's last
/// snapshot. `reply` is `None` when the stream fails.
#[rstest]
#[case::failed_before_the_retry_starts(
    vec![overloaded_after_usage(), hello_stream()],
    &[Some((7, 3, 10)), Some((4, 2, 6))],
    &["Good", "bye"],
    Some((4, 2, 6)),
)]
#[case::failing_after_a_delta(
    vec![partial_then_error_stream("overloaded_error")],
    &[Some((4, 1, 5))],
    &["partial "],
    None,
)]
#[tokio::test]
async fn an_anthropic_attempt_reports_its_usage_even_when_it_fails(
    #[case] bodies: Vec<String>,
    #[case] usage_per_attempt: &[Option<(u32, u32, u32)>],
    #[case] texts: &[&str],
    #[case] reply: Option<(u32, u32, u32)>,
) {
    let server = MockServer::start().await;
    for body in bodies {
        mount_stream_at(&server, ANTHROPIC_ROUTE, body, Some(1), 1).await;
    }

    let (result, observer) = metered_stream(&server, "anthropic", MODEL).await;

    assert_eq!(result.is_ok(), reply.is_some(), "{result:?}");
    let reply_usage = result.ok().and_then(|reply| reply.usage);
    let reply_usage =
        reply_usage.map(|usage| (usage.input_tokens, usage.output_tokens, usage.total_tokens));
    assert_eq!(reply_usage, reply);
    assert_eq!(
        observer.last_usage_per_attempt(),
        usage_per_attempt,
        "{:?}",
        observer.seen()
    );
    assert_eq!(observer.deltas.texts(), texts);
    server.verify().await;
}

#[tokio::test]
async fn a_usage_snapshot_without_a_total_synthesizes_it_from_the_split() {
    let server = MockServer::start().await;
    let body = openai_text_stream(
        &["good", "bye"],
        Some(json!({"prompt_tokens": 100, "completion_tokens": 25})),
    );
    mount_stream_at(&server, OPENAI_ROUTE, body, None, 1).await;

    let (result, observer) = metered_stream(&server, "openai", OPENAI_MODEL).await;

    result.expect("the mock streams a full reply");
    assert_eq!(
        observer.last_usage_per_attempt(),
        [Some((100, 25, 125))],
        "{:?}",
        observer.seen()
    );
    assert_eq!(observer.deltas.texts(), ["good", "bye"]);
}
