//! Error events, their status and usage frames.

use genai::ModelIden;
use genai::adapter::AdapterKind;

use super::super::errors::{error_event_status, is_transient, map_stream_error};
use super::super::usage::UsageFrames;
use super::*;
use crate::llm::genai::convert::{convert_reported_usage, is_transient_status};

fn anthropic_event(error_type: &str) -> Value {
    json!({"type": "error", "error": {"type": error_type, "message": "Overloaded"}})
}

// Classification reads the body shape only, so the adapter here is irrelevant.
fn event_error(body: Value) -> genai::Error {
    genai::Error::ChatResponse {
        model_iden: ModelIden::new(AdapterKind::OpenAI, OPENAI_MODEL),
        body,
    }
}

#[rstest]
#[case::anthropic_overloaded(anthropic_event("overloaded_error"), Some(529), true)]
#[case::anthropic_rate_limit(anthropic_event("rate_limit_error"), Some(429), true)]
#[case::anthropic_api_error(anthropic_event("api_error"), Some(500), true)]
#[case::anthropic_timeout(anthropic_event("timeout_error"), Some(504), true)]
#[case::anthropic_invalid_request(anthropic_event("invalid_request_error"), Some(400), false)]
#[case::anthropic_billing(anthropic_event("billing_error"), Some(402), false)]
#[case::anthropic_auth(anthropic_event("authentication_error"), Some(401), false)]
#[case::anthropic_permission(anthropic_event("permission_error"), Some(403), false)]
#[case::anthropic_not_found(anthropic_event("not_found_error"), Some(404), false)]
#[case::anthropic_too_large(anthropic_event("request_too_large"), Some(413), false)]
#[case::openai_invalid_api_key(json!({"code": "invalid_api_key"}), Some(401), false)]
#[case::openai_credit_exhausted(json!({"code": "credit_balance_exhausted"}), Some(402), false)]
#[case::openai_server_error(json!({"type": "server_error", "code": null, "message": "m"}), Some(500), true)]
#[case::openai_rate_limit_code_wins(json!({"type": "requests", "code": "rate_limit_exceeded"}), Some(429), true)]
#[case::openai_overloaded_code(json!({"type": null, "code": "server_is_overloaded"}), Some(503), true)]
#[case::openai_slow_down(json!({"code": "slow_down"}), Some(429), true)]
#[case::openai_quota(json!({"type": "insufficient_quota", "code": "insufficient_quota"}), Some(402), false)]
#[case::openai_unknown_code_falls_back_to_type(json!({"type": "invalid_request_error", "code": "context_length_exceeded"}), Some(400), false)]
#[case::openrouter_numeric(json!({"code": 502, "message": "Provider disconnected"}), Some(502), true)]
#[case::openrouter_numeric_string(json!({"code": "429"}), Some(429), true)]
#[case::openrouter_wrapped(json!({"error": {"code": 408, "message": "t"}, "choices": []}), Some(408), true)]
#[case::code_out_of_range_falls_back_to_type(json!({"code": 42, "type": "server_error"}), Some(500), true)]
#[case::unknown_type(json!({"type": "error", "error": {"type": "mystery_error"}}), None, false)]
#[case::non_json_frame(Value::String("upstream exploded".into()), None, false)]
#[case::empty(json!({}), None, false)]
fn error_event_status_reads_both_body_shapes(
    #[case] body: Value,
    #[case] status: Option<u16>,
    #[case] transient: bool,
) {
    assert_eq!(error_event_status(&body), status);
    assert_eq!(is_transient(&event_error(body)), transient);
}

#[rstest]
#[case(408, true)]
#[case(425, true)]
#[case(429, true)]
#[case(500, true)]
#[case(503, true)]
#[case(529, true)]
#[case(599, true)]
#[case(200, false)]
#[case(400, false)]
#[case(401, false)]
#[case(402, false)]
#[case(404, false)]
#[case(413, false)]
#[case(407, false)]
#[case(409, true)]
#[case(499, false)]
#[case(600, false)]
fn is_transient_status_matches_the_retry_policy(#[case] status: u16, #[case] transient: bool) {
    assert_eq!(is_transient_status(status), transient);
}

#[test]
fn a_non_json_error_event_is_rejected_with_its_text() {
    let err = map_stream_error(
        "anthropic",
        MODEL,
        event_error(Value::String("upstream exploded".into())),
        &crate::events::Redactor::default(),
    );

    assert!(
        matches!(&err, LlmError::Rejected(text) if text.contains("upstream exploded")),
        "{err:?}"
    );
    assert!(!err.to_string().contains("200"), "{err}");
}

// Same typed errors `complete` gives for the HTTP 401/403/404-model statuses.
#[rstest]
#[case::model_not_found(
    "not_found_error",
    "model: claude-x not found",
    LlmError::ModelNotFound { provider: "anthropic".into(), model: MODEL.into() },
)]
#[case::authentication(
    "authentication_error",
    "invalid x-api-key",
    LlmError::AuthFailed { provider: "anthropic".into() },
)]
#[case::permission(
    "permission_error",
    "key lacks access",
    LlmError::AuthFailed { provider: "anthropic".into() },
)]
fn an_error_event_maps_to_the_typed_error_complete_returns(
    #[case] error_type: &str,
    #[case] message: &str,
    #[case] expected: LlmError,
) {
    let (_, frame) = error_frame(error_type, message);

    let err = map_stream_error(
        "anthropic",
        MODEL,
        event_error(frame),
        &crate::events::Redactor::default(),
    );

    assert_eq!(format!("{err:?}"), format!("{expected:?}"));
}

#[rstest]
#[case::anthropic_delta_overrides_start(
    AdapterKind::Anthropic,
    vec![
        json!({"type": "message_start", "message": {"usage": {"input_tokens": 20, "output_tokens": 1, "cache_read_input_tokens": 30}}}),
        json!({"type": "message_delta", "usage": {"output_tokens": 7}}),
    ],
    Some((Some(50), Some(7), Some(30), None)),
)]
#[case::nulls_do_not_erase(
    AdapterKind::Anthropic,
    vec![
        json!({"type": "message_start", "message": {"usage": {"input_tokens": 20, "output_tokens": 1, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}}),
        json!({"type": "message_delta", "usage": {"output_tokens": 7, "input_tokens": null, "cache_read_input_tokens": null}}),
    ],
    Some((Some(20), Some(7), Some(0), Some(0))),
)]
#[case::openai_nested_details_replaced(
    AdapterKind::OpenAI,
    vec![
        json!({"usage": {"prompt_tokens": 20, "prompt_tokens_details": {"cached_tokens": 5, "cache_write_tokens": 3}}}),
        json!({"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 7, "prompt_tokens_details": {"cached_tokens": 0}}}),
    ],
    Some((Some(20), Some(7), Some(0), None)),
)]
#[case::openai_null_usage_chunks_ignored(
    AdapterKind::OpenAI,
    vec![json!({"choices": [{"delta": {"content": "hi"}}], "usage": null})],
    None,
)]
#[case::ollama_done_line(
    AdapterKind::Ollama,
    vec![
        json!({"message": {"content": "hi"}, "done": false}),
        json!({"done": true, "prompt_eval_count": 20, "eval_count": 7, "prompt_eval_cached_count": 0}),
    ],
    Some((Some(20), Some(7), Some(0), None)),
)]
#[case::no_usage_frames(AdapterKind::Anthropic, vec![json!({"type": "ping"})], None)]
// Anthropic's prompt total is a sum, so one unreadable part makes it unknown.
#[case::anthropic_unreadable_cache_read(
    AdapterKind::Anthropic,
    vec![json!({"usage": {"input_tokens": 20, "output_tokens": 7, "cache_read_input_tokens": -1, "cache_creation_input_tokens": 10}})],
    Some((None, Some(7), None, Some(10))),
)]
#[case::anthropic_unreadable_count_corrected_later(
    AdapterKind::Anthropic,
    vec![
        json!({"message": {"usage": {"input_tokens": 20, "cache_read_input_tokens": "many"}}}),
        json!({"usage": {"output_tokens": 7, "cache_read_input_tokens": 30}}),
    ],
    Some((Some(50), Some(7), Some(30), None)),
)]
#[case::anthropic_sum_too_large(
    AdapterKind::Anthropic,
    vec![json!({"usage": {"input_tokens": u32::MAX, "output_tokens": 7, "cache_read_input_tokens": 1}})],
    Some((None, Some(7), Some(1), None)),
)]
#[case::openai_unreadable_count_replaces_a_good_one(
    AdapterKind::OpenAI,
    vec![
        json!({"usage": {"prompt_tokens": 20, "completion_tokens": 1, "total_tokens": 90}}),
        json!({"usage": {"prompt_tokens": 1.5, "completion_tokens": 7, "total_tokens": 4_294_967_396_u64}}),
    ],
    Some((None, Some(7), None, None)),
)]
#[case::adapter_without_a_reader(
    AdapterKind::Gemini,
    vec![json!({"usage": {"prompt_tokens": 20, "completion_tokens": 7}})],
    None,
)]
fn usage_frames_merge_like_one_raw_body(
    #[case] adapter: AdapterKind,
    #[case] frames: Vec<Value>,
    #[case] expected: Option<ReportedCounts>,
) {
    let sink = UsageFrames::new(true);
    let counts = UsageFrames::new(false);
    for frame in &frames {
        sink.record(adapter, frame);
        counts.record(adapter, frame);
        assert_eq!(
            serde_json::to_value(counts.take_snapshot(adapter)).unwrap(),
            serde_json::to_value(sink.take_snapshot(adapter)).unwrap(),
        );
    }
    assert!(counts.take_body().is_none());

    let reported = sink
        .take_body()
        .and_then(|body| convert_reported_usage(adapter, &body))
        .as_ref()
        .map(reported_counts);
    assert_eq!(reported, expected);
}

/// A total kept from an earlier frame would charge the budget the wrong amount.
#[rstest]
#[case::merged_body(true)]
#[case::counts_only(false)]
fn an_unreadable_total_falls_back_to_the_parts(#[case] keep_body: bool) {
    let frames = UsageFrames::new(keep_body);
    let total_after = |usage: Value| {
        frames.record(AdapterKind::OpenAI, &json!({ "usage": usage }));
        frames
            .take_snapshot(AdapterKind::OpenAI)
            .map(|usage| usage.total_tokens)
    };

    let readable =
        total_after(json!({"prompt_tokens": 20, "completion_tokens": 1, "total_tokens": 90}));
    let unreadable = total_after(
        json!({"prompt_tokens": 1.5, "completion_tokens": 7, "total_tokens": 4_294_967_396_u64}),
    );

    assert_eq!((readable, unreadable), (Some(90), Some(7)));
}

#[test]
fn anthropic_null_cache_field_blocks_single_body_sum_while_streams_ignore_null_deltas() {
    let single = json!({
        "usage": {
            "input_tokens": 20,
            "output_tokens": 7,
            "cache_read_input_tokens": null
        }
    });
    assert_eq!(
        convert_reported_usage(AdapterKind::Anthropic, &single)
            .as_ref()
            .map(reported_counts),
        Some((None, Some(7), None, None))
    );

    let frames = UsageFrames::new(false);
    frames.record(
        AdapterKind::Anthropic,
        &json!({"message": {"usage": {"input_tokens": 20, "cache_read_input_tokens": 30}}}),
    );
    frames.record(
        AdapterKind::Anthropic,
        &json!({"usage": {"output_tokens": 7, "cache_read_input_tokens": null}}),
    );
    let usage = frames
        .take_snapshot(AdapterKind::Anthropic)
        .expect("stream snapshot");
    assert_eq!(
        (
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens
        ),
        (50, 7, Some(30))
    );
}
