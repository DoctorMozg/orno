//! Errors before and after the first delta.

use super::*;

// Over the shared 512-byte API-error cap with room for the marker, so a cut body is shorter.
const LONG_MESSAGE_BYTES: usize = 600;

fn long_message() -> String {
    "x".repeat(LONG_MESSAGE_BYTES)
}

async fn mount_status(
    server: &MockServer,
    status: u16,
    error_type: &str,
    limit: Option<u64>,
    count: u64,
) {
    let error = json!({"type": "error", "error": {"type": error_type, "message": "try later"}});
    let mut mock = Mock::given(method("POST"))
        .and(path(ANTHROPIC_ROUTE))
        .respond_with(ResponseTemplate::new(status).set_body_json(error));
    if let Some(limit) = limit {
        mock = mock.up_to_n_times(limit);
    }
    mock.expect(count).mount(server).await;
}

// Display and Debug of every source, so the check finds the text on whichever layer keeps it.
fn error_chain(err: &LlmError) -> String {
    let mut text = format!("{err} {err:?}");
    let mut source = std::error::Error::source(err);
    while let Some(cause) = source {
        write!(text, " {cause} {cause:?}").unwrap();
        source = cause.source();
    }
    text
}

#[rstest]
#[case::overloaded_529(529, "overloaded_error", 1)]
#[case::rate_limited_429(429, "rate_limit_error", 1)]
#[case::unavailable_503_twice(503, "api_error", 2)]
#[tokio::test]
async fn a_transient_status_before_the_first_chunk_is_retried(
    #[case] status: u16,
    #[case] error_type: &str,
    #[case] failures: u64,
) {
    let server = MockServer::start().await;
    mount_status(&server, status, error_type, Some(failures), failures).await;
    mount_stream(&server, hello_stream(), 1).await;

    let (result, texts) = stream_from(&server).await;

    let response = result.expect("the retry reaches the good stream");
    assert_eq!(response.content, "Goodbye");
    assert_eq!(texts, ["Good", "bye"]);
    server.verify().await;
}

// Same status mapping as `complete`; the default policy makes 3 attempts in all.
#[rstest]
#[case::bad_request_400(400, "invalid_request_error", 1)]
#[case::unavailable_503_until_retries_run_out(503, "api_error", 3)]
#[tokio::test]
async fn a_status_error_is_returned_after_the_expected_attempts(
    #[case] status: u16,
    #[case] error_type: &str,
    #[case] requests: u64,
) {
    let server = MockServer::start().await;
    mount_status(&server, status, error_type, None, requests).await;

    let (result, texts) = stream_from(&server).await;

    let err = result.expect_err("every attempt fails");
    assert!(
        matches!(&err, LlmError::ApiError { status: got, body, .. }
            if *got == status && body.contains(error_type)),
        "{err:?}"
    );
    assert!(texts.is_empty(), "{texts:?}");
    server.verify().await;
}

#[tokio::test]
async fn an_error_before_any_delta_is_retried() {
    let server = MockServer::start().await;
    let broken = sse(&[
        message_start(json!({"input_tokens": 4, "output_tokens": 1})),
        error_frame("overloaded_error", "Overloaded"),
    ]);
    mount_stream_at(&server, ANTHROPIC_ROUTE, broken, Some(1), 1).await;
    mount_stream(&server, hello_stream(), 1).await;

    let (result, texts) = stream_from(&server).await;

    let response = result.expect("the retry reaches the good stream");
    assert_eq!(response.content, "Goodbye");
    assert_eq!(texts, ["Good", "bye"]);
    server.verify().await;
}

#[rstest]
#[case::openai_server_error(
    "openai",
    OPENAI_MODEL,
    json!({"error": {"message": "The server had an error", "type": "server_error", "param": null, "code": null}}),
)]
#[case::openrouter_upstream_502(
    "openrouter",
    "openai/gpt-5",
    json!({
        "error": {"code": 502, "message": "Provider disconnected unexpectedly"},
        "choices": [{"index": 0, "delta": {"content": ""}, "finish_reason": "error"}],
    }),
)]
#[tokio::test]
async fn an_openai_dialect_error_before_any_delta_is_retried(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] error: Value,
) {
    let server = MockServer::start().await;
    // The empty role chunk carries no text, so the retry window stays open.
    let role = openai_chunk(json!({"role": "assistant", "content": ""}), None);
    let broken = openai_sse(&[role, error]);
    mount_stream_at(&server, OPENAI_ROUTE, broken, Some(1), 1).await;
    let good = openai_text_stream(&["good", "bye"], None);
    mount_stream_at(&server, OPENAI_ROUTE, good, None, 1).await;

    let (result, texts) = stream_with(&server, provider, model).await;

    let response = result.expect("the retry reaches the good stream");
    assert_eq!(response.content, "goodbye");
    assert_eq!(texts, ["good", "bye"]);
    server.verify().await;
}

// The default policy makes 3 attempts in all, as for an HTTP 429.
#[rstest]
#[case::anthropic(
    "anthropic",
    MODEL,
    ANTHROPIC_ROUTE,
    sse(&[
        message_start(json!({"input_tokens": 4, "output_tokens": 1})),
        error_frame("rate_limit_error", "slow down"),
    ]),
)]
#[case::openai(
    "openai",
    OPENAI_MODEL,
    OPENAI_ROUTE,
    openai_sse(&[json!({"error": {
        "message": "Rate limit reached", "type": "requests", "param": null,
        "code": "rate_limit_exceeded",
    }})]),
)]
#[tokio::test]
async fn a_rate_limit_event_is_rate_limited_once_retries_run_out(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] route: &str,
    #[case] body: String,
) {
    let server = MockServer::start().await;
    mount_stream_at(&server, route, body, None, 3).await;

    let (result, texts) = stream_with(&server, provider, model).await;

    let err = result.expect_err("every attempt is rate-limited");
    assert!(
        matches!(&err, LlmError::RateLimited { provider: got } if got == provider),
        "{err:?}"
    );
    assert!(texts.is_empty(), "{texts:?}");
    server.verify().await;
}

// `expected` is the status and the error type the truncated body must still name.
#[rstest]
#[case::openai_quota(
    "openai",
    OPENAI_MODEL,
    OPENAI_ROUTE,
    openai_sse(&[json!({"error": {
        "type": "insufficient_quota", "code": "insufficient_quota", "message": long_message(),
    }})]),
    (402, "insufficient_quota"),
)]
#[case::anthropic_invalid_request(
    "anthropic",
    MODEL,
    ANTHROPIC_ROUTE,
    sse(&[
        message_start(json!({"input_tokens": 4, "output_tokens": 1})),
        error_frame("invalid_request_error", &long_message()),
    ]),
    (400, "invalid_request_error"),
)]
#[tokio::test]
async fn a_permanent_error_event_is_returned_after_one_attempt(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] route: &str,
    #[case] body: String,
    #[case] expected: (u16, &str),
) {
    let (status, error_type) = expected;
    let server = MockServer::start().await;
    mount_stream_at(&server, route, body, None, 1).await;

    let (result, texts) = stream_with(&server, provider, model).await;

    let err = result.expect_err("the event is permanent");
    assert!(
        matches!(&err, LlmError::ApiError { status: got, body, .. }
            if *got == status
                && body.contains(error_type)
                && body.contains("bytes truncated]")
                && body.len() < LONG_MESSAGE_BYTES),
        "{err:?}"
    );
    assert!(texts.is_empty(), "{texts:?}");
    server.verify().await;
}

#[rstest]
#[case::anthropic_overloaded(
    "anthropic",
    MODEL,
    ANTHROPIC_ROUTE,
    partial_then_error_stream("overloaded_error"),
    (529, "overloaded_error"),
)]
#[case::openai_server_error(
    "openai",
    OPENAI_MODEL,
    OPENAI_ROUTE,
    openai_sse(&[
        openai_chunk(json!({"role": "assistant", "content": "partial "}), None),
        json!({"error": {"type": "server_error", "message": "boom"}}),
    ]),
    (500, "server_error"),
)]
#[tokio::test]
async fn an_error_after_the_first_delta_is_returned_without_a_retry(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] route: &str,
    #[case] body: String,
    #[case] expected: (u16, &str),
) {
    let (status, error_type) = expected;
    let server = MockServer::start().await;
    mount_stream_at(&server, route, body, None, 1).await;

    let (result, texts) = stream_with(&server, provider, model).await;

    let err = result.expect_err("the stream broke after a delta");
    // The provider's error type is the diagnosis; "invalid response" alone would hide it.
    assert!(error_chain(&err).contains(error_type), "{err:?}");
    assert!(
        matches!(&err, LlmError::ApiError { status: got, .. } if *got == status),
        "{err:?}"
    );
    assert_eq!(texts, ["partial "]);
    server.verify().await;
}

#[tokio::test]
async fn a_rate_limit_event_after_the_first_delta_is_rate_limited_without_a_retry() {
    let server = MockServer::start().await;
    mount_stream(&server, partial_then_error_stream("rate_limit_error"), 1).await;

    let (result, texts) = stream_from(&server).await;

    let err = result.expect_err("the stream broke after a delta");
    assert!(
        matches!(&err, LlmError::RateLimited { provider } if provider == "anthropic"),
        "{err:?}"
    );
    assert_eq!(texts, ["partial "]);
    server.verify().await;
}
