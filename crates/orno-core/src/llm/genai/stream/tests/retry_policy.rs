//! Retries of a stream under an agent's own policy.

use super::*;
use crate::pipeline::RetryPolicy;

pub(super) const FAST: RetryPolicy = RetryPolicy {
    max_attempts: 3,
    base_delay_ms: 1,
    max_delay_ms: 20,
};

async fn stream_with_policy(
    server: &MockServer,
    retry: RetryPolicy,
) -> (Result<LlmResponse, LlmError>, Vec<String>) {
    stream_with_deadline(server, retry, None).await
}

async fn stream_with_deadline(
    server: &MockServer,
    retry: RetryPolicy,
    deadline: Option<std::time::Instant>,
) -> (Result<LlmResponse, LlmError>, Vec<String>) {
    let observer = RecordingObserver::default();
    let mut req = request(server);
    req.retry = retry;
    req.deadline = deadline;
    let result = transport().stream(req, &observer).await;
    (result, observer.texts())
}

pub(super) async fn mount_reply(server: &MockServer, reply: ResponseTemplate, limit: Option<u64>) {
    let mut mock = Mock::given(method("POST"))
        .and(path(ANTHROPIC_ROUTE))
        .respond_with(reply);
    if let Some(limit) = limit {
        mock = mock.up_to_n_times(limit);
    }
    mock.mount(server).await;
}

fn error_reply(status: u16, error_type: &str) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_json(
        json!({"type": "error", "error": {"type": error_type, "message": "try later"}}),
    )
}

pub(super) async fn requests(server: &MockServer) -> usize {
    server.received_requests().await.unwrap().len()
}

#[rstest]
#[case::overloaded_529(529, "overloaded_error")]
#[case::conflict_409(409, "invalid_request_error")]
#[tokio::test]
async fn stream_retry_after_a_transient_status_succeeds_on_the_second_request(
    #[case] status: u16,
    #[case] error_type: &str,
) {
    let server = MockServer::start().await;
    mount_reply(&server, error_reply(status, error_type), Some(1)).await;
    mount_reply(&server, sse_reply(hello_stream()), None).await;

    let (result, texts) = stream_with_policy(&server, FAST).await;

    let response = result.unwrap_or_else(|err| panic!("a {status} must be retried: {err:?}"));
    assert_eq!(response.content, "Goodbye");
    assert_eq!(texts, ["Good", "bye"]);
    assert_eq!(requests(&server).await, 2);
}

#[tokio::test]
async fn stream_retry_is_skipped_when_x_should_retry_is_false() {
    let server = MockServer::start().await;
    let reply = error_reply(500, "api_error").insert_header("x-should-retry", "false");
    mount_reply(&server, reply, None).await;

    let (result, texts) = stream_with_policy(&server, FAST).await;

    let err = result.expect_err("the provider said not to retry");
    assert!(
        matches!(err, LlmError::ApiError { status: 500, .. }),
        "{err:?}"
    );
    assert!(texts.is_empty(), "{texts:?}");
    assert_eq!(requests(&server).await, 1);
}

#[tokio::test]
async fn stream_retry_after_header_delays_the_next_attempt() {
    let server = MockServer::start().await;
    let reply = error_reply(503, "api_error").insert_header("retry-after", "1");
    mount_reply(&server, reply, Some(1)).await;
    mount_reply(&server, sse_reply(hello_stream()), None).await;
    let policy = RetryPolicy {
        max_delay_ms: 5_000,
        ..FAST
    };

    let started = std::time::Instant::now();
    let (result, _) = stream_with_policy(&server, policy).await;

    assert_eq!(result.expect("the retry streams").content, "Goodbye");
    assert_eq!(requests(&server).await, 2);
    assert!(
        started.elapsed() >= std::time::Duration::from_secs(1),
        "retry-after was not honored: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn stream_retry_max_attempts_one_sends_a_single_request() {
    let server = MockServer::start().await;
    mount_reply(&server, error_reply(529, "overloaded_error"), None).await;
    let policy = RetryPolicy {
        max_attempts: 1,
        ..FAST
    };

    let (result, _) = stream_with_policy(&server, policy).await;

    result.expect_err("the only attempt fails");
    assert_eq!(requests(&server).await, 1);
}

fn spend_limit_body() -> Value {
    json!({"type": "error", "error": {
        "type": "rate_limit_error",
        "message": "You have reached your specified workspace API usage limits.",
        "error_code": "enforced_spend_limit_reached",
    }})
}

// An in-band event has no headers, so its body alone must name the spend limit.
#[rstest]
#[case::http_429(ResponseTemplate::new(429).set_body_json(spend_limit_body()))]
#[case::in_band_error_event(sse_reply(sse(&[
    message_start(json!({"input_tokens": 4, "output_tokens": 1})),
    ("error", spend_limit_body()),
])))]
#[tokio::test]
async fn stream_retry_is_skipped_and_a_spend_limit_429_is_an_api_error(
    #[case] reply: ResponseTemplate,
) {
    let server = MockServer::start().await;
    mount_reply(&server, reply, None).await;

    let (result, texts) = stream_with_policy(&server, FAST).await;

    let err = result.expect_err("a spend limit does not lift on retry");
    assert!(
        matches!(&err, LlmError::ApiError { status: 429, body: got, .. }
            if got.contains("enforced_spend_limit_reached")),
        "{err:?}"
    );
    assert!(texts.is_empty(), "{texts:?}");
    assert_eq!(requests(&server).await, 1);
}

#[rstest]
#[case::http_429(error_reply(429, "rate_limit_error"))]
#[case::in_band_error_event(sse_reply(sse(&[
    message_start(json!({"input_tokens": 4, "output_tokens": 1})),
    error_frame("rate_limit_error", "slow down"),
])))]
#[tokio::test]
async fn stream_retry_exhausted_on_an_ordinary_429_stays_rate_limited(
    #[case] reply: ResponseTemplate,
) {
    let server = MockServer::start().await;
    mount_reply(&server, reply, None).await;

    let (result, texts) = stream_with_policy(&server, FAST).await;

    let err = result.expect_err("every attempt is rate-limited");
    assert!(
        matches!(&err, LlmError::RateLimited { provider } if provider == "anthropic"),
        "{err:?}"
    );
    assert!(texts.is_empty(), "{texts:?}");
    assert_eq!(requests(&server).await, 3);
}

fn is_unavailable(err: &LlmError) -> bool {
    matches!(err, LlmError::ApiError { status: 503, .. })
}

fn is_rate_limited(err: &LlmError) -> bool {
    matches!(err, LlmError::RateLimited { .. })
}

// max_delay_ms admits the 60 s wait, so only the 1 s deadline can refuse it.
#[rstest]
#[case::unavailable_503(error_reply(503, "api_error"), is_unavailable)]
#[case::rate_limited_429(error_reply(429, "rate_limit_error"), is_rate_limited)]
#[tokio::test]
async fn stream_retry_wait_past_the_deadline_returns_the_provider_error_at_once(
    #[case] reply: ResponseTemplate,
    #[case] expected: fn(&LlmError) -> bool,
) {
    let server = MockServer::start().await;
    mount_reply(&server, reply.insert_header("retry-after", "60"), Some(1)).await;
    mount_reply(&server, sse_reply(hello_stream()), None).await;
    let policy = RetryPolicy {
        max_delay_ms: 120_000,
        ..FAST
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);

    let started = std::time::Instant::now();
    let call = stream_with_deadline(&server, policy, Some(deadline));
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), call).await;

    let (result, texts) = outcome.expect("a wait beyond the deadline must not be slept");
    let err = result.expect_err("the retry that would stream lies past the deadline");
    assert!(expected(&err), "{err:?}");
    assert!(texts.is_empty(), "{texts:?}");
    assert!(
        started.elapsed() < std::time::Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(requests(&server).await, 1);
}

#[tokio::test]
async fn stream_retry_within_a_distant_deadline_still_streams_the_answer() {
    let server = MockServer::start().await;
    mount_reply(&server, error_reply(503, "api_error"), Some(1)).await;
    mount_reply(&server, sse_reply(hello_stream()), None).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_mins(1);

    let (result, texts) = stream_with_deadline(&server, FAST, Some(deadline)).await;

    assert_eq!(
        result
            .expect("a 20 ms backoff fits a 60 s deadline")
            .content,
        "Goodbye"
    );
    assert_eq!(texts, ["Good", "bye"]);
    assert_eq!(requests(&server).await, 2);
}
