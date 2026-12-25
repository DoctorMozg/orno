use super::test_support::{FAST, is_rate_limited, is_unavailable, spend_limit, transport_for};
use super::*;
use crate::agent::{Agent, LoopAgent};
use crate::events::InMemorySink;
use crate::llm::EndpointOverride;
use crate::pipeline::RetryPolicy;
use crate::test_support::agent;
use rstest::rstest;
use serde_json::{Value, json};
use std::time::Instant;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ANTHROPIC_ROUTE: &str = "/v1/messages";
const OPENAI_ROUTE: &str = "/v1/chat/completions";

fn endpoint(server: &MockServer) -> Option<Arc<EndpointOverride>> {
    Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }))
}

fn request(server: &MockServer, retry: RetryPolicy) -> LlmRequest {
    let mut req = LlmRequest::from_prompt("anthropic", "claude-sonnet-4-6", "hi");
    req.endpoint = endpoint(server);
    req.retry = retry;
    req
}

fn answer() -> Value {
    json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
        "usage": {"input_tokens": 5, "output_tokens": 2},
    })
}

fn anthropic_error(error_type: &str) -> Value {
    json!({"type": "error", "error": {"type": error_type, "message": "try later"}})
}

/// `reply` for the first `failures` requests, then a good answer.
async fn mount_then_answer(server: &MockServer, reply: ResponseTemplate, failures: u64) {
    Mock::given(method("POST"))
        .and(path(ANTHROPIC_ROUTE))
        .respond_with(reply)
        .up_to_n_times(failures)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path(ANTHROPIC_ROUTE))
        .respond_with(ResponseTemplate::new(200).set_body_json(answer()))
        .mount(server)
        .await;
}

async fn mount_always(server: &MockServer, reply: ResponseTemplate) {
    Mock::given(method("POST"))
        .and(path(ANTHROPIC_ROUTE))
        .respond_with(reply)
        .mount(server)
        .await;
}

async fn requests(server: &MockServer) -> usize {
    server.received_requests().await.unwrap().len()
}

#[rstest]
#[case::overloaded_529(529, anthropic_error("overloaded_error"))]
#[case::conflict_409(409, anthropic_error("invalid_request_error"))]
#[case::request_timeout_408(408, anthropic_error("timeout_error"))]
#[case::too_early_425(425, anthropic_error("api_error"))]
#[case::rate_limited_429(429, anthropic_error("rate_limit_error"))]
#[case::rate_limited_429_with_another_error_code(
    429,
    rate_limit_with_error_code("concurrency_limit")
)]
#[case::internal_error_500(500, anthropic_error("api_error"))]
#[case::unavailable_503(503, anthropic_error("api_error"))]
#[tokio::test]
async fn retry_transient_status_then_success_takes_two_requests(
    #[case] status: u16,
    #[case] body: Value,
) {
    let server = MockServer::start().await;
    let failure = ResponseTemplate::new(status).set_body_json(body);
    mount_then_answer(&server, failure, 1).await;

    let response = transport_for("anthropic")
        .complete(request(&server, FAST))
        .await
        .unwrap_or_else(|err| panic!("a {status} must be retried into the answer: {err:?}"));

    assert_eq!(response.content, "hello");
    assert_eq!(requests(&server).await, 2);
}

/// Only `enforced_spend_limit_reached` stops a 429 from being retried.
fn rate_limit_with_error_code(code: &str) -> Value {
    json!({"type": "error", "error": {
        "type": "rate_limit_error", "message": "slow down", "error_code": code,
    }})
}

/// The HTTP status the error stands for, when its variant carries one.
fn status_of(err: &LlmError) -> Option<u16> {
    match err {
        LlmError::ApiError { status, .. } => Some(*status),
        LlmError::AuthFailed { .. } => Some(401),
        LlmError::RateLimited { .. } => Some(429),
        _ => None,
    }
}

fn spend_limit_top_level() -> Value {
    json!({
        "error_code": "enforced_spend_limit_reached",
        "error": {"type": "rate_limit_error", "message": "Spend limit reached."},
    })
}

#[rstest]
#[case::server_error_with_x_should_retry_false(
    ResponseTemplate::new(500)
        .insert_header("x-should-retry", "false")
        .set_body_json(anthropic_error("api_error")),
    500
)]
#[case::bad_request_400(
    ResponseTemplate::new(400).set_body_json(anthropic_error("invalid_request_error")),
    400
)]
#[case::unauthorized_401(
    ResponseTemplate::new(401).set_body_json(anthropic_error("authentication_error")),
    401
)]
#[tokio::test]
async fn retry_is_skipped_for_a_non_retryable_response(
    #[case] reply: ResponseTemplate,
    #[case] expected_status: u16,
) {
    let server = MockServer::start().await;
    mount_always(&server, reply).await;

    let err = transport_for("anthropic")
        .complete(request(&server, FAST))
        .await
        .expect_err("the only attempt fails");

    assert_eq!(status_of(&err), Some(expected_status), "{err:?}");
    assert_eq!(requests(&server).await, 1);
}

#[rstest]
#[case::single_attempt(1)]
#[case::three_attempts_include_the_first(3)]
#[tokio::test]
async fn retry_max_attempts_bounds_the_total_requests(#[case] max_attempts: u32) {
    let server = MockServer::start().await;
    mount_always(
        &server,
        ResponseTemplate::new(503).set_body_json(anthropic_error("api_error")),
    )
    .await;
    let policy = RetryPolicy {
        max_attempts,
        ..FAST
    };

    let err = transport_for("anthropic")
        .complete(request(&server, policy))
        .await
        .expect_err("every attempt fails");

    assert!(
        matches!(err, LlmError::ApiError { status: 503, .. }),
        "{err:?}"
    );
    assert_eq!(
        requests(&server).await,
        usize::try_from(max_attempts).unwrap()
    );
}

/// An HTTP-date `secs` seconds from now, in the IMF-fixdate form servers send.
fn http_date_in(secs: i64) -> String {
    let at = time::OffsetDateTime::now_utc() + time::Duration::seconds(secs);
    let weekday = at.weekday().to_string();
    let month = at.month().to_string();
    format!(
        "{}, {:02} {} {} {:02}:{:02}:{:02} GMT",
        &weekday[..3],
        at.day(),
        &month[..3],
        at.year(),
        at.hour(),
        at.minute(),
        at.second(),
    )
}

// The backoff alone would wait at most 20 ms; only the header explains a full second.
#[rstest]
#[case::delta_seconds("1".to_string())]
#[case::http_date(http_date_in(3))]
#[tokio::test]
async fn retry_after_header_delays_the_next_attempt(#[case] retry_after: String) {
    let server = MockServer::start().await;
    let failure = ResponseTemplate::new(503)
        .insert_header("retry-after", retry_after.as_str())
        .set_body_json(anthropic_error("api_error"));
    mount_then_answer(&server, failure, 1).await;
    let policy = RetryPolicy {
        max_delay_ms: 5_000,
        ..FAST
    };

    let started = Instant::now();
    let response = transport_for("anthropic")
        .complete(request(&server, policy))
        .await
        .expect("the retry reaches the answer");

    assert_eq!(response.content, "hello");
    assert_eq!(requests(&server).await, 2);
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "retry-after `{retry_after}` was not honored: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn retry_after_is_capped_by_max_delay_ms() {
    let server = MockServer::start().await;
    let failure = ResponseTemplate::new(503)
        .insert_header("retry-after", "60")
        .set_body_json(anthropic_error("api_error"));
    mount_then_answer(&server, failure, 1).await;
    let policy = RetryPolicy {
        max_delay_ms: 50,
        ..FAST
    };

    let transport = transport_for("anthropic");
    let call = transport.complete(request(&server, policy));
    let outcome = tokio::time::timeout(Duration::from_secs(10), call).await;

    let response = outcome
        .expect("a 60 s retry-after must be cut to max_delay_ms")
        .expect("the retry reaches the answer");
    assert_eq!(response.content, "hello");
}

// A spend limit is a billing stop, not throttling: the script must see the body, not RateLimited.
#[rstest]
#[case::nested_error_code(spend_limit())]
#[case::top_level_error_code(spend_limit_top_level())]
#[tokio::test]
async fn retry_is_skipped_and_a_spend_limit_429_is_an_api_error(#[case] body: Value) {
    let server = MockServer::start().await;
    mount_always(&server, ResponseTemplate::new(429).set_body_json(body)).await;

    let err = transport_for("anthropic")
        .complete(request(&server, FAST))
        .await
        .expect_err("a spend limit does not lift on retry");

    assert!(
        matches!(&err, LlmError::ApiError { status: 429, body: got, .. }
            if got.contains("enforced_spend_limit_reached")),
        "{err:?}"
    );
    assert_eq!(requests(&server).await, 1);
}

#[rstest]
#[case::plain_rate_limit(anthropic_error("rate_limit_error"))]
#[case::another_error_code(rate_limit_with_error_code("concurrency_limit"))]
#[tokio::test]
async fn retry_exhausted_on_an_ordinary_429_stays_rate_limited(#[case] body: Value) {
    let server = MockServer::start().await;
    mount_always(&server, ResponseTemplate::new(429).set_body_json(body)).await;

    let err = transport_for("anthropic")
        .complete(request(&server, FAST))
        .await
        .expect_err("every attempt is rate-limited");

    assert!(
        matches!(&err, LlmError::RateLimited { provider } if provider == "anthropic"),
        "{err:?}"
    );
    assert_eq!(requests(&server).await, 3);
}

// max_delay_ms admits the 60 s wait, so only the 1 s deadline can refuse it.
#[rstest]
#[case::unavailable_503(503, anthropic_error("api_error"), is_unavailable)]
#[case::rate_limited_429(429, anthropic_error("rate_limit_error"), is_rate_limited)]
#[tokio::test]
async fn retry_wait_past_the_deadline_returns_the_provider_error_at_once(
    #[case] status: u16,
    #[case] body: Value,
    #[case] expected: fn(&LlmError) -> bool,
) {
    let server = MockServer::start().await;
    let failure = ResponseTemplate::new(status)
        .insert_header("retry-after", "60")
        .set_body_json(body);
    mount_then_answer(&server, failure, 1).await;
    let policy = RetryPolicy {
        max_delay_ms: 120_000,
        ..FAST
    };
    let mut req = request(&server, policy);
    req.deadline = Some(Instant::now() + Duration::from_secs(1));

    let started = Instant::now();
    let transport = transport_for("anthropic");
    let outcome = tokio::time::timeout(Duration::from_secs(5), transport.complete(req)).await;

    let err = outcome
        .expect("a wait beyond the deadline must not be slept")
        .expect_err("the retry that would answer lies past the deadline");
    assert!(expected(&err), "{err:?}");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(requests(&server).await, 1);
}

#[tokio::test]
async fn retry_within_a_distant_deadline_still_reaches_the_answer() {
    let server = MockServer::start().await;
    let failure = ResponseTemplate::new(503).set_body_json(anthropic_error("api_error"));
    mount_then_answer(&server, failure, 1).await;
    let mut req = request(&server, FAST);
    req.deadline = Some(Instant::now() + Duration::from_mins(1));

    let response = transport_for("anthropic")
        .complete(req)
        .await
        .expect("a 20 ms backoff fits a 60 s deadline");

    assert_eq!(response.content, "hello");
    assert_eq!(requests(&server).await, 2);
}

fn openai_answer() -> Value {
    json!({
        "model": "gpt-4o",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "hello"},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
    })
}

/// Runs one agent turn against an `OpenAI`-dialect mock and returns the body it sent.
/// `gpt-4o` keeps the cap under the `max_tokens` key.
async fn sent_turn_body(max_output_tokens: Option<u32>, max_total_tokens: u64) -> Value {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(OPENAI_ROUTE))
        .respond_with(ResponseTemplate::new(200).set_body_json(openai_answer()))
        .expect(1)
        .mount(&server)
        .await;
    let agent = LoopAgent::with_defaults(
        Arc::new(transport_for("openai")),
        Arc::new(InMemorySink::new()),
    );
    let mut req = agent::request();
    req.model = Arc::from("gpt-4o");
    req.endpoint = endpoint(&server);
    req.policy.max_total_tokens = max_total_tokens;
    req.policy.max_output_tokens = max_output_tokens;

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the mock answers");
    assert_eq!(out.content, "hello");
    let seen = server.received_requests().await.unwrap();
    serde_json::from_slice(&seen[0].body).unwrap()
}

#[rstest]
#[case::max_output_tokens_is_the_smallest_bound(Some(321), 4_000_000, Some(321))]
#[case::unset_with_a_large_budget_sends_no_cap(None, 4_000_000, None)]
#[case::small_budget_below_max_output_tokens(Some(5_000), 1_000, Some(1_000))]
#[tokio::test]
async fn completion_cap_reaches_the_wire_as_max_tokens(
    #[case] max_output_tokens: Option<u32>,
    #[case] max_total_tokens: u64,
    #[case] expected: Option<u64>,
) {
    let body = sent_turn_body(max_output_tokens, max_total_tokens).await;

    assert_eq!(
        body.get("max_tokens").and_then(Value::as_u64),
        expected,
        "{body}"
    );
    assert!(body.get("max_completion_tokens").is_none(), "{body}");
}
