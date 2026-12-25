//! Replies that are not an event stream.

use genai::ModelIden;
use genai::adapter::AdapterKind;

use super::super::{is_transient, map_stream_error};
use super::retry_policy::{FAST, requests};
use super::*;
use crate::events::Redactor;
use crate::llm::genai::test_support::{
    is_auth_failed, is_model_not_found, is_rate_limited, is_spend_limit, is_unavailable,
    is_unprocessable, openai_error, spend_limit,
};

const KEY: &str = "sentinel-7c1e2a94-5b3d-4f60-8e21-d9a0b4c6f817";
const API_ERROR_BODY_CAP: usize = 512;
/// genai cuts a non-SSE body at 4 KiB and ends it with this marker.
const GENAI_CUT_AT: usize = 4096;
const GENAI_CUT_MARKER: &str = "\n[truncated]";
// The redactor's own floor for derived patterns: a shorter run is too common to call a leak.
const SECRET_FRAGMENT_BYTES: usize = 8;

// genai turns any non-2xx stream reply into `HttpError` before its SSE check, so a non-SSE
// reply with an error status is built directly, bare and boxed as genai yields it.
fn not_sse(status: u16, body: &str) -> genai::Error {
    genai::Error::StreamResponseNotSse {
        status: reqwest::StatusCode::from_u16(status).unwrap(),
        content_type: "application/json".into(),
        body: body.into(),
    }
}

fn boxed(err: genai::Error) -> genai::Error {
    genai::Error::WebStream {
        model_iden: ModelIden::new(AdapterKind::OpenAI, OPENAI_MODEL),
        cause: "stream response is not server-sent events".into(),
        error: Box::new(err),
    }
}

fn shaped(status: u16, body: &str, wrapped: bool) -> genai::Error {
    let err = not_sse(status, body);
    if wrapped { boxed(err) } else { err }
}

#[rstest]
#[case::unavailable_503(503, openai_error("try later"), true)]
#[case::rate_limited_429(429, openai_error("slow down"), true)]
#[case::spend_limit_429(429, spend_limit(), false)]
fn non_sse_reply_is_classified_transient_like_the_same_http_status(
    #[case] status: u16,
    #[case] body: Value,
    #[case] transient: bool,
    #[values(false, true)] wrapped: bool,
) {
    let err = shaped(status, &body.to_string(), wrapped);

    assert_eq!(is_transient(&err), transient);
}

// By hand: genai maps non-2xx to `HttpError` first, so wiremock can't send a non-SSE error.
#[rstest]
#[case::unavailable_503(503, openai_error("try later"), is_unavailable, false)]
#[case::unavailable_503_boxed(503, openai_error("try later"), is_unavailable, true)]
#[case::unauthorized_401_boxed(401, openai_error("bad key"), is_auth_failed, true)]
#[case::forbidden_403_boxed(403, openai_error("no access"), is_auth_failed, true)]
#[case::rate_limited_429_boxed(429, openai_error("slow down"), is_rate_limited, true)]
#[case::spend_limit_429_boxed(429, spend_limit(), is_spend_limit, true)]
#[case::unprocessable_422_boxed(422, openai_error("bad field"), is_unprocessable, true)]
#[case::model_not_found_404_boxed(
    404,
    openai_error("The model `gpt-5` does not exist"),
    is_model_not_found,
    true
)]
fn non_sse_reply_with_an_error_status_maps_like_complete(
    #[case] status: u16,
    #[case] body: Value,
    #[case] expected: fn(&LlmError) -> bool,
    #[case] wrapped: bool,
) {
    let err = shaped(status, &body.to_string(), wrapped);

    let mapped = map_stream_error("openai", OPENAI_MODEL, err, &Redactor::default());

    assert!(expected(&mapped), "{mapped:?}");
}

/// A body as genai cut it: the key spans byte 512, so a cap taken before
/// redaction would leave the key's head in the excerpt.
fn cut_body_with_a_key_across_the_cap() -> String {
    let start = API_ERROR_BODY_CAP - KEY.len() / 2;
    let mut body = String::from(r#"{"error":{"message":""#);
    body.push_str(&"x".repeat(start - body.len()));
    body.push_str(KEY);
    body.push_str(&"y".repeat(GENAI_CUT_AT - body.len()));
    body.push_str(GENAI_CUT_MARKER);
    body
}

#[test]
fn non_sse_error_body_is_redacted_before_the_cap_and_drops_the_cut_marker() {
    let redactor = Redactor::new(&BTreeMap::from([(
        "OPENAI_API_KEY".to_string(),
        KEY.to_string(),
    )]));
    let err = not_sse(400, &cut_body_with_a_key_across_the_cap());

    let mapped = map_stream_error("openai", OPENAI_MODEL, err, &redactor);

    let LlmError::ApiError { status, body, .. } = &mapped else {
        panic!("expected ApiError, got {mapped:?}");
    };
    assert_eq!(*status, 400);
    assert!(!body.contains(GENAI_CUT_MARKER), "{body}");
    let text = format!("{mapped} {mapped:?}");
    for fragment in KEY.as_bytes().windows(SECRET_FRAGMENT_BYTES) {
        let fragment = std::str::from_utf8(fragment).unwrap();
        assert!(!text.contains(fragment), "`{fragment}` survived in {text}");
    }
}

fn json_reply(status: u16, body: &Value) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_raw(body.to_string(), "application/json")
}

async fn openai_stream(server: &MockServer) -> (Result<LlmResponse, LlmError>, Vec<String>) {
    let mut req = provider_request(server, "openai", OPENAI_MODEL);
    req.retry = FAST;
    let observer = RecordingObserver::default();
    let result = provider_transport("openai").stream(req, &observer).await;
    (result, observer.texts())
}

// A real JSON reply (not SSE) with an error status classifies as `complete` does.
#[rstest]
#[case::unauthorized_401(json_reply(401, &openai_error("bad key")), is_auth_failed, 1)]
#[case::forbidden_403(json_reply(403, &openai_error("no access")), is_auth_failed, 1)]
#[case::model_not_found_404(
    json_reply(404, &openai_error("The model `gpt-5` does not exist")),
    is_model_not_found,
    1
)]
#[case::unprocessable_422(json_reply(422, &openai_error("bad field")), is_unprocessable, 1)]
#[case::rate_limited_429(json_reply(429, &openai_error("slow down")), is_rate_limited, 3)]
#[case::spend_limit_429(json_reply(429, &spend_limit()), is_spend_limit, 1)]
#[tokio::test]
async fn non_sse_error_status_classifies_and_retries_like_complete(
    #[case] reply: ResponseTemplate,
    #[case] expected: fn(&LlmError) -> bool,
    #[case] attempts: usize,
) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(OPENAI_ROUTE))
        .respond_with(reply)
        .mount(&server)
        .await;

    let (result, texts) = openai_stream(&server).await;

    let err = result.expect_err("every attempt fails");
    assert!(expected(&err), "{err:?}");
    assert_eq!(requests(&server).await, attempts);
    assert!(texts.is_empty());
}

#[rstest]
#[case::unavailable_503(503)]
#[case::bad_gateway_502(502)]
#[case::too_many_requests_429(429)]
#[tokio::test]
async fn transient_non_sse_reply_is_retried_into_the_stream(#[case] status: u16) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(OPENAI_ROUTE))
        .respond_with(json_reply(status, &openai_error("try later")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(OPENAI_ROUTE))
        .respond_with(sse_reply(openai_text_stream(&["hello"], None)))
        .mount(&server)
        .await;

    let (result, texts) = openai_stream(&server).await;

    let response = result.unwrap_or_else(|err| panic!("a {status} must be retried: {err:?}"));
    assert_eq!(response.content, "hello");
    assert_eq!(texts, ["hello"]);
    assert_eq!(requests(&server).await, 2);
}

#[tokio::test]
async fn non_sse_success_reply_stays_a_transport_error_without_retry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(OPENAI_ROUTE))
        .respond_with(json_reply(200, &openai_error("not a stream")))
        .mount(&server)
        .await;

    let (result, _) = openai_stream(&server).await;

    let err = result.expect_err("a JSON body is not an event stream");
    assert!(matches!(err, LlmError::Transport(_)), "{err:?}");
    assert_eq!(requests(&server).await, 1);
}
