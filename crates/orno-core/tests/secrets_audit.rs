//! No value of the transport's secrets map reaches `tracing` spans or
//! events, or the text of an `LlmError` / `AgentError`, on the complete and
//! stream paths. Public API only, as an embedder would drive it.

#[path = "../src/test_support/scoped_dispatch.rs"]
mod scoped_dispatch;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orno_core::agent::{Agent, AgentRequest, LoopAgent};
use orno_core::error::{AgentError, LlmError};
use orno_core::events::InMemorySink;
use orno_core::llm::{
    EndpointOverride, GenAiTransport, LlmRequest, LlmResponse, LlmTransport, StreamDelta,
    StreamObserver,
};
use orno_core::pipeline::RetryPolicy;
use rstest::rstest;
use serde_json::{Value, json};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::fmt::format::FmtSpan;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use scoped_dispatch::scoped_dispatch;

/// The provider key, held in the secrets map as `ANTHROPIC_API_KEY`.
const KEY_SENTINEL: &str = "sentinelA-3f9c1b7e-d24a-4c6e-9b1f-7a2e5d8c0f13";
/// A proxy token, held as `PROXY_TOKEN` and sent as an endpoint header.
const PROXY_SENTINEL: &str = "sentinelB-82d4e6f0-a13c-4b5d-8e7f-1c3a5b7d9e02";
const MODEL: &str = "claude-sonnet-4-6";
const ROUTE: &str = "/v1/messages";
/// The shared cap on `LlmError::ApiError.body`.
const API_ERROR_BODY_CAP: usize = 512;
const FAST: RetryPolicy = RetryPolicy {
    max_attempts: 3,
    base_delay_ms: 1,
    max_delay_ms: 20,
};

#[derive(Clone, Copy, Debug)]
enum CallPath {
    Complete,
    Stream,
}

#[derive(Clone, Copy, Debug)]
enum Reply {
    Success,
    Unauthorized,
    EchoedBadRequest,
    LongBodyStraddlingTheCap,
    EchoedSpendLimit,
}

struct IgnoreDeltas;

impl StreamObserver for IgnoreDeltas {
    fn on_delta(&self, _delta: &StreamDelta) {}
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Run `call` under a TRACE-level JSON subscriber scoped to it alone, so
/// wiremock's own tasks stay out, and return what it logged.
async fn captured<T>(call: impl Future<Output = T>) -> (T, String) {
    let capture = Capture::default();
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_span_events(FmtSpan::FULL)
        .json()
        .finish();
    let out = call.with_subscriber(scoped_dispatch(subscriber)).await;
    let text = String::from_utf8(capture.0.lock().unwrap().clone()).expect("JSON lines");
    (out, text)
}

fn transport() -> GenAiTransport {
    let secrets = BTreeMap::from([
        ("ANTHROPIC_API_KEY".to_string(), KEY_SENTINEL.to_string()),
        ("PROXY_TOKEN".to_string(), PROXY_SENTINEL.to_string()),
    ]);
    GenAiTransport::from_providers(["anthropic"], &secrets).expect("anthropic is known")
}

fn endpoint(server: &MockServer) -> Arc<EndpointOverride> {
    Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::from([("x-proxy-token".to_string(), PROXY_SENTINEL.to_string())]),
    })
}

fn request(server: &MockServer) -> LlmRequest {
    let mut req = LlmRequest::from_prompt("anthropic", MODEL, "hi");
    req.endpoint = Some(endpoint(server));
    req.retry = FAST;
    req
}

async fn call(path: CallPath, req: LlmRequest) -> Result<LlmResponse, LlmError> {
    let transport = transport();
    match path {
        CallPath::Complete => transport.complete(req).await,
        CallPath::Stream => transport.stream(req, &IgnoreDeltas).await,
    }
}

async fn mount(server: &MockServer, reply: ResponseTemplate) {
    Mock::given(method("POST"))
        .and(path(ROUTE))
        .respond_with(reply)
        .mount(server)
        .await;
}

fn success_body() -> Value {
    json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
        "usage": {"input_tokens": 4, "output_tokens": 2},
    })
}

fn success_stream() -> String {
    let frames = [
        json!({"type": "message_start", "message": {
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [], "stop_reason": null, "stop_sequence": null,
            "usage": {"input_tokens": 4, "output_tokens": 1},
        }}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "hello"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 2}}),
        json!({"type": "message_stop"}),
    ];
    frames.iter().fold(String::new(), |mut body, frame| {
        writeln!(
            body,
            "event: {}\ndata: {frame}\n",
            frame["type"].as_str().unwrap()
        )
        .unwrap();
        body
    })
}

/// An Anthropic error body that quotes both secrets back, as a misbehaving proxy might.
fn echoed_error(error_type: &str) -> Value {
    json!({"type": "error", "error": {
        "type": error_type,
        "message": format!("bad key {KEY_SENTINEL} for proxy token {PROXY_SENTINEL}"),
    }})
}

fn echoed_spend_limit() -> Value {
    let mut body = echoed_error("rate_limit_error");
    body["error"]["error_code"] = json!("enforced_spend_limit_reached");
    body
}

/// A body over the cap whose key sentinel spans byte 512, so a cut taken
/// before redaction would leave its first half visible.
fn straddling_body() -> String {
    let head = r#"{"type":"error","error":{"type":"invalid_request_error","message":""#;
    let start = API_ERROR_BODY_CAP - KEY_SENTINEL.len() / 2;
    let mut body = String::from(head);
    body.push_str(&"x".repeat(start - head.len()));
    body.push_str(KEY_SENTINEL);
    body.push_str(&"y".repeat(300));
    body.push_str(r#""}}"#);
    assert_eq!(body.find(KEY_SENTINEL), Some(start));
    assert!((start..start + KEY_SENTINEL.len()).contains(&API_ERROR_BODY_CAP));
    body
}

impl Reply {
    fn template(self, path: CallPath) -> ResponseTemplate {
        match (self, path) {
            (Self::Success, CallPath::Complete) => {
                ResponseTemplate::new(200).set_body_json(success_body())
            },
            (Self::Success, CallPath::Stream) => {
                ResponseTemplate::new(200).set_body_raw(success_stream(), "text/event-stream")
            },
            (Self::Unauthorized, _) => {
                ResponseTemplate::new(401).set_body_json(echoed_error("authentication_error"))
            },
            (Self::EchoedBadRequest, _) => {
                ResponseTemplate::new(400).set_body_json(echoed_error("invalid_request_error"))
            },
            (Self::LongBodyStraddlingTheCap, _) => {
                ResponseTemplate::new(400).set_body_raw(straddling_body(), "application/json")
            },
            (Self::EchoedSpendLimit, _) => {
                ResponseTemplate::new(429).set_body_json(echoed_spend_limit())
            },
        }
    }

    /// The outcome each reply must produce, so a clean text cannot come from a wrong path.
    fn assert_outcome(self, outcome: &Result<LlmResponse, LlmError>) {
        match (self, outcome) {
            (Self::Success, Ok(response)) => assert_eq!(response.content, "hello"),
            (Self::Unauthorized, Err(LlmError::AuthFailed { provider })) => {
                assert_eq!(provider, "anthropic");
            },
            (Self::EchoedBadRequest, Err(LlmError::ApiError { status: 400, .. }))
            | (Self::EchoedSpendLimit, Err(LlmError::ApiError { status: 429, .. })) => {},
            (
                Self::LongBodyStraddlingTheCap,
                Err(LlmError::ApiError {
                    status: 400, body, ..
                }),
            ) => {
                assert!(body.contains("truncated"), "the body was not cut: {body}");
            },
            (reply, outcome) => panic!("{reply:?} produced {outcome:?}"),
        }
    }
}

fn assert_no_secret(text: &str, surface: &str) {
    for secret in [KEY_SENTINEL, PROXY_SENTINEL] {
        assert!(!text.contains(secret), "a secret reached {surface}: {text}");
        let half = &secret[..secret.len() / 2];
        assert!(
            !text.contains(half),
            "half a secret reached {surface}: {text}"
        );
    }
}

/// The capture is not vacuous, genai stayed silent, and no secret was logged.
fn assert_trace_clean(capture: &str) {
    assert!(!capture.is_empty(), "nothing was captured");
    assert!(
        capture.contains("llm.provider"),
        "the transport span is missing from the capture: {capture}"
    );
    for line in capture.lines() {
        let entry: Value = serde_json::from_str(line).expect("each captured line is JSON");
        let target = entry["target"].as_str().unwrap_or_default();
        assert!(
            !target.starts_with("genai"),
            "genai logged past its silencing: {line}"
        );
    }
    assert_no_secret(capture, "tracing");
}

/// Display and Debug of the error and of every error in its `source()` chain.
fn error_chain_text(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = format!("{err}\n{err:?}");
    let mut source = err.source();
    while let Some(cause) = source {
        write!(text, "\n{cause}\n{cause:?}").unwrap();
        source = cause.source();
    }
    text
}

fn assert_error_clean(err: &(dyn std::error::Error + 'static)) {
    assert_no_secret(&error_chain_text(err), "the error text");
}

/// The secrets were really in play: the mock saw both on the wire.
async fn assert_secrets_were_sent(server: &MockServer) {
    let seen = server.received_requests().await.expect("recording is on");
    let first = seen.first().expect("the call reached the mock");
    let header = |name: &str| {
        first
            .headers
            .get(name)
            .map(|value| value.to_str().unwrap().to_string())
    };
    assert_eq!(header("x-api-key").as_deref(), Some(KEY_SENTINEL));
    assert_eq!(header("x-proxy-token").as_deref(), Some(PROXY_SENTINEL));
}

#[rstest]
#[case::success(Reply::Success)]
#[case::unauthorized(Reply::Unauthorized)]
#[case::echoed_bad_request(Reply::EchoedBadRequest)]
#[case::long_body_straddling_the_cap(Reply::LongBodyStraddlingTheCap)]
#[case::echoed_spend_limit(Reply::EchoedSpendLimit)]
#[tokio::test]
async fn transport_keeps_secrets_out_of_traces_and_errors(
    #[case] reply: Reply,
    #[values(CallPath::Complete, CallPath::Stream)] path: CallPath,
) {
    let server = MockServer::start().await;
    mount(&server, reply.template(path)).await;

    let (outcome, capture) = captured(call(path, request(&server))).await;

    reply.assert_outcome(&outcome);
    assert_secrets_were_sent(&server).await;
    assert_trace_clean(&capture);
    if let Err(err) = &outcome {
        assert_error_clean(err);
    }
}

// genai quotes a 2xx stream body that is not SSE in its error text.
#[tokio::test]
async fn stream_non_sse_reply_keeps_secrets_out_of_traces_and_errors() {
    let server = MockServer::start().await;
    mount(
        &server,
        ResponseTemplate::new(200).set_body_json(echoed_error("invalid_request_error")),
    )
    .await;

    let (outcome, capture) = captured(call(CallPath::Stream, request(&server))).await;

    let err = outcome.expect_err("a JSON body is not an event stream");
    assert!(matches!(err, LlmError::Transport(_)), "{err:?}");
    assert_names_the_non_sse_reply(&error_chain_text(&err));
    assert_secrets_were_sent(&server).await;
    assert_trace_clean(&capture);
    assert_error_clean(&err);
}

/// genai keeps this much of a non-SSE body before orno sees it.
const NOT_SSE_BODY_CAP: usize = 4096;
/// Bytes of the key sentinel that land before genai's cut: more than half of it.
const SENTINEL_BYTES_BEFORE_THE_CUT: usize = 30;

/// One line with no SSE field, so genai keeps it verbatim up to its cap,
/// with the key sentinel crossing that cap.
fn non_sse_body_straddling_genai_cap() -> String {
    let head = r#"{"type":"error","message":""#;
    let start = NOT_SSE_BODY_CAP - SENTINEL_BYTES_BEFORE_THE_CUT;
    let mut body = String::from(head);
    body.push_str(&"x".repeat(start - head.len()));
    body.push_str(KEY_SENTINEL);
    body.push_str(&"y".repeat(300));
    body.push_str(r#""}"#);
    assert_eq!(body.find(KEY_SENTINEL), Some(start));
    assert!(SENTINEL_BYTES_BEFORE_THE_CUT > KEY_SENTINEL.len() / 2);
    assert!(start + KEY_SENTINEL.len() > NOT_SSE_BODY_CAP);
    assert!(!body.contains('\n'));
    body
}

/// The error says the stream was not SSE and names the reply's status and content type.
fn assert_names_the_non_sse_reply(chain: &str) {
    assert!(
        chain.contains("server-sent events"),
        "the error does not come from the non-SSE body: {chain}"
    );
    assert!(chain.contains("200"), "the status is not named: {chain}");
    assert!(
        chain.contains("application/json"),
        "the content type is not named: {chain}"
    );
}

// genai cuts the body before orno can redact it, so a key across the cut
// survives as a fragment no redactor can match.
#[tokio::test]
async fn stream_non_sse_reply_with_a_key_across_genai_cap_drops_the_body() {
    let server = MockServer::start().await;
    mount(
        &server,
        ResponseTemplate::new(200)
            .set_body_raw(non_sse_body_straddling_genai_cap(), "application/json"),
    )
    .await;

    let (outcome, capture) = captured(call(CallPath::Stream, request(&server))).await;

    let err = outcome.expect_err("a JSON body is not an event stream");
    assert!(matches!(err, LlmError::Transport(_)), "{err:?}");
    assert_secrets_were_sent(&server).await;
    assert_trace_clean(&capture);
    assert_error_clean(&err);
    assert_names_the_non_sse_reply(&error_chain_text(&err));
}

#[rstest]
#[tokio::test]
async fn deadline_cut_retry_warns_and_fails_without_secrets(
    #[values(CallPath::Complete, CallPath::Stream)] path: CallPath,
) {
    let server = MockServer::start().await;
    let reply = ResponseTemplate::new(503)
        .insert_header("retry-after", "60")
        .set_body_json(echoed_error("api_error"));
    mount(&server, reply).await;
    let mut req = request(&server);
    // max_delay_ms admits the 60 s wait, so only the 1 s deadline refuses it.
    req.retry = RetryPolicy {
        max_delay_ms: 120_000,
        ..FAST
    };
    req.deadline = Some(Instant::now() + Duration::from_secs(1));

    let (outcome, capture) = captured(tokio::time::timeout(
        Duration::from_secs(10),
        call(path, req),
    ))
    .await;

    let err = outcome
        .expect("a wait past the deadline is not slept")
        .expect_err("the only attempt failed");
    assert!(
        matches!(err, LlmError::ApiError { status: 503, .. }),
        "{err:?}"
    );
    assert!(
        capture.contains("would reach the deadline"),
        "the deadline warning is missing: {capture}"
    );
    assert_secrets_were_sent(&server).await;
    assert_trace_clean(&capture);
    assert_error_clean(&err);
}

fn agent_request(server: &MockServer) -> AgentRequest {
    let mut req: AgentRequest = serde_json::from_value(json!({
        "agent_name": "audit",
        "initial_prompt": "hi",
        "provider": "anthropic",
        "model": MODEL,
        "allowed_tools": [],
        "policy": {
            "max_iterations": 2,
            "max_total_tokens": 100_000,
            "max_tool_calls": 0,
            "max_subagent_depth": 0,
            "allow_mutations": false,
            "allow_network": false,
            "max_parse_retries": 0,
        },
    }))
    .expect("a minimal agent request");
    req.endpoint = Some(endpoint(server));
    req.retry = FAST;
    req
}

// `with_defaults` has a no-op redactor, so only the transport can keep the secrets out.
#[rstest]
#[tokio::test]
async fn loop_agent_failure_keeps_secrets_out_of_errors_traces_and_events(
    #[values(false, true)] streaming: bool,
) {
    let server = MockServer::start().await;
    mount(
        &server,
        ResponseTemplate::new(400).set_body_json(echoed_error("invalid_request_error")),
    )
    .await;
    let sink = Arc::new(InMemorySink::new());
    let mut req = agent_request(&server);
    if streaming {
        req.stream = Some(Arc::new(IgnoreDeltas));
    }

    let (run, capture) = captured(async {
        let agent = LoopAgent::with_defaults(Arc::new(transport()), sink.clone());
        agent.run("run_audit", "audit#1", req).await
    })
    .await;

    let err = run.result.expect_err("the provider rejects the call");
    assert!(
        matches!(
            &err,
            AgentError::Llm(LlmError::ApiError { status: 400, .. })
        ),
        "{err:?}"
    );
    assert_secrets_were_sent(&server).await;
    assert_trace_clean(&capture);
    assert_error_clean(&err);
    let events = serde_json::to_string(&sink.snapshot()).expect("events serialize");
    assert_no_secret(&events, "the event stream");
}

/// A gateway credential sent only as an endpoint header, never put in the secrets map.
const HEADER_SENTINEL: &str = "sentinelC-5e9a7d13-b04f-4c28-a6e1-3f8b2d7c9a40";

fn openai_compatible(provider: &str) -> GenAiTransport {
    GenAiTransport::from_providers([provider], &BTreeMap::new()).expect("a built-in provider")
}

// An error body echoing a header credential must not leak it, whatever the header's case.
#[rstest]
#[case::azure_api_key("openai", "api-key", HEADER_SENTINEL.to_string())]
#[case::gateway_x_api_key("openrouter", "X-Api-Key", HEADER_SENTINEL.to_string())]
#[case::bearer_authorization("openai", "Authorization", format!("Bearer {HEADER_SENTINEL}"))]
#[tokio::test]
async fn header_credential_echoed_in_an_error_stays_out_of_the_error(
    #[case] provider: &str,
    #[case] header: &str,
    #[case] value: String,
    #[values(CallPath::Complete, CallPath::Stream)] path_kind: CallPath,
) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"error": {
            "message": format!("rejected credential {HEADER_SENTINEL}"),
            "type": "invalid_request_error",
        }})))
        .mount(&server)
        .await;
    let mut req = LlmRequest::from_prompt(provider, "gpt-5", "hi");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::from([(header.to_string(), value.clone())]),
    }));
    req.retry = FAST;
    let transport = openai_compatible(provider);

    let outcome = match path_kind {
        CallPath::Complete => transport.complete(req).await,
        CallPath::Stream => transport.stream(req, &IgnoreDeltas).await,
    };

    let err = outcome.expect_err("the gateway rejects the call");
    assert!(
        matches!(err, LlmError::ApiError { status: 400, .. }),
        "{err:?}"
    );
    let seen = server.received_requests().await.expect("recording is on");
    assert_eq!(
        seen[0].headers.get(header).map(|v| v.to_str().unwrap()),
        Some(value.as_str()),
        "the credential was sent verbatim"
    );
    let text = error_chain_text(&err);
    assert!(!text.contains(HEADER_SENTINEL), "{text}");
    assert!(
        !text.contains(&HEADER_SENTINEL[..HEADER_SENTINEL.len() / 2]),
        "{text}"
    );
}

// The redactor's own floor for derived patterns: a shorter run is too common to call a leak.
const SECRET_FRAGMENT_BYTES: usize = 8;

fn assert_no_key_fragment(text: &str, surface: &str) {
    for fragment in KEY_SENTINEL.as_bytes().windows(SECRET_FRAGMENT_BYTES) {
        let fragment = std::str::from_utf8(fragment).unwrap();
        assert!(
            !text.contains(fragment),
            "`{fragment}` of the key reached {surface}: {text}"
        );
    }
}

// The key spans byte 512, so any cap taken before redaction leaves a run of it in the excerpt.
#[rstest]
#[tokio::test]
async fn error_body_with_a_key_across_the_cap_leaves_no_key_fragment(
    #[values(CallPath::Complete, CallPath::Stream)] path_kind: CallPath,
) {
    let server = MockServer::start().await;
    mount(
        &server,
        ResponseTemplate::new(400).set_body_raw(straddling_body(), "application/json"),
    )
    .await;

    let (outcome, capture) = captured(call(path_kind, request(&server))).await;

    let err = outcome.expect_err("the provider rejects the call");
    let LlmError::ApiError { status, body, .. } = &err else {
        panic!("expected ApiError, got {err:?}");
    };
    assert_eq!(*status, 400);
    assert!(
        body.contains("bytes truncated]"),
        "the body was not cut: {body}"
    );
    assert_secrets_were_sent(&server).await;
    assert_no_key_fragment(body, "the error body");
    assert_no_key_fragment(&error_chain_text(&err), "the error text");
    assert_no_key_fragment(&capture, "tracing");
}
