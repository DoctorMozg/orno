use super::*;
use crate::llm::{EndpointOverride, GenAiTransportOptions};
use crate::test_support::observer::RecordingObserver;
use serde_json::json;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn without_env_fallback() -> GenAiTransportOptions {
    GenAiTransportOptions {
        env_key_fallback: false,
        ..GenAiTransportOptions::default()
    }
}

fn single_attempt(mut req: LlmRequest) -> LlmRequest {
    req.retry = RetryPolicy {
        max_attempts: 1,
        ..RetryPolicy::default()
    };
    req
}

// Holds whether or not ANTHROPIC_API_KEY is exported: the env is never consulted.
#[rstest::rstest]
#[tokio::test]
async fn env_key_fallback_off_without_a_secret_is_a_config_error(
    #[values(false, true)] streaming: bool,
) {
    let transport = GenAiTransport::from_providers_with_options(
        ["anthropic"],
        &BTreeMap::new(),
        without_env_fallback(),
    )
    .expect("construction succeeds; a base_url agent may not need the key");
    let req = single_attempt(LlmRequest::from_prompt(
        "anthropic",
        "claude-sonnet-4-6",
        "hi",
    ));

    let call = async {
        if streaming {
            transport.stream(req, &RecordingObserver::default()).await
        } else {
            transport.complete(req).await
        }
    };
    let err = tokio::time::timeout(Duration::from_secs(30), call)
        .await
        .expect("a missing key fails without waiting on a provider")
        .expect_err("no key in the secrets map and no env fallback");

    match &err {
        LlmError::ConfigError(msg) => {
            assert!(msg.contains("anthropic"), "{msg}");
            assert!(msg.contains("ANTHROPIC_API_KEY"), "{msg}");
        },
        other => panic!("expected ConfigError, got {other:?}"),
    }
}

#[tokio::test]
async fn env_key_fallback_off_sends_the_secret_map_key_to_a_base_url() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("x-api-key", "sk-from-map"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 2},
        })))
        .expect(1)
        .mount(&server)
        .await;
    let secrets = BTreeMap::from([("ANTHROPIC_API_KEY".to_string(), "sk-from-map".to_string())]);
    let transport = GenAiTransport::from_providers_with_options(
        ["anthropic"],
        &secrets,
        without_env_fallback(),
    )
    .unwrap();
    let mut req = single_attempt(LlmRequest::from_prompt(
        "anthropic",
        "claude-sonnet-4-6",
        "hi",
    ));
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }));

    let out = transport.complete(req).await.expect("the mock answers");

    assert_eq!(out.content, "hello");
}

const ENV_KEY_SENTINEL: &str = "sk-env-only-6b1e0c4d-93f2-4a7e-b5d8-2c9f1e7a3b60";

type AskedNames = Arc<Mutex<Vec<String>>>;

/// An env source that answers `ANTHROPIC_API_KEY` and records every name asked.
fn recording_env() -> (AskedNames, impl Fn(&str) -> Option<String>) {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&asked);
    let lookup = move |name: &str| {
        log.lock().unwrap().push(name.to_string());
        (name == "ANTHROPIC_API_KEY").then(|| ENV_KEY_SENTINEL.to_string())
    };
    (asked, lookup)
}

#[tokio::test]
async fn env_key_read_from_the_environment_is_redacted_from_errors() {
    use std::fmt::Write as _;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "type": "error",
            "error": {"type": "invalid_request_error", "message": format!("bad key {ENV_KEY_SENTINEL}")},
        })))
        .mount(&server)
        .await;
    let (_, lookup) = recording_env();
    let transport = GenAiTransport::from_providers_with_env(
        ["anthropic"],
        &BTreeMap::new(),
        GenAiTransportOptions::default(),
        lookup,
    )
    .expect("anthropic is known");
    let mut req = single_attempt(LlmRequest::from_prompt(
        "anthropic",
        "claude-sonnet-4-6",
        "hi",
    ));
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }));

    let err = transport
        .complete(req)
        .await
        .expect_err("the mock rejects the call");

    assert!(
        matches!(err, LlmError::ApiError { status: 400, .. }),
        "{err:?}"
    );
    let mut text = format!("{err}\n{err:?}");
    let mut source = std::error::Error::source(&err);
    while let Some(cause) = source {
        write!(text, "\n{cause}\n{cause:?}").unwrap();
        source = cause.source();
    }
    assert!(
        !text.contains(ENV_KEY_SENTINEL),
        "an env-resolved key reached the error text: {text}"
    );
    // The key the redactor knows is the key that was sent.
    let seen = server.received_requests().await.expect("recording is on");
    let sent_key = seen
        .first()
        .expect("the call reached the mock")
        .headers
        .get("x-api-key")
        .map(|value| value.to_str().unwrap().to_string());
    assert_eq!(sent_key.as_deref(), Some(ENV_KEY_SENTINEL));
}

#[test]
fn env_key_fallback_off_never_reads_the_environment() {
    let (asked, lookup) = recording_env();

    GenAiTransport::from_providers_with_env(
        ["anthropic", "openai"],
        &BTreeMap::new(),
        without_env_fallback(),
        lookup,
    )
    .expect("construction succeeds without keys");

    let asked = asked.lock().unwrap();
    assert!(asked.is_empty(), "the environment was read for {asked:?}");
}
