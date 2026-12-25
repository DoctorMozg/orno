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
fn recording_env() -> (
    AskedNames,
    impl Fn(&str) -> Option<String> + Send + Sync + 'static,
) {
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

#[tokio::test]
async fn ollama_host_is_resolved_through_injected_env_lookup() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "model": "llama3",
            "created_at": "2026-01-01T00:00:00Z",
            "message": {"role": "assistant", "content": "from injected host"},
            "done": true,
            "prompt_eval_count": 4,
            "eval_count": 2
        })))
        .expect(1)
        .mount(&server)
        .await;
    let uri = server.uri();
    let asked: AskedNames = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&asked);
    let transport = GenAiTransport::from_providers_with_env(
        ["ollama"],
        &BTreeMap::new(),
        without_env_fallback(),
        move |name| {
            log.lock().unwrap().push(name.to_string());
            (name == "OLLAMA_HOST").then(|| uri.clone())
        },
    )
    .expect("ollama is known");

    let out = transport
        .complete(single_attempt(LlmRequest::from_prompt(
            "ollama", "llama3", "hi",
        )))
        .await
        .expect("request routed to injected OLLAMA_HOST");

    assert_eq!(out.content, "from injected host");
    assert_eq!(asked.lock().unwrap().as_slice(), ["OLLAMA_HOST"]);
}

#[tokio::test]
async fn prepare_protected_checks_destination_secrets_from_injected_env_lookup() {
    use crate::middleware::privacy::{BlockReason, Disposition, PiiSettings};

    const ROTATED_SENTINEL: &str = "sk-env-rotated-2f9a1d7c-4e11-48b0-9c3a-8d7e6f5a4b3c";
    let current = Arc::new(Mutex::new(None::<String>));
    let reader = Arc::clone(&current);
    let transport = GenAiTransport::from_providers_with_env(
        ["anthropic"],
        &BTreeMap::new(),
        without_env_fallback(),
        move |name| {
            (name == "ANTHROPIC_API_KEY")
                .then(|| reader.lock().unwrap().clone())
                .flatten()
        },
    )
    .expect("anthropic is known");
    let policy = DestinationPolicy::from_pii(Some(PiiSettings::default()));

    // Verify request-time freshness: secrets introduced or rotated after construction are caught.
    for sentinel in [ENV_KEY_SENTINEL, ROTATED_SENTINEL] {
        *current.lock().unwrap() = Some(sentinel.to_string());
        let mut req = single_attempt(LlmRequest::from_prompt(
            "anthropic",
            "claude-sonnet-4-6",
            "hi",
        ));
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("https://proxy.example/{sentinel}/v1")),
            headers: BTreeMap::new(),
        }));
        let Err(err) = transport.prepare_protected(req, &policy).await else {
            panic!("destination carrying env secret `{sentinel}` must be blocked");
        };
        match err {
            AgentError::PrivacyBlocked { decision } => {
                assert_eq!(
                    decision.disposition,
                    Disposition::Blocked(BlockReason::Identity)
                );
            },
            other => panic!("expected PrivacyBlocked, got {other:?}"),
        }
    }
}
