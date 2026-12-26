//! Error events that carry no status.

use super::super::errors::MAX_REJECTED_EXCERPT_BYTES;
use super::retry_policy::{FAST, requests};
use super::*;
use crate::llm::genai::test_support::LOOPBACK_KEY;

/// A message that echoes the key and runs well past any excerpt cap.
fn long_echo() -> String {
    format!("echoed {LOOPBACK_KEY} {}", "z".repeat(2000))
}

fn anthropic_statusless_stream() -> String {
    sse(&[
        message_start(json!({"input_tokens": 4, "output_tokens": 1})),
        error_frame("mystery_error", &long_echo()),
    ])
}

fn openai_statusless_stream() -> String {
    openai_sse(&[json!({"error": {"type": "mystery_error", "message": long_echo()}})])
}

#[rstest]
#[case::anthropic("anthropic", MODEL, ANTHROPIC_ROUTE, anthropic_statusless_stream())]
#[case::openai("openai", OPENAI_MODEL, OPENAI_ROUTE, openai_statusless_stream())]
#[tokio::test]
async fn statusless_error_event_is_rejected_without_a_fake_http_200(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] route: &str,
    #[case] body: String,
) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(route))
        .respond_with(sse_reply(body))
        .mount(&server)
        .await;
    let mut req = provider_request(&server, provider, model);
    req.retry = FAST;
    let observer = RecordingObserver::default();

    let err = provider_transport(provider)
        .stream(req, &observer)
        .await
        .expect_err("the stream carried an error event");

    let LlmError::Rejected(text) = &err else {
        panic!("expected Rejected, got {err:?}");
    };
    assert!(text.contains("mystery_error"), "{text}");
    assert!(!text.contains(LOOPBACK_KEY), "{text}");
    let prefix = format!("provider `{provider}` sent a stream error event: ");
    assert!(text.starts_with(&prefix), "{text}");
    assert!(
        text.len() <= prefix.len() + MAX_REJECTED_EXCERPT_BYTES,
        "the excerpt is not bounded: {}",
        text.len()
    );
    let display = format!("{err} {err:?}");
    assert!(
        !display.contains("HTTP 200") && !display.contains("status 200"),
        "{display}"
    );
    assert!(observer.texts().is_empty());
    assert_eq!(
        requests(&server).await,
        1,
        "a statusless event must not be retried"
    );
}
