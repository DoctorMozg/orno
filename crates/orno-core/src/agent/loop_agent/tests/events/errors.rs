//! Provider errors in events.

use super::*;

#[tokio::test]
async fn transport_error_emits_llm_request_failed_before_propagating() {
    // A transport failure leaves a typed
    // `LlmRequestFailed` on the wire next to the dangling `LlmRequestStarted`.
    // Without this event, a downstream consumer can only see the opaque error
    // chain and cannot tell `auth_failed` from a stray parse error.
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(Arc::new(FailingTransport::auth()), sink.clone());

    let err = agent
        .run("run_test", "n", request())
        .await
        .result
        .expect_err("transport failure must propagate as AgentError");
    match err {
        AgentError::Llm(LlmError::AuthFailed { provider }) => assert_eq!(provider, "openai"),
        other => panic!("expected AgentError::Llm(AuthFailed), got {other:?}"),
    }

    let events = sink.snapshot();
    let mut started_idx = None;
    let mut failed_idx = None;
    for (i, env) in events.iter().enumerate() {
        match &env.event {
            Event::LlmRequestStarted { .. } => started_idx = Some(i),
            Event::LlmRequestFailed { failure, .. } => {
                assert!(
                    matches!(failure, LlmFailure::AuthFailed),
                    "expected AuthFailed classification, got {failure:?}",
                );
                failed_idx = Some(i);
            },
            Event::LlmResponseReceived { .. } => {
                panic!("LlmResponseReceived must not fire on a transport failure");
            },
            _ => {},
        }
    }
    let started = started_idx.expect("LlmRequestStarted must still fire");
    let failed = failed_idx.expect("LlmRequestFailed must fire on transport error");
    assert!(
        started < failed,
        "LlmRequestFailed must follow LlmRequestStarted in stream order",
    );
    let start_wire = serde_json::to_value(&events[started]).unwrap();
    let failure_wire = serde_json::to_value(&events[failed]).unwrap();
    assert_eq!(
        start_wire["schema_version"], 10,
        "llm_request_started is a schema 10 shape"
    );
    assert_eq!(
        failure_wire,
        serde_json::json!({
            "schema_version": 7,
            "seq": events[failed].seq,
            "timestamp": failure_wire["timestamp"],
            "event": {
                "type": "llm_request_failed",
                "run_id": "run_test",
                "node_id": "n",
                "provider": "openai",
                "model": "gpt-5",
                "failure": {"kind": "auth_failed"},
            },
        })
    );
}

const PROVIDER_BODY_CANARY: &str = "provider-error-canary@example.test";
const PROVIDER_CANARY_FRAGMENTS: [&str; 2] = ["provider-error-canary", "example.test"];
const PROVIDER_FAILURE_STATUS: u16 = 422;
// The raw email crosses this cap, while the shorter replacement fits.
const SPLIT_PROVIDER_BODY_CAP: usize = 48;

struct ApiErrorTransport;

#[async_trait::async_trait]
impl LlmTransport for ApiErrorTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        tracing::trace!("provider error fixture entered the transport");
        Err(LlmError::ApiError {
            provider: req.provider.to_string(),
            status: PROVIDER_FAILURE_STATUS,
            body: format!(
                "Validation failed for {PROVIDER_BODY_CANARY} while checking request fields"
            ),
        })
    }
}

async fn run_with_api_error(
    privacy_enabled: bool,
    body_excerpt_max_bytes: usize,
) -> (AgentError, Vec<EventEnvelope>, String) {
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(ApiErrorTransport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes,
        tools: Vec::new(),
    });
    let mut req = request();
    req.middleware = Arc::new(ResolvedMiddleware {
        pii: privacy_enabled.then(|| PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "provider_error_email".into(),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    });

    let (result, traces) = trace_agent_run(&agent, "provider_error", req).await;
    let error = result.expect_err("provider API failure must propagate");
    assert!(traces.contains("provider error fixture entered the transport"));
    (error, sink.snapshot(), traces)
}

fn assert_provider_failure_events(events: &[EventEnvelope], expected_body: &str) {
    let lifecycle: Vec<_> = events
        .iter()
        .filter(|envelope| {
            matches!(
                envelope.event,
                Event::LlmRequestStarted { .. }
                    | Event::LlmRequestFailed { .. }
                    | Event::LlmResponseReceived { .. }
            )
        })
        .collect();
    let [started, failed] = lifecycle.as_slice() else {
        panic!("expected one request start and one failure, got {events:?}");
    };
    assert!(started.seq < failed.seq);
    assert!(matches!(
        &started.event,
        Event::LlmRequestStarted { run_id, node_id, provider, model, prompt_excerpt, .. }
        if run_id == "run_test" && node_id == "provider_error" && provider == "openai"
            && model == "gpt-5" && prompt_excerpt.contains("say hi")
    ));
    assert!(
        matches!(
            &failed.event,
            Event::LlmRequestFailed {
                run_id, node_id, provider, model,
                failure: LlmFailure::ApiError { status, body_excerpt },
            } if run_id == "run_test" && node_id == "provider_error" && provider == "openai"
                && model == "gpt-5" && *status == PROVIDER_FAILURE_STATUS
                && body_excerpt == expected_body
        ),
        "unexpected failed event: {:?}",
        failed.event,
    );
}

#[rstest::rstest]
#[case::privacy_disabled(false, PROVIDER_BODY_CANARY, None)]
#[case::privacy_enabled(true, "[REDACTED:EMAIL]", None)]
#[case::split_privacy_disabled(
    false,
    PROVIDER_BODY_CANARY,
    Some("Validation failed for provider-error-canary@e…")
)]
#[case::split_privacy_enabled(
    true,
    "[REDACTED:EMAIL]",
    Some("Validation failed for [REDACTED:EMAIL] while …")
)]
#[tokio::test]
async fn provider_api_error_preserves_safe_diagnostics(
    #[case] privacy_enabled: bool,
    #[case] expected_recipient: &str,
    #[case] split_excerpt: Option<&str>,
) {
    let cap = if let Some(excerpt) = split_excerpt {
        assert_eq!(excerpt.len(), SPLIT_PROVIDER_BODY_CAP);
        SPLIT_PROVIDER_BODY_CAP
    } else {
        DEFAULT_BODY_EXCERPT_BYTES
    };
    let (error, events, traces) = run_with_api_error(privacy_enabled, cap).await;
    let expected_body =
        format!("Validation failed for {expected_recipient} while checking request fields");
    let AgentError::Llm(LlmError::ApiError {
        provider,
        status,
        body,
    }) = &error
    else {
        panic!("expected typed provider API error, got {error:?}");
    };
    assert_eq!(provider, "openai");
    assert_eq!(*status, PROVIDER_FAILURE_STATUS);
    assert_eq!(body, &expected_body);
    assert!(error.to_string().contains(&expected_body));
    assert_provider_failure_events(&events, split_excerpt.unwrap_or(&expected_body));
    if privacy_enabled {
        let serialized_events = serde_json::to_string(&events).unwrap();
        let mut cause: Option<&dyn std::error::Error> = Some(&error);
        while let Some(error) = cause {
            let diagnostic = format!("{error:?} {error:#}");
            for fragment in PROVIDER_CANARY_FRAGMENTS {
                assert!(!diagnostic.contains(fragment), "{diagnostic}");
            }
            cause = error.source();
        }
        for fragment in PROVIDER_CANARY_FRAGMENTS {
            assert!(!serialized_events.contains(fragment), "{serialized_events}");
            assert!(!traces.contains(fragment), "{traces}");
        }
    }
}

fn provider_failure(kind: &str, text: &str) -> LlmError {
    let provider = text.to_owned();
    match kind {
        "rejected" => LlmError::Rejected(provider),
        "auth_failed" => LlmError::AuthFailed { provider },
        "rate_limited" => LlmError::RateLimited { provider },
        "unknown_provider" => LlmError::ModelNotFound {
            provider,
            model: "gpt-5".into(),
        },
        "unknown_model" => LlmError::ModelNotFound {
            provider: "openai".into(),
            model: provider,
        },
        "transport" => LlmError::Transport(Box::new(std::io::Error::other(provider))),
        "config" => LlmError::ConfigError(provider),
        "parse" => LlmError::ParseError(provider),
        other => panic!("no such provider failure: {other}"),
    }
}

#[rstest::rstest]
fn every_provider_failure_keeps_its_kind_and_loses_private_text(
    #[values(
        "rejected",
        "auth_failed",
        "rate_limited",
        "unknown_provider",
        "unknown_model",
        "transport",
        "config",
        "parse"
    )]
    kind: &str,
) {
    let agent = LoopAgent::with_defaults(Arc::new(DummyTransport), Arc::new(InMemorySink::new()));
    let raw = || provider_failure(kind, &format!("failed for {PROVIDER_BODY_CANARY}"));

    let safe = agent
        .guard
        .protect_llm_error(&response_privacy(PrivacyAction::Redact), raw());
    let untouched = agent
        .guard
        .protect_llm_error(&ResolvedMiddleware::default(), raw());

    let expected = provider_failure(kind, "failed for [REDACTED:EMAIL]");
    assert_eq!(safe.to_string(), expected.to_string());
    assert_eq!(format!("{safe:?}"), format!("{expected:?}"));
    assert_eq!(format!("{untouched:?}"), format!("{:?}", raw()));
}

const ECHOED_SECRET: &str = "sk-echoed-in-error-body";

struct SecretEchoTransport;

#[async_trait::async_trait]
impl LlmTransport for SecretEchoTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        Err(LlmError::ApiError {
            provider: req.provider.to_string(),
            status: 400,
            body: format!("invalid header: Bearer {ECHOED_SECRET}"),
        })
    }
}

#[tokio::test]
async fn provider_error_body_masks_configured_secrets_everywhere() {
    // Providers can echo request headers back in an error body; the secret must
    // not reach the failure event or the error that becomes the node failure.
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(SecretEchoTransport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::new(&BTreeMap::from([(
            "PROVIDER_KEY".to_string(),
            ECHOED_SECRET.to_string(),
        )]))),
        body_excerpt_max_bytes: DEFAULT_BODY_EXCERPT_BYTES,
        tools: Vec::new(),
    });

    let error = agent
        .run("run_test", "n", request())
        .await
        .result
        .expect_err("provider failure must propagate");

    let excerpt = sink
        .snapshot()
        .into_iter()
        .find_map(|envelope| match envelope.event {
            Event::LlmRequestFailed {
                failure: LlmFailure::ApiError { body_excerpt, .. },
                ..
            } => Some(body_excerpt),
            _ => None,
        })
        .expect("LlmRequestFailed must carry the ApiError");
    assert_eq!(excerpt, "invalid header: Bearer ***");
    let message = error.to_string();
    assert!(message.contains("invalid header: Bearer ***"), "{message}");
    assert!(!format!("{error:?}").contains(ECHOED_SECRET), "{error:?}");
}
