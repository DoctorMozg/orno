//! Standalone unit tests for [`PrivacyGuard`] needing no [`LoopAgent`], transport, or sink.

use std::sync::Arc;

use serde_json::json;

use crate::error::{AgentError, LlmError};
use crate::events::Redactor;
use crate::llm::{LlmRequest, OrnoChatMessage, ReasoningPart};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::vocab::RetryPolicy;

use super::PrivacyGuard;

fn email_middleware(action: PrivacyAction) -> ResolvedMiddleware {
    let settings = PiiSettings {
        recognizers: vec![Recognizer::Email {
            id: "email".into(),
            action,
        }],
        ..PiiSettings::default()
    };
    settings.precompile();
    ResolvedMiddleware {
        pii: Some(settings),
        ..ResolvedMiddleware::default()
    }
}

#[test]
fn guard_protects_provider_request_and_blocks_identity_matches() {
    let redactor = Arc::new(Redactor::default());
    redactor.register("secret-guard-token");
    let guard = PrivacyGuard::new(redactor);
    let middleware = email_middleware(PrivacyAction::Redact);

    let mut request = LlmRequest {
        provider: Arc::from("openai"),
        model: Arc::from("gpt-5-mini"),
        effort: None,
        prompt: Arc::from("contact alice@example.com for details"),
        system: Some(Arc::from("system token secret-guard-token ok")),
        temperature: None,
        max_tokens: None,
        messages: Arc::new(vec![
            OrnoChatMessage::user("msg carol@example.com"),
            OrnoChatMessage::user("mixed dave@example.com secret-guard-token"),
        ]),
        tools: Arc::new(Vec::new()),
        prompt_cache: None,
        endpoint: None,
        retry: RetryPolicy::default(),
        deadline: None,
        cache_telemetry: false,
    };

    guard
        .protect_provider_request(&middleware, &mut request)
        .expect("content matches redact cleanly");
    assert_eq!(&*request.prompt, "contact [REDACTED:EMAIL] for details");
    assert_eq!(request.system.as_deref(), Some("system token *** ok"));
    let OrnoChatMessage::User { content, .. } = &request.messages[0] else {
        panic!("expected user message");
    };
    assert_eq!(content, "msg [REDACTED:EMAIL]");
    let OrnoChatMessage::User { content, .. } = &request.messages[1] else {
        panic!("expected second user message");
    };
    assert_eq!(content, "[REDACTED:EMAIL]");

    request.model = Arc::from("alice@example.com");
    let err = guard
        .protect_provider_request(&middleware, &mut request)
        .expect_err("identity match must block");
    assert!(matches!(err, AgentError::PrivacyBlocked { .. }));
}

#[test]
fn guard_drops_changed_reasoning_parts_and_text_blocks_infallibly() {
    let guard = PrivacyGuard::new(Arc::new(Redactor::default()));
    let middleware = email_middleware(PrivacyAction::Block);
    let parts = vec![
        ReasoningPart::Text {
            text: "saw alice@example.com".into(),
        },
        ReasoningPart::Block {
            data: json!({ "type": "thinking", "thinking": "clean summary" }),
        },
        ReasoningPart::Signature {
            signature: "sig-opaque".into(),
        },
    ];

    let kept = guard.transcript_reasoning(&middleware, "a#1", &parts);

    assert_eq!(kept.len(), 1);
    assert!(matches!(
        &kept[0],
        ReasoningPart::Signature { signature } if signature == "sig-opaque"
    ));
}

#[test]
fn guard_sanitizes_llm_errors_and_clears_blocked_denied_arguments() {
    let redactor = Arc::new(Redactor::default());
    redactor.register("secret-guard-token");
    let guard = PrivacyGuard::new(redactor);
    let redact = email_middleware(PrivacyAction::Redact);
    let block = email_middleware(PrivacyAction::Block);

    let email_err = guard.protect_llm_error(
        &redact,
        LlmError::ApiError {
            provider: "openai".into(),
            status: 500,
            body: "failed for alice@example.com".into(),
        },
    );
    let LlmError::ApiError { body, .. } = email_err else {
        panic!("expected ApiError");
    };
    assert_eq!(body, "failed for [REDACTED:EMAIL]");

    let secret_err = guard.protect_llm_error(
        &redact,
        LlmError::ConfigError("token secret-guard-token rejected".into()),
    );
    let LlmError::ConfigError(message) = secret_err else {
        panic!("expected ConfigError");
    };
    assert_eq!(message, "token *** rejected");

    let mut args = json!({ "target": "alice@example.com" });
    guard.protect_denied_arguments(&block, &mut args);
    assert_eq!(args, json!({}));
}
