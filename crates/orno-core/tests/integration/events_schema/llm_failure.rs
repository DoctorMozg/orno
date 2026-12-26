//! Provider errors redacted and cut to size.

use orno_core::error::LlmError;

use super::*;

#[derive(Debug)]
struct ChainedError {
    message: String,
    source: Option<Box<dyn Error + Send + Sync>>,
}

impl fmt::Display for ChainedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for ChainedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source
            .as_deref()
            .map(|err| err as &(dyn Error + 'static))
    }
}

fn chained_transport_error() -> LlmError {
    let inner = ChainedError {
        message: s("tls handshake unexpected eof"),
        source: None,
    };
    let middle = ChainedError {
        message: s("proxy auth sk-secret-token denied"),
        source: Some(Box::new(inner)),
    };
    let outer = ChainedError {
        message: s("http request failed"),
        source: Some(Box::new(middle)),
    };
    LlmError::Transport(Box::new(outer))
}

#[test]
fn llm_failure_transport_preserves_nested_source_chain_redacts_and_bounds() {
    let err = chained_transport_error();
    let redactor = secret_redactor("sk-secret-token");

    match LlmFailure::from_llm_error(&err, &redactor, 256) {
        LlmFailure::Transport { error } => {
            assert!(
                error.contains("http request failed"),
                "missing outer error: {error}"
            );
            assert!(
                error.contains("proxy auth *** denied"),
                "missing redacted middle cause: {error}"
            );
            assert!(
                error.contains("tls handshake unexpected eof"),
                "missing inner root cause: {error}"
            );
            assert!(
                !error.contains("sk-secret-token"),
                "raw secret leaked: {error}"
            );
        },
        other => panic!("expected Transport, got {other:?}"),
    }

    match LlmFailure::from_llm_error(&err, &redactor, 48) {
        LlmFailure::Transport { error } => {
            assert!(
                error.len() <= 48,
                "bounded error exceeded cap: {} bytes ({error})",
                error.len()
            );
            assert!(
                error.starts_with("http request failed"),
                "head context lost: {error}"
            );
            assert!(
                error.contains("proxy auth ***"),
                "redaction must precede truncation: {error}"
            );
            assert!(error.ends_with('…'), "truncation marker missing: {error}");
            assert!(
                !error.contains("sk-secret"),
                "raw secret leaked after truncation: {error}"
            );
        },
        other => panic!("expected Transport, got {other:?}"),
    }
}

#[test]
fn llm_failure_transport_truncates_multibyte_utf8_chain_on_char_boundary() {
    let inner = ChainedError {
        message: s("sk-tok-42 🦀🦀🦀🦀"),
        source: None,
    };
    let outer = ChainedError {
        message: s("ééé"),
        source: Some(Box::new(inner)),
    };
    let err = LlmError::Transport(Box::new(outer));
    let redactor = secret_redactor("sk-tok-42");

    match LlmFailure::from_llm_error(&err, &redactor, 21) {
        LlmFailure::Transport { error } => {
            assert_eq!(error, "ééé: *** 🦀…");
            assert!(
                error.len() <= 21,
                "multibyte bounded error exceeded cap: {} bytes ({error})",
                error.len()
            );
            assert!(error.ends_with('…'), "truncation marker missing: {error}");
            assert!(
                !error.contains("sk-tok-42"),
                "raw secret leaked in multibyte chain: {error}"
            );
        },
        other => panic!("expected Transport, got {other:?}"),
    }
}

#[rstest]
#[case::config(
    LlmError::ConfigError(format!("cfg secret-tok-999 {}", "z".repeat(200))),
    "config_error",
)]
#[case::parse(
    LlmError::ParseError(format!("parse secret-tok-999 {}", "z".repeat(200))),
    "parse_error",
)]
#[case::rejected_other(
    LlmError::Rejected(format!("rejected secret-tok-999 {}", "z".repeat(200))),
    "other",
)]
fn llm_failure_non_api_variants_redact_before_bounding_to_cap(
    #[case] err: LlmError,
    #[case] expected_kind: &str,
) {
    let redactor = secret_redactor("secret-tok-999");

    let failure = LlmFailure::from_llm_error(&err, &redactor, 64);
    let (kind, message) = match &failure {
        LlmFailure::ConfigError { message } => ("config_error", message.as_str()),
        LlmFailure::ParseError { message } => ("parse_error", message.as_str()),
        LlmFailure::Other { message } => ("other", message.as_str()),
        other => panic!("unexpected failure variant: {other:?}"),
    };

    assert_eq!(kind, expected_kind);
    assert!(message.contains("***"), "secret marker missing: {message}");
    assert!(
        !message.contains("secret-tok-999"),
        "raw secret leaked: {message}"
    );
    assert!(
        message.len() <= 64,
        "message exceeded cap: {} bytes ({message})",
        message.len()
    );
    assert!(
        message.ends_with('…'),
        "truncation marker missing: {message}"
    );
}

#[test]
fn llm_failure_preserves_classification_and_bounded_redacted_api_error() {
    let redactor = secret_redactor("sk-api-secret");
    let classify = |err: &LlmError, cap| LlmFailure::from_llm_error(err, &redactor, cap);

    let auth = LlmError::AuthFailed {
        provider: s("openai"),
    };
    let rate = LlmError::RateLimited {
        provider: s("openai"),
    };
    let missing = LlmError::ModelNotFound {
        provider: s("openai"),
        model: s("gpt-9"),
    };
    assert!(matches!(classify(&auth, 64), LlmFailure::AuthFailed));
    assert!(matches!(classify(&rate, 64), LlmFailure::RateLimited));
    assert!(matches!(classify(&missing, 64), LlmFailure::ModelNotFound));

    let api = LlmError::ApiError {
        provider: s("anthropic"),
        status: 502,
        body: format!("unauthorized sk-api-secret {}", "x".repeat(200)),
    };
    let (status, body_excerpt) = match classify(&api, 48) {
        LlmFailure::ApiError {
            status,
            body_excerpt,
        } => (status, body_excerpt),
        other => panic!("expected ApiError, got {other:?}"),
    };
    assert_eq!(status, 502);
    assert!(
        body_excerpt.starts_with("unauthorized *** "),
        "redaction must precede truncation: {body_excerpt}"
    );
    assert!(
        !body_excerpt.contains("sk-api-secret"),
        "raw secret leaked: {body_excerpt}"
    );
    assert!(
        body_excerpt.len() <= 48,
        "excerpt exceeded cap: {} bytes ({body_excerpt})",
        body_excerpt.len()
    );
    assert!(
        body_excerpt.ends_with('…'),
        "truncation marker missing: {body_excerpt}"
    );
}
