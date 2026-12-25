//! Stream error unboxing, in-band error event status classification, and redacted mapping.

use std::borrow::Cow;

use serde_json::Value;

use super::super::convert::{
    is_spend_limit, is_transient_genai_error, is_transient_status, map_genai_error_redacted,
};
use crate::error::LlmError;
use crate::events::Redactor;
use crate::events::redactor::Keep;

/// genai boxes a failed status of a stream request inside `WebStream`; take
/// it out so it is classified and mapped like the same status from `complete`.
pub(super) fn unbox_stream_error(err: genai::Error) -> genai::Error {
    match err {
        genai::Error::WebStream {
            model_iden,
            cause,
            error,
        } => match error.downcast::<genai::Error>() {
            Ok(inner) => *inner,
            Err(error) => genai::Error::WebStream {
                model_iden,
                cause,
                error,
            },
        },
        other => other,
    }
}

/// An in-band error event is classified by the status it stands for; it
/// has no headers, so only its body can veto a retry.
pub(super) fn is_transient(err: &genai::Error) -> bool {
    match err {
        genai::Error::ChatResponse { body, .. } => error_event_status(body).is_some_and(|status| {
            is_transient_status(status) && !(status == 429 && is_spend_limit(body))
        }),
        other => is_transient_genai_error(other),
    }
}

/// HTTP status an error event stands for. Reads Anthropic's whole frame and
/// the `OpenAI` dialect's inner error object (openai, openrouter).
pub(super) fn error_event_status(body: &Value) -> Option<u16> {
    let error = body.get("error").filter(|e| e.is_object()).unwrap_or(body);
    let code = error.get("code");
    // OpenAI puts the specific reason in `code` (`rate_limit_exceeded` under type `requests`).
    code.and_then(numeric_status)
        .or_else(|| code.and_then(Value::as_str).and_then(status_for_error_name))
        .or_else(|| {
            error
                .get("type")
                .and_then(Value::as_str)
                .and_then(status_for_error_name)
        })
}

/// `OpenRouter`'s numeric `code`, as a number or a numeric string.
fn numeric_status(code: &Value) -> Option<u16> {
    let status = match code {
        Value::Number(number) => u16::try_from(number.as_u64()?).ok()?,
        Value::String(text) => text.parse().ok()?,
        _ => return None,
    };
    (100..=599).contains(&status).then_some(status)
}

/// HTTP status of the error names Anthropic, `OpenAI` and `OpenRouter` document.
fn status_for_error_name(name: &str) -> Option<u16> {
    let status = match name {
        "invalid_request_error" => 400,
        "authentication_error" | "invalid_api_key" => 401,
        "insufficient_quota" | "credit_balance_exhausted" | "billing_error" => 402,
        "permission_error" => 403,
        "not_found_error" => 404,
        "request_too_large" => 413,
        "rate_limit_error" | "rate_limit_exceeded" | "slow_down" => 429,
        "api_error" | "server_error" => 500,
        "server_is_overloaded" => 503,
        "timeout_error" => 504,
        "overloaded_error" => 529,
        _ => return None,
    };
    Some(status)
}

/// Longest excerpt of an error event whose status is unknown.
pub(super) const MAX_REJECTED_EXCERPT_BYTES: usize = 512;

pub(super) fn map_stream_error(
    provider: &str,
    model: &str,
    err: genai::Error,
    redactor: &Redactor,
) -> LlmError {
    let err = match err {
        // Events map like their HTTP status, so a script sees the kind `complete` gives, except
        // quota (402 here, never retried; 429 there) and `slow_down` (429 here; OpenAI sends 503).
        genai::Error::ChatResponse { body, .. } => match error_event_status(&body) {
            Some(status) => error_event_as_http(status, body),
            None => return statusless_event(provider, &body, redactor),
        },
        other => other,
    };
    map_genai_error_redacted(provider, model, err, redactor)
}

/// An error event whose status cannot be told: the reply's 200 says nothing
/// about the failure, so it is a rejection with a redacted, bounded excerpt.
fn statusless_event(provider: &str, body: &Value, redactor: &Redactor) -> LlmError {
    tracing::event!(
        target: "orno_core::llm::genai::stream",
        tracing::Level::WARN,
        llm.provider = %provider,
        "provider stream sent an error event without a status"
    );
    let text = match body {
        Value::String(text) => Cow::Borrowed(text.as_str()),
        other => Cow::Owned(other.to_string()),
    };
    let excerpt = redactor.redact_bounded(&text, MAX_REJECTED_EXCERPT_BYTES, Keep::Head);
    LlmError::Rejected(format!(
        "provider `{provider}` sent a stream error event: {excerpt}"
    ))
}

/// The HTTP error an in-band error event with a known status stands for, so
/// the shared mapper applies its typed variants and body truncation.
fn error_event_as_http(status: u16, body: Value) -> genai::Error {
    let body = match body {
        Value::String(text) => text,
        other => other.to_string(),
    };
    genai::Error::HttpError {
        status: reqwest::StatusCode::from_u16(status).expect("event statuses lie in 100..=599"),
        canonical_reason: String::new(),
        body,
        headers: Box::default(),
    }
}
