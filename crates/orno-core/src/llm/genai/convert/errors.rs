//! Error classification, `retry-after` parsing, and redacted mapping from `genai::Error`.

use std::time::Duration;

use reqwest::header::{HeaderMap, RETRY_AFTER};
use serde_json::Value;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc2822;

use crate::error::LlmError;
use crate::events::Redactor;
use crate::llm::provider_api_key_env;

/// Whether a failed call is worth another attempt: a response with an [`is_transient_status`]
/// status the provider did not veto, or a connect or timeout failure. Anything else is permanent.
pub(in crate::llm::genai) fn is_transient_genai_error(err: &genai::Error) -> bool {
    use genai::Error as G;
    let response = match err {
        G::HttpError { status, body, .. } => Some((status.as_u16(), body.as_str())),
        G::WebAdapterCall { webc_error, .. } | G::WebModelCall { webc_error, .. } => {
            webc_status(webc_error)
        },
        _ => not_sse_reply(err).map(|reply| (reply.status, without_cut_marker(reply.body).0)),
    };
    if let Some((status, body)) = response {
        if !is_transient_status(status) {
            return false;
        }
        if err.headers().is_some_and(provider_forbids_retry) {
            tracing::event!(
                target: "orno_core::llm::genai::convert",
                tracing::Level::DEBUG,
                http.status_code = status,
                "provider sent x-should-retry: false; not retrying",
            );
            return false;
        }
        // Only a 429 can be a spend limit, so other bodies are never parsed.
        let spend_limit = status == 429
            && serde_json::from_str::<Value>(body).is_ok_and(|body| is_spend_limit(&body));
        if spend_limit {
            tracing::event!(
                target: "orno_core::llm::genai::convert",
                tracing::Level::DEBUG,
                http.status_code = status,
                "provider spend limit reached; not retrying",
            );
        }
        return !spend_limit;
    }
    match err {
        G::WebAdapterCall { webc_error, .. } | G::WebModelCall { webc_error, .. } => {
            matches!(webc_error, genai::webc::Error::Reqwest(e) if e.is_connect() || e.is_timeout())
        },
        // The boxed chain may carry a `reqwest::Error`; an opaque one is
        // permanent so an unknown failure class never spins.
        G::WebStream { error, .. } => error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|e| e.is_connect() || e.is_timeout()),
        _ => false,
    }
}

/// Statuses worth another attempt, as Anthropic's SDK retries them: 408,
/// 409, 425, 429 and every 5xx, Anthropic's 529 "overloaded" included.
pub(in crate::llm::genai) fn is_transient_status(status: u16) -> bool {
    matches!(status, 408 | 409 | 425 | 429 | 500..=599)
}

/// A spend-limit 429 does not lift on retry. Providers put `error_code`
/// inside the `error` object or beside it.
pub(in crate::llm::genai) fn is_spend_limit(body: &Value) -> bool {
    let reached = |value: &Value| {
        value.get("error_code").and_then(Value::as_str) == Some("enforced_spend_limit_reached")
    };
    reached(body) || body.get("error").is_some_and(reached)
}

fn provider_forbids_retry(headers: &HeaderMap) -> bool {
    headers
        .get("x-should-retry")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("false"))
}

/// The wait a failed response asked for in `retry-after`, as delta-seconds
/// or an HTTP-date. A date already past asks for no wait at all.
pub(in crate::llm::genai) fn retry_after(err: &genai::Error) -> Option<Duration> {
    let value = err.headers()?.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(secs) = value.parse::<f64>() {
        return Duration::try_from_secs_f64(secs).ok();
    }
    let Ok(at) = OffsetDateTime::parse(value, &Rfc2822) else {
        tracing::debug!(
            target: "orno_core::llm::genai::convert",
            "unparsable retry-after header; using the backoff instead"
        );
        return None;
    };
    Some(Duration::try_from(at - OffsetDateTime::now_utc()).unwrap_or(Duration::ZERO))
}

/// HTTP status and body of a non-2xx response, which genai reports as
/// `ResponseFailedStatus` nested in `WebModelCall` / `WebAdapterCall`.
fn webc_status(err: &genai::webc::Error) -> Option<(u16, &str)> {
    match err {
        genai::webc::Error::ResponseFailedStatus { status, body, .. } => {
            Some((status.as_u16(), body))
        },
        _ => None,
    }
}

/// Collapse `genai::Error` into the small set of `LlmError` variants
/// callers can reason about. HTTP status codes dispatch to the
/// typed variants (`AuthFailed`, `RateLimited`, `ModelNotFound`);
/// everything else falls through to `ApiError` (wire-level) or
/// `Transport` / `ParseError` (local problem).
pub(in crate::llm::genai) fn map_genai_error(
    provider: &str,
    model: &str,
    err: genai::Error,
) -> LlmError {
    map_genai_error_with(provider, model, err, None)
}

/// [`map_genai_error`] with the secrets in `redactor` scrubbed from every
/// provider-supplied string, the body before it is cut to its cap.
pub(in crate::llm::genai) fn map_genai_error_redacted(
    provider: &str,
    model: &str,
    err: genai::Error,
    redactor: &Redactor,
) -> LlmError {
    map_genai_error_with(provider, model, err, Some(redactor))
}

fn map_genai_error_with(
    provider: &str,
    model: &str,
    err: genai::Error,
    redactor: Option<&Redactor>,
) -> LlmError {
    use genai::Error as G;
    use genai::webc::Error as W;
    let redact =
        |text: &str| redactor.map_or_else(|| text.to_string(), |r| r.redact(text).into_owned());
    if let G::WebModelCall { webc_error, .. } | G::WebAdapterCall { webc_error, .. } = &err
        && let Some((status, body)) = webc_status(webc_error)
    {
        return status_to_error(provider, model, status, &redact(body));
    }
    if let Some(reply) = not_sse_reply(&err) {
        if reply.status >= 400 {
            let body = not_sse_body(reply.body, redactor);
            return status_to_error(provider, model, reply.status, &body);
        }
        return LlmError::Transport(Box::new(GenAiErrorAdapter(format!(
            "stream response is not server-sent events (status {}, content type `{}`); \
             body dropped",
            reply.status,
            redact(reply.content_type),
        ))));
    }
    let mapped = match err {
        G::HttpError { status, body, .. } => {
            return status_to_error(provider, model, status.as_u16(), &redact(&body));
        },
        G::RequiresApiKey { .. } | G::NoAuthData { .. } | G::NoAuthResolver { .. } => {
            missing_api_key(provider, None)
        },
        G::Resolver {
            resolver_error: genai::resolver::Error::ApiKeyEnvNotFound { env_name },
            ..
        } => missing_api_key(provider, Some(&env_name)),
        // Both the raw body and the adapter's cause can include response values.
        G::ChatResponseGeneration { .. } | G::ChatResponse { .. } => {
            LlmError::ParseError("provider returned an invalid chat response".into())
        },
        G::WebModelCall {
            webc_error: W::ResponseFailedInvalidJson { .. } | W::ResponseFailedNotJson { .. },
            ..
        }
        | G::WebAdapterCall {
            webc_error: W::ResponseFailedInvalidJson { .. } | W::ResponseFailedNotJson { .. },
            ..
        } => LlmError::ParseError("provider response was not valid JSON".into()),
        G::NoChatResponse { .. } => {
            LlmError::ParseError("provider returned no chat response".to_string())
        },
        G::StreamParse { serde_error, .. } => LlmError::ParseError(serde_error.to_string()),
        G::SerdeJson(e) => LlmError::ParseError(e.to_string()),
        other => LlmError::Transport(Box::new(GenAiErrorAdapter(redact(&other.to_string())))),
    };
    match mapped {
        LlmError::Rejected(text) => LlmError::Rejected(redact(&text)),
        LlmError::ConfigError(text) => LlmError::ConfigError(redact(&text)),
        LlmError::ParseError(text) => LlmError::ParseError(redact(&text)),
        other => other,
    }
}

/// A stream reply that was not server-sent events.
struct NotSse<'a> {
    status: u16,
    content_type: &'a str,
    /// At most 4 KiB, ending in [`GENAI_CUT_MARKER`] when genai cut it.
    body: &'a str,
}

/// What genai appends to a non-SSE body it cut at 4 KiB.
const GENAI_CUT_MARKER: &str = "\n[truncated]";

/// A non-SSE stream reply, bare or still boxed in `WebStream`.
fn not_sse_reply(err: &genai::Error) -> Option<NotSse<'_>> {
    match err {
        genai::Error::StreamResponseNotSse {
            status,
            content_type,
            body,
        } => Some(NotSse {
            status: status.as_u16(),
            content_type,
            body,
        }),
        genai::Error::WebStream { error, .. } => {
            error.downcast_ref::<genai::Error>().and_then(not_sse_reply)
        },
        _ => None,
    }
}

/// `body` without genai's cut marker, and whether genai cut it.
fn without_cut_marker(body: &str) -> (&str, bool) {
    body.strip_suffix(GENAI_CUT_MARKER)
        .map_or((body, false), |head| (head, true))
}

/// A non-SSE error body ready for [`status_to_error`]: marker removed, then
/// redacted. A key straddling genai's cut leaves only a head no pattern
/// matches, so the bytes such a head could span are dropped first.
fn not_sse_body(body: &str, redactor: Option<&Redactor>) -> String {
    let (body, cut) = without_cut_marker(body);
    let Some(redactor) = redactor else {
        return body.to_string();
    };
    let kept = if cut {
        &body[..body.floor_char_boundary(body.len().saturating_sub(redactor.max_secret_len()))]
    } else {
        body
    };
    redactor.redact(kept).into_owned()
}

/// A request that never had a credential to send. `env_name` is the
/// variable genai looked for; otherwise the provider's conventional one.
pub(super) fn missing_api_key(provider: &str, env_name: Option<&str>) -> LlmError {
    let hint = match env_name.or_else(|| provider_api_key_env(provider)) {
        Some(env) => format!("set `{env}` in the environment or declare it under `secrets:`"),
        None => "provide credentials for it".to_string(),
    };
    LlmError::ConfigError(format!("no API key for provider `{provider}`; {hint}"))
}

/// Providers word a bad model name differently, but all of them say
/// "model" in the 404 body. A 404 without it is a wrong endpoint, such
/// as a mistyped `OLLAMA_HOST`.
fn is_model_not_found_body(body: &str) -> bool {
    body.to_ascii_lowercase().contains("model")
}

pub(super) fn status_to_error(provider: &str, model: &str, status: u16, body: &str) -> LlmError {
    match status {
        401 | 403 => LlmError::AuthFailed {
            provider: provider.to_string(),
        },
        404 if is_model_not_found_body(body) => LlmError::ModelNotFound {
            provider: provider.to_string(),
            model: model.to_string(),
        },
        // A spend limit is a billing stop the script must read, not throttling to wait out.
        429 if !serde_json::from_str::<Value>(body).is_ok_and(|body| is_spend_limit(&body)) => {
            LlmError::RateLimited {
                provider: provider.to_string(),
            }
        },
        _ => LlmError::ApiError {
            provider: provider.to_string(),
            status,
            body: truncate_api_err_body(body),
        },
    }
}

/// In-memory cap on `LlmError::ApiError.body`, so a multi-megabyte HTML error
/// page does not follow the error chain; the head holds the JSON message.
pub(super) const MAX_API_ERR_BODY_BYTES: usize = 512;

/// Keeps the body's head up to the cap, cut back to a UTF-8 boundary, and
/// names the dropped byte count so a cut body is never mistaken for a short one.
fn truncate_api_err_body(body: &str) -> String {
    if body.len() <= MAX_API_ERR_BODY_BYTES {
        return body.to_string();
    }
    let end = body.floor_char_boundary(MAX_API_ERR_BODY_BYTES);
    let dropped = body.len() - end;
    format!("{}…[{dropped} bytes truncated]", &body[..end])
}

/// The `Display` text of a `genai::Error` behind `LlmError::Transport`,
/// redacted up front because variants such as a non-SSE stream body echo response text.
#[derive(Debug)]
struct GenAiErrorAdapter(String);

impl std::fmt::Display for GenAiErrorAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for GenAiErrorAdapter {}
