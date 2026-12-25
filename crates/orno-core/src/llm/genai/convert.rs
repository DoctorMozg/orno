//! Conversion layer between orno-owned LLM types and `genai`.
//!
//! Kept in a sibling file of [`super`] because every `genai::*` import
//! the transport needs lives in one of two places: the message/tool
//! translation helpers below, or the provider-pinning resolver in
//! [`build_client`]. Isolating them here lets `super::mod.rs` contain
//! only the trait impl + struct without a wall of conversion glue.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::time::Duration;

use genai::adapter::AdapterKind;
use genai::chat::{
    Binary, ChatMessage, ChatResponse, ContentPart, MessageContent, Tool,
    ToolCall as GenAiToolCall, ToolName, ToolResponse,
};
use genai::resolver::{AuthData, Endpoint, ServiceTargetResolver};
use genai::{Client, ModelIden, ServiceTarget};
use reqwest::Url;
use reqwest::header::{HeaderMap, RETRY_AFTER};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc2822;

use crate::error::LlmError;
use crate::events::Redactor;
use crate::llm::providers::AuthHeader;
use crate::llm::{
    ImagePart, KNOWN_PROVIDERS, LlmRequest, OrnoChatMessage, OrnoChatTool, ProviderDescriptor,
    ProviderProtocol, RawBlock, ReasoningPart, Usage, provider_api_key_env,
};
use crate::middleware::budget::{
    images_bytes, json_bytes, message_bytes, raw_bytes, reasoning_bytes, text_message_bytes,
};
use crate::middleware::cache::ReportedUsage;

/// The genai adapter that speaks `protocol`.
pub(super) fn adapter_kind(protocol: ProviderProtocol) -> AdapterKind {
    match protocol {
        ProviderProtocol::OpenAi => AdapterKind::OpenAI,
        ProviderProtocol::Anthropic => AdapterKind::Anthropic,
        ProviderProtocol::Ollama => AdapterKind::Ollama,
    }
}

/// The protocol a request's provider speaks; `None` for a name outside the registry.
pub(super) fn protocol_of(provider: &str) -> Option<ProviderProtocol> {
    ProviderDescriptor::builtin(provider).and_then(ProviderDescriptor::protocol)
}

/// Pick the `AuthData` the resolver will hand genai for a given
/// provider. CLI-resolved secrets (the resolved secret map) take
/// precedence; absent keys fall back to `AuthData::from_env(...)` so
/// shell-export and CI workflows keep working. The fallback is
/// genai-native — an `ApiKeyEnvNotFound` error from the adapter is
/// the signal that neither path found a credential.
fn resolve_auth(env_name: &str, secrets: &BTreeMap<String, String>) -> AuthData {
    match secrets.get(env_name) {
        Some(value) => AuthData::from_single(value.clone()),
        None => AuthData::from_env(env_name),
    }
}

/// Port Ollama listens on, and the one the `ollama` CLI assumes for a
/// schemeless `OLLAMA_HOST` without a port.
const OLLAMA_DEFAULT_PORT: u16 = 11434;

/// Normalize an `OLLAMA_HOST` value into the base URL genai's native
/// Ollama adapter expects, following the `ollama` CLI's own parsing:
///
/// - unset, empty or blank → `http://localhost:11434/`
/// - `host` → `http://host:11434/`; `host:port` → `http://host:port/`
/// - `http(s)://host[:port][/path]` → kept, so a missing port means 80/443
/// - a trailing `/v1` (the `OpenAI`-compatible prefix) → stripped
///
/// The result always ends in exactly one `/`: the adapter appends
/// `api/chat`, so a leftover `/v1/` would hit the wrong route and 404.
pub(super) fn ollama_endpoint(host: Option<&str>) -> String {
    let raw = host
        .map(|h| h.trim().trim_matches(|c| c == '"' || c == '\''))
        .filter(|h| !h.is_empty());
    let Some(raw) = raw else {
        return format!("http://localhost:{OLLAMA_DEFAULT_PORT}/");
    };
    let (scheme, rest) = match raw.split_once("://") {
        Some((scheme @ ("http" | "https"), rest)) => (scheme, Cow::Borrowed(rest)),
        _ => ("http", with_default_port(raw)),
    };
    let mut base = rest.trim_end_matches('/');
    if let Some(stripped) = base.strip_suffix("/v1") {
        base = stripped.trim_end_matches('/');
    }
    format!("{scheme}://{base}/")
}

/// Append Ollama's port to a schemeless `host[/path]` that names none.
fn with_default_port(raw: &str) -> Cow<'_, str> {
    let (host, path) = raw.split_once('/').map_or((raw, ""), |(h, p)| (h, p));
    let host = if host.starts_with('[') {
        if host.contains("]:") {
            return Cow::Borrowed(raw);
        }
        format!("{host}:{OLLAMA_DEFAULT_PORT}")
    } else {
        match host.matches(':').count() {
            0 => format!("{host}:{OLLAMA_DEFAULT_PORT}"),
            1 => return Cow::Borrowed(raw),
            // An unbracketed IPv6 literal cannot carry a port.
            _ => format!("[{host}]:{OLLAMA_DEFAULT_PORT}"),
        }
    };
    if path.is_empty() {
        Cow::Owned(host)
    } else {
        Cow::Owned(format!("{host}/{path}"))
    }
}

/// Emit an operator-visible warning when `OLLAMA_HOST` points anywhere
/// other than the loopback. Ollama serves prompts (and any tool-call
/// JSON they carry) in cleartext over HTTP; an operator who set the
/// host to `ollama.internal:11434` may not realize they just opted
/// into shipping every prompt across the wire to a different machine.
/// Loud once at client construction is the right balance — silent is
/// dangerous, per-request is noise.
fn warn_if_ollama_remote(endpoint: &str) {
    let Ok(url) = Url::parse(endpoint) else {
        // genai surfaces the malformed value at request time; warning
        // here too would double the noise on one misconfiguration.
        return;
    };
    let Some(host) = url.host_str() else { return };
    if !matches!(host, "localhost" | "127.0.0.1" | "[::1]") {
        tracing::warn!(
            "OLLAMA_HOST points to a non-loopback address; \
             prompts and tool-call payloads will leave this machine in cleartext",
        );
    }
}

/// Build a client pinned to one adapter and endpoint, so `provider:
/// anthropic` with `model: gpt-5` fails at the provider instead of
/// silently routing to `OpenAI` by genai's prefix detection. The auth is
/// captured by clone; only an `AuthData::FromEnv` one, left for a key absent
/// at construction, makes genai read the environment on each request.
pub(super) fn pinned_client(
    endpoint: &Endpoint,
    auth: &AuthData,
    adapter: AdapterKind,
) -> Result<Client, LlmError> {
    let (endpoint, auth) = (endpoint.clone(), auth.clone());
    Client::builder()
        .with_service_target_resolver(ServiceTargetResolver::from_resolver_fn(
            move |st: ServiceTarget| -> Result<ServiceTarget, genai::resolver::Error> {
                // genai re-resolves an explicit target; keep a query-preserving route override.
                let auth = match st.auth {
                    AuthData::RequestOverride { .. } => st.auth,
                    _ => auth.clone(),
                };
                Ok(ServiceTarget {
                    endpoint: endpoint.clone(),
                    auth,
                    model: ModelIden::new(adapter, st.model.model_name),
                })
            },
        ))
        .build()
        .map_err(|error| LlmError::ConfigError(format!("could not build provider client: {error}")))
}

/// Endpoint, auth and adapter a provider is pinned to. Pure apart from
/// the inputs, so the secret-vs-env auth choice is testable without a
/// live request; `ollama_host` is the raw `OLLAMA_HOST` value. Without
/// `env_key_fallback` a key missing from `secrets` leaves no auth at all;
/// the transport refuses such a request before it is sent.
fn provider_target(
    provider: &str,
    secrets: &BTreeMap<String, String>,
    ollama_host: Option<&str>,
    env_key_fallback: bool,
) -> Result<(Endpoint, AuthData, AdapterKind), LlmError> {
    let auth = |env_name: &str| {
        if env_key_fallback {
            return resolve_auth(env_name, secrets);
        }
        secrets
            .get(env_name)
            .map_or(AuthData::None, |key| AuthData::from_single(key.clone()))
    };
    let Some((descriptor, protocol)) = ProviderDescriptor::builtin(provider)
        .and_then(|descriptor| Some((descriptor, descriptor.protocol()?)))
    else {
        return Err(LlmError::ConfigError(format!(
            "unknown provider `{provider}`; known: {}",
            KNOWN_PROVIDERS.join(", "),
        )));
    };
    let endpoint = match descriptor.default_base_url() {
        Some(base_url) => Endpoint::from_static(base_url),
        None => Endpoint::from_owned(ollama_endpoint(ollama_host)),
    };
    let auth = descriptor.key_env().map_or(AuthData::None, auth);
    Ok((endpoint, auth, adapter_kind(protocol)))
}

/// Endpoint, auth and adapter for an agent that sets `base_url`. The
/// vendor key is optional here (a proxy may authenticate through headers):
/// a declared secret wins, then the environment (only with
/// `env_key_fallback`), then an empty key, which the adapters still need to
/// build a request. `lookup` reads the env.
fn override_target(
    provider: &str,
    base_url: &str,
    secrets: &BTreeMap<String, String>,
    env_key_fallback: bool,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<(Endpoint, AuthData, AdapterKind), LlmError> {
    let (_, default_auth, adapter) = provider_target(provider, secrets, None, env_key_fallback)?;
    let auth = match provider_api_key_env(provider) {
        Some(env) => AuthData::from_single(
            secrets
                .get(env)
                .cloned()
                .or_else(|| env_key_fallback.then(|| lookup(env)).flatten())
                .unwrap_or_default(),
        ),
        None => default_auth,
    };
    let endpoint = override_base(base_url, adapter == AdapterKind::Ollama)?;
    Ok((Endpoint::from_owned(endpoint), auth, adapter))
}

/// `base_url` with its path ending in exactly one `/`, since routes are joined
/// onto it, and its query kept for every route the transport builds.
fn override_base(base_url: &str, ollama: bool) -> Result<String, LlmError> {
    let (head, query) = base_url
        .split_once('?')
        .map_or((base_url, None), |(head, query)| (head, Some(query)));
    let mut base = if ollama {
        ollama_endpoint(Some(head))
    } else {
        // The value can hold a credential, so the error does not echo it.
        let mut url = Url::parse(head)
            .map_err(|_| LlmError::ConfigError("agent `base_url` is not a valid URL".into()))?;
        let path = format!("{}/", url.path().trim_end_matches('/'));
        url.set_path(&path);
        url.set_fragment(None);
        String::from(url)
    };
    if let Some(query) = query.filter(|query| !query.is_empty()) {
        base.push('?');
        base.push_str(query);
    }
    Ok(base)
}

/// Client for an agent whose `base_url` replaces the provider default. `keys`
/// already holds any env key resolved at construction, so the environment is
/// not read again: a later read could send a key the redactor never saw.
pub(super) fn build_override_client(
    provider: &str,
    base_url: &str,
    keys: &BTreeMap<String, String>,
) -> Result<Client, LlmError> {
    let (endpoint, auth, adapter) = override_target(provider, base_url, keys, false, |_| None)?;
    pinned_client(&endpoint, &auth, adapter)
}

/// Header the adapter builds from the API key, which a user header of the
/// same name (in any case) must replace rather than sit beside.
fn auth_header_name(provider: &str) -> Option<&'static str> {
    ProviderDescriptor::builtin(provider)
        .and_then(ProviderDescriptor::auth_header)
        .map(AuthHeader::name)
}

/// Request headers in the casing genai keys its own, so the merge replaces
/// the auth header instead of sending both.
pub(super) fn request_headers(
    provider: &str,
    headers: &BTreeMap<String, String>,
) -> Vec<(String, String)> {
    let auth = auth_header_name(provider);
    headers
        .iter()
        .map(|(name, value)| {
            let name = match auth {
                Some(canonical) if name.eq_ignore_ascii_case(canonical) => canonical.to_string(),
                _ => name.clone(),
            };
            (name, value.clone())
        })
        .collect()
}

pub(super) fn build_client(
    provider: &str,
    secrets: &BTreeMap<String, String>,
    env_key_fallback: bool,
) -> Result<Client, LlmError> {
    let ollama_host = if protocol_of(provider) == Some(ProviderProtocol::Ollama) {
        std::env::var("OLLAMA_HOST").ok()
    } else {
        None
    };
    let (endpoint, auth, adapter) =
        provider_target(provider, secrets, ollama_host.as_deref(), env_key_fallback)?;
    if adapter == AdapterKind::Ollama {
        warn_if_ollama_remote(endpoint.base_url());
    }
    pinned_client(&endpoint, &auth, adapter)
}

/// Whether a failed call is worth another attempt: a response with an [`is_transient_status`]
/// status the provider did not veto, or a connect or timeout failure. Anything else is permanent.
pub(super) fn is_transient_genai_error(err: &genai::Error) -> bool {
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
            tracing::debug!(
                http.status_code = status,
                "provider sent x-should-retry: false; not retrying",
            );
            return false;
        }
        // Only a 429 can be a spend limit, so other bodies are never parsed.
        let spend_limit = status == 429
            && serde_json::from_str::<Value>(body).is_ok_and(|body| is_spend_limit(&body));
        if spend_limit {
            tracing::debug!(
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
pub(super) fn is_transient_status(status: u16) -> bool {
    matches!(status, 408 | 409 | 425 | 429 | 500..=599)
}

/// A spend-limit 429 does not lift on retry. Providers put `error_code`
/// inside the `error` object or beside it.
pub(super) fn is_spend_limit(body: &Value) -> bool {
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
pub(super) fn retry_after(err: &genai::Error) -> Option<Duration> {
    let value = err.headers()?.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(secs) = value.parse::<f64>() {
        return Duration::try_from_secs_f64(secs).ok();
    }
    let Ok(at) = OffsetDateTime::parse(value, &Rfc2822) else {
        tracing::debug!("unparsable retry-after header; using the backoff instead");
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
pub(super) fn map_genai_error(provider: &str, model: &str, err: genai::Error) -> LlmError {
    map_genai_error_with(provider, model, err, None)
}

/// [`map_genai_error`] with the secrets in `redactor` scrubbed from every
/// provider-supplied string, the body before it is cut to its cap.
pub(super) fn map_genai_error_redacted(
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
fn missing_api_key(provider: &str, env_name: Option<&str>) -> LlmError {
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

fn status_to_error(provider: &str, model: &str, status: u16, body: &str) -> LlmError {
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
const MAX_API_ERR_BODY_BYTES: usize = 512;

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

/// Usage reported by a provider uses `Option<i32>` fields (genai
/// normalizes zero → None for cross-provider consistency). orno's
/// `Usage` is `u32`-tight because the budget enforcer math assumes
/// non-negative counters. Negative genai values — which shouldn't
/// happen but are representable — collapse to 0.
///
/// Returns `None` when the provider reported no usable token data so
/// downstream consumers can distinguish "the model used zero tokens"
/// from "the provider didn't say". Today no provider legitimately
/// reports `0/0/0`; collapsing that case to `None` keeps the budget
/// enforcer from charging zero against `max_total_tokens` and lets the
/// loop agent emit its degraded-enforcement `tracing::warn` rather than
/// silently bumping nothing.
pub(super) fn convert_usage(u: &genai::chat::Usage) -> Option<Usage> {
    #[expect(
        clippy::cast_sign_loss,
        reason = "negatives clamped to 0 by the guarded match arm above"
    )]
    fn nonneg(v: Option<i32>) -> u32 {
        match v {
            Some(n) if n > 0 => n as u32,
            _ => 0,
        }
    }
    let prompt = nonneg(u.prompt_tokens);
    let completion = nonneg(u.completion_tokens);
    let total = nonneg(u.total_tokens);
    if prompt == 0 && completion == 0 && total == 0 {
        return None;
    }
    let details = u.prompt_tokens_details.as_ref();
    let positive = |n: u32| (n > 0).then_some(n);
    let cache_read = details.and_then(|d| positive(nonneg(d.cached_tokens)));
    let cache_write = details.and_then(|d| positive(nonneg(d.cache_creation_tokens)));
    let cache_write_1h = details
        .and_then(|d| d.cache_creation_details.as_ref())
        .and_then(|split| positive(nonneg(split.ephemeral_1h_tokens)));
    Some(Usage {
        input_tokens: prompt,
        output_tokens: completion,
        // A missing or short provider total must not under-charge the budget.
        total_tokens: total.max(prompt.saturating_add(completion)),
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        cache_write_1h_tokens: cache_write_1h,
    })
}

/// Read wire counts before adapter normalization can hide whether a field was reported.
pub(super) fn convert_reported_usage(adapter: AdapterKind, body: &Value) -> Option<ReportedUsage> {
    fn count(value: &Value) -> Option<u32> {
        u32::try_from(value.as_u64()?).ok()
    }

    let wire = &body["usage"];
    let usage = match adapter {
        AdapterKind::OpenAI => {
            let details = &wire["prompt_tokens_details"];
            // The OpenAI dialect already includes any cached tokens in the prompt count.
            ReportedUsage {
                input_tokens: count(&wire["prompt_tokens"]),
                output_tokens: count(&wire["completion_tokens"]),
                cache_read_tokens: count(&details["cached_tokens"]),
                cache_write_tokens: details
                    .get("cache_creation_tokens")
                    .or_else(|| details.get("cache_write_tokens"))
                    .and_then(count),
            }
        },
        AdapterKind::Anthropic => {
            let read = wire.get("cache_read_input_tokens");
            let write = wire.get("cache_creation_input_tokens");
            let cache_read_tokens = read.and_then(count);
            let cache_write_tokens = write.and_then(count);
            // Missing cache components contribute zero to Anthropic's total. An
            // invalid component leaves the total unknown to avoid undercounting.
            let input_tokens = count(&wire["input_tokens"]).and_then(|uncached| {
                let read = read.map_or(Some(0), |_| cache_read_tokens)?;
                let write = write.map_or(Some(0), |_| cache_write_tokens)?;
                uncached.checked_add(read)?.checked_add(write)
            });
            ReportedUsage {
                input_tokens,
                output_tokens: count(&wire["output_tokens"]),
                cache_read_tokens,
                cache_write_tokens,
            }
        },
        AdapterKind::Ollama => ReportedUsage {
            input_tokens: count(&body["prompt_eval_count"]),
            output_tokens: count(&body["eval_count"]),
            cache_read_tokens: count(&body["prompt_eval_cached_count"]),
            cache_write_tokens: None,
        },
        _ => return None,
    };
    (usage != ReportedUsage::default()).then_some(usage)
}

/// Usage a stream has reported so far, read like `convert_reported_usage`
/// with the total synthesized like `convert_usage`.
pub(super) fn convert_usage_snapshot(adapter: AdapterKind, body: &Value) -> Option<Usage> {
    let reported = convert_reported_usage(adapter, body)?;
    let input = reported.input_tokens.unwrap_or(0);
    let output = reported.output_tokens.unwrap_or(0);
    let upstream = body
        .pointer("/usage/total_tokens")
        .and_then(Value::as_u64)
        .and_then(|total| u32::try_from(total).ok())
        .unwrap_or(0);
    let positive = |n: Option<u32>| n.filter(|n| *n > 0);
    Some(Usage {
        input_tokens: input,
        output_tokens: output,
        total_tokens: upstream.max(input.saturating_add(output)),
        cache_read_tokens: positive(reported.cache_read_tokens),
        cache_write_tokens: positive(reported.cache_write_tokens),
        cache_write_1h_tokens: None,
    })
}

/// Reasoning a reply carries, final answer or tool call, in the order the provider sent it.
pub(super) fn reasoning_from_genai(response: &ChatResponse) -> Vec<ReasoningPart> {
    let parts = response.content.parts();
    let mut reasoning = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        match part {
            ContentPart::ReasoningContent(text) => {
                reasoning.push(ReasoningPart::Text { text: text.clone() });
            },
            // A signature leading a text part signs that text, which a
            // tool-call turn does not replay.
            ContentPart::ThoughtSignature(signature)
                if !matches!(parts.get(i + 1), Some(ContentPart::Text(_))) =>
            {
                reasoning.push(ReasoningPart::Signature {
                    signature: signature.clone(),
                });
            },
            ContentPart::Custom(custom) if reasoning_format(&custom.data).is_some() => {
                reasoning.push(ReasoningPart::Block {
                    data: custom.data.clone(),
                });
            },
            _ => {},
        }
    }
    // OpenAI-compatible providers return the plaintext beside the content.
    let has_text = reasoning
        .iter()
        .any(|p| matches!(p, ReasoningPart::Text { .. }));
    if let Some(text) = response
        .reasoning_content
        .as_ref()
        .filter(|t| !has_text && !t.is_empty())
    {
        reasoning.push(ReasoningPart::Text { text: text.clone() });
    }
    reasoning
}

/// Provider blocks genai keeps as custom parts that are not reasoning, tagged
/// with the request's provider and model so they only go back to that provider.
pub(super) fn raw_from_genai(
    response: &ChatResponse,
    provider: &str,
    model: &str,
) -> Vec<RawBlock> {
    response
        .content
        .parts()
        .iter()
        .filter_map(|part| match part {
            ContentPart::Custom(custom) if reasoning_format(&custom.data).is_none() => {
                Some(RawBlock {
                    provider: provider.to_string(),
                    model: model.to_string(),
                    data: custom.data.clone(),
                })
            },
            _ => None,
        })
        .collect()
}

/// Whose format a piece of opaque reasoning is in. Declared in precedence order:
/// a turn holding both is judged as Anthropic's.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ReasoningFormat {
    /// `reasoning_details` entries, which `OpenRouter` and gateways like it return.
    Details,
    /// Signatures and `thinking` or `redacted_thinking` blocks.
    Anthropic,
}

/// The reasoning format of a block genai keeps in a custom part; `None` for any other block.
fn reasoning_format(data: &Value) -> Option<ReasoningFormat> {
    match data.get("type").and_then(Value::as_str)? {
        "thinking" | "redacted_thinking" => Some(ReasoningFormat::Anthropic),
        typ if typ.starts_with("reasoning.") => Some(ReasoningFormat::Details),
        _ => None,
    }
}

fn reasoning_to_genai(part: &ReasoningPart) -> ContentPart {
    match part {
        ReasoningPart::Text { text } => ContentPart::ReasoningContent(text.clone()),
        ReasoningPart::Signature { signature } => ContentPart::ThoughtSignature(signature.clone()),
        ReasoningPart::Block { data } => ContentPart::from_custom(data.clone(), None),
    }
}

/// Reasoning leads, the order providers produced it in, when it may go to
/// `target_provider`; each genai adapter drops what its provider does not accept.
fn reasoning_and_raw_to_genai(
    reasoning: &[ReasoningPart],
    raw: &[RawBlock],
    target_provider: &str,
    custom_endpoint: bool,
) -> Vec<ContentPart> {
    let reasoning = if reasoning_goes_to(reasoning, raw, target_provider, custom_endpoint) {
        reasoning
    } else {
        tracing::debug!(
            llm.provider = %target_provider,
            skipped = reasoning.len(),
            "reasoning from another provider left out of the request",
        );
        &[]
    };
    reasoning
        .iter()
        .map(reasoning_to_genai)
        .chain(raw_to_genai(raw, target_provider))
        .collect()
}

/// Whether a turn's reasoning may go to `target_provider`. Anthropic's format goes to
/// any Anthropic-protocol target. Details go only to `OpenRouter` or to an `OpenAI`-protocol
/// target with its own base URL, since a gateway there returns them too; raw blocks
/// naming another provider keep them back even there.
fn reasoning_goes_to(
    reasoning: &[ReasoningPart],
    raw: &[RawBlock],
    target_provider: &str,
    custom_endpoint: bool,
) -> bool {
    let format = reasoning
        .iter()
        .filter_map(|part| match part {
            ReasoningPart::Signature { .. } => Some(ReasoningFormat::Anthropic),
            ReasoningPart::Block { data } => reasoning_format(data),
            ReasoningPart::Text { .. } => None,
        })
        .max();
    let protocol = protocol_of(target_provider);
    match format {
        // Plain text alone names no provider, so it goes along as it always has.
        None => true,
        Some(ReasoningFormat::Anthropic) => protocol == Some(ProviderProtocol::Anthropic),
        Some(ReasoningFormat::Details) => {
            let accepts_details = target_provider == "openrouter"
                || (custom_endpoint && protocol == Some(ProviderProtocol::OpenAi));
            accepts_details
                && (raw.is_empty() || raw.iter().any(|block| block.provider == target_provider))
        },
    }
}

/// Anthropic rejects an empty text block inside a content array, so empty text adds no part.
fn text_to_genai(content: &str) -> Option<ContentPart> {
    (!content.is_empty()).then(|| ContentPart::Text(content.to_owned()))
}

/// The raw blocks `target_provider` produced, as custom parts; blocks from
/// any other provider would be foreign content there, so they stay behind.
fn raw_to_genai(raw: &[RawBlock], target_provider: &str) -> Vec<ContentPart> {
    let parts: Vec<ContentPart> = raw
        .iter()
        .filter(|block| block.provider == target_provider)
        .map(|block| ContentPart::from_custom(block.data.clone(), None))
        .collect();
    let skipped = raw.len() - parts.len();
    if skipped > 0 {
        tracing::debug!(
            llm.provider = %target_provider,
            skipped,
            "raw blocks from another provider left out of the request",
        );
    }
    parts
}

/// Refuses `req` before anything is sent when it holds a tool-result image
/// [`orno_msg_to_genai`] cannot carry to its provider.
///
/// # Errors
///
/// Returns [`LlmError::ConfigError`] naming the provider.
pub(super) fn check_tool_result_images(req: &LlmRequest) -> Result<(), LlmError> {
    if carries_tool_result_images(&req.provider) {
        return Ok(());
    }
    let carries_images = req
        .messages
        .iter()
        .any(|msg| matches!(msg, OrnoChatMessage::ToolResult { images, .. } if !images.is_empty()));
    if carries_images {
        return Err(LlmError::ConfigError(format!(
            "provider `{}` does not accept images in tool results",
            req.provider
        )));
    }
    Ok(())
}

/// Whether `provider` takes images inside a tool result.
fn carries_tool_result_images(provider: &str) -> bool {
    ProviderDescriptor::builtin(provider).is_some_and(ProviderDescriptor::tool_result_images)
}

fn image_to_genai(image: &ImagePart) -> ContentPart {
    ContentPart::Binary(Binary::from_base64(
        image.media_type.clone(),
        image.data.as_str(),
        None,
    ))
}

/// The Anthropic `tool_result` block with text and images, which genai's
/// `ToolResponse` cannot hold since its content is a plain string.
fn anthropic_tool_result(call_id: &str, content: &str, images: &[ImagePart]) -> ChatMessage {
    // Anthropic rejects an empty text block inside a content array.
    let text = (!content.is_empty()).then(|| json!({"type": "text", "text": content}));
    let blocks: Vec<Value> = text
        .into_iter()
        .chain(images.iter().map(|image| {
            json!({"type": "image", "source": {
                "type": "base64", "media_type": image.media_type, "data": image.data,
            }})
        }))
        .collect();
    let block = json!({"type": "tool_result", "tool_use_id": call_id, "content": blocks});
    ChatMessage::tool(MessageContent::from_parts(vec![ContentPart::from_custom(
        block, None,
    )]))
}

/// Translate an orno-owned message variant into the genai counterpart for
/// a request to `target_provider`, which `custom_endpoint` says has its own base URL.
/// Kept private so `genai::ChatMessage` never appears in a public signature. An assistant turn carries its reasoning, raw
/// blocks, text, then any calls, in that order; `ToolResult` becomes a
/// `Tool`-role message carrying a `ToolResponse`, or for Anthropic with images
/// the raw `tool_result` block. Other providers' tool-result images are left
/// out here; [`check_tool_result_images`] refuses such a request first.
pub(super) fn orno_msg_to_genai(
    msg: &OrnoChatMessage,
    target_provider: &str,
    custom_endpoint: bool,
) -> ChatMessage {
    match msg {
        OrnoChatMessage::User { content, images } => {
            if images.is_empty() {
                return ChatMessage::user(content.clone());
            }
            // Anthropic rejects an empty text block inside a content array.
            let text = (!content.is_empty()).then(|| ContentPart::Text(content.clone()));
            let parts: Vec<ContentPart> = text
                .into_iter()
                .chain(images.iter().map(image_to_genai))
                .collect();
            ChatMessage::user(MessageContent::from_parts(parts))
        },
        OrnoChatMessage::Assistant {
            content,
            reasoning,
            raw,
        } => {
            let mut parts =
                reasoning_and_raw_to_genai(reasoning, raw, target_provider, custom_endpoint);
            if parts.is_empty() {
                return ChatMessage::assistant(content.clone());
            }
            parts.extend(text_to_genai(content));
            ChatMessage::assistant(MessageContent::from_parts(parts))
        },
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            let genai_calls = calls.iter().map(|c| {
                ContentPart::ToolCall(GenAiToolCall {
                    call_id: c.call_id.clone(),
                    fn_name: c.fn_name.clone(),
                    fn_arguments: c.fn_arguments.clone(),
                    thought_signatures: None,
                })
            });
            let mut parts =
                reasoning_and_raw_to_genai(reasoning, raw, target_provider, custom_endpoint);
            parts.extend(text_to_genai(content));
            parts.extend(genai_calls);
            ChatMessage::assistant(MessageContent::from_parts(parts))
        },
        OrnoChatMessage::ToolResult {
            call_id,
            content,
            images,
        } => {
            if !images.is_empty() && carries_tool_result_images(target_provider) {
                return anthropic_tool_result(call_id, content, images);
            }
            ChatMessage::from(ToolResponse::new(call_id.clone(), content.clone()))
        },
    }
}

/// Translate orno's tool metadata into the genai `Tool` shape. Custom tool
/// names always land as `ToolName::Custom`; orno exposes no built-ins on this
/// surface.
pub(super) fn orno_tool_to_genai(t: &OrnoChatTool) -> Tool {
    Tool::new(ToolName::Custom(t.name.clone()))
        .with_description(t.description.clone())
        .with_schema(t.schema.clone())
}

/// Request bytes in the Anthropic Messages shape: a top-level `system`,
/// content blocks for tool use and results, and the reserved `web_search`
/// tool sized as genai sends it, without its custom schema.
pub(super) fn anthropic_input_bytes(request: &LlmRequest) -> usize {
    let mut bytes = r#"{"messages":[]}"#.len() + text_message_bytes("user", &request.prompt);
    if let Some(system) = &request.system {
        bytes += r#","system":"#.len() + json_bytes(&**system);
    }
    bytes += request
        .messages
        .iter()
        .map(|message| anthropic_message_bytes(message) + 1)
        .sum::<usize>();
    if !request.tools.is_empty() {
        bytes += r#","tools":[]"#.len() + request.tools.len() - 1;
        bytes += request
            .tools
            .iter()
            .map(anthropic_tool_bytes)
            .sum::<usize>();
    }
    bytes
}

fn anthropic_message_bytes(message: &OrnoChatMessage) -> usize {
    match message {
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            let text = (!content.is_empty()).then(|| json!({"type": "text", "text": content}));
            let blocks: Vec<Value> = text
                .into_iter()
                .chain(calls.iter()
                .map(|call| {
                    let input = if call.fn_arguments.is_null() {
                        json!({})
                    } else {
                        call.fn_arguments.clone()
                    };
                    json!({"type": "tool_use", "id": call.call_id, "name": call.fn_name, "input": input})
                }))
                .collect();
            reasoning_bytes(reasoning)
                + raw_bytes(raw)
                + json_bytes(&json!({"role": "assistant", "content": blocks}))
        },
        OrnoChatMessage::ToolResult {
            call_id,
            content,
            images,
        } => {
            json_bytes(&json!({"role": "user", "content": [{
                "type": "tool_result", "tool_use_id": call_id, "content": content
            }]}))
                + images_bytes(images)
        },
        other => message_bytes(other),
    }
}

fn anthropic_tool_bytes(tool: &OrnoChatTool) -> usize {
    // genai treats this reserved wire name as its built-in tool and omits the custom schema.
    if tool.name == "web_search" {
        return json_bytes(&json!({"name": tool.name, "type": "web_search_20250305"}));
    }
    json_bytes(
        &json!({"name": tool.name, "description": tool.description, "input_schema": tool.schema}),
    )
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

#[cfg(test)]
mod tests;

#[cfg(test)]
mod env_key_fallback_tests;
