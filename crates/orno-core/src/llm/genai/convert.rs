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
mod tests {
    use super::*;

    #[test]
    fn resolve_auth_prefers_cli_secret_over_env_lookup() {
        // Secrets-file ergonomics: a `--secrets-file` value reaches
        // genai as a literal `AuthData::Key`, not as a deferred env
        // lookup. Without this, the adapter's request-time
        // `std::env::var` call would still fail even though the user
        // handed orno the credential explicitly.
        let mut secrets = BTreeMap::new();
        secrets.insert("OPENROUTER_API_KEY".into(), "cli-resolved-value".into());

        match resolve_auth("OPENROUTER_API_KEY", &secrets) {
            AuthData::Key(value) => assert_eq!(value, "cli-resolved-value"),
            other => panic!("expected AuthData::Key, got {other:?}"),
        }
    }

    #[test]
    fn resolve_auth_falls_back_to_env_when_secret_absent() {
        // The env path stays reachable so CI runners that `export` the
        // key in the shell — and replay tapes that don't thread secrets
        // through at all — keep working without a CLI flag.
        let secrets = BTreeMap::new();
        match resolve_auth("OPENROUTER_API_KEY", &secrets) {
            AuthData::FromEnv(name) => assert_eq!(name, "OPENROUTER_API_KEY"),
            other => panic!("expected AuthData::FromEnv, got {other:?}"),
        }
    }

    #[test]
    fn provider_target_uses_cli_secret_else_env() {
        // A `--secrets-file` value must reach genai as a literal key; only an
        // absent secret may defer to the request-time env lookup.
        let secrets = BTreeMap::from([("OPENROUTER_API_KEY".to_string(), "cli-val".to_string())]);
        let (endpoint, auth, adapter) =
            provider_target("openrouter", &secrets, None, true).expect("openrouter is known");
        assert_eq!(endpoint.base_url(), "https://openrouter.ai/api/v1/");
        assert_eq!(adapter, AdapterKind::OpenAI);
        match auth {
            AuthData::Key(value) => assert_eq!(value, "cli-val"),
            other => panic!("expected AuthData::Key, got {other:?}"),
        }

        let (_, auth, _) = provider_target("openrouter", &BTreeMap::new(), None, true)
            .expect("openrouter is known");
        match auth {
            AuthData::FromEnv(name) => assert_eq!(name, "OPENROUTER_API_KEY"),
            other => panic!("expected AuthData::FromEnv, got {other:?}"),
        }
    }

    #[rstest::rstest]
    #[case::unset(None, "http://localhost:11434/")]
    #[case::empty(Some(""), "http://localhost:11434/")]
    #[case::blank_quoted(Some(" \"\" "), "http://localhost:11434/")]
    #[case::bare_host(Some("ollama.internal:11434"), "http://ollama.internal:11434/")]
    #[case::bare_host_no_port(Some("ollama.internal"), "http://ollama.internal:11434/")]
    #[case::bare_host_path(Some("gpu-box/v1"), "http://gpu-box:11434/")]
    #[case::bare_ipv6(Some("[::1]"), "http://[::1]:11434/")]
    #[case::bare_ipv6_port(Some("[::1]:9000"), "http://[::1]:9000/")]
    #[case::unbracketed_ipv6(Some("fd00::5"), "http://[fd00::5]:11434/")]
    #[case::http_no_port_is_80(Some("http://ollama.local"), "http://ollama.local/")]
    #[case::https_kept(Some("https://ollama.example.com"), "https://ollama.example.com/")]
    #[case::v1_stripped(Some("http://ollama.local:11434/v1"), "http://ollama.local:11434/")]
    #[case::v1_slash_stripped(Some("http://ollama.local:11434/v1/"), "http://ollama.local:11434/")]
    #[case::extra_slashes(Some("http://ollama.local:11434///"), "http://ollama.local:11434/")]
    #[case::path_kept(
        Some("https://gw.example.com/ollama/v1"),
        "https://gw.example.com/ollama/"
    )]
    fn ollama_endpoint_normalizes(#[case] host: Option<&str>, #[case] expected: &str) {
        // The native Ollama adapter appends `api/chat` to the base URL, so a
        // `/v1/` suffix would route to the OpenAI-compat path and 404.
        assert_eq!(ollama_endpoint(host), expected);
    }

    #[test]
    fn remote_ollama_warning_omits_the_unchecked_destination() {
        use crate::util::trace_capture::{
            TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
        };
        let _capture_lock = TRACE_CAPTURE_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let buf = install_global_capture();

        warn_if_ollama_remote(&ollama_endpoint(Some(
            "http://user:s3cret@gpu.example:11434",
        )));

        let logs = capture_drain(&buf);
        assert!(
            logs.contains("OLLAMA_HOST points to a non-loopback address"),
            "{logs}"
        );
        assert!(
            !logs.contains("gpu.example") && !logs.contains("s3cret") && !logs.contains("user:"),
            "{logs}"
        );
    }

    #[test]
    fn build_client_ollama_succeeds_regardless_of_env_state() {
        // build_client reads OLLAMA_HOST internally; the construction
        // path must not error on either branch even when the env is
        // unset. (We avoid mutating the process env here because
        // `std::env::set_var` is forbidden by the workspace clippy
        // policy.)
        assert!(build_client("ollama", &BTreeMap::new(), true).is_ok());
    }

    fn assert_status_maps_to_typed_error(status: u16, err: &LlmError) {
        match (status, err) {
            (401, LlmError::AuthFailed { provider })
            | (429, LlmError::RateLimited { provider }) => {
                assert_eq!(provider, "openai");
            },
            (404, LlmError::ModelNotFound { model, .. }) => assert_eq!(model, "gpt-5"),
            (
                500,
                LlmError::ApiError {
                    status: 500, body, ..
                },
            ) => assert_eq!(body, "boom"),
            _ => panic!("HTTP {status} mapped to {err:?}"),
        }
    }

    #[rstest::rstest]
    #[case::unauthorized(reqwest::StatusCode::UNAUTHORIZED, "bad key")]
    #[case::not_found(reqwest::StatusCode::NOT_FOUND, "model not found")]
    #[case::rate_limited(reqwest::StatusCode::TOO_MANY_REQUESTS, "slow down")]
    #[case::server_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR, "boom")]
    fn web_model_call_status_maps_to_typed_error(
        #[case] status: reqwest::StatusCode,
        #[case] body: &str,
    ) {
        // genai reports non-2xx responses as `WebModelCall`, not `HttpError`.
        let err = genai::Error::WebModelCall {
            model_iden: ModelIden::new(AdapterKind::OpenAI, "gpt-5"),
            webc_error: genai::webc::Error::ResponseFailedStatus {
                status,
                body: body.to_string(),
                headers: Box::default(),
            },
        };
        let mapped = map_genai_error("openai", "gpt-5", err);
        assert_status_maps_to_typed_error(status.as_u16(), &mapped);
    }

    #[rstest::rstest]
    #[case::unauthorized(401, "bad key")]
    #[case::not_found(404, "model not found")]
    #[case::rate_limited(429, "slow down")]
    #[case::server_error(500, "boom")]
    #[tokio::test]
    async fn openai_http_errors_map_through_real_client(#[case] status: u16, #[case] body: &str) {
        use genai::chat::ChatRequest;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(status).set_body_string(body))
            .mount(&server)
            .await;
        let client = pinned_client(
            &Endpoint::from_owned(format!("{}/v1/", server.uri())),
            &AuthData::from_single("k"),
            AdapterKind::OpenAI,
        )
        .unwrap();

        let err = client
            .exec_chat(
                "gpt-5",
                ChatRequest::new(vec![ChatMessage::user("hi")]),
                None,
            )
            .await
            .expect_err("mock server answers with an error status");
        assert_status_maps_to_typed_error(status, &map_genai_error("openai", "gpt-5", err));
    }

    #[test]
    fn status_401_maps_to_auth_failed() {
        match status_to_error("openai", "gpt-5", 401, "bad key") {
            LlmError::AuthFailed { provider } => assert_eq!(provider, "openai"),
            other => panic!("expected AuthFailed, got {other:?}"),
        }
    }

    #[test]
    fn status_403_maps_to_auth_failed() {
        assert!(matches!(
            status_to_error("x", "m", 403, ""),
            LlmError::AuthFailed { .. }
        ));
    }

    #[test]
    fn status_404_with_model_body_maps_to_model_not_found() {
        let body =
            r#"{"type":"error","error":{"type":"not_found_error","message":"model: claude-9001"}}"#;
        match status_to_error("anthropic", "claude-9001", 404, body) {
            LlmError::ModelNotFound { provider, model } => {
                assert_eq!(provider, "anthropic");
                assert_eq!(model, "claude-9001");
            },
            other => panic!("expected ModelNotFound, got {other:?}"),
        }
    }

    #[test]
    fn status_404_without_model_body_is_an_api_error() {
        // A wrong `OLLAMA_HOST` answers 404 from some unrelated server.
        match status_to_error("ollama", "llama3", 404, "404 page not found") {
            LlmError::ApiError { status, body, .. } => {
                assert_eq!(status, 404);
                assert_eq!(body, "404 page not found");
            },
            other => panic!("expected ApiError, got {other:?}"),
        }
    }

    fn api_error_body(body: &str) -> String {
        match status_to_error("x", "m", 500, body) {
            LlmError::ApiError { body, .. } => body,
            other => panic!("expected ApiError, got {other:?}"),
        }
    }

    #[test]
    fn api_error_body_keeps_a_bounded_head_with_a_marker() {
        let body = format!("{}{}", "a".repeat(MAX_API_ERR_BODY_BYTES), "b".repeat(100));
        assert_eq!(
            api_error_body(&body),
            format!(
                "{}…[100 bytes truncated]",
                "a".repeat(MAX_API_ERR_BODY_BYTES)
            ),
        );
    }

    #[test]
    fn api_error_body_cuts_on_a_char_boundary() {
        // 'é' is two bytes, so byte 512 falls inside the last kept character.
        let body = format!(
            "{}é{}",
            "a".repeat(MAX_API_ERR_BODY_BYTES - 1),
            "z".repeat(10)
        );
        assert_eq!(
            api_error_body(&body),
            format!(
                "{}…[12 bytes truncated]",
                "a".repeat(MAX_API_ERR_BODY_BYTES - 1)
            ),
        );
    }

    #[test]
    fn missing_api_key_names_the_env_var() {
        let msg = missing_api_key("anthropic", None).to_string();
        assert!(msg.contains("ANTHROPIC_API_KEY"), "{msg}");
        let msg = missing_api_key("custom", Some("MY_KEY")).to_string();
        assert!(msg.contains("MY_KEY"), "{msg}");
    }

    #[test]
    fn status_429_maps_to_rate_limited() {
        assert!(matches!(
            status_to_error("x", "m", 429, ""),
            LlmError::RateLimited { .. }
        ));
    }

    #[test]
    fn status_500_falls_through_to_api_error() {
        match status_to_error("x", "m", 503, "upstream boom") {
            LlmError::ApiError {
                provider,
                status,
                body,
            } => {
                assert_eq!(provider, "x");
                assert_eq!(status, 503);
                assert_eq!(body, "upstream boom");
            },
            other => panic!("expected ApiError, got {other:?}"),
        }
    }

    #[test]
    fn convert_usage_handles_none_and_negative() {
        let u = genai::chat::Usage {
            prompt_tokens: Some(10),
            completion_tokens: None,
            total_tokens: Some(-1),
            prompt_tokens_details: None,
            completion_tokens_details: None,
        };
        let out = convert_usage(&u).expect("non-zero prompt_tokens must yield Some");
        assert_eq!(out.input_tokens, 10);
        assert_eq!(out.output_tokens, 0);
        assert_eq!(
            out.total_tokens, 10,
            "a negative total falls back to the split"
        );
    }

    #[rstest::rstest]
    #[case::missing_total(Some(100), Some(25), None, 125)]
    #[case::total_below_split(Some(100), Some(25), Some(50), 125)]
    #[case::total_above_split(Some(100), Some(25), Some(130), 130)]
    #[case::split_near_u32_max(Some(i32::MAX), Some(i32::MAX), None, u32::MAX - 1)]
    fn convert_usage_total_is_at_least_the_split(
        #[case] prompt: Option<i32>,
        #[case] completion: Option<i32>,
        #[case] total: Option<i32>,
        #[case] expected: u32,
    ) {
        let u = genai::chat::Usage {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: total,
            prompt_tokens_details: None,
            completion_tokens_details: None,
        };
        assert_eq!(convert_usage(&u).unwrap().total_tokens, expected);
    }

    #[test]
    fn convert_usage_carries_cached_prompt_tokens() {
        let u = genai::chat::Usage {
            prompt_tokens: Some(100),
            completion_tokens: Some(5),
            total_tokens: Some(105),
            prompt_tokens_details: Some(genai::chat::PromptTokensDetails {
                cached_tokens: Some(80),
                ..Default::default()
            }),
            completion_tokens_details: None,
        };
        assert_eq!(convert_usage(&u).unwrap().cache_read_tokens, Some(80));
    }

    #[rstest::rstest]
    #[case::both_ttls(Some(50), Some((Some(10), Some(40))), (Some(50), Some(40)))]
    #[case::five_minute_only(Some(50), Some((Some(50), None)), (Some(50), None))]
    #[case::no_ttl_split(Some(50), None, (Some(50), None))]
    #[case::no_writes(None, None, (None, None))]
    #[case::zero_writes(Some(0), Some((None, Some(0))), (None, None))]
    fn cache_write_counts_come_from_prompt_tokens_details(
        #[case] creation: Option<i32>,
        #[case] split: Option<(Option<i32>, Option<i32>)>,
        #[case] expected: (Option<u32>, Option<u32>),
    ) {
        let u = genai::chat::Usage {
            prompt_tokens: Some(100),
            completion_tokens: Some(5),
            total_tokens: Some(105),
            prompt_tokens_details: Some(genai::chat::PromptTokensDetails {
                cached_tokens: Some(30),
                cache_creation_tokens: creation,
                cache_creation_details: split.map(|(five_minute, one_hour)| {
                    genai::chat::CacheCreationDetails {
                        ephemeral_5m_tokens: five_minute,
                        ephemeral_1h_tokens: one_hour,
                    }
                }),
                ..Default::default()
            }),
            completion_tokens_details: None,
        };
        let usage = convert_usage(&u).unwrap();
        assert_eq!(
            (
                usage.cache_read_tokens,
                usage.cache_write_tokens,
                usage.cache_write_1h_tokens
            ),
            (Some(30), expected.0, expected.1)
        );
        assert_eq!(usage.input_tokens, 100);
    }

    #[test]
    fn convert_usage_returns_none_when_provider_reports_no_counts() {
        // genai's zero-as-None normalization plus a provider that never
        // populates totals would surface as 0/0/0 here. Returning `None`
        // is what the loop agent's degraded-enforcement branch depends
        // on — without it, the budget enforcer would silently bump
        // `total_tokens` by zero on every iteration and the warn that
        // tells the operator "your provider returned no usage" would
        // never fire.
        let u = genai::chat::Usage {
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            prompt_tokens_details: None,
            completion_tokens_details: None,
        };
        assert!(convert_usage(&u).is_none());
    }

    #[test]
    fn test_orno_msg_user_converts_to_genai() {
        let msg = OrnoChatMessage::user("hi there");
        let genai_msg = orno_msg_to_genai(&msg, "openai", false);
        assert_eq!(genai_msg.role, genai::chat::ChatRole::User);
    }

    // Stock OpenAI never returns `reasoning_details`, even for a turn whose raw blocks it tagged.
    #[test]
    fn stock_openai_gets_no_reasoning_details() {
        let details_sent = |raw: Vec<RawBlock>| {
            let msg = OrnoChatMessage::Assistant {
                content: "plain".into(),
                reasoning: vec![ReasoningPart::Block {
                    data: json!({"type": "reasoning.encrypted", "data": "gAAAAB", "index": 0}),
                }],
                raw,
            };
            let genai_msg = orno_msg_to_genai(&msg, "openai", false);
            genai_msg
                .content
                .parts()
                .iter()
                .filter(|part| matches!(part, ContentPart::Custom(c) if reasoning_format(&c.data).is_some()))
                .count()
        };
        let tagged = RawBlock {
            provider: "openai".into(),
            model: "gpt-5".into(),
            data: json!({"type": "web_search_call", "id": "ws_1"}),
        };
        assert_eq!(details_sent(Vec::new()), 0);
        assert_eq!(details_sent(vec![tagged]), 0);
    }

    #[test]
    fn test_orno_tool_converts_to_genai() {
        let tool = OrnoChatTool {
            name: "get_weather".to_string(),
            description: "Looks up the current weather".to_string(),
            schema: serde_json::json!({"type": "object"}),
        };
        let genai_tool = orno_tool_to_genai(&tool);
        assert_eq!(genai_tool.name.as_str(), "get_weather");
        assert_eq!(
            genai_tool.description.as_deref(),
            Some("Looks up the current weather"),
        );
    }

    fn endpoint_of(provider: &str, base_url: &str, env_key: Option<&str>) -> (String, AuthData) {
        let lookup = |_: &str| env_key.map(str::to_string);
        let (endpoint, auth, _) =
            override_target(provider, base_url, &BTreeMap::new(), true, lookup)
                .expect("known provider");
        (endpoint.base_url().to_string(), auth)
    }

    #[rstest::rstest]
    #[case::bare("openai", "https://proxy.example/v1", "https://proxy.example/v1/")]
    #[case::trailing_slash("openrouter", "https://proxy.example/v1/", "https://proxy.example/v1/")]
    #[case::many_slashes(
        "anthropic",
        "https://proxy.example/v1///",
        "https://proxy.example/v1/"
    )]
    #[case::ollama_keeps_native_root("ollama", "http://localhost:9000", "http://localhost:9000/")]
    #[case::ollama_strips_openai_prefix(
        "ollama",
        "http://localhost:9000/v1",
        "http://localhost:9000/"
    )]
    fn base_url_is_normalized_for_genai_route_joining(
        #[case] provider: &str,
        #[case] base_url: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(endpoint_of(provider, base_url, None).0, expected);
    }

    #[test]
    fn base_url_replaces_ollama_host_env() {
        let host = Some("remote-box:11434");
        let default = provider_target("ollama", &BTreeMap::new(), host, true)
            .unwrap()
            .0;
        assert_eq!(default.base_url(), "http://remote-box:11434/");

        assert_eq!(
            endpoint_of("ollama", "http://localhost:9000", None).0,
            "http://localhost:9000/"
        );
    }

    #[test]
    fn vendor_key_is_optional_when_base_url_is_set() {
        match endpoint_of("openai", "https://proxy.example", None).1 {
            AuthData::Key(key) => assert!(key.is_empty(), "no key anywhere falls back to empty"),
            other => panic!("expected AuthData::Key, got {other:?}"),
        }
        match endpoint_of("openai", "https://proxy.example", Some("sk-env")).1 {
            AuthData::Key(key) => assert_eq!(key, "sk-env"),
            other => panic!("expected AuthData::Key, got {other:?}"),
        }
    }

    #[test]
    fn declared_secret_beats_env_for_an_overridden_endpoint() {
        let secrets = BTreeMap::from([("OPENAI_API_KEY".to_string(), "sk-secret".to_string())]);
        let (_, auth, _) = override_target("openai", "https://p.example", &secrets, true, |_| {
            Some("sk-env".to_string())
        })
        .unwrap();
        match auth {
            AuthData::Key(key) => assert_eq!(key, "sk-secret"),
            other => panic!("expected AuthData::Key, got {other:?}"),
        }
    }

    #[test]
    fn override_for_unknown_provider_is_a_config_error() {
        let err = override_target("nope", "https://p.example", &BTreeMap::new(), true, |_| {
            None
        })
        .expect_err("unknown provider");
        assert!(matches!(err, LlmError::ConfigError(msg) if msg.contains("nope")));
    }

    #[rstest::rstest]
    #[case::openai_lowercase("openai", "authorization", "Authorization")]
    #[case::openrouter_upper("openrouter", "AUTHORIZATION", "Authorization")]
    #[case::anthropic_mixed("anthropic", "X-Api-Key", "x-api-key")]
    #[case::unrelated_header_untouched("openai", "x-api-key", "x-api-key")]
    #[case::ollama_untouched("ollama", "authorization", "authorization")]
    fn auth_header_is_renamed_so_it_replaces_the_key_header(
        #[case] provider: &str,
        #[case] given: &str,
        #[case] sent: &str,
    ) {
        let headers = BTreeMap::from([(given.to_string(), "v".to_string())]);
        assert_eq!(
            request_headers(provider, &headers),
            vec![(sent.to_string(), "v".to_string())]
        );
    }
}

#[cfg(test)]
mod env_key_fallback_tests {
    use std::cell::RefCell;

    use super::*;

    fn key_of(auth: &AuthData) -> &str {
        match auth {
            AuthData::Key(key) => key,
            other => panic!("expected AuthData::Key, got {other:?}"),
        }
    }

    /// `override_target` with an env lookup that records every name it is asked for.
    fn override_auth(
        provider: &str,
        secrets: &BTreeMap<String, String>,
        env_key_fallback: bool,
    ) -> (AuthData, Vec<String>) {
        let asked = RefCell::new(Vec::new());
        let lookup = |name: &str| {
            asked.borrow_mut().push(name.to_string());
            Some("sk-from-env".to_string())
        };
        let (_, auth, _) = override_target(
            provider,
            "https://proxy.example/v1",
            secrets,
            env_key_fallback,
            lookup,
        )
        .expect("known provider");
        (auth, asked.into_inner())
    }

    #[rstest::rstest]
    #[case::openai("openai", "OPENAI_API_KEY")]
    #[case::anthropic("anthropic", "ANTHROPIC_API_KEY")]
    #[case::openrouter("openrouter", "OPENROUTER_API_KEY")]
    fn override_target_without_env_fallback_never_reads_the_env(
        #[case] provider: &str,
        #[case] env_name: &str,
    ) {
        // Control: with the fallback on, the recorder does see the lookup.
        let (auth, asked) = override_auth(provider, &BTreeMap::new(), true);
        assert_eq!(key_of(&auth), "sk-from-env");
        assert_eq!(asked, [env_name]);

        let (auth, asked) = override_auth(provider, &BTreeMap::new(), false);
        assert!(asked.is_empty(), "env lookup consulted: {asked:?}");
        assert_eq!(key_of(&auth), "", "no secret means an empty key");

        let secrets = BTreeMap::from([(env_name.to_string(), "sk-from-map".to_string())]);
        let (auth, asked) = override_auth(provider, &secrets, false);
        assert!(asked.is_empty(), "env lookup consulted: {asked:?}");
        assert_eq!(key_of(&auth), "sk-from-map");
    }

    #[rstest::rstest]
    #[case::openai("openai", "OPENAI_API_KEY")]
    #[case::anthropic("anthropic", "ANTHROPIC_API_KEY")]
    #[case::openrouter("openrouter", "OPENROUTER_API_KEY")]
    fn provider_target_without_env_fallback_never_defers_to_the_env(
        #[case] provider: &str,
        #[case] env_name: &str,
    ) {
        let (_, auth, _) =
            provider_target(provider, &BTreeMap::new(), None, false).expect("known provider");
        assert!(
            !matches!(auth, AuthData::FromEnv(_)),
            "a missing secret must not defer to `{env_name}` in the env: {auth:?}"
        );

        let secrets = BTreeMap::from([(env_name.to_string(), "sk-from-map".to_string())]);
        let (_, auth, _) =
            provider_target(provider, &secrets, None, false).expect("known provider");
        assert_eq!(key_of(&auth), "sk-from-map");
    }

    #[test]
    fn provider_target_without_env_fallback_keeps_ollama_keyless_and_its_host() {
        let (endpoint, auth, adapter) =
            provider_target("ollama", &BTreeMap::new(), Some("gpu-box:9000"), false)
                .expect("ollama is known");
        assert_eq!(endpoint.base_url(), "http://gpu-box:9000/");
        assert!(matches!(auth, AuthData::None), "{auth:?}");
        assert_eq!(adapter, AdapterKind::Ollama);
    }
}
