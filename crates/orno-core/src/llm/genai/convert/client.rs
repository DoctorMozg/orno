//! Provider client construction, endpoint normalization, and auth headers for `genai`.

use std::borrow::Cow;
use std::collections::BTreeMap;

use genai::adapter::AdapterKind;
use genai::resolver::{AuthData, Endpoint, ServiceTargetResolver};
use genai::{Client, ModelIden, ServiceTarget};
use reqwest::Url;

use crate::error::LlmError;
use crate::llm::providers::AuthHeader;
use crate::llm::{KNOWN_PROVIDERS, ProviderDescriptor, ProviderProtocol, provider_api_key_env};

/// The genai adapter that speaks `protocol`.
pub(in crate::llm::genai) fn adapter_kind(protocol: ProviderProtocol) -> AdapterKind {
    match protocol {
        ProviderProtocol::OpenAi => AdapterKind::OpenAI,
        ProviderProtocol::Anthropic => AdapterKind::Anthropic,
        ProviderProtocol::Ollama => AdapterKind::Ollama,
    }
}

/// The protocol a request's provider speaks; `None` for a name outside the registry.
pub(in crate::llm::genai) fn protocol_of(provider: &str) -> Option<ProviderProtocol> {
    ProviderDescriptor::builtin(provider).and_then(ProviderDescriptor::protocol)
}

/// Pick the `AuthData` the resolver will hand genai for a given
/// provider. CLI-resolved secrets (the resolved secret map) take
/// precedence; absent keys fall back to `AuthData::from_env(...)` so
/// shell-export and CI workflows keep working. The fallback is
/// genai-native — an `ApiKeyEnvNotFound` error from the adapter is
/// the signal that neither path found a credential.
pub(super) fn resolve_auth(env_name: &str, secrets: &BTreeMap<String, String>) -> AuthData {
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
pub(in crate::llm::genai) fn ollama_endpoint(host: Option<&str>) -> String {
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
pub(super) fn warn_if_ollama_remote(endpoint: &str) {
    let Ok(url) = Url::parse(endpoint) else {
        // genai surfaces the malformed value at request time; warning
        // here too would double the noise on one misconfiguration.
        return;
    };
    let Some(host) = url.host_str() else { return };
    if !matches!(host, "localhost" | "127.0.0.1" | "[::1]") {
        tracing::warn!(
            target: "orno_core::llm::genai::convert",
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
pub(in crate::llm::genai) fn pinned_client(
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
pub(super) fn provider_target(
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
pub(super) fn override_target(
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
pub(in crate::llm::genai) fn build_override_client(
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
pub(in crate::llm::genai) fn request_headers(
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

pub(in crate::llm::genai) fn build_client(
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
