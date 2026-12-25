//! Production `LlmTransport` wrapping the `genai` crate. Every `genai::*`
//! import lives in this module tree; the public surface returns only
//! `LlmResponse` / `LlmError`.
//!
//! Each provider key is pinned to one `AdapterKind`, so `model: "gpt-5"`
//! with `provider: anthropic` fails at the API instead of silently routing
//! to `OpenAI` on the model prefix.

mod convert;
mod effort;
#[cfg(test)]
mod effort_tests;
mod options;
mod retry;
mod routes;
mod stream;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::time::Duration;

use async_trait::async_trait;
use genai::chat::{
    CacheControl, ChatMessage, ChatOptions, ChatRequest, ChatResponse, ReasoningEffort, StopReason,
    Tool,
};
use genai::{Client, ModelSpec, ServiceTarget};
use tracing::instrument::WithSubscriber;
use tracing::{Dispatch, instrument};

use crate::error::{AgentError, LlmError};
use crate::llm::providers::{CacheMarkers, LegacySuffixes};
use crate::llm::{
    DestinationPolicy, KNOWN_PROVIDERS, ProviderDescriptor, ProviderProtocol, header_credentials,
    provider_api_key_env,
};
use crate::middleware::budget::wire_input_bytes;
use crate::middleware::cache::CacheTtl;
#[cfg(test)]
use crate::pipeline::RetryPolicy;

use super::{
    EndpointOverride, LlmRequest, LlmResponse, LlmTransport, OrnoChatToolCall, PreparedCompletion,
    StreamObserver,
};
use convert::{
    anthropic_input_bytes, build_client, build_override_client, check_tool_result_images,
    convert_reported_usage, convert_usage, is_transient_genai_error, map_genai_error_redacted,
    orno_msg_to_genai, orno_tool_to_genai, protocol_of, raw_from_genai, reasoning_from_genai,
    request_headers,
};
use effort::{Discovery, EffortResolver};
pub use options::GenAiTransportOptions;
#[cfg(test)]
use retry::jittered_delay_ms;
use retry::{LLM_REQUEST_TIMEOUT, backoff, within};
use routes::{PreparedRoutes, query_route};

pub(crate) fn has_legacy_effort_suffix(provider: &str, model: &str) -> bool {
    let (_, model) = model.split_once("::").unwrap_or(("", model));
    match legacy_suffixes(provider) {
        LegacySuffixes::None => false,
        LegacySuffixes::Max => ReasoningEffort::from_model_name(model).0.is_some(),
        LegacySuffixes::Anthropic => {
            ReasoningEffort::from_model_name(model).0.is_some() || model.ends_with("-None")
        },
    }
}

fn legacy_suffixes(provider: &str) -> LegacySuffixes {
    ProviderDescriptor::builtin(provider)
        .map_or(LegacySuffixes::None, ProviderDescriptor::legacy_suffixes)
}

/// `(provider, base_url)` of an overridden endpoint.
type ClientKey = (String, String);

/// Production transport: one pinned `genai` client per provider in use,
/// plus one per `(provider, base_url)` an agent overrides.
pub struct GenAiTransport {
    clients: HashMap<String, Arc<Client>>,
    protected_client: Client,
    /// The secrets map plus the env keys resolved at construction, kept to build
    /// override clients on first use; holds credentials, so `Debug` never prints it.
    secrets: BTreeMap<String, String>,
    /// Scrubs `secrets` from provider error text, which may echo a key or header.
    redactor: crate::events::Redactor,
    options: GenAiTransportOptions,
    overridden: Mutex<HashMap<ClientKey, Arc<Client>>>,
    effort: EffortResolver,
}

impl fmt::Debug for GenAiTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GenAiTransport")
            .field("providers", &self.clients.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl GenAiTransport {
    /// Build the default client for each selected provider, with
    /// [`GenAiTransportOptions::default`].
    ///
    /// `secrets` is the resolved secret map: a provider key present there is
    /// sent as literal auth data. When it is absent, the client falls back to
    /// the provider's environment variable. API-key presence is not checked
    /// here; a request without any key fails with `LlmError::ConfigError`.
    ///
    /// # Errors
    ///
    /// Returns an error if a provider is unknown or its client cannot be configured.
    pub fn from_providers<'a>(
        providers: impl IntoIterator<Item = &'a str>,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Self, LlmError> {
        Self::from_providers_with_options(providers, secrets, GenAiTransportOptions::default())
    }

    /// Build the default client for each selected provider under the
    /// embedder's `options`. Without the env-key fallback a provider whose key
    /// is missing from `secrets` still builds, since its agents may all use a
    /// `base_url`; its default-endpoint requests then fail with `ConfigError`.
    ///
    /// # Errors
    ///
    /// Returns an error if a provider is unknown or its client cannot be configured.
    pub fn from_providers_with_options<'a>(
        providers: impl IntoIterator<Item = &'a str>,
        secrets: &BTreeMap<String, String>,
        options: GenAiTransportOptions,
    ) -> Result<Self, LlmError> {
        Self::from_providers_with_env(providers, secrets, options, |name| std::env::var(name).ok())
    }

    /// [`Self::from_providers_with_options`] with `lookup` as the environment,
    /// so the keys the fallback would send can join the redactor.
    fn from_providers_with_env<'a>(
        providers: impl IntoIterator<Item = &'a str>,
        secrets: &BTreeMap<String, String>,
        options: GenAiTransportOptions,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, LlmError> {
        let mut names: Vec<&str> = Vec::new();
        for provider in providers {
            if !names.contains(&provider) {
                names.push(provider);
            }
        }
        // Env keys are read once here so the key a client sends is always one the redactor holds.
        let mut keys = secrets.clone();
        if options.env_key_fallback {
            let mut env_keys = 0_usize;
            for provider in &names {
                let Some(env) = provider_api_key_env(provider) else {
                    continue;
                };
                if keys.contains_key(env) {
                    continue;
                }
                if let Some(value) = lookup(env).filter(|value| !value.is_empty()) {
                    keys.insert(env.to_owned(), value);
                    env_keys += 1;
                }
            }
            tracing::debug!(
                env_keys,
                "resolved provider keys from the environment for clients and redaction"
            );
        } else {
            tracing::debug!("LLM provider keys come from the secrets map only");
        }
        let mut clients: HashMap<String, Arc<Client>> = HashMap::new();
        for provider in names {
            let client = build_client(provider, &keys, options.env_key_fallback)?;
            clients.insert(provider.to_owned(), Arc::new(client));
        }
        let redactor = crate::events::Redactor::new(&keys);
        Ok(Self {
            clients,
            protected_client: routes::redirect_free_client()?,
            secrets: keys,
            redactor,
            options,
            overridden: Mutex::new(HashMap::new()),
            effort: EffortResolver::new()?,
        })
    }

    /// The client that serves `req`: the provider's default one, or the one
    /// for the agent's `base_url`, built on first use.
    fn client_for(&self, req: &LlmRequest) -> Result<Arc<Client>, LlmError> {
        let base_url = req.endpoint.as_deref().and_then(|e| e.base_url.as_deref());
        let Some(base_url) = base_url else {
            self.require_mapped_key(&req.provider)?;
            return self
                .clients
                .get(&*req.provider)
                .cloned()
                .ok_or_else(|| unregistered_provider(&req.provider));
        };
        // Only a registered provider had its env key resolved and handed to the redactor.
        if !self.clients.contains_key(&*req.provider) {
            return Err(unregistered_provider(&req.provider));
        }
        let mut cache = self
            .overridden
            .lock()
            .map_err(|_| LlmError::ConfigError("endpoint client cache lock poisoned".into()))?;
        let key = (req.provider.to_string(), base_url.to_string());
        if let Some(client) = cache.get(&key) {
            return Ok(Arc::clone(client));
        }
        let client = Arc::new(build_override_client(
            &req.provider,
            base_url,
            &self.secrets,
        )?);
        tracing::debug!(
            llm.provider = %req.provider,
            "built client for overridden endpoint",
        );
        cache.insert(key, Arc::clone(&client));
        Ok(client)
    }

    /// Without the env fallback, a keyed provider's default endpoint can only
    /// use a key from the secrets map, so a missing one fails before any request.
    fn require_mapped_key(&self, provider: &str) -> Result<(), LlmError> {
        if self.options.env_key_fallback {
            return Ok(());
        }
        match provider_api_key_env(provider) {
            Some(env) if !self.secrets.contains_key(env) => {
                tracing::debug!(llm.provider = %provider, "provider key missing from the secrets map");
                Err(LlmError::ConfigError(format!(
                    "no API key for provider `{provider}`: `{env}` is not in the secrets map, \
                     and this transport does not read keys from the environment"
                )))
            },
            _ => Ok(()),
        }
    }

    /// The redactor for `req`'s errors: the transport's own, plus the credentials
    /// its endpoint headers carry, which a gateway may echo back. `None` keeps the own one.
    fn request_redactor(&self, req: &LlmRequest) -> Option<crate::events::Redactor> {
        let endpoint = req.endpoint.as_deref()?;
        let credentials = header_credentials(&endpoint.headers);
        if credentials.is_empty() {
            return None;
        }
        let mut secrets = self.secrets.clone();
        for (index, credential) in credentials.into_iter().enumerate() {
            secrets.insert(format!(" endpoint header {index}"), credential.to_owned());
        }
        Some(crate::events::Redactor::new(&secrets))
    }
}

fn unregistered_provider(provider: &str) -> LlmError {
    tracing::debug!(llm.provider = %provider, "provider not registered at transport construction");
    LlmError::ConfigError(format!(
        "provider `{provider}` was not registered at transport construction — known: {}",
        KNOWN_PROVIDERS.join(", "),
    ))
}

#[async_trait]
impl LlmTransport for GenAiTransport {
    #[instrument(
        skip(self, req),
        fields(
            llm.provider = %req.provider,
            llm.model = %req.model,
        ),
    )]
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        check_tool_result_images(&req)?;
        let client = self.client_for(&req)?;
        let target = query_route(&client, &req).await?;
        let options = self.chat_options(&client, &req, None).await;
        let redactor = self.request_redactor(&req);
        let redactor = redactor.as_ref().unwrap_or(&self.redactor);
        send_chat(&client, req, options, target, redactor).await
    }

    // Privacy-protected calls go through `prepare_protected` and never stream.
    #[instrument(
        skip(self, req, observer),
        fields(
            llm.provider = %req.provider,
            llm.model = %req.model,
        ),
    )]
    async fn stream(
        &self,
        req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        check_tool_result_images(&req)?;
        let client = self.client_for(&req)?;
        let options = self.chat_options(&client, &req, None).await;
        let redactor = self.request_redactor(&req);
        let redactor = redactor.as_ref().unwrap_or(&self.redactor);
        stream::exec_chat_stream_with_retry(&client, &req, options, observer, redactor).await
    }

    async fn prepare_protected(
        &self,
        req: LlmRequest,
        policy: &DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        check_tool_result_images(&req)?;
        let prepared = self.prepare_routes(&req, policy).await?;
        // Effort discovery runs now, through the checked probe route, so a later
        // `resolve_effort` reads the cache instead of probing on its own.
        let options = self
            .chat_options(&self.protected_client, &req, Some(&prepared))
            .await;
        let redactor = self.request_redactor(&req);
        Ok(Box::pin(async move {
            let redactor = redactor.as_ref().unwrap_or(&self.redactor);
            send_chat(
                &self.protected_client,
                req,
                options,
                Some(prepared.completion),
                redactor,
            )
            .await
        }))
    }

    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        policy: &DestinationPolicy,
    ) -> Option<super::EffortResolution> {
        req.effort?;
        // A protected call's discovery already ran in `prepare_protected`; an
        // unprepared probe here could reach a destination privacy never checked.
        let client = if policy.allows_unprepared_probe() {
            self.client_for(req).ok()
        } else {
            None
        };
        self.effort
            .resolve(req, async {
                match &client {
                    Some(client) => self.effort.discover(client, req).await,
                    None => Discovery::Unknown,
                }
            })
            .await
    }

    fn estimate_input_bytes(&self, req: &LlmRequest) -> usize {
        if protocol_of(&req.provider) == Some(ProviderProtocol::Anthropic) {
            anthropic_input_bytes(req)
        } else {
            wire_input_bytes(req)
        }
    }
}

/// Send one chat request with options already built by `chat_options`.
async fn send_chat(
    client: &Client,
    req: LlmRequest,
    options: ChatOptions,
    target: Option<ServiceTarget>,
    redactor: &crate::events::Redactor,
) -> Result<LlmResponse, LlmError> {
    // The adapter can normalize explicit zero and omission to the same value.
    let options = options.with_capture_raw_body(true);
    let response = exec_chat_with_retry(client, &req, &options, target, redactor).await?;
    chat_response_to_llm_response(response, &req)
}

impl GenAiTransport {
    /// The request settings shared by `complete` and `stream`, so both send the same body.
    async fn chat_options(
        &self,
        client: &Client,
        req: &LlmRequest,
        prepared: Option<&PreparedRoutes>,
    ) -> ChatOptions {
        let mut options = ChatOptions::default();
        if prepared.is_none()
            && let Some(EndpointOverride { headers, .. }) = req.endpoint.as_deref()
            && !headers.is_empty()
        {
            options = options.with_extra_headers(request_headers(&req.provider, headers));
        }
        if let Some(t) = req.temperature {
            options = options.with_temperature(f64::from(t));
        }
        if let Some(max) = req.max_tokens {
            options = options.with_max_tokens(max);
        }

        let options = self
            .effort
            .apply(req, options, async {
                match prepared {
                    Some(routes) => match &routes.probe {
                        Some(probe) => self.effort.probe(probe, req).await,
                        None => Discovery::Miss,
                    },
                    None => self.effort.discover(client, req).await,
                }
            })
            .await;
        with_prompt_cache(req, options, self.options.top_level_cache_marker)
    }
}

/// Anthropic models cache only when asked. A top-level `cache_control` lets
/// the API (or `OpenRouter`) move the breakpoint to the end of each request,
/// so every turn of an agent loop reads the turns before it from cache.
/// Direct Anthropic calls also pin the tools and system prompt, see [`build_chat`].
/// `OpenAI` and `DeepSeek` cache prefixes on their own.
fn with_prompt_cache(
    req: &LlmRequest,
    mut options: ChatOptions,
    top_level_marker: bool,
) -> ChatOptions {
    let Some(settings) = req.prompt_cache else {
        return options;
    };
    if !top_level_marker {
        tracing::debug!(
            llm.provider = %req.provider,
            "top-level cache marker switched off; explicit breakpoints only",
        );
        return options;
    }
    let model = req.model.trim_start_matches('~');
    let explicit = match cache_markers(&req.provider) {
        CacheMarkers::Explicit => true,
        CacheMarkers::TopLevelFor(prefix) => model.starts_with(prefix),
        CacheMarkers::Automatic => false,
    };
    if !explicit {
        tracing::debug!(
            llm.provider = %req.provider,
            "prompt cache left to the provider's automatic caching",
        );
        return options;
    }
    let mut cache_control = serde_json::json!({"type": "ephemeral"});
    if let Some(ttl) = settings.ttl {
        cache_control["ttl"] = ttl.as_str().into();
    }
    // Effort settings may already own the extra body; add to it, don't replace it.
    match options.extra_body.as_mut() {
        Some(serde_json::Value::Object(body)) => {
            body.insert("cache_control".to_string(), cache_control);
        },
        _ => options = options.with_extra_body(serde_json::json!({"cache_control": cache_control})),
    }
    options
}

fn cache_markers(provider: &str) -> CacheMarkers {
    ProviderDescriptor::builtin(provider)
        .map_or(CacheMarkers::Automatic, ProviderDescriptor::cache_markers)
}

/// Convert a genai reply into orno's response. The tool-call branch keys
/// off the calls themselves, not `stop_reason`: Ollama reports
/// `done_reason: "stop"` on tool-call turns too. Raw blocks carry `req`'s
/// provider and model, not the reply's, since echoing matches on the request.
/// Text parts are joined as they are, the way the streamer joins text deltas,
/// so prose split by a native block reads the same in both modes.
fn chat_response_to_llm_response(
    mut response: ChatResponse,
    req: &LlmRequest,
) -> Result<LlmResponse, LlmError> {
    let reported_usage = response
        .captured_raw_body
        .take()
        .and_then(|body| convert_reported_usage(response.model_iden.adapter_kind, &body));
    let finish_reason = response
        .stop_reason
        .as_ref()
        .map(StopReason::raw)
        .map(str::to_string);
    let mut reply = LlmResponse {
        // genai filters text parts in order, even across tool calls. Capture
        // them before into_tool_calls consumes the reply and discards the prose.
        content: response.texts().concat(),
        finish_reason,
        usage: convert_usage(&response.usage),
        reported_usage,
        raw_blocks: raw_from_genai(&response, &req.provider, &req.model),
        reasoning: reasoning_from_genai(&response),
        ..LlmResponse::default()
    };

    if !response.tool_calls().is_empty() {
        reply.tool_calls = response
            .into_tool_calls()
            .into_iter()
            .map(|c| OrnoChatToolCall {
                call_id: c.call_id,
                fn_name: c.fn_name,
                fn_arguments: c.fn_arguments,
            })
            .collect();
    }

    // An empty reply is still billed, so it reaches the loop, which charges
    // it before deciding whether to correct the model or fail.
    Ok(reply)
}

/// The breakpoint for the tools and system prompt of a provider with explicit
/// cache markers. It shares the top-level TTL, so a longer TTL never follows a shorter one.
fn anthropic_breakpoint(req: &LlmRequest) -> Option<CacheControl> {
    let settings = req.prompt_cache?;
    if cache_markers(&req.provider) != CacheMarkers::Explicit {
        return None;
    }
    Some(match settings.ttl {
        None => CacheControl::Ephemeral,
        Some(CacheTtl::FiveMinutes) => CacheControl::Ephemeral5m,
        Some(CacheTtl::OneHour) => CacheControl::Ephemeral1h,
    })
}

fn build_chat(req: &LlmRequest) -> ChatRequest {
    let breakpoint = anthropic_breakpoint(req);
    // Anthropic rejects an empty text block, so an empty system prompt stays on the
    // plain `with_system` path.
    let cached_system = req
        .system
        .as_deref()
        .filter(|s| !s.is_empty())
        .zip(breakpoint.as_ref());
    let mut opening = Vec::new();
    // genai leaves `ChatRequest::system` uncached; a System-role message carries the breakpoint.
    if let Some((system, cc)) = cached_system {
        opening.push(ChatMessage::system(system).with_options(cc.clone()));
    }
    // An empty prompt means the conversation, new turn included, is all in `messages`.
    if !req.prompt.is_empty() {
        opening.push(ChatMessage::user(&*req.prompt));
    }
    let mut chat = ChatRequest::new(opening);
    if let Some(system) = &req.system
        && cached_system.is_none()
    {
        chat = chat.with_system(&**system);
    }
    let custom_endpoint = req
        .endpoint
        .as_ref()
        .is_some_and(|endpoint| endpoint.base_url.is_some());
    for msg in req.messages.iter() {
        chat = chat.append_message(orno_msg_to_genai(msg, &req.provider, custom_endpoint));
    }
    if !req.tools.is_empty() {
        let mut tools: Vec<Tool> = req.tools.iter().map(orno_tool_to_genai).collect();
        if let Some(cc) = breakpoint
            && let Some(last) = tools.pop()
        {
            tools.push(last.with_cache_control(cc));
        }
        chat = chat.with_tools(tools);
    }
    chat
}

fn chat_model(req: &LlmRequest) -> (&str, Option<ReasoningEffort>) {
    if req.effort.is_none() {
        legacy_effort(&req.provider, &req.model)
    } else {
        (&req.model, None)
    }
}

/// Drive `exec_chat` under `req.retry`: transient failures (see
/// [`is_transient_genai_error`]) are retried through [`backoff`]; permanent
/// errors short-circuit on the first attempt, as does a wait that would reach
/// `req.deadline`. `exec_chat` consumes its `ChatRequest`, so a retry rebuilds
/// it from `req`. An attempt that exceeds [`LLM_REQUEST_TIMEOUT`] is not retried.
async fn exec_chat_with_retry(
    client: &Client,
    req: &LlmRequest,
    options: &ChatOptions,
    target: Option<ServiceTarget>,
    redactor: &crate::events::Redactor,
) -> Result<ChatResponse, LlmError> {
    let provider = req.provider.as_ref();
    let (model, legacy_effort) = chat_model(req);
    let target: ModelSpec = target.map_or_else(|| model.into(), Into::into);
    let legacy_options = legacy_effort.map(|effort| options.clone().with_reasoning_effort(effort));
    let options = legacy_options.as_ref().unwrap_or(options);
    let mut attempt: u32 = 1;
    loop {
        // genai can trace raw bodies and echo malformed values in adapter logs.
        // Scope the suppression to this SDK call and log safe metadata here.
        let call = client
            .exec_chat(target.clone(), build_chat(req), Some(options))
            .with_subscriber(Dispatch::none());
        let err = match within(LLM_REQUEST_TIMEOUT, call).await? {
            Ok(resp) => return Ok(resp),
            Err(err) => err,
        };
        let transient = is_transient_genai_error(&err);
        if let Err(err) = backoff(req, attempt, err, transient).await {
            return Err(map_genai_error_redacted(provider, model, err, redactor));
        }
        attempt += 1;
    }
}

// Keep the old wire meaning of suffixes that genai 0.7 interprets differently.
fn legacy_effort<'a>(provider: &str, model: &'a str) -> (&'a str, Option<ReasoningEffort>) {
    let result = match legacy_suffixes(provider) {
        LegacySuffixes::Max if has_legacy_effort_suffix(provider, model) => model
            .strip_suffix("-max")
            .map(|base| (base, ReasoningEffort::XHigh)),
        LegacySuffixes::Anthropic => match model.rsplit_once('-') {
            Some((base, "None")) => Some((base, ReasoningEffort::Low)),
            Some((base, "max" | "xhigh")) if base.contains("claude-opus-4-6") => {
                Some((base, ReasoningEffort::Max))
            },
            Some((base, "max" | "xhigh")) if base.contains("claude-sonnet-4-6") => {
                Some((base, ReasoningEffort::High))
            },
            _ => None,
        },
        _ => None,
    };
    result.map_or((model, None), |(base, effort)| (base, Some(effort)))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cache_usage_tests;

#[cfg(test)]
mod prompt_cache_tests;

#[cfg(test)]
mod env_key_fallback_option_tests;

#[cfg(test)]
mod reasoning_tests;

#[cfg(test)]
pub(super) mod test_support;

#[cfg(test)]
mod retry_tests;

#[cfg(test)]
mod route_query_tests;

#[cfg(test)]
mod effort_probe_cache_tests;

#[cfg(test)]
mod complete_status_tests;

#[cfg(test)]
mod history_wire_tests;

#[cfg(test)]
mod protocol_estimate_tests;
