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
mod tests {
    use super::*;
    use crate::llm::OrnoChatMessage;
    use genai::chat::ChatRole;

    pub(super) fn default_policy() -> crate::pipeline::AgentPolicy {
        crate::pipeline::AgentPolicy {
            max_iterations: 1,
            max_total_tokens: 0,
            max_output_tokens: None,
            max_cost_usd: None,
            max_tool_calls: 0,
            max_subagent_depth: 0,
            max_tool_output_bytes: None,
            allow_mutations: false,
            allow_network: false,
            allow_context_writes: false,
            allowed_domains: Vec::new(),
            blocked_domains: Vec::new(),
            max_parse_retries: 0,
            on_tool_denied: Default::default(),
            on_unknown_tool: Default::default(),
            max_output_corrections: None,
            on_iteration_limit: Default::default(),
            roots: Vec::new(),
            search: Default::default(),
            bash_env: Default::default(),
            max_message_history_bytes: None,
            on_history_overflow: crate::pipeline::OnHistoryOverflow::Truncate,
            unconfined_shell: false,
            sandbox: None,
        }
    }

    #[test]
    fn unknown_provider_rejected_at_construction() {
        let err = GenAiTransport::from_providers(["not-a-real-provider"], &BTreeMap::new())
            .expect_err("must reject unknown provider");
        assert!(
            matches!(err, LlmError::ConfigError(msg) if msg.contains("not-a-real-provider")),
            "expected ConfigError naming the bad provider",
        );
    }

    #[tokio::test]
    async fn stalled_call_maps_to_transport_failure() {
        let err = within(
            Duration::from_millis(20),
            std::future::pending::<Result<(), genai::Error>>(),
        )
        .await
        .expect_err("a call that never completes must time out");

        match &err {
            LlmError::Transport(source) => {
                let io = source.downcast_ref::<std::io::Error>().expect("io error");
                assert_eq!(io.kind(), std::io::ErrorKind::TimedOut);
            },
            other => panic!("expected Transport, got {other:?}"),
        }
        assert!(matches!(
            crate::events::LlmFailure::from_llm_error(
                &err,
                &crate::events::Redactor::default(),
                64
            ),
            crate::events::LlmFailure::Transport { .. }
        ));
    }

    #[tokio::test]
    async fn call_finishing_in_time_passes_through() {
        let out = within(Duration::from_secs(5), async { 7 }).await.unwrap();
        assert_eq!(out, 7);
    }

    fn chat_response(content: genai::chat::MessageContent) -> ChatResponse {
        let model_iden = genai::ModelIden::new(genai::adapter::AdapterKind::Ollama, "llama3");
        ChatResponse {
            content,
            reasoning_content: None,
            model_iden: model_iden.clone(),
            provider_model_iden: model_iden,
            stop_reason: Some(StopReason::from("stop".to_string())),
            usage: genai::chat::Usage::default(),
            captured_raw_body: None,
            response_id: None,
        }
    }

    fn ollama_request() -> LlmRequest {
        LlmRequest::from_prompt("ollama", "llama3", "hi")
    }

    #[tokio::test]
    async fn ollama_native_tool_call_with_stop_reason_is_kept() {
        // Ollama reports `done_reason: "stop"` even when the turn is a tool
        // call, so the tool-call branch must key off the calls themselves.
        use genai::adapter::AdapterKind;
        use genai::resolver::{AuthData, Endpoint};
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use super::convert::{ollama_endpoint, pinned_client};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/chat"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "model": "llama3",
                "message": {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{"function": {"name": "Read", "arguments": {"path": "a.txt"}}}],
                },
                "done": true,
                "done_reason": "stop",
                "prompt_eval_count": 5,
                "eval_count": 3,
            })))
            .mount(&server)
            .await;
        let client = pinned_client(
            &Endpoint::from_owned(ollama_endpoint(Some(&server.uri()))),
            &AuthData::None,
            AdapterKind::Ollama,
        )
        .unwrap();

        let response = client
            .exec_chat(
                "llama3",
                ChatRequest::new(vec![ChatMessage::user("hi")]),
                None,
            )
            .await
            .expect("native /api/chat is served");
        let out =
            chat_response_to_llm_response(response, &ollama_request()).expect("tool call converts");

        assert_eq!(out.tool_calls.len(), 1);
        assert_eq!(out.tool_calls[0].fn_name, "Read");
        assert_eq!(
            out.tool_calls[0].fn_arguments,
            serde_json::json!({"path": "a.txt"})
        );
        assert_eq!(out.usage.map(|u| u.total_tokens), Some(8));
        assert_eq!(out.finish_reason.as_deref(), Some("stop"));
    }

    fn openai_transport(secrets: &BTreeMap<String, String>) -> GenAiTransport {
        GenAiTransport::from_providers(["openai"], secrets).unwrap()
    }

    #[tokio::test]
    async fn base_url_and_headers_reach_the_proxy_without_a_vendor_key() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header("authorization", "Bearer proxy-key"))
            .and(header("x-tenant", "acme"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "model": "gpt-5",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "via proxy"},
                    "finish_reason": "stop",
                }],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
            })))
            .expect(1)
            .mount(&server)
            .await;
        let transport = openai_transport(&BTreeMap::new());
        let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
        // Lowercase on purpose: it must replace genai's `Authorization`, not sit beside it.
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::from([
                ("authorization".to_string(), "Bearer proxy-key".to_string()),
                ("x-tenant".to_string(), "acme".to_string()),
            ]),
        }));

        let out = transport.complete(req).await.expect("proxy answers");

        assert_eq!(out.content, "via proxy");
        let seen = server.received_requests().await.unwrap();
        assert_eq!(seen[0].headers.get_all("authorization").iter().count(), 1);
    }

    #[tokio::test]
    async fn headers_without_base_url_use_the_default_client() {
        // No `base_url`, so the request would go to the real provider; the
        // failure to reach a key-less default endpoint must not be a
        // config error about a missing client.
        let transport = openai_transport(&BTreeMap::new());
        let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: None,
            headers: BTreeMap::new(),
        }));

        assert!(transport.client_for(&req).is_ok());
    }

    #[test]
    fn same_base_url_shares_one_client() {
        let transport = openai_transport(&BTreeMap::new());
        let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some("https://proxy.example/v1".into()),
            headers: BTreeMap::new(),
        }));

        let first = transport.client_for(&req).unwrap();
        let second = transport.client_for(&req).unwrap();

        assert!(Arc::ptr_eq(&first, &second));
        assert!(!Arc::ptr_eq(&first, &transport.clients["openai"]));
    }

    #[tokio::test]
    async fn base_url_for_an_unregistered_provider_is_refused_without_a_request() {
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let transport = GenAiTransport::from_providers(["anthropic"], &BTreeMap::new()).unwrap();
        let default_err = transport
            .complete(LlmRequest::from_prompt("openai", "gpt-5", "hi"))
            .await
            .expect_err("openai was not registered");
        let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
        req.retry = RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        };
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));

        let err = transport
            .complete(req)
            .await
            .expect_err("a base_url does not register a provider");

        match (&err, &default_err) {
            (LlmError::ConfigError(msg), LlmError::ConfigError(default_msg)) => {
                assert_eq!(msg, default_msg);
                assert!(msg.contains("`openai` was not registered"), "{msg}");
            },
            other => panic!("expected the default path's ConfigError, got {other:?}"),
        }
        let seen = server.received_requests().await.expect("recording is on");
        assert!(seen.is_empty(), "the mock was called: {seen:?}");
    }

    #[test]
    fn transport_debug_does_not_print_secrets() {
        let secrets = BTreeMap::from([("OPENAI_API_KEY".to_string(), "sk-debug-leak".to_string())]);
        let transport = openai_transport(&secrets);
        assert!(!format!("{transport:?}").contains("sk-debug-leak"));
    }

    #[test]
    fn text_only_response_converts() {
        let out = chat_response_to_llm_response(
            chat_response(genai::chat::MessageContent::from_text("hi")),
            &ollama_request(),
        )
        .expect("text reply converts");
        assert_eq!(out.content, "hi");
        assert!(out.tool_calls.is_empty());
        assert_eq!(out.finish_reason.as_deref(), Some("stop"));
    }

    #[test]
    fn empty_response_reaches_the_loop_with_its_usage() {
        let mut response = chat_response(genai::chat::MessageContent::default());
        response.usage.prompt_tokens = Some(40);
        response.usage.completion_tokens = Some(900);
        response.stop_reason = Some(StopReason::from("length".to_string()));

        let out = chat_response_to_llm_response(response, &ollama_request())
            .expect("empty reply converts");

        assert!(out.content.is_empty());
        assert!(out.tool_calls.is_empty());
        assert_eq!(out.finish_reason.as_deref(), Some("length"));
        assert_eq!(out.usage.map(|u| u.output_tokens), Some(900));
    }

    #[test]
    fn tool_calls_finish_reason_without_calls_is_an_empty_reply() {
        // The branch keys off the calls, not `finish_reason`, so a
        // `tool_calls` stop with nothing to run must not invent a call.
        let mut response = chat_response(genai::chat::MessageContent::default());
        response.stop_reason = Some(StopReason::from("tool_calls".to_string()));
        let out = chat_response_to_llm_response(response, &ollama_request())
            .expect("empty reply converts");
        assert!(out.content.is_empty());
        assert!(out.tool_calls.is_empty());
    }

    #[rstest::rstest]
    #[case::zero_random_hits_floor(500, 0, 250, 250)]
    #[case::max_offset_hits_ceiling(500, 250, 500, 500)]
    #[case::huge_random_wraps_into_band(500, u64::MAX, 250, 500)]
    #[case::zero_base(0, 7, 0, 0)]
    fn jittered_delay_stays_in_half_open_band(
        #[case] base_ms: u64,
        #[case] random: u64,
        #[case] lo: u64,
        #[case] hi: u64,
    ) {
        let delay = jittered_delay_ms(base_ms, random);
        assert!(
            (lo..=hi).contains(&delay),
            "delay {delay} outside [{lo}, {hi}]"
        );
    }

    fn chat_turns(prompt: &str, messages: Vec<OrnoChatMessage>) -> Vec<(ChatRole, String)> {
        let mut req = LlmRequest::from_prompt("openai", "gpt-5", prompt);
        req.messages = Arc::new(messages);
        build_chat(&req)
            .messages
            .iter()
            .map(|m| {
                let text = m.content.first_text().unwrap_or_default().to_string();
                (m.role.clone(), text)
            })
            .collect()
    }

    #[test]
    fn build_chat_skips_the_leading_user_message_for_an_empty_prompt() {
        let turns = chat_turns(
            "",
            vec![OrnoChatMessage::user("a"), OrnoChatMessage::assistant("b")],
        );
        assert_eq!(
            turns,
            [
                (ChatRole::User, "a".to_string()),
                (ChatRole::Assistant, "b".to_string())
            ],
        );
    }

    #[test]
    fn build_chat_opens_with_a_non_empty_prompt() {
        let turns = chat_turns("hello", vec![OrnoChatMessage::assistant("b")]);
        assert_eq!(
            turns,
            [
                (ChatRole::User, "hello".to_string()),
                (ChatRole::Assistant, "b".to_string())
            ],
        );
    }
}

#[cfg(test)]
mod cache_usage_tests {
    use super::*;
    use crate::agent::loop_agent::tests::helpers;
    use crate::agent::{Agent, AgentRequest, LoopAgent};
    use crate::events::{Event, InMemorySink};
    use crate::llm::{ScriptedTransport, Usage};
    use crate::middleware::cache::ReportedUsage;
    use crate::pipeline::Price;
    use rstest::rstest;
    use serde_json::{Value, json};
    use std::io::{self, Write};
    use tracing::instrument::WithSubscriber;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    type ReportedCounts = (Option<u32>, Option<u32>, Option<u32>, Option<u32>);
    type LegacyCounts = (u32, u32, u32);

    const PRICE: Price = Price {
        input_usd_per_mtok: 10.0,
        output_usd_per_mtok: 20.0,
        cache_read_usd_per_mtok: None,
        cache_write_usd_per_mtok: None,
        cache_write_1h_usd_per_mtok: None,
    };
    const STANDARD_LEGACY: Option<LegacyCounts> = Some((50, 7, 57));
    const MAX_ADAPTER_TOKENS: u32 = 2_147_483_647;

    fn reported_counts(usage: &ReportedUsage) -> ReportedCounts {
        (
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens,
            usage.cache_write_tokens,
        )
    }

    fn legacy_counts(usage: &Usage) -> LegacyCounts {
        (usage.input_tokens, usage.output_tokens, usage.total_tokens)
    }

    fn transport(provider: &str) -> GenAiTransport {
        let secrets = provider_api_key_env(provider)
            .map(|key| (key.to_string(), "loopback-key".to_string()))
            .into_iter()
            .collect();
        GenAiTransport::from_providers([provider], &secrets).unwrap()
    }

    fn request(server: &MockServer, provider: &str, model: &str) -> LlmRequest {
        let mut request = LlmRequest::from_prompt(provider, model, "hi");
        request.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));
        request
    }

    async fn mount(server: &MockServer, route: &str, reply: ResponseTemplate, count: u64) {
        Mock::given(method("POST"))
            .and(path(route))
            .respond_with(reply)
            .expect(count)
            .mount(server)
            .await;
    }

    fn openai_answer(usage: Option<Value>) -> Value {
        let mut response = json!({
            "model": "gpt-5",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "hello"},
                "finish_reason": "stop",
            }],
        });
        if let Some(usage) = usage {
            response["usage"] = usage;
        }
        response
    }

    fn openai_usage(details: Value) -> Value {
        let mut usage = json!({
            "prompt_tokens": 50,
            "completion_tokens": 7,
            "total_tokens": 57,
        });
        usage["prompt_tokens_details"] = details;
        usage
    }

    fn anthropic_usage(uncached: u32, details: Value) -> Value {
        let mut usage = json!({"input_tokens": uncached, "output_tokens": 7});
        let Value::Object(details) = details else {
            panic!("expected an object of usage fields");
        };
        usage.as_object_mut().unwrap().extend(details);
        usage
    }

    fn anthropic_answer(usage: Value) -> Value {
        let mut answer = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
            "stop_sequence": null,
        });
        if !usage.is_null() {
            answer["usage"] = usage;
        }
        answer
    }

    fn ollama_answer(prompt: u32, read: Option<u32>) -> Value {
        let mut answer = json!({
            "model": "local", "message": {"role": "assistant", "content": "hello"},
            "done": true, "done_reason": "stop", "prompt_eval_count": prompt, "eval_count": 7,
        });
        if let Some(count) = read {
            answer["prompt_eval_cached_count"] = json!(count);
        }
        answer
    }

    async fn complete_openai(answer: Value) -> LlmResponse {
        complete_openai_template(ResponseTemplate::new(200).set_body_json(answer), 1)
            .await
            .unwrap()
    }

    async fn complete_openai_template(
        reply: ResponseTemplate,
        count: u64,
    ) -> Result<LlmResponse, LlmError> {
        let server = MockServer::start().await;
        mount(&server, "/v1/chat/completions", reply, count).await;
        transport("openai")
            .complete(request(&server, "openai", "gpt-5"))
            .await
    }

    async fn assert_usage_and_charge(
        response: LlmResponse,
        expected_reported: Option<ReportedCounts>,
        expected_legacy: Option<LegacyCounts>,
    ) {
        assert_eq!(
            response.reported_usage.as_ref().map(reported_counts),
            expected_reported
        );
        assert_eq!(response.usage.as_ref().map(legacy_counts), expected_legacy);
        let priced = response.usage.as_ref().map(|usage| PRICE.cost_usd(usage));
        let (prompt, output, total) = expected_legacy.unwrap_or_default();
        let expected_price = f64::from(prompt + 2 * output) / 100_000.0;
        if expected_legacy.is_some() {
            assert!((priced.unwrap() - expected_price).abs() < 1e-9);
        } else {
            assert!(priced.is_none());
        }

        // Replay this exact transport result so the production agent charges it against tight caps.
        let request = budget_request(!response.tool_calls.is_empty(), total, expected_price);
        let sink = Arc::new(InMemorySink::new());
        let agent = LoopAgent::with_defaults(
            Arc::new(ScriptedTransport::new(vec![response])),
            sink.clone(),
        );
        let out = agent
            .run("run_test", "cache_usage", request)
            .await
            .result
            .expect("legacy token and cost charges fit their caps");
        assert_eq!(out.input_tokens, u64::from(prompt));
        assert_eq!(out.output_tokens, u64::from(output));
        assert_eq!(out.total_tokens, u64::from(total));
        assert!((out.total_cost_usd.unwrap() - expected_price).abs() < 1e-9);
        let recorded = sink
            .snapshot()
            .into_iter()
            .find_map(|event| match event.event {
                Event::LlmResponseReceived { cost_usd, .. } => Some(cost_usd),
                _ => None,
            });
        assert_eq!(recorded, Some(priced));
    }

    fn budget_request(tool_call: bool, total: u32, price: f64) -> AgentRequest {
        let mut policy = tests::default_policy();
        policy.max_total_tokens = u64::from(total.max(1));
        policy.max_cost_usd = Some(price.max(1e-9));
        if tool_call {
            policy.max_tool_calls = 1;
        }
        let mut req = helpers::request();
        req.agent_name = "cache_usage".into();
        req.initial_prompt = "hi".into();
        req.policy = policy;
        req.output_schema = tool_call.then(|| json!({"type": "object"}));
        req.price = Some(PRICE);
        req
    }

    #[rstest]
    #[case::warm(json!({"cached_tokens": 30}), Some(30), None, STANDARD_LEGACY)]
    #[case::cold(json!({"cached_tokens": 0}), Some(0), None, STANDARD_LEGACY)]
    #[case::writes(json!({"cache_write_tokens": 10}), None, Some(10), STANDARD_LEGACY)]
    #[case::zero_writes(json!({"cached_tokens": 30, "cache_write_tokens": 0}), Some(30), Some(0), STANDARD_LEGACY)]
    #[case::canonical_write(json!({"cache_creation_tokens": 10}), None, Some(10), STANDARD_LEGACY)]
    #[case::canonical_zero_write(json!({"cache_creation_tokens": 0}), None, Some(0), STANDARD_LEGACY)]
    #[case::both(json!({"cached_tokens": 30, "cache_write_tokens": 10}), Some(30), Some(10), STANDARD_LEGACY)]
    #[case::omitted(json!({}), None, None, STANDARD_LEGACY)]
    #[case::negative(json!({"cached_tokens": -2, "cache_write_tokens": -1}), None, None, STANDARD_LEGACY)]
    #[case::string(json!({"cached_tokens": "30", "cache_write_tokens": 10}), None, Some(10), None)]
    #[case::fraction(json!({"cached_tokens": 30, "cache_write_tokens": 0.5}), Some(30), None, None)]
    #[case::out_of_range(json!({"cached_tokens": 4_294_967_296_u64}), None, None, None)]
    #[tokio::test]
    async fn openai_usage_preserves_wire_detail_presence_and_legacy_billing(
        #[case] details: Value,
        #[case] read: Option<u32>,
        #[case] write: Option<u32>,
        #[case] legacy: Option<LegacyCounts>,
    ) {
        let response = complete_openai(openai_answer(Some(openai_usage(details)))).await;
        assert_eq!(response.content, "hello");
        assert_usage_and_charge(response, Some((Some(50), Some(7), read, write)), legacy).await;
    }

    #[rstest]
    #[case::partial(Some(json!({"completion_tokens": 7, "total_tokens": 7})), Some((None, Some(7), None, None)), Some((0, 7, 7)))]
    #[case::omitted_total(Some(json!({"prompt_tokens": 50, "completion_tokens": 7})), Some((Some(50), Some(7), None, None)), Some((50, 7, 57)))]
    #[case::zero(Some(json!({"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})), Some((Some(0), Some(0), None, None)), None)]
    #[case::invalid_input(Some(json!({"prompt_tokens": "50", "completion_tokens": 7, "total_tokens": 57, "prompt_tokens_details": {"cached_tokens": 30}})), Some((None, Some(7), Some(30), None)), None)]
    #[case::invalid_output(Some(json!({"prompt_tokens": 50, "completion_tokens": 0.5, "total_tokens": 57, "prompt_tokens_details": {"cached_tokens": 30}})), Some((Some(50), None, Some(30), None)), None)]
    #[case::absent(None, None, None)]
    #[tokio::test]
    async fn openai_legacy_absence_and_reported_zero_are_independent(
        #[case] usage: Option<Value>,
        #[case] reported: Option<ReportedCounts>,
        #[case] legacy: Option<LegacyCounts>,
    ) {
        let response = complete_openai(openai_answer(usage)).await;
        assert_usage_and_charge(response, reported, legacy).await;
    }

    #[rstest]
    #[case::both(anthropic_usage(10, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10})), Some((Some(50), Some(7), Some(30), Some(10))), STANDARD_LEGACY)]
    #[case::cold(anthropic_usage(40, json!({"cache_read_input_tokens": 0, "cache_creation_input_tokens": 10})), Some((Some(50), Some(7), Some(0), Some(10))), STANDARD_LEGACY)]
    #[case::warm(anthropic_usage(20, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 0})), Some((Some(50), Some(7), Some(30), Some(0))), STANDARD_LEGACY)]
    #[case::both_zero(anthropic_usage(50, json!({"cache_read_input_tokens": 0, "cache_creation_input_tokens": 0})), Some((Some(50), Some(7), Some(0), Some(0))), STANDARD_LEGACY)]
    #[case::omitted_read(anthropic_usage(40, json!({"cache_creation_input_tokens": 10})), Some((Some(50), Some(7), None, Some(10))), STANDARD_LEGACY)]
    #[case::omitted_write(anthropic_usage(20, json!({"cache_read_input_tokens": 30})), Some((Some(50), Some(7), Some(30), None)), STANDARD_LEGACY)]
    #[case::omitted_details(anthropic_usage(50, json!({})), Some((Some(50), Some(7), None, None)), STANDARD_LEGACY)]
    #[case::omitted_output(json!({"input_tokens": 50}), Some((Some(50), None, None, None)), Some((50, 0, 50)))]
    #[case::invalid_output(json!({"input_tokens": 50, "output_tokens": "7"}), Some((Some(50), None, None, None)), Some((50, 0, 50)))]
    #[case::zero_output(json!({"input_tokens": 50, "output_tokens": 0}), Some((Some(50), Some(0), None, None)), Some((50, 0, 50)))]
    #[case::negative_read(anthropic_usage(40, json!({"cache_read_input_tokens": -2, "cache_creation_input_tokens": 10})), Some((None, Some(7), None, Some(10))), Some((48, 7, 55)))]
    #[case::fractional_write(anthropic_usage(20, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 0.5})), Some((None, Some(7), Some(30), None)), STANDARD_LEGACY)]
    #[case::string_read(anthropic_usage(40, json!({"cache_read_input_tokens": "0", "cache_creation_input_tokens": 10})), Some((None, Some(7), None, Some(10))), STANDARD_LEGACY)]
    #[case::partial(json!({"output_tokens": 7}), Some((None, Some(7), None, None)), Some((0, 7, 7)))]
    #[case::omitted_base_input(json!({"output_tokens": 7, "cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), Some((None, Some(7), Some(30), Some(10))), Some((40, 7, 47)))]
    #[case::absent(Value::Null, None, None)]
    #[case::max_aggregate(anthropic_usage(MAX_ADAPTER_TOKENS - 47, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10})), Some((Some(MAX_ADAPTER_TOKENS - 7), Some(7), Some(30), Some(10))), Some((MAX_ADAPTER_TOKENS - 7, 7, MAX_ADAPTER_TOKENS)))]
    #[tokio::test]
    async fn anthropic_logical_input_adds_each_cache_count_once(
        #[case] usage: Value,
        #[case] reported: Option<ReportedCounts>,
        #[case] legacy: Option<LegacyCounts>,
    ) {
        let server = MockServer::start().await;
        mount(
            &server,
            "/v1/messages",
            ResponseTemplate::new(200).set_body_json(anthropic_answer(usage)),
            1,
        )
        .await;
        let response = transport("anthropic")
            .complete(request(&server, "anthropic", "claude-sonnet-4-6"))
            .await
            .unwrap();
        assert_eq!(response.content, "hello");
        assert_usage_and_charge(response, reported, legacy).await;
    }

    #[rstest]
    #[case::warm(50, Some(30), 57)]
    #[case::cold(50, Some(0), 57)]
    #[case::omitted(50, None, 57)]
    #[case::max_aggregate(MAX_ADAPTER_TOKENS - 7, Some(30), MAX_ADAPTER_TOKENS)]
    #[tokio::test]
    async fn ollama_input_is_inclusive(
        #[case] prompt: u32,
        #[case] read: Option<u32>,
        #[case] total: u32,
    ) {
        let server = MockServer::start().await;
        mount(
            &server,
            "/api/chat",
            ResponseTemplate::new(200).set_body_json(ollama_answer(prompt, read)),
            1,
        )
        .await;
        let response = transport("ollama")
            .complete(request(&server, "ollama", "local"))
            .await
            .unwrap();
        assert_usage_and_charge(
            response,
            Some((Some(prompt), Some(7), read, None)),
            Some((prompt, 7, total)),
        )
        .await;
    }

    #[tokio::test]
    async fn openai_tool_call_keeps_reported_usage() {
        let mut answer = openai_answer(Some(openai_usage(json!({"cached_tokens": 30}))));
        answer["choices"][0]["finish_reason"] = json!("tool_calls");
        answer["choices"][0]["message"]["tool_calls"] = json!([{
            "id": "call_1", "type": "function",
            "function": {"name": "Respond", "arguments": "{\"result\":true}"},
        }]);
        let response = complete_openai(answer).await;
        assert_eq!(response.content, "hello");
        assert_eq!(response.finish_reason.as_deref(), Some("tool_calls"));
        assert_eq!(response.tool_calls.len(), 1);
        assert_eq!(response.tool_calls[0].call_id, "call_1");
        assert_eq!(response.tool_calls[0].fn_name, "Respond");
        assert_eq!(response.tool_calls[0].fn_arguments, json!({"result": true}));
        assert_usage_and_charge(
            response,
            Some((Some(50), Some(7), Some(30), None)),
            STANDARD_LEGACY,
        )
        .await;
    }

    #[tokio::test]
    async fn old_scripted_response_json_retains_its_fields() {
        let responses = serde_json::from_str(
            r#"[{
            "content": "before cache reporting",
            "finish_reason": "tool_calls",
            "usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12},
            "tool_calls": [{"call_id": "example", "fn_name": "Read", "fn_arguments": {"path": "a"}}]
        }]"#,
        )
        .unwrap();
        let response = ScriptedTransport::new(responses)
            .complete(LlmRequest::from_prompt("openai", "gpt-5", "hi"))
            .await
            .unwrap();
        assert!(response.reported_usage.is_none());
        assert_eq!(response.content, "before cache reporting");
        assert_eq!(response.finish_reason.as_deref(), Some("tool_calls"));
        assert_eq!(response.usage.as_ref().map(legacy_counts), Some((9, 3, 12)));
        assert_eq!(response.tool_calls.len(), 1);
        assert_eq!(response.tool_calls[0].call_id, "example");
        assert_eq!(response.tool_calls[0].fn_name, "Read");
        assert_eq!(response.tool_calls[0].fn_arguments, json!({"path": "a"}));
    }

    #[derive(Clone, Default)]
    struct TraceBuffer(Arc<Mutex<Vec<u8>>>);

    impl Write for TraceBuffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn assert_canaries_absent(rendered: &str, canaries: &[&str], surface: &str) {
        assert!(
            canaries.iter().all(|&canary| !rendered.contains(canary)),
            "response body escaped into {surface}"
        );
    }

    const REJECTED_FIELD_CANARY: &str = "u6-rejected-field-canary";
    const REJECTED_BODY_CANARY: &str = "u6-rejected-body-canary";
    const INVALID_JSON_CANARY: &str = "u6-invalid-json-canary";
    const NON_JSON_CANARY: &str = "u6-plain-text-body-canary";
    const RETRY_BODY_CANARY: &str = "u6-retry-body-canary";

    async fn openai_errors_with_body_canaries() -> [LlmError; 4] {
        let mut rejected = openai_answer(Some(openai_usage(json!({"cached_tokens": 0}))));
        rejected["choices"][0]["message"]["tool_calls"] = json!([REJECTED_FIELD_CANARY]);
        rejected["unrecognized"] = json!(REJECTED_BODY_CANARY);
        let rejected =
            complete_openai_template(ResponseTemplate::new(200).set_body_json(rejected), 1)
                .await
                .expect_err("adapter rejects the malformed tool call in the 200 response");

        let invalid_json = complete_openai_template(
            ResponseTemplate::new(200).set_body_raw(INVALID_JSON_CANARY, "application/json"),
            1,
        )
        .await
        .expect_err("the web client rejects invalid JSON in the 200 response");

        let non_json = complete_openai_template(
            ResponseTemplate::new(200).set_body_string(NON_JSON_CANARY),
            1,
        )
        .await
        .expect_err("the web client rejects a plain-text 200 response");

        let unavailable = complete_openai_template(
            ResponseTemplate::new(503)
                .set_body_json(json!({"error": {"message": RETRY_BODY_CANARY}})),
            u64::from(RetryPolicy::default().max_attempts),
        )
        .await
        .expect_err("503 responses exhaust the retry budget");
        [rejected, invalid_json, non_json, unavailable]
    }

    #[tokio::test]
    async fn provider_bodies_stay_out_of_trace_diagnostics_and_success_errors() {
        const SUCCESS_CANARY: &str = "u6-success-body-canary";
        const USAGE_CANARY: &str = "u6-malformed-usage-canary";
        const TRACE_MARKER: &str = "U6 trace capture is active";

        let traces = TraceBuffer::default();
        let writer = traces.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::TRACE)
            .json()
            .finish();

        let (success, [rejected, invalid_json, non_json, unavailable]) = async {
            tracing::trace!("{TRACE_MARKER}");
            let mut answer = openai_answer(Some(openai_usage(json!({"cached_tokens": 0}))));
            answer["usage"]["prompt_tokens"] = json!(USAGE_CANARY);
            answer["unrecognized"] = json!(SUCCESS_CANARY);
            let success = complete_openai(answer).await;

            (success, openai_errors_with_body_canaries().await)
        }
        .with_subscriber(subscriber)
        .await;

        assert_eq!(success.content, "hello");
        assert!(matches!(rejected, LlmError::ParseError(_)), "{rejected:?}");
        // A non-2xx body is the provider's diagnosis, kept on the error (bounded)
        // for the agent loop to redact; it must still never reach tracing.
        assert!(
            matches!(&unavailable, LlmError::ApiError { status: 503, body, .. } if body.contains(RETRY_BODY_CANARY)),
            "{unavailable:?}"
        );
        let diagnostic = String::from_utf8(traces.0.lock().unwrap().clone()).unwrap();
        assert!(diagnostic.contains(TRACE_MARKER));
        let retry_warnings = diagnostic
            .lines()
            .filter(|line| {
                line.contains(r#""level":"WARN""#)
                    && line.contains("LLM transient error; retrying after backoff")
            })
            .count();
        assert_eq!(
            retry_warnings,
            usize::try_from(RetryPolicy::default().max_attempts - 1).unwrap()
        );
        let canaries = [
            SUCCESS_CANARY,
            USAGE_CANARY,
            REJECTED_FIELD_CANARY,
            REJECTED_BODY_CANARY,
            INVALID_JSON_CANARY,
            NON_JSON_CANARY,
            RETRY_BODY_CANARY,
        ];
        assert_canaries_absent(&diagnostic, &canaries, "tracing");
        assert_canaries_absent(&format!("{success:?}"), &canaries, "the response value");
        for error in [rejected, invalid_json, non_json] {
            assert_canaries_absent(&format!("{error}\n{error:?}"), &canaries, "an error");
        }
        assert_usage_and_charge(success, Some((None, Some(7), Some(0), None)), None).await;
    }
}

#[cfg(test)]
mod prompt_cache_tests {
    use super::*;
    use crate::llm::OrnoChatTool;
    use crate::middleware::cache::{CacheTtl, PromptCacheSettings};
    use rstest::rstest;
    use serde_json::{Value, json};
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn answer(provider: &str) -> Value {
        if provider == "anthropic" {
            json!({
                "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
                "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
                "usage": {"input_tokens": 5, "output_tokens": 2},
            })
        } else {
            json!({
                "model": "m",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
            })
        }
    }

    fn request(provider: &str, model: &str, cache: Option<PromptCacheSettings>) -> LlmRequest {
        let mut req = LlmRequest::from_prompt(provider, model, "hi");
        req.prompt_cache = cache;
        req
    }

    fn tool(name: &str) -> OrnoChatTool {
        OrnoChatTool {
            name: name.to_string(),
            description: format!("{name} a file"),
            schema: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
        }
    }

    fn agent_request(
        provider: &str,
        model: &str,
        cache: Option<PromptCacheSettings>,
        system: Option<&str>,
        tools: &[&str],
    ) -> LlmRequest {
        let mut req = request(provider, model, cache);
        req.system = system.map(Arc::from);
        req.tools = Arc::new(tools.iter().copied().map(tool).collect());
        req
    }

    fn has_cache_control(value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                map.contains_key("cache_control") || map.values().any(has_cache_control)
            },
            Value::Array(items) => items.iter().any(has_cache_control),
            _ => false,
        }
    }

    async fn sent_body(mut req: LlmRequest) -> Value {
        let provider = req.provider.clone();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(answer(&provider)))
            .expect(1)
            .mount(&server)
            .await;
        let secrets = provider_api_key_env(&provider)
            .map(|key| (key.to_string(), "loopback-key".to_string()))
            .into_iter()
            .collect();
        let transport = GenAiTransport::from_providers([&*provider], &secrets).unwrap();
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));
        transport.complete(req).await.expect("mock answers");
        let seen = server.received_requests().await.unwrap();
        serde_json::from_slice(&seen[0].body).unwrap()
    }

    const ON: Option<PromptCacheSettings> = Some(PromptCacheSettings { ttl: None });
    const HOUR: Option<PromptCacheSettings> = Some(PromptCacheSettings {
        ttl: Some(CacheTtl::OneHour),
    });

    #[rstest]
    #[case::anthropic("anthropic", "claude-sonnet-4-6", ON, Some(json!({"type": "ephemeral"})))]
    #[case::openrouter_claude("openrouter", "anthropic/claude-sonnet-4.6", HOUR, Some(json!({"type": "ephemeral", "ttl": "1h"})))]
    #[case::openrouter_alias("openrouter", "~anthropic/claude-sonnet-latest", ON, Some(json!({"type": "ephemeral"})))]
    #[case::openrouter_automatic("openrouter", "openai/gpt-5", ON, None)]
    #[case::openai_automatic("openai", "gpt-5", ON, None)]
    #[case::off("anthropic", "claude-sonnet-4-6", None, None)]
    #[tokio::test]
    async fn cache_control_is_sent_only_where_caching_is_opt_in(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] cache: Option<PromptCacheSettings>,
        #[case] expected: Option<Value>,
    ) {
        let body = sent_body(request(provider, model, cache)).await;
        assert_eq!(body.get("cache_control"), expected.as_ref(), "{body}");
    }

    const FIVE_MINUTES: Option<PromptCacheSettings> = Some(PromptCacheSettings {
        ttl: Some(CacheTtl::FiveMinutes),
    });

    // Anthropic prefixes are cumulative (tools, then system); the tool breakpoint keeps a
    // shorter prefix reusable when the system prompt differs.
    #[rstest]
    #[case::default_ttl(ON, json!({"type": "ephemeral"}))]
    #[case::one_hour(HOUR, json!({"type": "ephemeral", "ttl": "1h"}))]
    #[case::five_minutes(FIVE_MINUTES, json!({"type": "ephemeral", "ttl": "5m"}))]
    #[tokio::test]
    async fn anthropic_marks_the_system_prompt_and_the_last_tool(
        #[case] cache: Option<PromptCacheSettings>,
        #[case] expected: Value,
    ) {
        let req = agent_request(
            "anthropic",
            "claude-sonnet-4-6",
            cache,
            Some("be brief"),
            &["Read", "Edit"],
        );

        let body = sent_body(req).await;

        assert_eq!(body["system"][0]["text"], "be brief", "{body}");
        assert_eq!(
            body["system"][0].get("cache_control"),
            Some(&expected),
            "{body}"
        );
        assert_eq!(body["tools"][1]["name"], "Edit", "{body}");
        assert_eq!(
            body["tools"][1].get("cache_control"),
            Some(&expected),
            "{body}"
        );
        assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
        assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
    }

    #[tokio::test]
    async fn anthropic_with_an_empty_system_prompt_marks_only_the_last_tool() {
        let req = agent_request(
            "anthropic",
            "claude-sonnet-4-6",
            ON,
            Some(""),
            &["Read", "Edit"],
        );

        let body = sent_body(req).await;

        let expected = json!({"type": "ephemeral"});
        assert_eq!(body["system"], "", "{body}");
        assert!(!has_cache_control(&body["system"]), "{body}");
        assert_eq!(
            body["tools"][1].get("cache_control"),
            Some(&expected),
            "{body}"
        );
        assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
        assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
    }

    #[tokio::test]
    async fn anthropic_without_a_system_prompt_marks_only_the_last_tool() {
        let req = agent_request(
            "anthropic",
            "claude-sonnet-4-6",
            ON,
            None,
            &["Read", "Edit"],
        );

        let body = sent_body(req).await;

        let expected = json!({"type": "ephemeral"});
        assert!(body.get("system").is_none(), "{body}");
        assert_eq!(
            body["tools"][1].get("cache_control"),
            Some(&expected),
            "{body}"
        );
        assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
        assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
    }

    #[tokio::test]
    async fn anthropic_without_tools_marks_only_the_system_prompt() {
        let req = agent_request("anthropic", "claude-sonnet-4-6", ON, Some("be brief"), &[]);

        let body = sent_body(req).await;

        let expected = json!({"type": "ephemeral"});
        assert_eq!(body["system"][0]["text"], "be brief", "{body}");
        assert_eq!(
            body["system"][0].get("cache_control"),
            Some(&expected),
            "{body}"
        );
        assert!(body.get("tools").is_none(), "{body}");
        assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
    }

    #[tokio::test]
    async fn openrouter_claude_keeps_only_the_top_level_breakpoint() {
        let req = agent_request(
            "openrouter",
            "anthropic/claude-sonnet-4.6",
            ON,
            Some("be brief"),
            &["Read", "Edit"],
        );

        let mut body = sent_body(req).await;

        let top_level = body.as_object_mut().unwrap().remove("cache_control");
        assert_eq!(top_level, Some(json!({"type": "ephemeral"})), "{body}");
        assert!(!has_cache_control(&body), "{body}");
        assert_eq!(body["tools"].as_array().map(Vec::len), Some(2), "{body}");
        assert!(
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "system"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn caching_off_sends_no_breakpoints_and_a_plain_system_string() {
        let req = agent_request(
            "anthropic",
            "claude-sonnet-4-6",
            None,
            Some("be brief"),
            &["Read", "Edit"],
        );

        let body = sent_body(req).await;

        assert!(!has_cache_control(&body), "{body}");
        assert_eq!(body["system"], "be brief", "{body}");
        assert_eq!(body["tools"].as_array().map(Vec::len), Some(2), "{body}");
    }

    #[test]
    fn cache_control_joins_an_existing_extra_body() {
        let mut req = LlmRequest::from_prompt("openrouter", "anthropic/claude-opus-4.6", "hi");
        req.prompt_cache = ON;
        let options = ChatOptions::default().with_extra_body(json!({"reasoning_effort": "high"}));

        let body = with_prompt_cache(&req, options, true).extra_body.unwrap();

        assert_eq!(
            body,
            json!({"reasoning_effort": "high", "cache_control": {"type": "ephemeral"}})
        );
    }

    mod without_top_level_marker {
        use super::*;
        use crate::llm::GenAiTransportOptions;

        async fn sent_body_without_marker(mut req: LlmRequest) -> Value {
            let provider = req.provider.clone();
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_json(answer(&provider)))
                .expect(1)
                .mount(&server)
                .await;
            let secrets = provider_api_key_env(&provider)
                .map(|key| (key.to_string(), "loopback-key".to_string()))
                .into_iter()
                .collect();
            let options = GenAiTransportOptions {
                top_level_cache_marker: false,
                ..GenAiTransportOptions::default()
            };
            let transport =
                GenAiTransport::from_providers_with_options([&*provider], &secrets, options)
                    .unwrap();
            req.endpoint = Some(Arc::new(EndpointOverride {
                base_url: Some(format!("{}/v1", server.uri())),
                headers: BTreeMap::new(),
            }));
            transport.complete(req).await.expect("mock answers");
            let seen = server.received_requests().await.unwrap();
            serde_json::from_slice(&seen[0].body).unwrap()
        }

        #[tokio::test]
        async fn top_level_cache_marker_off_keeps_the_anthropic_explicit_breakpoints() {
            let req = agent_request(
                "anthropic",
                "claude-sonnet-4-6",
                HOUR,
                Some("be brief"),
                &["Read", "Edit"],
            );

            let body = sent_body_without_marker(req).await;

            let expected = json!({"type": "ephemeral", "ttl": "1h"});
            assert_eq!(
                body["system"][0].get("cache_control"),
                Some(&expected),
                "{body}"
            );
            assert_eq!(
                body["tools"][1].get("cache_control"),
                Some(&expected),
                "{body}"
            );
            assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
            assert!(body.get("cache_control").is_none(), "{body}");
        }

        #[rstest]
        #[case::openrouter_claude("openrouter", "anthropic/claude-sonnet-4.6")]
        #[case::openrouter_alias("openrouter", "~anthropic/claude-sonnet-latest")]
        #[tokio::test]
        async fn top_level_cache_marker_off_sends_openrouter_claude_no_cache_control(
            #[case] provider: &str,
            #[case] model: &str,
        ) {
            let req = agent_request(provider, model, ON, Some("be brief"), &["Read", "Edit"]);

            let body = sent_body_without_marker(req).await;

            assert!(!has_cache_control(&body), "{body}");
            assert_eq!(body["tools"].as_array().map(Vec::len), Some(2), "{body}");
        }

        #[test]
        fn transport_options_default_keeps_both_behaviors_on() {
            let options = GenAiTransportOptions::default();
            assert!(options.env_key_fallback);
            assert!(options.top_level_cache_marker);
        }
    }
}

#[cfg(test)]
mod env_key_fallback_option_tests {
    use super::*;
    use crate::llm::GenAiTransportOptions;
    use crate::llm::stream::tests::RecordingObserver;
    use serde_json::json;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn without_env_fallback() -> GenAiTransportOptions {
        GenAiTransportOptions {
            env_key_fallback: false,
            ..GenAiTransportOptions::default()
        }
    }

    fn single_attempt(mut req: LlmRequest) -> LlmRequest {
        req.retry = RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        };
        req
    }

    // Holds whether or not ANTHROPIC_API_KEY is exported: the env is never consulted.
    #[rstest::rstest]
    #[tokio::test]
    async fn env_key_fallback_off_without_a_secret_is_a_config_error(
        #[values(false, true)] streaming: bool,
    ) {
        let transport = GenAiTransport::from_providers_with_options(
            ["anthropic"],
            &BTreeMap::new(),
            without_env_fallback(),
        )
        .expect("construction succeeds; a base_url agent may not need the key");
        let req = single_attempt(LlmRequest::from_prompt(
            "anthropic",
            "claude-sonnet-4-6",
            "hi",
        ));

        let call = async {
            if streaming {
                transport.stream(req, &RecordingObserver::default()).await
            } else {
                transport.complete(req).await
            }
        };
        let err = tokio::time::timeout(Duration::from_secs(30), call)
            .await
            .expect("a missing key fails without waiting on a provider")
            .expect_err("no key in the secrets map and no env fallback");

        match &err {
            LlmError::ConfigError(msg) => {
                assert!(msg.contains("anthropic"), "{msg}");
                assert!(msg.contains("ANTHROPIC_API_KEY"), "{msg}");
            },
            other => panic!("expected ConfigError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn env_key_fallback_off_sends_the_secret_map_key_to_a_base_url() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .and(header("x-api-key", "sk-from-map"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
                "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
                "usage": {"input_tokens": 5, "output_tokens": 2},
            })))
            .expect(1)
            .mount(&server)
            .await;
        let secrets =
            BTreeMap::from([("ANTHROPIC_API_KEY".to_string(), "sk-from-map".to_string())]);
        let transport = GenAiTransport::from_providers_with_options(
            ["anthropic"],
            &secrets,
            without_env_fallback(),
        )
        .unwrap();
        let mut req = single_attempt(LlmRequest::from_prompt(
            "anthropic",
            "claude-sonnet-4-6",
            "hi",
        ));
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));

        let out = transport.complete(req).await.expect("the mock answers");

        assert_eq!(out.content, "hello");
    }

    const ENV_KEY_SENTINEL: &str = "sk-env-only-6b1e0c4d-93f2-4a7e-b5d8-2c9f1e7a3b60";

    type AskedNames = Arc<Mutex<Vec<String>>>;

    /// An env source that answers `ANTHROPIC_API_KEY` and records every name asked.
    fn recording_env() -> (AskedNames, impl Fn(&str) -> Option<String>) {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&asked);
        let lookup = move |name: &str| {
            log.lock().unwrap().push(name.to_string());
            (name == "ANTHROPIC_API_KEY").then(|| ENV_KEY_SENTINEL.to_string())
        };
        (asked, lookup)
    }

    #[tokio::test]
    async fn env_key_read_from_the_environment_is_redacted_from_errors() {
        use std::fmt::Write as _;

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "type": "error",
                "error": {"type": "invalid_request_error", "message": format!("bad key {ENV_KEY_SENTINEL}")},
            })))
            .mount(&server)
            .await;
        let (_, lookup) = recording_env();
        let transport = GenAiTransport::from_providers_with_env(
            ["anthropic"],
            &BTreeMap::new(),
            GenAiTransportOptions::default(),
            lookup,
        )
        .expect("anthropic is known");
        let mut req = single_attempt(LlmRequest::from_prompt(
            "anthropic",
            "claude-sonnet-4-6",
            "hi",
        ));
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));

        let err = transport
            .complete(req)
            .await
            .expect_err("the mock rejects the call");

        assert!(
            matches!(err, LlmError::ApiError { status: 400, .. }),
            "{err:?}"
        );
        let mut text = format!("{err}\n{err:?}");
        let mut source = std::error::Error::source(&err);
        while let Some(cause) = source {
            write!(text, "\n{cause}\n{cause:?}").unwrap();
            source = cause.source();
        }
        assert!(
            !text.contains(ENV_KEY_SENTINEL),
            "an env-resolved key reached the error text: {text}"
        );
        // The key the redactor knows is the key that was sent.
        let seen = server.received_requests().await.expect("recording is on");
        let sent_key = seen
            .first()
            .expect("the call reached the mock")
            .headers
            .get("x-api-key")
            .map(|value| value.to_str().unwrap().to_string());
        assert_eq!(sent_key.as_deref(), Some(ENV_KEY_SENTINEL));
    }

    #[test]
    fn env_key_fallback_off_never_reads_the_environment() {
        let (asked, lookup) = recording_env();

        GenAiTransport::from_providers_with_env(
            ["anthropic", "openai"],
            &BTreeMap::new(),
            without_env_fallback(),
            lookup,
        )
        .expect("construction succeeds without keys");

        let asked = asked.lock().unwrap();
        assert!(asked.is_empty(), "the environment was read for {asked:?}");
    }
}

#[cfg(test)]
mod reasoning_tests {
    use super::test_support::{
        block_delta, block_start, block_stop, message_end, message_start, sse, text_block,
        thinking_block,
    };
    use super::*;
    use crate::llm::{ImagePart, OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart};
    use rstest::rstest;
    use serde_json::{Value, json};
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn openai_call(message: &Value) -> Value {
        json!({
            "model": "m",
            "choices": [{"index": 0, "message": message, "finish_reason": "tool_calls"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        })
    }

    fn openai_message(extra: &Value) -> Value {
        let mut message = json!({
            "role": "assistant", "content": null,
            "tool_calls": [{"id": "c1", "type": "function",
                "function": {"name": "Read", "arguments": "{\"path\":\"a\"}"}}],
        });
        message
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        message
    }

    fn anthropic_call() -> Value {
        json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [
                {"type": "thinking", "thinking": "read it first", "signature": "sig"},
                {"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}},
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 5, "output_tokens": 2},
        })
    }

    fn plain(provider: &str) -> Value {
        if provider == "anthropic" {
            json!({
                "id": "msg_2", "type": "message", "role": "assistant", "model": "claude",
                "content": [{"type": "text", "text": "done"}], "stop_reason": "end_turn",
                "usage": {"input_tokens": 5, "output_tokens": 2},
            })
        } else {
            openai_call(&json!({"role": "assistant", "content": "done"}))
        }
    }

    /// Runs a tool-call turn and its follow-up; returns the follow-up's assistant message.
    async fn replayed_assistant(provider: &str, model: &str, tool_turn: Value) -> Value {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(tool_turn))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(plain(provider)))
            .mount(&server)
            .await;
        let (transport, mut req) = transport_and_request(&server, provider, model);

        let first = transport.complete(req.clone()).await.expect("mock answers");
        req.messages = Arc::new(vec![
            OrnoChatMessage::tool_calls(first.tool_calls, first.reasoning),
            OrnoChatMessage::tool_result("c1", "file a"),
        ]);
        transport.complete(req).await.expect("mock answers");

        assistant_in_request(&server, 1).await
    }

    fn transport_and_request(
        server: &MockServer,
        provider: &str,
        model: &str,
    ) -> (GenAiTransport, LlmRequest) {
        let secrets = provider_api_key_env(provider)
            .map(|key| (key.to_string(), "loopback-key".to_string()))
            .into_iter()
            .collect();
        let transport = GenAiTransport::from_providers([provider], &secrets).unwrap();
        let mut req = LlmRequest::from_prompt(provider, model, "read a");
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));
        (transport, req)
    }

    /// The first assistant message in the body of the `index`-th request the server saw.
    async fn assistant_in_request(server: &MockServer, index: usize) -> Value {
        let seen = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&seen[index].body).unwrap();
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "assistant")
            .cloned()
            .unwrap_or_else(|| panic!("no assistant message in {body}"))
    }

    #[rstest]
    #[case::deepseek_reasoning_content(
        "openai", "deepseek-v4",
        openai_call(&openai_message(&json!({"reasoning_content": "read it first"}))),
        "/reasoning_content", json!("read it first"),
    )]
    #[case::openrouter_reasoning_details(
        "openrouter", "deepseek/deepseek-v4.1-flash",
        openai_call(&openai_message(&json!({
            "reasoning": "read it first",
            "reasoning_details": [{"type": "reasoning.text", "text": "read it first", "index": 0}],
        }))),
        "/reasoning_details", json!([{"type": "reasoning.text", "text": "read it first", "index": 0}]),
    )]
    #[case::anthropic_signed_thinking(
        "anthropic", "claude-sonnet-4-6", anthropic_call(),
        "/content/0", json!({"type": "thinking", "thinking": "read it first", "signature": "sig"}),
    )]
    #[tokio::test]
    async fn reasoning_goes_back_with_its_tool_calls(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] tool_turn: Value,
        #[case] pointer: &str,
        #[case] expected: Value,
    ) {
        let assistant = replayed_assistant(provider, model, tool_turn).await;
        assert_eq!(assistant.pointer(pointer), Some(&expected), "{assistant}");
    }

    #[tokio::test]
    async fn a_turn_without_reasoning_sends_none() {
        let assistant =
            replayed_assistant("openai", "gpt-5", openai_call(&openai_message(&json!({})))).await;
        assert!(assistant.get("reasoning_content").is_none(), "{assistant}");
        assert!(assistant.get("reasoning_details").is_none(), "{assistant}");
    }

    #[test]
    fn a_signature_on_text_is_not_replayed_with_calls() {
        let response = ChatResponse {
            content: genai::chat::MessageContent::from_parts(vec![
                genai::chat::ContentPart::ThoughtSignature("text-sig".into()),
                genai::chat::ContentPart::Text("let me look".into()),
                genai::chat::ContentPart::ThoughtSignature("call-sig".into()),
            ]),
            reasoning_content: None,
            model_iden: genai::ModelIden::new(genai::adapter::AdapterKind::Gemini, "gemini"),
            provider_model_iden: genai::ModelIden::new(
                genai::adapter::AdapterKind::Gemini,
                "gemini",
            ),
            stop_reason: None,
            usage: genai::chat::Usage::default(),
            captured_raw_body: None,
            response_id: None,
        };

        assert_eq!(
            reasoning_from_genai(&response),
            vec![ReasoningPart::Signature {
                signature: "call-sig".into()
            }]
        );
    }

    const MODEL: &str = "claude-sonnet-4-6";

    fn server_tool_use() -> Value {
        json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "q"}})
    }

    fn search_result() -> Value {
        json!({
            "type": "web_search_tool_result",
            "tool_use_id": "srvtoolu_1",
            "content": [{"type": "web_search_result", "url": "https://example.com/q",
                "title": "Q", "encrypted_content": "EqgfCioIARgB"}],
        })
    }

    fn read_call_block() -> Value {
        json!({"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}})
    }

    fn tagged(provider: &str, model: &str, data: Value) -> RawBlock {
        RawBlock {
            provider: provider.into(),
            model: model.into(),
            data,
        }
    }

    fn raw(data: Value) -> RawBlock {
        tagged("anthropic", MODEL, data)
    }

    /// Names a dated model, so a tag taken from the reply differs from one taken from the request.
    fn anthropic_reply(content: &Value, stop_reason: &str) -> Value {
        json!({
            "id": "msg_1", "type": "message", "role": "assistant",
            "model": "claude-sonnet-4-6-20260101",
            "content": content, "stop_reason": stop_reason,
            "usage": {"input_tokens": 5, "output_tokens": 2},
        })
    }

    async fn server_answering(reply: Value) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(reply))
            .mount(&server)
            .await;
        server
    }

    async fn anthropic_response(content: &Value, stop_reason: &str) -> LlmResponse {
        let server = server_answering(anthropic_reply(content, stop_reason)).await;
        let (transport, req) = transport_and_request(&server, "anthropic", MODEL);
        transport.complete(req).await.expect("mock answers")
    }

    /// Sends `history` to `provider` and returns the request body's first assistant message.
    async fn sent_assistant(provider: &str, model: &str, history: Vec<OrnoChatMessage>) -> Value {
        let server = server_answering(plain(provider)).await;
        let (transport, mut req) = transport_and_request(&server, provider, model);
        req.messages = Arc::new(history);
        transport.complete(req).await.expect("mock answers");
        assistant_in_request(&server, 0).await
    }

    fn searched_history(raw: Vec<RawBlock>) -> Vec<OrnoChatMessage> {
        vec![
            OrnoChatMessage::user("search for q"),
            OrnoChatMessage::Assistant {
                content: "Found it.".into(),
                reasoning: Vec::new(),
                raw,
            },
            OrnoChatMessage::user("thanks"),
        ]
    }

    fn anthropic_search() -> Vec<RawBlock> {
        vec![raw(server_tool_use()), raw(search_result())]
    }

    fn searched_tool_call_history(
        reasoning: Vec<ReasoningPart>,
        raw: Vec<RawBlock>,
    ) -> Vec<OrnoChatMessage> {
        vec![
            OrnoChatMessage::ToolCalls {
                calls: vec![OrnoChatToolCall {
                    call_id: "c1".into(),
                    fn_name: "Read".into(),
                    fn_arguments: json!({"path": "a"}),
                }],
                content: String::new(),
                reasoning,
                raw,
            },
            OrnoChatMessage::tool_result("c1", "file a"),
        ]
    }

    #[rstest]
    #[case::split(
        json!([{"type": "text", "text": "{\"x\":"}, {"type": "text", "text": "1}"}]),
        "{\"x\":1}"
    )]
    #[case::empty(json!([]), "")]
    #[tokio::test]
    async fn anthropic_response_keeps_text_and_usage(
        #[case] content: Value,
        #[case] expected: &str,
    ) {
        let response = anthropic_response(&content, "end_turn").await;

        assert_eq!(response.content, expected);
        assert_eq!(response.finish_reason.as_deref(), Some("end_turn"));
        assert!(response.tool_calls.is_empty());
        let usage = response.usage.expect("Anthropic reports usage");
        assert_eq!(
            (usage.input_tokens, usage.output_tokens, usage.total_tokens),
            (5, 2, 7)
        );
    }

    #[tokio::test]
    async fn unknown_anthropic_blocks_are_kept_verbatim() {
        let response = anthropic_response(
            &json!([
                {"type": "text", "text": "Found "},
                server_tool_use(),
                search_result(),
                {"type": "text", "text": "it."},
            ]),
            "end_turn",
        )
        .await;

        assert_eq!(response.content, "Found it.");
        assert_eq!(
            response.raw_blocks,
            [raw(server_tool_use()), raw(search_result())]
        );
    }

    #[tokio::test]
    async fn reasoning_blocks_stay_out_of_raw_blocks_on_a_tool_call_turn() {
        let redacted = json!({"type": "redacted_thinking", "data": "EuYBCkQYAiJA"});
        let response = anthropic_response(
            &json!([
                {"type": "thinking", "thinking": "search first", "signature": "sig"},
                redacted.clone(),
                server_tool_use(),
                {"type": "text", "text": "first "},
                {"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}},
                {"type": "text", "text": "second"},
            ]),
            "tool_use",
        )
        .await;

        assert_eq!(response.tool_calls.len(), 1, "{response:?}");
        let call = &response.tool_calls[0];
        assert_eq!(call.call_id, "c1");
        assert_eq!(call.fn_name, "Read");
        assert_eq!(call.fn_arguments, json!({"path": "a"}));
        assert_eq!(response.finish_reason.as_deref(), Some("tool_use"));
        assert_eq!(response.content, "first second");
        assert_eq!(response.raw_blocks, [raw(server_tool_use())]);
        assert!(
            response.reasoning.contains(&ReasoningPart::Text {
                text: "search first".into()
            }),
            "thinking text missing from {:?}",
            response.reasoning,
        );
        assert!(
            response
                .reasoning
                .contains(&ReasoningPart::Block { data: redacted }),
            "redacted block missing from {:?}",
            response.reasoning,
        );
    }

    // A final answer skips the tool-call reasoning path, so thinking needs its own case here.
    #[rstest]
    #[case::text_only(json!([{"type": "text", "text": "plain"}]))]
    #[case::extended_thinking(json!([
        {"type": "thinking", "thinking": "answer directly", "signature": "sig"},
        {"type": "redacted_thinking", "data": "EuYBCkQYAiJA"},
        {"type": "text", "text": "plain"},
    ]))]
    #[tokio::test]
    async fn a_reply_without_unknown_blocks_has_no_raw_blocks(#[case] content: Value) {
        let response = anthropic_response(&content, "end_turn").await;

        assert_eq!(response.content, "plain");
        assert!(response.raw_blocks.is_empty(), "{response:?}");
    }

    fn openrouter_details() -> Value {
        json!([
            {"type": "reasoning.text", "text": "read it first", "index": 0},
            {"type": "reasoning.encrypted", "data": "gAAAAB", "index": 1},
        ])
    }

    // Final reply reasoning details test begins.
    // genai keeps `reasoning_details` entries as custom parts, the same way it keeps unknown blocks.
    #[rstest]
    #[case::tool_call_turn(
        openai_message(&json!({"reasoning_details": openrouter_details()})),
        openrouter_details(),
    )]
    #[case::final_turn(
        json!({"role": "assistant", "content": "plain", "reasoning_details": openrouter_details()}),
        openrouter_details(),
    )]
    #[tokio::test]
    async fn openrouter_reasoning_details_stay_out_of_raw_blocks(
        #[case] message: Value,
        #[case] reasoning_blocks: Value,
    ) {
        let server = server_answering(openai_call(&message)).await;
        let (transport, req) =
            transport_and_request(&server, "openrouter", "deepseek/deepseek-v4.1-flash");

        let response = transport.complete(req).await.expect("mock answers");

        assert!(response.raw_blocks.is_empty(), "{response:?}");
        let kept: Vec<Value> = response
            .reasoning
            .iter()
            .filter_map(|part| match part {
                ReasoningPart::Block { data } => Some(data.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(Value::Array(kept), reasoning_blocks);
    }
    // Final reply reasoning details test ends.

    #[tokio::test]
    async fn raw_blocks_go_back_to_their_own_provider_before_the_text() {
        let assistant =
            sent_assistant("anthropic", MODEL, searched_history(anthropic_search())).await;

        assert_eq!(
            assistant["content"],
            json!([server_tool_use(), search_result(), {"type": "text", "text": "Found it."}]),
        );
    }

    // genai's Anthropic wire echoes every custom part, so only Orno's provider filter
    // decides here. A lone text part goes out as a plain string.
    #[rstest]
    #[case::assistant_from_openai(
        searched_history(vec![tagged("openai", "gpt-5", server_tool_use())]),
        json!("Found it."),
    )]
    #[case::assistant_from_bedrock(
        searched_history(vec![
            tagged("bedrock", "anthropic.claude-sonnet-4-6", server_tool_use()),
            tagged("bedrock", "anthropic.claude-sonnet-4-6", search_result()),
        ]),
        json!("Found it."),
    )]
    #[case::tool_calls_from_openai(
        searched_tool_call_history(Vec::new(), vec![tagged("openai", "gpt-5", server_tool_use())]),
        json!([read_call_block()]),
    )]
    #[case::tool_calls_from_bedrock(
        searched_tool_call_history(
            Vec::new(),
            vec![tagged("bedrock", "anthropic.claude-sonnet-4-6", server_tool_use())],
        ),
        json!([read_call_block()]),
    )]
    #[case::mixed_providers(
        searched_history(vec![
            raw(server_tool_use()),
            tagged("bedrock", "anthropic.claude-sonnet-4-6", search_result()),
        ]),
        json!([server_tool_use(), {"type": "text", "text": "Found it."}]),
    )]
    #[case::same_provider_other_model(
        searched_history(vec![
            tagged("anthropic", "claude-opus-4-1", server_tool_use()),
            tagged("anthropic", "claude-opus-4-1", search_result()),
        ]),
        json!([server_tool_use(), search_result(), {"type": "text", "text": "Found it."}]),
    )]
    #[tokio::test]
    async fn anthropic_gets_only_blocks_tagged_anthropic(
        #[case] history: Vec<OrnoChatMessage>,
        #[case] content: Value,
    ) {
        let assistant = sent_assistant("anthropic", MODEL, history).await;

        assert_eq!(assistant["content"], content);
    }

    // genai's OpenAI wire drops non-reasoning custom parts on its own, so this is a smoke check.
    #[rstest]
    #[case::assistant(searched_history(anthropic_search()), "Found it.")]
    #[case::tool_calls(
        searched_tool_call_history(Vec::new(), vec![raw(server_tool_use())]),
        "Read"
    )]
    #[tokio::test]
    async fn raw_blocks_never_reach_another_provider(
        #[case] history: Vec<OrnoChatMessage>,
        #[case] kept: &str,
    ) {
        let assistant = sent_assistant("openai", "gpt-5", history).await;

        let sent = assistant.to_string();
        assert!(sent.contains(kept), "{kept} missing from {sent}");
        for trace in ["srvtoolu_1", "server_tool_use", "web_search_tool_result"] {
            assert!(!sent.contains(trace), "{trace} leaked into {sent}");
        }
    }

    #[tokio::test]
    async fn tool_call_turn_sends_reasoning_then_raw_blocks_then_calls() {
        let history = searched_tool_call_history(
            vec![
                ReasoningPart::Signature {
                    signature: "sig".into(),
                },
                ReasoningPart::Text {
                    text: "search first".into(),
                },
            ],
            vec![raw(server_tool_use())],
        );

        let assistant = sent_assistant("anthropic", MODEL, history).await;

        assert_eq!(
            assistant["content"],
            json!([
                {"type": "thinking", "thinking": "search first", "signature": "sig"},
                server_tool_use(),
                read_call_block(),
            ]),
        );
    }

    struct AppendWireMarker;

    #[async_trait::async_trait]
    impl crate::middleware::MiddlewareStage for AppendWireMarker {
        fn name(&self) -> &'static str {
            "append_wire_marker"
        }

        async fn on_request(
            &self,
            stage: crate::middleware::StageRequest<'_>,
        ) -> crate::middleware::StageOutcome {
            Arc::make_mut(&mut stage.request.messages).push(OrnoChatMessage::user("wire marker"));
            crate::middleware::StageOutcome::Continue
        }
    }

    #[tokio::test]
    async fn appended_stage_text_follows_unchanged_signed_seeded_thinking() {
        use crate::agent::loop_agent::tests::helpers;
        use crate::agent::{Agent, LoopAgent};

        let server = server_answering(plain("anthropic")).await;
        let (transport, template) = transport_and_request(&server, "anthropic", MODEL);
        let mut req = helpers::request();
        req.provider = template.provider;
        req.model = template.model;
        req.endpoint = template.endpoint;
        req.history = vec![
            OrnoChatMessage::user("earlier task"),
            OrnoChatMessage::Assistant {
                content: "earlier answer".into(),
                reasoning: vec![
                    ReasoningPart::Signature {
                        signature: "original signature".into(),
                    },
                    ReasoningPart::Text {
                        text: "original thought".into(),
                    },
                ],
                raw: Vec::new(),
            },
        ];
        LoopAgent::with_defaults(
            Arc::new(transport),
            Arc::new(crate::events::InMemorySink::new()),
        )
        .with_middleware_stage(Arc::new(AppendWireMarker))
        .run("run_test", "n", req)
        .await
        .result
        .expect("mock answers");

        let seen = server.received_requests().await.unwrap();
        assert_eq!(seen.len(), 1);
        let body: Value = serde_json::from_slice(&seen[0].body).unwrap();
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(
            messages[1]["content"][0],
            json!({
                "type": "thinking", "thinking": "original thought", "signature": "original signature"
            })
        );
        assert_eq!(messages.last().unwrap()["role"], "user");
        assert_eq!(messages.last().unwrap()["content"], "wire marker");
    }

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

    fn png() -> ImagePart {
        ImagePart {
            media_type: "image/png".into(),
            data: PNG.into(),
        }
    }

    fn anthropic_image() -> Value {
        json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}})
    }

    fn user_with_image() -> Vec<OrnoChatMessage> {
        vec![OrnoChatMessage::User {
            content: "what is this?".into(),
            images: vec![png()],
        }]
    }

    fn tool_result_history(images: Vec<ImagePart>) -> Vec<OrnoChatMessage> {
        let mut history = searched_tool_call_history(Vec::new(), Vec::new());
        history[1] = OrnoChatMessage::ToolResult {
            call_id: "c1".into(),
            content: "screenshot of a".into(),
            images,
        };
        history
    }

    /// Sends `history` to `provider` and returns the request body's last message.
    async fn sent_last_message(
        provider: &str,
        model: &str,
        history: Vec<OrnoChatMessage>,
    ) -> Value {
        let server = server_answering(plain(provider)).await;
        let (transport, mut req) = transport_and_request(&server, provider, model);
        req.messages = Arc::new(history);
        transport.complete(req).await.expect("mock answers");
        let seen = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&seen[0].body).unwrap();
        body["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .cloned()
            .unwrap_or_else(|| panic!("no messages in {body}"))
    }

    #[tokio::test]
    async fn user_image_goes_to_anthropic_as_a_base64_image_block() {
        let message = sent_last_message("anthropic", MODEL, user_with_image()).await;

        assert_eq!(
            message,
            json!({"role": "user", "content": [
                {"type": "text", "text": "what is this?"},
                anthropic_image(),
            ]}),
        );
    }

    #[tokio::test]
    async fn user_image_goes_to_openai_as_a_data_url() {
        let message = sent_last_message("openai", "gpt-5", user_with_image()).await;

        assert_eq!(
            message,
            json!({"role": "user", "content": [
                {"type": "text", "text": "what is this?"},
                {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{PNG}")}},
            ]}),
        );
    }

    #[tokio::test]
    async fn tool_result_image_goes_to_anthropic_inside_the_tool_result_block() {
        let message = sent_last_message("anthropic", MODEL, tool_result_history(vec![png()])).await;

        assert_eq!(
            message,
            json!({"role": "user", "content": [{
                "type": "tool_result",
                "tool_use_id": "c1",
                "content": [{"type": "text", "text": "screenshot of a"}, anthropic_image()],
            }]}),
        );
    }

    #[tokio::test]
    async fn text_only_tool_result_goes_to_anthropic_with_string_content() {
        let message = sent_last_message("anthropic", MODEL, tool_result_history(Vec::new())).await;

        assert_eq!(
            message,
            json!({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "c1", "content": "screenshot of a"},
            ]}),
        );
    }

    #[rstest]
    #[case::openai("openai", "gpt-5")]
    #[case::openrouter("openrouter", "deepseek/deepseek-v4.1-flash")]
    #[tokio::test]
    async fn tool_result_image_is_refused_before_reaching_another_provider(
        #[case] provider: &str,
        #[case] model: &str,
    ) {
        let server = server_answering(plain(provider)).await;
        let (transport, mut req) = transport_and_request(&server, provider, model);
        req.messages = Arc::new(tool_result_history(vec![png()]));

        let err = transport
            .complete(req)
            .await
            .expect_err("a tool-result image must not reach this provider");

        match err {
            LlmError::ConfigError(message) => {
                assert!(message.contains(&format!("`{provider}`")), "{message}");
                assert!(
                    message.contains("does not accept images in tool results"),
                    "{message}"
                );
            },
            other => panic!("expected ConfigError, got {other:?}"),
        }
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "no request may reach the provider"
        );
    }

    // Conversation content echo tests begin.
    const PROSE: &str = "Let me read the notes.";
    const ANSWER: &str = "Checking. Friday.";

    // Each turn's text sits on both sides of two native blocks; it comes back joined in wire order.
    fn tool_turn_content() -> Value {
        json!([
            {"type": "thinking", "thinking": "read the notes first", "signature": "sig-tool"},
            {"type": "text", "text": "Let me "},
            server_tool_use(),
            search_result(),
            {"type": "text", "text": "read the notes."},
            read_call_block(),
        ])
    }

    fn final_turn_content() -> Value {
        json!([
            {"type": "thinking", "thinking": "the notes say Friday", "signature": "sig-final"},
            {"type": "text", "text": "Checking. "},
            server_tool_use(),
            search_result(),
            {"type": "text", "text": "Friday."},
        ])
    }

    /// The SSE frames Anthropic streams for a reply made of `content` blocks.
    fn anthropic_sse(content: &Value, stop_reason: &str) -> String {
        let mut frames = vec![message_start(
            json!({"input_tokens": 5, "output_tokens": 1}),
        )];
        for (index, block) in (0..).zip(content.as_array().unwrap()) {
            let text = |key: &str| block[key].as_str().unwrap().to_owned();
            match block["type"].as_str().unwrap() {
                "thinking" => frames.extend(thinking_block(
                    index,
                    &[&text("thinking")],
                    &text("signature"),
                )),
                "text" => frames.extend(text_block(index, &[&text("text")])),
                "tool_use" | "server_tool_use" => {
                    let mut start = block.clone();
                    start["input"] = json!({});
                    let partial = block["input"].to_string();
                    frames.push(block_start(index, start));
                    frames.push(block_delta(
                        index,
                        json!({"type": "input_json_delta", "partial_json": partial}),
                    ));
                    frames.push(block_stop(index));
                },
                _ => frames.extend([block_start(index, block.clone()), block_stop(index)]),
            }
        }
        frames.extend(message_end(stop_reason, json!({"output_tokens": 2})));
        sse(&frames)
    }

    /// One Anthropic reply of `content`, completed or streamed, as the transport returns it.
    async fn anthropic_reply_via(
        streamed: bool,
        content: &Value,
        stop_reason: &str,
    ) -> LlmResponse {
        let server = MockServer::start().await;
        let template = if streamed {
            ResponseTemplate::new(200)
                .set_body_raw(anthropic_sse(content, stop_reason), "text/event-stream")
        } else {
            ResponseTemplate::new(200).set_body_json(anthropic_reply(content, stop_reason))
        };
        Mock::given(method("POST"))
            .respond_with(template)
            .expect(1)
            .mount(&server)
            .await;
        let (transport, req) = transport_and_request(&server, "anthropic", MODEL);
        let reply = if streamed {
            transport
                .stream(
                    req,
                    &crate::llm::stream::tests::RecordingObserver::default(),
                )
                .await
        } else {
            transport.complete(req).await
        };
        reply.expect("mock answers")
    }

    /// The conversation a tool turn and a final answer leave, built from the replies as received.
    async fn reasoned_history(streamed: bool) -> Vec<OrnoChatMessage> {
        let tool = anthropic_reply_via(streamed, &tool_turn_content(), "tool_use").await;
        let answer = anthropic_reply_via(streamed, &final_turn_content(), "end_turn").await;
        assert_eq!(tool.content, PROSE, "streamed={streamed}");
        assert_eq!(answer.content, ANSWER, "streamed={streamed}");
        assert_eq!(tool.tool_calls.len(), 1, "streamed={streamed}");
        assert_eq!(answer.tool_calls.len(), 0, "streamed={streamed}");
        vec![
            OrnoChatMessage::user("When do we ship?"),
            OrnoChatMessage::ToolCalls {
                calls: tool.tool_calls,
                content: tool.content,
                reasoning: tool.reasoning,
                raw: tool.raw_blocks,
            },
            OrnoChatMessage::tool_result("c1", "ship on Friday"),
            OrnoChatMessage::Assistant {
                content: answer.content,
                reasoning: answer.reasoning,
                raw: answer.raw_blocks,
            },
            OrnoChatMessage::user("And the week after?"),
        ]
    }

    /// Every assistant message in the body of the first request `provider` receives for `history`.
    async fn sent_assistants(
        provider: &str,
        model: &str,
        history: Vec<OrnoChatMessage>,
    ) -> Vec<Value> {
        let server = server_answering(plain(provider)).await;
        let (transport, mut req) = transport_and_request(&server, provider, model);
        req.prompt = "".into();
        req.messages = Arc::new(history);
        transport.complete(req).await.expect("mock answers");
        let seen = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&seen[0].body).unwrap();
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["role"] == "assistant")
            .cloned()
            .collect()
    }

    fn thinking_and_rest(content: &Value) -> (Vec<Value>, Vec<Value>) {
        content
            .as_array()
            .unwrap_or_else(|| panic!("content blocks expected, got {content}"))
            .iter()
            .cloned()
            .partition(|block| block["type"] == "thinking")
    }

    #[rstest]
    #[case::completed(false)]
    #[case::streamed(true)]
    #[tokio::test]
    async fn replies_keep_reasoning_prose_and_raw_blocks_tagged_with_the_request_model(
        #[case] streamed: bool,
    ) {
        let history = reasoned_history(streamed).await;

        let OrnoChatMessage::ToolCalls {
            content,
            reasoning,
            raw: blocks,
            ..
        } = &history[1]
        else {
            panic!("{:?}", history[1]);
        };
        assert_eq!(content, PROSE);
        assert!(
            reasoning.contains(&ReasoningPart::Text {
                text: "read the notes first".into()
            }),
            "{reasoning:?}"
        );
        assert_eq!(
            blocks.as_slice(),
            [raw(server_tool_use()), raw(search_result())]
        );
        let OrnoChatMessage::Assistant {
            reasoning,
            raw: blocks,
            ..
        } = &history[3]
        else {
            panic!("{:?}", history[3]);
        };
        assert!(
            reasoning.contains(&ReasoningPart::Text {
                text: "the notes say Friday".into()
            }) && reasoning.contains(&ReasoningPart::Signature {
                signature: "sig-final".into()
            }),
            "{reasoning:?}"
        );
        assert_eq!(
            blocks.as_slice(),
            [raw(server_tool_use()), raw(search_result())]
        );
    }

    #[rstest]
    #[case::completed(false)]
    #[case::streamed(true)]
    #[tokio::test]
    async fn same_provider_other_model_gets_reasoning_prose_and_raw_blocks_back(
        #[case] streamed: bool,
    ) {
        let history = reasoned_history(streamed).await;

        let assistants = sent_assistants("anthropic", "claude-opus-4-1", history).await;

        let [tool_turn, answer] = assistants.as_slice() else {
            panic!("two assistant turns expected: {assistants:?}");
        };
        let (thinking, rest) = thinking_and_rest(&tool_turn["content"]);
        assert_eq!(
            thinking,
            [
                json!({"type": "thinking", "thinking": "read the notes first", "signature": "sig-tool"})
            ]
        );
        assert_eq!(
            rest,
            [
                server_tool_use(),
                search_result(),
                json!({"type": "text", "text": PROSE}),
                read_call_block()
            ]
        );
        let (thinking, rest) = thinking_and_rest(&answer["content"]);
        assert_eq!(
            thinking,
            [
                json!({"type": "thinking", "thinking": "the notes say Friday", "signature": "sig-final"})
            ]
        );
        assert_eq!(
            rest,
            [
                server_tool_use(),
                search_result(),
                json!({"type": "text", "text": ANSWER})
            ]
        );
    }

    #[rstest]
    #[case::completed(false)]
    #[case::streamed(true)]
    #[tokio::test]
    async fn another_provider_gets_the_prose_without_reasoning_or_raw_blocks(
        #[case] streamed: bool,
    ) {
        let history = reasoned_history(streamed).await;

        let assistants = sent_assistants("openai", "gpt-5", history).await;

        let sent = Value::Array(assistants).to_string();
        for kept in [PROSE, ANSWER, "Read"] {
            assert!(sent.contains(kept), "{kept} missing from {sent}");
        }
        for trace in [
            "srvtoolu_1",
            "server_tool_use",
            "web_search_tool_result",
            "EqgfCioIARgB",
            "reasoning_content",
            "reasoning_details",
            "read the notes first",
            "the notes say Friday",
        ] {
            assert!(!sent.contains(trace), "{trace} leaked into {sent}");
        }
    }

    // Every request here goes to the mock through a base URL override; a stock
    // endpoint is covered by `stock_openai_gets_no_reasoning_details` in `convert`.
    #[rstest]
    #[case::openai_gateway_same_endpoint(("openai", "gpt-5"), None, ("openai", "gpt-5"), true)]
    #[case::openrouter_other_model(
        ("openrouter", "deepseek/deepseek-v4.1-flash"),
        None,
        ("openrouter", "openai/gpt-5"),
        true,
    )]
    #[case::openrouter_turn_to_an_openai_gateway(
        ("openrouter", "deepseek/deepseek-v4.1-flash"),
        Some(tagged("openrouter", "deepseek/deepseek-v4.1-flash", server_tool_use())),
        ("openai", "gpt-5"),
        false,
    )]
    #[tokio::test]
    async fn reasoning_details_go_back_to_the_provider_that_returned_them(
        #[case] source: (&str, &str),
        #[case] tag: Option<RawBlock>,
        #[case] target: (&str, &str),
        #[case] kept: bool,
    ) {
        let reply = json!({"role": "assistant", "content": "plain", "reasoning_details": openrouter_details()});
        let server = server_answering(openai_call(&reply)).await;
        let (transport, req) = transport_and_request(&server, source.0, source.1);
        let answer = transport.complete(req).await.expect("mock answers");
        let history = vec![
            OrnoChatMessage::user("q"),
            OrnoChatMessage::Assistant {
                content: answer.content,
                reasoning: answer.reasoning,
                raw: answer.raw_blocks.into_iter().chain(tag).collect(),
            },
            OrnoChatMessage::user("next"),
        ];

        let (transport, mut req) = transport_and_request(&server, target.0, target.1);
        req.messages = Arc::new(history);
        transport.complete(req).await.expect("mock answers");
        let assistant = assistant_in_request(&server, 1).await;

        assert_eq!(assistant["content"], "plain", "{assistant}");
        let details = kept.then(openrouter_details);
        assert_eq!(
            assistant.get("reasoning_details"),
            details.as_ref(),
            "{assistant}"
        );
        if !kept {
            assert!(assistant.get("reasoning_content").is_none(), "{assistant}");
        }
    }

    // Conversation content echo tests end.
}

#[cfg(test)]
pub(super) mod test_support {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::sync::Arc;

    use serde_json::{Value, json};
    use wiremock::MockServer;

    use crate::error::LlmError;
    use crate::llm::{EndpointOverride, GenAiTransport, LlmRequest, provider_api_key_env};
    use crate::pipeline::RetryPolicy;

    // Short delays so a retried test stays fast; retry-after cases raise the ceiling.
    pub(super) const FAST: RetryPolicy = RetryPolicy {
        max_attempts: 3,
        base_delay_ms: 1,
        max_delay_ms: 20,
    };
    pub(super) const SONNET: &str = "claude-sonnet-4-6";
    pub(super) const SONNET_PROBE: &str = "/v1/models/claude-sonnet-4-6";
    /// The provider key `transport_for` holds; tests look for it in echoed errors.
    pub(super) const LOOPBACK_KEY: &str = "loopback-key";

    /// A transport for one built-in provider, holding a loopback key for it.
    pub(super) fn transport_for(provider: &str) -> GenAiTransport {
        let secrets = provider_api_key_env(provider)
            .map(|key| (key.to_string(), LOOPBACK_KEY.to_string()))
            .into_iter()
            .collect();
        GenAiTransport::from_providers([provider], &secrets).unwrap()
    }

    /// A request to `{server}/v1` with fast retries.
    pub(super) fn request_to(server: &MockServer, provider: &str, model: &str) -> LlmRequest {
        let mut req = LlmRequest::from_prompt(provider, model, "hi");
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));
        req.retry = FAST;
        req
    }

    /// A one-word completion in the provider's own dialect.
    pub(super) fn answer(provider: &str) -> Value {
        match provider {
            "anthropic" => json!({
                "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
                "content": [{"type": "text", "text": "hi"}], "stop_reason": "end_turn",
                "usage": {"input_tokens": 5, "output_tokens": 3},
            }),
            "ollama" => json!({
                "model": "local", "message": {"role": "assistant", "content": "hi"}, "done": true,
                "done_reason": "stop", "prompt_eval_count": 5, "eval_count": 3,
            }),
            _ => json!({
                "model": "gpt-5", "choices": [{
                    "index": 0, "message": {"role": "assistant", "content": "hi"},
                    "finish_reason": "stop",
                }],
                "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
            }),
        }
    }

    /// Capabilities that advertise only `high`, so a probed answer differs from Sonnet's documented `max`.
    pub(super) fn high_only_capabilities() -> Value {
        json!({
            "id": SONNET,
            "capabilities": {
                "effort": {"high": {"supported": true}},
                "thinking": {"types": {"adaptive": {"supported": true}}}
            }
        })
    }

    pub(super) fn openai_error(message: &str) -> Value {
        json!({"error": {"message": message, "type": "invalid_request_error", "code": null}})
    }

    pub(super) fn spend_limit() -> Value {
        json!({"type": "error", "error": {
            "type": "rate_limit_error",
            "message": "You have reached your specified workspace API usage limits.",
            "error_code": "enforced_spend_limit_reached",
        }})
    }

    /// Anthropic SSE frames as the wire carries them.
    pub(super) fn sse(frames: &[(&str, Value)]) -> String {
        frames
            .iter()
            .fold(String::new(), |mut body, (event, data)| {
                writeln!(body, "event: {event}\ndata: {data}\n").unwrap();
                body
            })
    }

    pub(super) fn message_start(usage: Value) -> (&'static str, Value) {
        let mut message = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [], "stop_reason": null, "stop_sequence": null,
        });
        message["usage"] = usage;
        (
            "message_start",
            json!({"type": "message_start", "message": message}),
        )
    }

    pub(super) fn block_start(index: u32, block: Value) -> (&'static str, Value) {
        let mut data = json!({"type": "content_block_start", "index": index});
        data["content_block"] = block;
        ("content_block_start", data)
    }

    pub(super) fn block_delta(index: u32, delta: Value) -> (&'static str, Value) {
        let mut data = json!({"type": "content_block_delta", "index": index});
        data["delta"] = delta;
        ("content_block_delta", data)
    }

    pub(super) fn block_stop(index: u32) -> (&'static str, Value) {
        let data = json!({"type": "content_block_stop", "index": index});
        ("content_block_stop", data)
    }

    pub(super) fn text_block(index: u32, chunks: &[&str]) -> Vec<(&'static str, Value)> {
        let mut frames = vec![block_start(index, json!({"type": "text", "text": ""}))];
        frames.extend(
            chunks
                .iter()
                .map(|chunk| block_delta(index, json!({"type": "text_delta", "text": chunk}))),
        );
        frames.push(block_stop(index));
        frames
    }

    pub(super) fn tool_block(
        index: u32,
        id: &str,
        name: &str,
        partials: &[&str],
    ) -> Vec<(&'static str, Value)> {
        let block = json!({"type": "tool_use", "id": id, "name": name, "input": {}});
        let mut frames = vec![block_start(index, block)];
        frames.extend(partials.iter().map(|partial| {
            block_delta(
                index,
                json!({"type": "input_json_delta", "partial_json": partial}),
            )
        }));
        frames.push(block_stop(index));
        frames
    }

    pub(super) fn message_end(stop_reason: &str, usage: Value) -> Vec<(&'static str, Value)> {
        let mut delta = json!({
            "type": "message_delta",
            "delta": {"stop_reason": stop_reason, "stop_sequence": null},
        });
        delta["usage"] = usage;
        vec![
            ("message_delta", delta),
            ("message_stop", json!({"type": "message_stop"})),
        ]
    }

    /// A signed thinking block streamed as `chunks`, then its signature.
    pub(super) fn thinking_block(
        index: u32,
        chunks: &[&str],
        signature: &str,
    ) -> Vec<(&'static str, Value)> {
        let start = json!({"type": "thinking", "thinking": "", "signature": ""});
        let mut frames = vec![block_start(index, start)];
        frames.extend(
            chunks.iter().map(|chunk| {
                block_delta(index, json!({"type": "thinking_delta", "thinking": chunk}))
            }),
        );
        frames.push(block_delta(
            index,
            json!({"type": "signature_delta", "signature": signature}),
        ));
        frames.push(block_stop(index));
        frames
    }

    pub(super) fn is_auth_failed(err: &LlmError) -> bool {
        matches!(err, LlmError::AuthFailed { .. })
    }

    pub(super) fn is_rate_limited(err: &LlmError) -> bool {
        matches!(err, LlmError::RateLimited { .. })
    }

    pub(super) fn is_spend_limit(err: &LlmError) -> bool {
        matches!(err, LlmError::ApiError { status: 429, body, .. }
            if body.contains("enforced_spend_limit_reached"))
    }

    pub(super) fn is_model_not_found(err: &LlmError) -> bool {
        matches!(err, LlmError::ModelNotFound { model, .. } if model == "gpt-5")
    }

    pub(super) fn is_unprocessable(err: &LlmError) -> bool {
        matches!(err, LlmError::ApiError { status: 422, .. })
    }

    pub(super) fn is_unavailable(err: &LlmError) -> bool {
        matches!(err, LlmError::ApiError { status: 503, .. })
    }
}

#[cfg(test)]
mod retry_tests {
    use super::test_support::{FAST, is_rate_limited, is_unavailable, spend_limit, transport_for};
    use super::*;
    use crate::agent::loop_agent::tests::helpers;
    use crate::agent::{Agent, LoopAgent};
    use crate::events::InMemorySink;
    use crate::pipeline::RetryPolicy;
    use rstest::rstest;
    use serde_json::{Value, json};
    use std::time::Instant;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const ANTHROPIC_ROUTE: &str = "/v1/messages";
    const OPENAI_ROUTE: &str = "/v1/chat/completions";

    fn endpoint(server: &MockServer) -> Option<Arc<EndpointOverride>> {
        Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }))
    }

    fn request(server: &MockServer, retry: RetryPolicy) -> LlmRequest {
        let mut req = LlmRequest::from_prompt("anthropic", "claude-sonnet-4-6", "hi");
        req.endpoint = endpoint(server);
        req.retry = retry;
        req
    }

    fn answer() -> Value {
        json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 2},
        })
    }

    fn anthropic_error(error_type: &str) -> Value {
        json!({"type": "error", "error": {"type": error_type, "message": "try later"}})
    }

    /// `reply` for the first `failures` requests, then a good answer.
    async fn mount_then_answer(server: &MockServer, reply: ResponseTemplate, failures: u64) {
        Mock::given(method("POST"))
            .and(path(ANTHROPIC_ROUTE))
            .respond_with(reply)
            .up_to_n_times(failures)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path(ANTHROPIC_ROUTE))
            .respond_with(ResponseTemplate::new(200).set_body_json(answer()))
            .mount(server)
            .await;
    }

    async fn mount_always(server: &MockServer, reply: ResponseTemplate) {
        Mock::given(method("POST"))
            .and(path(ANTHROPIC_ROUTE))
            .respond_with(reply)
            .mount(server)
            .await;
    }

    async fn requests(server: &MockServer) -> usize {
        server.received_requests().await.unwrap().len()
    }

    #[rstest]
    #[case::overloaded_529(529, anthropic_error("overloaded_error"))]
    #[case::conflict_409(409, anthropic_error("invalid_request_error"))]
    #[case::request_timeout_408(408, anthropic_error("timeout_error"))]
    #[case::too_early_425(425, anthropic_error("api_error"))]
    #[case::rate_limited_429(429, anthropic_error("rate_limit_error"))]
    #[case::rate_limited_429_with_another_error_code(
        429,
        rate_limit_with_error_code("concurrency_limit")
    )]
    #[case::internal_error_500(500, anthropic_error("api_error"))]
    #[case::unavailable_503(503, anthropic_error("api_error"))]
    #[tokio::test]
    async fn retry_transient_status_then_success_takes_two_requests(
        #[case] status: u16,
        #[case] body: Value,
    ) {
        let server = MockServer::start().await;
        let failure = ResponseTemplate::new(status).set_body_json(body);
        mount_then_answer(&server, failure, 1).await;

        let response = transport_for("anthropic")
            .complete(request(&server, FAST))
            .await
            .unwrap_or_else(|err| panic!("a {status} must be retried into the answer: {err:?}"));

        assert_eq!(response.content, "hello");
        assert_eq!(requests(&server).await, 2);
    }

    /// Only `enforced_spend_limit_reached` stops a 429 from being retried.
    fn rate_limit_with_error_code(code: &str) -> Value {
        json!({"type": "error", "error": {
            "type": "rate_limit_error", "message": "slow down", "error_code": code,
        }})
    }

    /// The HTTP status the error stands for, when its variant carries one.
    fn status_of(err: &LlmError) -> Option<u16> {
        match err {
            LlmError::ApiError { status, .. } => Some(*status),
            LlmError::AuthFailed { .. } => Some(401),
            LlmError::RateLimited { .. } => Some(429),
            _ => None,
        }
    }

    fn spend_limit_top_level() -> Value {
        json!({
            "error_code": "enforced_spend_limit_reached",
            "error": {"type": "rate_limit_error", "message": "Spend limit reached."},
        })
    }

    #[rstest]
    #[case::server_error_with_x_should_retry_false(
        ResponseTemplate::new(500)
            .insert_header("x-should-retry", "false")
            .set_body_json(anthropic_error("api_error")),
        500
    )]
    #[case::bad_request_400(
        ResponseTemplate::new(400).set_body_json(anthropic_error("invalid_request_error")),
        400
    )]
    #[case::unauthorized_401(
        ResponseTemplate::new(401).set_body_json(anthropic_error("authentication_error")),
        401
    )]
    #[tokio::test]
    async fn retry_is_skipped_for_a_non_retryable_response(
        #[case] reply: ResponseTemplate,
        #[case] expected_status: u16,
    ) {
        let server = MockServer::start().await;
        mount_always(&server, reply).await;

        let err = transport_for("anthropic")
            .complete(request(&server, FAST))
            .await
            .expect_err("the only attempt fails");

        assert_eq!(status_of(&err), Some(expected_status), "{err:?}");
        assert_eq!(requests(&server).await, 1);
    }

    #[rstest]
    #[case::single_attempt(1)]
    #[case::three_attempts_include_the_first(3)]
    #[tokio::test]
    async fn retry_max_attempts_bounds_the_total_requests(#[case] max_attempts: u32) {
        let server = MockServer::start().await;
        mount_always(
            &server,
            ResponseTemplate::new(503).set_body_json(anthropic_error("api_error")),
        )
        .await;
        let policy = RetryPolicy {
            max_attempts,
            ..FAST
        };

        let err = transport_for("anthropic")
            .complete(request(&server, policy))
            .await
            .expect_err("every attempt fails");

        assert!(
            matches!(err, LlmError::ApiError { status: 503, .. }),
            "{err:?}"
        );
        assert_eq!(
            requests(&server).await,
            usize::try_from(max_attempts).unwrap()
        );
    }

    /// An HTTP-date `secs` seconds from now, in the IMF-fixdate form servers send.
    fn http_date_in(secs: i64) -> String {
        let at = time::OffsetDateTime::now_utc() + time::Duration::seconds(secs);
        let weekday = at.weekday().to_string();
        let month = at.month().to_string();
        format!(
            "{}, {:02} {} {} {:02}:{:02}:{:02} GMT",
            &weekday[..3],
            at.day(),
            &month[..3],
            at.year(),
            at.hour(),
            at.minute(),
            at.second(),
        )
    }

    // The backoff alone would wait at most 20 ms; only the header explains a full second.
    #[rstest]
    #[case::delta_seconds("1".to_string())]
    #[case::http_date(http_date_in(3))]
    #[tokio::test]
    async fn retry_after_header_delays_the_next_attempt(#[case] retry_after: String) {
        let server = MockServer::start().await;
        let failure = ResponseTemplate::new(503)
            .insert_header("retry-after", retry_after.as_str())
            .set_body_json(anthropic_error("api_error"));
        mount_then_answer(&server, failure, 1).await;
        let policy = RetryPolicy {
            max_delay_ms: 5_000,
            ..FAST
        };

        let started = Instant::now();
        let response = transport_for("anthropic")
            .complete(request(&server, policy))
            .await
            .expect("the retry reaches the answer");

        assert_eq!(response.content, "hello");
        assert_eq!(requests(&server).await, 2);
        assert!(
            started.elapsed() >= Duration::from_secs(1),
            "retry-after `{retry_after}` was not honored: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn retry_after_is_capped_by_max_delay_ms() {
        let server = MockServer::start().await;
        let failure = ResponseTemplate::new(503)
            .insert_header("retry-after", "60")
            .set_body_json(anthropic_error("api_error"));
        mount_then_answer(&server, failure, 1).await;
        let policy = RetryPolicy {
            max_delay_ms: 50,
            ..FAST
        };

        let transport = transport_for("anthropic");
        let call = transport.complete(request(&server, policy));
        let outcome = tokio::time::timeout(Duration::from_secs(10), call).await;

        let response = outcome
            .expect("a 60 s retry-after must be cut to max_delay_ms")
            .expect("the retry reaches the answer");
        assert_eq!(response.content, "hello");
    }

    // A spend limit is a billing stop, not throttling: the script must see the body, not RateLimited.
    #[rstest]
    #[case::nested_error_code(spend_limit())]
    #[case::top_level_error_code(spend_limit_top_level())]
    #[tokio::test]
    async fn retry_is_skipped_and_a_spend_limit_429_is_an_api_error(#[case] body: Value) {
        let server = MockServer::start().await;
        mount_always(&server, ResponseTemplate::new(429).set_body_json(body)).await;

        let err = transport_for("anthropic")
            .complete(request(&server, FAST))
            .await
            .expect_err("a spend limit does not lift on retry");

        assert!(
            matches!(&err, LlmError::ApiError { status: 429, body: got, .. }
                if got.contains("enforced_spend_limit_reached")),
            "{err:?}"
        );
        assert_eq!(requests(&server).await, 1);
    }

    #[rstest]
    #[case::plain_rate_limit(anthropic_error("rate_limit_error"))]
    #[case::another_error_code(rate_limit_with_error_code("concurrency_limit"))]
    #[tokio::test]
    async fn retry_exhausted_on_an_ordinary_429_stays_rate_limited(#[case] body: Value) {
        let server = MockServer::start().await;
        mount_always(&server, ResponseTemplate::new(429).set_body_json(body)).await;

        let err = transport_for("anthropic")
            .complete(request(&server, FAST))
            .await
            .expect_err("every attempt is rate-limited");

        assert!(
            matches!(&err, LlmError::RateLimited { provider } if provider == "anthropic"),
            "{err:?}"
        );
        assert_eq!(requests(&server).await, 3);
    }

    // max_delay_ms admits the 60 s wait, so only the 1 s deadline can refuse it.
    #[rstest]
    #[case::unavailable_503(503, anthropic_error("api_error"), is_unavailable)]
    #[case::rate_limited_429(429, anthropic_error("rate_limit_error"), is_rate_limited)]
    #[tokio::test]
    async fn retry_wait_past_the_deadline_returns_the_provider_error_at_once(
        #[case] status: u16,
        #[case] body: Value,
        #[case] expected: fn(&LlmError) -> bool,
    ) {
        let server = MockServer::start().await;
        let failure = ResponseTemplate::new(status)
            .insert_header("retry-after", "60")
            .set_body_json(body);
        mount_then_answer(&server, failure, 1).await;
        let policy = RetryPolicy {
            max_delay_ms: 120_000,
            ..FAST
        };
        let mut req = request(&server, policy);
        req.deadline = Some(Instant::now() + Duration::from_secs(1));

        let started = Instant::now();
        let transport = transport_for("anthropic");
        let outcome = tokio::time::timeout(Duration::from_secs(5), transport.complete(req)).await;

        let err = outcome
            .expect("a wait beyond the deadline must not be slept")
            .expect_err("the retry that would answer lies past the deadline");
        assert!(expected(&err), "{err:?}");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(requests(&server).await, 1);
    }

    #[tokio::test]
    async fn retry_within_a_distant_deadline_still_reaches_the_answer() {
        let server = MockServer::start().await;
        let failure = ResponseTemplate::new(503).set_body_json(anthropic_error("api_error"));
        mount_then_answer(&server, failure, 1).await;
        let mut req = request(&server, FAST);
        req.deadline = Some(Instant::now() + Duration::from_mins(1));

        let response = transport_for("anthropic")
            .complete(req)
            .await
            .expect("a 20 ms backoff fits a 60 s deadline");

        assert_eq!(response.content, "hello");
        assert_eq!(requests(&server).await, 2);
    }

    fn openai_answer() -> Value {
        json!({
            "model": "gpt-4o",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "hello"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        })
    }

    /// Runs one agent turn against an `OpenAI`-dialect mock and returns the body it sent.
    /// `gpt-4o` keeps the cap under the `max_tokens` key.
    async fn sent_turn_body(max_output_tokens: Option<u32>, max_total_tokens: u64) -> Value {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(OPENAI_ROUTE))
            .respond_with(ResponseTemplate::new(200).set_body_json(openai_answer()))
            .expect(1)
            .mount(&server)
            .await;
        let agent = LoopAgent::with_defaults(
            Arc::new(transport_for("openai")),
            Arc::new(InMemorySink::new()),
        );
        let mut req = helpers::request();
        req.model = Arc::from("gpt-4o");
        req.endpoint = endpoint(&server);
        req.policy.max_total_tokens = max_total_tokens;
        req.policy.max_output_tokens = max_output_tokens;

        let out = agent
            .run("run_test", "n", req)
            .await
            .result
            .expect("the mock answers");
        assert_eq!(out.content, "hello");
        let seen = server.received_requests().await.unwrap();
        serde_json::from_slice(&seen[0].body).unwrap()
    }

    #[rstest]
    #[case::max_output_tokens_is_the_smallest_bound(Some(321), 4_000_000, Some(321))]
    #[case::unset_with_a_large_budget_sends_no_cap(None, 4_000_000, None)]
    #[case::small_budget_below_max_output_tokens(Some(5_000), 1_000, Some(1_000))]
    #[tokio::test]
    async fn completion_cap_reaches_the_wire_as_max_tokens(
        #[case] max_output_tokens: Option<u32>,
        #[case] max_total_tokens: u64,
        #[case] expected: Option<u64>,
    ) {
        let body = sent_turn_body(max_output_tokens, max_total_tokens).await;

        assert_eq!(
            body.get("max_tokens").and_then(Value::as_u64),
            expected,
            "{body}"
        );
        assert!(body.get("max_completion_tokens").is_none(), "{body}");
    }
}

#[cfg(test)]
mod route_query_tests {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::sync::Arc;

    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::test_support::{FAST, SONNET, SONNET_PROBE, answer, request_to, transport_for};
    use crate::llm::stream::tests::RecordingObserver;
    use crate::llm::{Effort, EndpointOverride, LlmRequest, LlmTransport};
    use crate::pipeline::RetryPolicy;

    const QUERY: &str = "api-version=2024-06-01";

    fn request(provider: &str, model: &str, base_url: String) -> LlmRequest {
        let mut req = LlmRequest::from_prompt(provider, model, "hi");
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(base_url),
            headers: BTreeMap::new(),
        }));
        req.retry = RetryPolicy {
            max_attempts: 1,
            ..FAST
        };
        req
    }

    fn stream_reply(provider: &str) -> ResponseTemplate {
        let mut body = String::new();
        match provider {
            "anthropic" => {
                for frame in [
                    json!({"type": "message_start", "message": {
                        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
                        "content": [], "stop_reason": null, "stop_sequence": null,
                        "usage": {"input_tokens": 4, "output_tokens": 1}}}),
                    json!({"type": "content_block_start", "index": 0,
                        "content_block": {"type": "text", "text": ""}}),
                    json!({"type": "content_block_delta", "index": 0,
                        "delta": {"type": "text_delta", "text": "hi"}}),
                    json!({"type": "content_block_stop", "index": 0}),
                    json!({"type": "message_delta", "delta": {"stop_reason": "end_turn",
                        "stop_sequence": null}, "usage": {"output_tokens": 2}}),
                    json!({"type": "message_stop"}),
                ] {
                    let event = frame["type"].as_str().unwrap();
                    writeln!(body, "event: {event}\ndata: {frame}\n").unwrap();
                }
                ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
            },
            "ollama" => {
                for line in [
                    json!({"model": "local", "message": {"role": "assistant", "content": "hi"},
                        "done": false}),
                    json!({"model": "local", "message": {"role": "assistant", "content": ""},
                        "done": true, "done_reason": "stop", "prompt_eval_count": 5,
                        "eval_count": 3}),
                ] {
                    writeln!(body, "{line}").unwrap();
                }
                ResponseTemplate::new(200).set_body_raw(body, "application/x-ndjson")
            },
            _ => {
                for chunk in [
                    json!({"id": "c1", "object": "chat.completion.chunk", "model": "gpt-5",
                        "choices": [{"index": 0, "delta": {"role": "assistant", "content": "hi"},
                        "finish_reason": null}]}),
                    json!({"id": "c1", "object": "chat.completion.chunk", "model": "gpt-5",
                        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}),
                ] {
                    writeln!(body, "data: {chunk}\n").unwrap();
                }
                body.push_str("data: [DONE]\n\n");
                ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
            },
        }
    }

    /// Every POST is answered with `reply` and every metadata probe with a 404, whatever
    /// the URL, so only the recorded URLs can tell a lost query apart.
    async fn answering(reply: ResponseTemplate) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/show"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(reply)
            .mount(&server)
            .await;
        server
    }

    async fn assert_reached_with_query(server: &MockServer, verb: &str, route: &str) {
        let seen = server.received_requests().await.unwrap();
        let urls: Vec<String> = seen
            .iter()
            .map(|r| format!("{} {}", r.method, r.url))
            .collect();
        assert!(
            seen.iter().any(|r| r.method.as_str() == verb
                && r.url.path() == route
                && r.url.query() == Some(QUERY)),
            "no {verb} {route}?{QUERY} among {urls:?}"
        );
    }

    fn base_with_query(server: &MockServer, base_path: &str) -> String {
        format!("{}{base_path}?{QUERY}", server.uri())
    }

    #[rstest::rstest]
    #[case::openai_v1("openai", "gpt-5", "/v1", "/v1/chat/completions")]
    #[case::openai_v1_slash("openai", "gpt-5", "/v1/", "/v1/chat/completions")]
    #[case::openai_v1_double_slash("openai", "gpt-5", "/v1//", "/v1/chat/completions")]
    #[case::anthropic_v1("anthropic", SONNET, "/v1", "/v1/messages")]
    #[case::anthropic_v1_slash("anthropic", SONNET, "/v1/", "/v1/messages")]
    #[case::anthropic_v1_double_slash("anthropic", SONNET, "/v1//", "/v1/messages")]
    #[case::ollama_root("ollama", "local", "", "/api/chat")]
    #[tokio::test]
    async fn complete_keeps_the_base_url_query_on_the_completion_route(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] base_path: &str,
        #[case] route: &str,
    ) {
        let server = answering(ResponseTemplate::new(200).set_body_json(answer(provider))).await;

        let outcome = transport_for(provider)
            .complete(request(
                provider,
                model,
                base_with_query(&server, base_path),
            ))
            .await;

        assert_reached_with_query(&server, "POST", route).await;
        assert_eq!(outcome.expect("the mock answers").content, "hi");
    }

    #[rstest::rstest]
    #[case::openai_v1("openai", "gpt-5", "/v1", "/v1/chat/completions")]
    #[case::openai_v1_double_slash("openai", "gpt-5", "/v1//", "/v1/chat/completions")]
    #[case::anthropic_v1("anthropic", SONNET, "/v1", "/v1/messages")]
    #[case::anthropic_v1_slash("anthropic", SONNET, "/v1/", "/v1/messages")]
    #[case::ollama_root("ollama", "local", "", "/api/chat")]
    #[tokio::test]
    async fn stream_keeps_the_base_url_query_on_the_completion_route(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] base_path: &str,
        #[case] route: &str,
    ) {
        let server = answering(stream_reply(provider)).await;
        let observer = RecordingObserver::default();

        let outcome = transport_for(provider)
            .stream(
                request(provider, model, base_with_query(&server, base_path)),
                &observer,
            )
            .await;

        assert_reached_with_query(&server, "POST", route).await;
        assert_eq!(outcome.expect("the mock streams").content, "hi");
    }

    #[rstest::rstest]
    #[case::openrouter("openrouter", "openai/gpt-5", "/v1", "GET", "/v1/models")]
    #[case::anthropic("anthropic", SONNET, "/v1/", "GET", SONNET_PROBE)]
    #[case::ollama("ollama", "local", "", "POST", "/api/show")]
    #[tokio::test]
    async fn effort_probe_keeps_the_base_url_query(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] base_path: &str,
        #[case] verb: &str,
        #[case] probe_route: &str,
    ) {
        let server = answering(ResponseTemplate::new(200).set_body_json(answer(provider))).await;
        let mut req = request(provider, model, base_with_query(&server, base_path));
        req.effort = Some(Effort::High);

        // The probe's outcome is irrelevant here; only the URL it used is.
        drop(transport_for(provider).complete(req).await);

        assert_reached_with_query(&server, verb, probe_route).await;
    }

    #[tokio::test]
    async fn base_url_without_a_query_still_hits_the_plain_route() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(answer("openai")))
            .expect(1)
            .mount(&server)
            .await;

        transport_for("openai")
            .complete(request_to(&server, "openai", "gpt-5"))
            .await
            .expect("the plain route answers");

        let seen = server.received_requests().await.unwrap();
        assert_eq!(seen[0].url.query(), None, "{}", seen[0].url);
    }
}

#[cfg(test)]
mod effort_probe_cache_tests {
    use std::collections::BTreeMap;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;

    use rstest::rstest;
    use serde_json::{Value, json};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::test_support::{
        FAST, SONNET, SONNET_PROBE, answer, high_only_capabilities, transport_for,
    };
    use crate::llm::{Effort, EndpointOverride, LlmRequest, LlmTransport};
    use crate::pipeline::RetryPolicy;

    /// One byte over the transport's 16 MiB metadata cap.
    const OVERSIZED_PROBE_PADDING: usize = 16 * 1024 * 1024 + 1;

    fn sonnet_at_max(base_url: String) -> LlmRequest {
        let mut req = LlmRequest::from_prompt("anthropic", SONNET, "hi");
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(base_url),
            headers: BTreeMap::new(),
        }));
        req.retry = RetryPolicy {
            max_attempts: 1,
            ..FAST
        };
        req.effort = Some(Effort::Max);
        req
    }

    /// How the first metadata probe fails before any capabilities arrive.
    #[derive(Clone, Copy, Debug)]
    enum Breakage {
        Unavailable,
        ConnectionDropped,
        TruncatedBody,
    }

    impl Breakage {
        fn reply(self) -> &'static [u8] {
            match self {
                Self::Unavailable => {
                    b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                },
                // Closing without a status line is what a dropped upstream looks like.
                Self::ConnectionDropped => b"",
                Self::TruncatedBody => {
                    b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 4096\r\nconnection: close\r\n\r\n{\"id\":"
                },
            }
        }
    }

    /// Loopback HTTP/1.1 server whose first probe can break; other probes answer
    /// with high-only capabilities and every chat call answers.
    struct FlakyServer {
        port: u16,
        probes: Arc<AtomicUsize>,
        efforts: Arc<Mutex<Vec<Value>>>,
        stop: Arc<AtomicBool>,
    }

    impl FlakyServer {
        fn start(breakage: Breakage) -> Self {
            Self::listen(TcpListener::bind("127.0.0.1:0").unwrap(), Some(breakage))
        }

        fn listen(listener: TcpListener, breakage: Option<Breakage>) -> Self {
            // Polled so the accept thread sees `stop` and exits with the test.
            listener.set_nonblocking(true).unwrap();
            let port = listener.local_addr().unwrap().port();
            let probes = Arc::new(AtomicUsize::new(0));
            let efforts = Arc::new(Mutex::new(Vec::new()));
            let stop = Arc::new(AtomicBool::new(false));
            let (seen, sent, stopped) =
                (Arc::clone(&probes), Arc::clone(&efforts), Arc::clone(&stop));
            thread::spawn(move || {
                while !stopped.load(Ordering::SeqCst) {
                    let Ok((conn, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    // An error means the client hung up; the next connection is served as usual.
                    serve(conn, breakage, &seen, &sent).ok();
                }
            });
            Self {
                port,
                probes,
                efforts,
                stop,
            }
        }

        fn base_url(&self) -> String {
            format!("http://127.0.0.1:{}/v1", self.port)
        }

        fn probes(&self) -> usize {
            self.probes.load(Ordering::SeqCst)
        }

        fn sent_efforts(&self) -> Vec<Value> {
            self.efforts.lock().unwrap().clone()
        }
    }

    impl Drop for FlakyServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
        }
    }

    fn serve(
        mut conn: TcpStream,
        breakage: Option<Breakage>,
        probes: &AtomicUsize,
        efforts: &Mutex<Vec<Value>>,
    ) -> std::io::Result<()> {
        conn.set_nonblocking(false)?;
        // A client that never finishes its request must not hang the test.
        conn.set_read_timeout(Some(Duration::from_secs(5)))?;
        let (request_line, body) = read_request(&conn)?;
        let reply = if request_line.starts_with(&format!("GET {SONNET_PROBE} ")) {
            let first = probes.fetch_add(1, Ordering::SeqCst) == 0;
            if first && let Some(breakage) = breakage {
                return conn.write_all(breakage.reply());
            }
            high_only_capabilities()
        } else {
            let sent: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            efforts
                .lock()
                .unwrap()
                .push(sent["output_config"]["effort"].clone());
            answer("anthropic")
        };
        let reply = reply.to_string();
        write!(
            conn,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
            reply.len()
        )
    }

    /// The request line and body of one HTTP/1.1 request.
    fn read_request(conn: &TcpStream) -> std::io::Result<(String, Vec<u8>)> {
        let mut reader = BufReader::new(conn);
        let mut request_line = String::new();
        reader.read_line(&mut request_line)?;
        let mut length = 0;
        let mut line = String::new();
        while reader.read_line(&mut line)? > 0 && !line.trim_end().is_empty() {
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
            line.clear();
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body)?;
        Ok((request_line, body))
    }

    // Sonnet's documented table offers `max` and the probe only `high`, so each sent level names its source.
    #[rstest]
    #[case::unavailable_503(Breakage::Unavailable)]
    #[case::connection_dropped(Breakage::ConnectionDropped)]
    #[case::truncated_body(Breakage::TruncatedBody)]
    #[tokio::test]
    async fn transient_probe_failure_is_probed_again_on_the_next_call(#[case] breakage: Breakage) {
        let server = FlakyServer::start(breakage);
        let transport = transport_for("anthropic");
        let req = sonnet_at_max(server.base_url());

        transport
            .complete(req.clone())
            .await
            .expect("the first call falls back to the documented levels");
        transport
            .complete(req)
            .await
            .expect("the second call uses the probed levels");

        assert_eq!(
            server.probes(),
            2,
            "a failed probe was cached as a definitive answer"
        );
        assert_eq!(server.sent_efforts(), [json!("max"), json!("high")]);
    }

    #[tokio::test]
    async fn oversized_probe_answer_is_a_cached_definitive_miss() {
        let server = MockServer::start().await;
        let mut oversized = high_only_capabilities().to_string();
        oversized.push_str(&" ".repeat(OVERSIZED_PROBE_PADDING));
        Mock::given(method("GET"))
            .and(path(SONNET_PROBE))
            .respond_with(ResponseTemplate::new(200).set_body_raw(oversized, "application/json"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .respond_with(ResponseTemplate::new(200).set_body_json(answer("anthropic")))
            .mount(&server)
            .await;
        let transport = transport_for("anthropic");
        let req = sonnet_at_max(format!("{}/v1", server.uri()));

        transport.complete(req.clone()).await.expect("first call");
        transport.complete(req).await.expect("second call");

        let seen = server.received_requests().await.unwrap();
        let probes = seen.iter().filter(|r| r.url.path() == SONNET_PROBE).count();
        let sent: Vec<Value> = seen
            .iter()
            .filter(|r| r.url.path() == "/v1/messages")
            .map(|r| r.body_json::<Value>().unwrap()["output_config"]["effort"].clone())
            .collect();
        assert_eq!(probes, 1, "a definitive miss is probed once");
        assert_eq!(
            sent,
            [json!("max"), json!("max")],
            "the oversized answer was used"
        );
    }
}

#[cfg(test)]
mod complete_status_tests {
    use rstest::rstest;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::test_support::{
        is_auth_failed, is_model_not_found, is_unprocessable, openai_error, request_to,
        transport_for,
    };
    use crate::error::LlmError;
    use crate::llm::LlmTransport;

    #[rstest]
    #[case::unauthorized_401(401, "bad key", is_auth_failed)]
    #[case::forbidden_403(403, "no access", is_auth_failed)]
    #[case::model_not_found_404(404, "The model `gpt-5` does not exist", is_model_not_found)]
    #[case::unprocessable_422(422, "bad field", is_unprocessable)]
    #[tokio::test]
    async fn complete_classifies_a_permanent_status_without_retrying(
        #[case] status: u16,
        #[case] message: &str,
        #[case] expected: fn(&LlmError) -> bool,
    ) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(status).set_body_json(openai_error(message)))
            .mount(&server)
            .await;

        let err = transport_for("openai")
            .complete(request_to(&server, "openai", "gpt-5"))
            .await
            .expect_err("the provider refuses");

        assert!(expected(&err), "{err:?}");
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[cfg(test)]
mod history_wire_tests {
    use std::sync::Arc;

    use rstest::rstest;
    use serde_json::Value;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::test_support::{SONNET, answer, request_to, transport_for};
    use crate::llm::{LlmTransport, OrnoChatMessage};

    /// Text of a wire message, whether its content is a string or a list of blocks.
    fn text_of(message: &Value) -> String {
        match &message["content"] {
            Value::String(text) => text.clone(),
            Value::Array(blocks) => blocks
                .iter()
                .filter_map(|block| block["text"].as_str())
                .collect(),
            _ => String::new(),
        }
    }

    #[rstest]
    #[case::openai("openai", "gpt-5", "/v1", "/v1/chat/completions")]
    #[case::openrouter("openrouter", "openai/gpt-5", "/v1", "/v1/chat/completions")]
    #[case::anthropic("anthropic", SONNET, "/v1", "/v1/messages")]
    #[case::ollama("ollama", "local", "", "/api/chat")]
    #[tokio::test]
    async fn empty_prompt_sends_the_new_turn_once(
        #[case] provider: &str,
        #[case] model: &str,
        #[case] base_path: &str,
        #[case] route: &str,
    ) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(route))
            .respond_with(ResponseTemplate::new(200).set_body_json(answer(provider)))
            .expect(1)
            .mount(&server)
            .await;
        let mut req = request_to(&server, provider, model);
        Arc::make_mut(req.endpoint.as_mut().unwrap()).base_url =
            Some(format!("{}{base_path}", server.uri()));
        req.prompt = Arc::from("");
        req.messages = Arc::new(vec![
            OrnoChatMessage::user("a"),
            OrnoChatMessage::assistant("b"),
            OrnoChatMessage::user("say hi"),
        ]);

        transport_for(provider)
            .complete(req)
            .await
            .expect("answered");

        let body: Value = server.received_requests().await.unwrap()[0]
            .body_json()
            .unwrap();
        let messages = body["messages"].as_array().expect("a messages array");
        let users: Vec<String> = messages
            .iter()
            .filter(|m| m["role"] == "user")
            .map(text_of)
            .collect();
        assert_eq!(users, ["a", "say hi"], "{body}");
        let last = messages.last().unwrap();
        assert_eq!(
            (last["role"].as_str(), text_of(last).as_str()),
            (Some("user"), "say hi")
        );
    }
}

#[cfg(test)]
mod protocol_estimate_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use rstest::rstest;
    use serde_json::{Value, json};

    use crate::llm::{
        GenAiTransport, ImagePart, LlmRequest, LlmTransport, OrnoChatMessage, OrnoChatTool,
        OrnoChatToolCall, RawBlock,
    };
    use crate::middleware::budget::{
        ContextBudgetError, ContextBudgetSettings, estimate_input_tokens, fit, wire_input_bytes,
    };

    fn all_providers() -> GenAiTransport {
        GenAiTransport::from_providers(
            ["openai", "anthropic", "ollama", "openrouter"],
            &BTreeMap::new(),
        )
        .unwrap()
    }

    fn tool(name: &str, schema: Value) -> OrnoChatTool {
        OrnoChatTool {
            name: name.into(),
            description: format!("Definition for {name}"),
            schema,
        }
    }

    fn settings(window_tokens: u32) -> ContextBudgetSettings {
        ContextBudgetSettings {
            window_tokens,
            completion_reserve: 16,
            tools: None,
        }
    }

    fn tokens(bytes: usize) -> u32 {
        u32::try_from(bytes.div_ceil(4)).unwrap()
    }

    /// A request with a system prompt, a tool, a tool call with null arguments and its result.
    fn tool_turn_request(provider: &str, model: &str) -> LlmRequest {
        let mut request = LlmRequest::from_prompt(provider, model, "Task")
            .with_tools(vec![tool("Read", json!({"type": "object"}))]);
        request.system = Some(Arc::from("System"));
        request.messages = Arc::new(vec![
            OrnoChatMessage::tool_calls(
                vec![OrnoChatToolCall {
                    call_id: "first".into(),
                    fn_name: "Read".into(),
                    fn_arguments: Value::Null,
                }],
                Vec::new(),
            ),
            OrnoChatMessage::tool_result("first", "quoted \"λ\""),
        ]);
        request
    }

    #[test]
    fn anthropic_estimate_counts_content_blocks() {
        let transport = all_providers();
        let request = tool_turn_request("anthropic", "fake-model");
        let serialized = json!({
            "system": "System",
            "messages": [
                {"role": "user", "content": "Task"},
                {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "first", "name": "Read", "input": {}}
                ]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "first", "content": "quoted \"λ\""}
                ]}
            ],
            "tools": [{"name": "Read", "description": "Definition for Read", "input_schema": {"type": "object"}}]
        });

        let estimate = |r: &LlmRequest| transport.estimate_input_bytes(r);
        assert_eq!(
            estimate_input_tokens(&request, &estimate),
            tokens(serialized.to_string().len())
        );
        assert_ne!(
            transport.estimate_input_bytes(&request),
            wire_input_bytes(&request),
            "the Anthropic shape must not fall back to the generic estimate"
        );
    }

    #[test]
    fn anthropic_web_search_fits_without_the_omitted_custom_schema() {
        let transport = all_providers();
        let estimate = |r: &LlmRequest| transport.estimate_input_bytes(r);
        let request =
            LlmRequest::from_prompt("anthropic", "fake-model", "Task").with_tools(vec![tool(
                "web_search",
                json!({"type": "object", "description": "x".repeat(8192)}),
            )]);
        let provider_input = json!({
            "messages": [{"role": "user", "content": "Task"}],
            "tools": [{"name": "web_search", "type": "web_search_20250305"}],
        });
        let expected = tokens(provider_input.to_string().len());
        let allowed = ["web_search".into()];

        assert_eq!(estimate_input_tokens(&request, &estimate), expected);
        assert!(matches!(
            fit(
                &request,
                &settings(expected + 15),
                &allowed,
                false,
                &estimate
            ),
            Err(ContextBudgetError::ProtectedInputOverflow { .. })
        ));
        let fitted = fit(
            &request,
            &settings(expected + 16),
            &allowed,
            false,
            &estimate,
        )
        .unwrap();
        assert_eq!(fitted.max_tokens, Some(16));
        assert_eq!(fitted.tools.len(), 1);
    }

    fn png() -> ImagePart {
        ImagePart {
            media_type: "image/png".into(),
            data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ".into(),
        }
    }

    fn with_messages(provider: &str, messages: Vec<OrnoChatMessage>) -> LlmRequest {
        let mut request = LlmRequest::from_prompt(provider, "fake-model", "Task");
        request.messages = Arc::new(messages);
        request
    }

    #[rstest]
    #[case::user(OrnoChatMessage::user("what is this?"))]
    #[case::tool_result(OrnoChatMessage::tool_result("c1", "screenshot"))]
    fn anthropic_estimate_counts_image_base64_length(#[case] plain: OrnoChatMessage) {
        let transport = all_providers();
        let mut with_image = plain.clone();
        match &mut with_image {
            OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => {
                images.push(png());
            },
            other => panic!("no images on {other:?}"),
        }

        assert_eq!(
            transport.estimate_input_bytes(&with_messages("anthropic", vec![with_image])),
            transport.estimate_input_bytes(&with_messages("anthropic", vec![plain]))
                + png().data.len(),
        );
    }

    #[test]
    fn anthropic_estimate_counts_raw_blocks() {
        let transport = all_providers();
        let block = RawBlock {
            provider: "anthropic".into(),
            model: "fake-model".into(),
            data: json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1",
                "content": [{"type": "web_search_result", "url": "https://example.com/q"}]}),
        };
        let plain = OrnoChatMessage::assistant("Found it.");
        let mut with_raw = plain.clone();
        if let OrnoChatMessage::Assistant { raw, .. } = &mut with_raw {
            raw.push(block.clone());
        }

        assert_eq!(
            transport.estimate_input_bytes(&with_messages("anthropic", vec![with_raw])),
            transport.estimate_input_bytes(&with_messages("anthropic", vec![plain]))
                + block.data.to_string().len(),
        );
    }

    #[rstest]
    #[case::openai("openai", "gpt-5")]
    #[case::ollama("ollama", "llama3")]
    #[case::openrouter("openrouter", "openai/gpt-5")]
    #[case::openrouter_claude("openrouter", "anthropic/claude-sonnet-4-6")]
    fn openai_protocol_estimate_is_the_generic_wire_estimate(
        #[case] provider: &str,
        #[case] model: &str,
    ) {
        let transport = all_providers();
        let request = tool_turn_request(provider, model);

        assert_eq!(
            transport.estimate_input_bytes(&request),
            wire_input_bytes(&request)
        );
    }
}
