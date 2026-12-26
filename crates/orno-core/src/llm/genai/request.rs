//! Chat request assembly, prompt-cache markers, legacy effort suffixes, and non-stream execution.

use genai::chat::{
    CacheControl, ChatMessage, ChatOptions, ChatRequest, ChatResponse, ReasoningEffort, StopReason,
    Tool,
};
use genai::{Client, ModelSpec, ServiceTarget};
use tracing::Dispatch;
use tracing::instrument::WithSubscriber;

use crate::error::LlmError;
use crate::llm::providers::{CacheMarkers, LegacySuffixes};
use crate::llm::{EndpointOverride, LlmRequest, LlmResponse, OrnoChatToolCall, ProviderDescriptor};
use crate::vocab::CacheTtl;

use super::GenAiTransport;
use super::convert::{
    convert_reported_usage, convert_usage, is_transient_genai_error, map_genai_error_redacted,
    orno_msg_to_genai, orno_tool_to_genai, raw_from_genai, reasoning_from_genai, request_headers,
};
use super::effort::Discovery;
use super::retry::{LLM_REQUEST_TIMEOUT, backoff, within};
use super::routes::PreparedRoutes;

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

/// Send one chat request with options already built by `chat_options`.
pub(super) async fn send_chat(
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
    pub(super) async fn chat_options(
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
pub(super) fn with_prompt_cache(
    req: &LlmRequest,
    mut options: ChatOptions,
    top_level_marker: bool,
) -> ChatOptions {
    let Some(settings) = req.prompt_cache else {
        return options;
    };
    if !top_level_marker {
        tracing::event!(
            target: "orno_core::llm::genai",
            tracing::Level::DEBUG,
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
        tracing::event!(
            target: "orno_core::llm::genai",
            tracing::Level::DEBUG,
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
pub(super) fn chat_response_to_llm_response(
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

pub(super) fn build_chat(req: &LlmRequest) -> ChatRequest {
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

pub(super) fn chat_model(req: &LlmRequest) -> (&str, Option<ReasoningEffort>) {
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
