//! LLM transport seam.
//!
//! Callers speak to `LlmTransport`, never to a concrete SDK. The
//! production implementation (`GenAiTransport`) wraps `genai`; the
//! `DummyTransport` is kept for tests and offline CI paths.

pub mod dummy;
mod genai;
pub mod providers;
pub mod stream;

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use reqwest::Url;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::{AgentError, LlmError};
use crate::events::Redactor;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::cache::{PromptCacheSettings, ReportedUsage};
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};

pub use dummy::DummyTransport;
pub use dummy::ScriptedTransport;
pub(crate) use genai::has_legacy_effort_suffix;
pub use genai::{GenAiTransport, GenAiTransportOptions};
pub use providers::{KNOWN_PROVIDERS, ProviderDescriptor, ProviderProtocol, provider_api_key_env};
pub(crate) use providers::{header_credentials, is_credential_header};
pub use stream::{StreamDelta, StreamObserver};

/// Requested reasoning effort, in increasing order. Each provider maps it
/// onto the settings the configured model supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, JsonSchema)]
#[serde(rename_all = "UPPERCASE")]
#[non_exhaustive]
pub enum Effort {
    /// Reasoning off, where the model can turn it off.
    None,
    /// The lowest reasoning level.
    Low,
    /// A moderate reasoning level.
    Medium,
    /// A high reasoning level.
    High,
    /// Above `HIGH`, for models that offer it.
    XHigh,
    /// The highest reasoning level the model offers.
    Max,
}

impl Effort {
    const VALUES: [Self; 6] = [
        Self::None,
        Self::Low,
        Self::Medium,
        Self::High,
        Self::XHigh,
        Self::Max,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Low => "LOW",
            Self::Medium => "MEDIUM",
            Self::High => "HIGH",
            Self::XHigh => "XHIGH",
            Self::Max => "MAX",
        }
    }
}

impl<'de> Deserialize<'de> for Effort {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::VALUES
            .into_iter()
            .find(|effort| effort.as_str().eq_ignore_ascii_case(&value))
            .ok_or_else(|| {
                serde::de::Error::custom(format_args!(
                    "unknown effort `{value}`; expected NONE, LOW, MEDIUM, HIGH, XHIGH or MAX"
                ))
            })
    }
}

/// The effort a request asked for and the level the transport sends for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EffortResolution {
    /// The agent's configured effort.
    pub requested: Effort,
    /// The level the transport selected for this model (`"none"`, `"minimal"`, `"low"`,
    /// `"medium"`, `"high"`, `"xhigh"` or `"max"`); `None` leaves the endpoint default.
    pub resolved: Option<String>,
}

/// Where and how to reach a provider when the agent does not use its
/// default endpoint. Destinations and header values can hold credentials,
/// so `Debug` hides them and the type is never serialized.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct EndpointOverride {
    /// Replaces the provider's default base URL (and `OLLAMA_HOST`).
    pub base_url: Option<String>,
    /// Extra request headers; they win over the ones built from the API key.
    pub headers: BTreeMap<String, String>,
}

impl fmt::Debug for EndpointOverride {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let headers: BTreeMap<&String, &str> =
            self.headers.keys().map(|k| (k, "<redacted>")).collect();
        f.debug_struct("EndpointOverride")
            .field("base_url", &self.base_url.as_ref().map(|_| "<redacted>"))
            .field("headers", &headers)
            .finish()
    }
}

/// One chat-completion request. The string fields are `Arc<str>` so the
/// agent loop clones pointers, not text, on every iteration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmRequest {
    /// Transport provider key, e.g. `openai`.
    pub provider: Arc<str>,
    /// Provider-side model identifier.
    pub model: Arc<str>,
    /// Reasoning effort; an absent value leaves the endpoint default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<Effort>,
    /// First user message; empty when a seeded history carries the task as the
    /// last `User` message in `messages`.
    pub prompt: Arc<str>,
    /// System prompt, when the agent has one.
    #[serde(default)]
    pub system: Option<Arc<str>>,
    /// Sampling temperature; `None` leaves the provider default.
    #[serde(default)]
    pub temperature: Option<f32>,
    /// Completion token cap; `None` leaves the provider default.
    #[serde(default)]
    pub max_tokens: Option<u32>,
    /// Multi-turn conversation history. Empty for single-turn requests.
    #[serde(default)]
    pub messages: Arc<Vec<OrnoChatMessage>>,
    /// Tools the model may call; empty means no tool use. `Arc`-wrapped so
    /// every iteration shares one definition list.
    #[serde(default)]
    pub tools: Arc<Vec<OrnoChatTool>>,
    /// Prompt caching for providers whose cache is opt-in; others cache on their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<PromptCacheSettings>,
    /// Endpoint override from the agent config. Skipped on the wire so
    /// credentials never reach a tape and tape keys stay stable.
    #[serde(skip)]
    pub endpoint: Option<Arc<EndpointOverride>>,
    /// Retries of a failed call. Skipped on the wire so tape keys stay stable.
    #[serde(skip)]
    pub retry: crate::pipeline::RetryPolicy,
    /// When the call's or run's wall clock ends; a retry wait reaching it is not taken.
    /// Runtime-only, so request hashes and tapes do not change.
    #[serde(skip)]
    pub deadline: Option<Instant>,
    /// Whether a streamed call keeps the provider's own usage report as
    /// [`LlmResponse::reported_usage`]. Runtime-only, like `deadline`.
    #[serde(skip)]
    pub cache_telemetry: bool,
}

impl LlmRequest {
    /// Build a single-turn request (no history, no tools, provider
    /// defaults for sampling); set the public fields for anything else.
    #[must_use]
    pub fn from_prompt(
        provider: impl Into<Arc<str>>,
        model: impl Into<Arc<str>>,
        prompt: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            provider: provider.into(),
            model: model.into(),
            effort: None,
            prompt: prompt.into(),
            system: None,
            temperature: None,
            max_tokens: None,
            messages: Arc::new(Vec::new()),
            tools: Arc::new(Vec::new()),
            prompt_cache: None,
            endpoint: None,
            retry: crate::pipeline::RetryPolicy::default(),
            deadline: None,
            cache_telemetry: false,
        }
    }

    /// Replace the request's tool definitions. The vector is wrapped in
    /// an `Arc` internally so the same definitions can be cheaply shared
    /// across iterations of an agent loop.
    #[must_use]
    pub fn with_tools(mut self, tools: Vec<OrnoChatTool>) -> Self {
        self.tools = Arc::new(tools);
        self
    }
}

/// A single tool call issued by the model (part of an assistant turn).
/// Orno-owned type — keeps `genai::ToolCall` off the public surface.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrnoChatToolCall {
    /// Provider-issued id that pairs this call with its later `ToolResult`.
    pub call_id: String,
    /// Name of the tool the model is invoking.
    pub fn_name: String,
    /// JSON arguments the model passed to the tool.
    pub fn_arguments: serde_json::Value,
}

/// Provider reasoning that must go back with the tool calls it led to.
///
/// Orno-owned mirror of the provider's reasoning parts, kept in the order
/// the provider sent them. Some providers refuse a tool round trip without
/// the reasoning that led to it; others lose its continuity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReasoningPart {
    /// Plain reasoning text.
    Text {
        /// The reasoning as the provider returned it.
        text: String,
    },
    /// Opaque signature over the reasoning or the call that follows it.
    Signature {
        /// The provider's signature, returned verbatim.
        signature: String,
    },
    /// A provider reasoning block kept verbatim, such as a
    /// `reasoning_details` entry or a `redacted_thinking` block.
    Block {
        /// The block exactly as the provider sent it.
        data: serde_json::Value,
    },
}

impl ReasoningPart {
    /// Bytes this part adds to a request, for context budgeting.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Text { text } => text.len(),
            Self::Signature { signature } => signature.len(),
            Self::Block { data } => crate::util::json_bytes::byte_len(data),
        }
    }
}

/// A provider content block orno does not model, kept verbatim so the
/// provider that produced it gets it back on the next turn.
///
/// Echo order within an assistant turn is reasoning, raw blocks, text, then
/// tool calls; the original interleaving is not preserved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawBlock {
    /// `LlmRequest.provider` of the request that produced the block; only
    /// requests to this provider carry it back.
    pub provider: String,
    /// `LlmRequest.model` of the request that produced the block.
    pub model: String,
    /// The block exactly as the provider sent it.
    pub data: serde_json::Value,
}

impl RawBlock {
    /// Bytes this block adds to a request, for context budgeting.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        crate::util::json_bytes::byte_len(&self.data)
    }
}

/// Image media types every supported provider accepts inline.
const IMAGE_MEDIA_TYPES: &[&str] = &["image/png", "image/jpeg", "image/gif", "image/webp"];

/// An inline image on a `User` or `ToolResult` message, as base64 data.
///
/// There is no URL form: genai's Anthropic adapter drops URL images.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImagePart {
    /// One of `image/png`, `image/jpeg`, `image/gif` or `image/webp`.
    pub media_type: String,
    /// The image bytes, base64-encoded.
    pub data: String,
}

impl ImagePart {
    /// A base64 image of `media_type`.
    ///
    /// # Errors
    ///
    /// Returns [`LlmError::ConfigError`] when `media_type` is not a supported
    /// image type or `data` is empty.
    pub fn base64(
        media_type: impl Into<String>,
        data: impl Into<String>,
    ) -> Result<Self, LlmError> {
        let image = Self {
            media_type: media_type.into(),
            data: data.into(),
        };
        image.validate().map_err(LlmError::ConfigError)?;
        Ok(image)
    }

    /// The checks `base64` runs, for images that arrive deserialized, such as a seeded history.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if !IMAGE_MEDIA_TYPES.contains(&self.media_type.as_str()) {
            return Err(format!(
                "image media type `{}` is not supported; expected one of {}",
                self.media_type,
                IMAGE_MEDIA_TYPES.join(", "),
            ));
        }
        if self.data.is_empty() {
            return Err(format!(
                "image of type `{}` has empty data",
                self.media_type
            ));
        }
        Ok(())
    }

    /// Bytes this image adds to a request, for context budgeting: its base64 length.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        self.data.len()
    }
}

/// A tool available for the model to call on this request.
/// Orno-owned — `genai::Tool` stays behind `GenAiTransport`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrnoChatTool {
    /// Tool name the model will reference in `OrnoChatToolCall::fn_name`.
    pub name: String,
    /// Human-readable description surfaced to the model.
    pub description: String,
    /// JSON Schema describing the tool's argument shape.
    pub schema: serde_json::Value,
}

/// A message in the conversation history.
///
/// Serializes with a `role` discriminator so each variant lands as
/// `{ "role": "user", "content": "..." }` on the wire.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case")]
#[non_exhaustive]
pub enum OrnoChatMessage {
    /// A user turn carrying text and, optionally, images.
    User {
        /// The user's message text.
        content: String,
        /// Images sent after the text.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImagePart>,
    },
    /// An assistant turn carrying plain-text content (no tool calls).
    Assistant {
        /// The assistant's message text.
        content: String,
        /// Reasoning the provider returned with this reply, sent back with it.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reasoning: Vec<ReasoningPart>,
        /// Provider blocks orno does not model that came with this turn.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        raw: Vec<RawBlock>,
    },
    /// An assistant turn that issues tool calls, with any text that came with them.
    ToolCalls {
        /// The tool calls the assistant issued on this turn.
        calls: Vec<OrnoChatToolCall>,
        /// Text the assistant wrote alongside the calls; empty when there was none.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        content: String,
        /// Reasoning the provider returned with these calls, sent back with them.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reasoning: Vec<ReasoningPart>,
        /// Provider blocks orno does not model that came with these calls.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        raw: Vec<RawBlock>,
    },
    /// A tool-execution result sent back to the model.
    ToolResult {
        /// The `call_id` from the originating `OrnoChatToolCall`.
        call_id: String,
        /// The tool's output, serialized as a string.
        content: String,
        /// Images the tool returned, sent after the text.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImagePart>,
    },
}

impl OrnoChatMessage {
    /// A user turn with plain-text `content`.
    #[must_use]
    pub fn user(content: impl Into<String>) -> Self {
        Self::User {
            content: content.into(),
            images: Vec::new(),
        }
    }

    /// An assistant turn with plain-text `content` and no tool calls.
    #[must_use]
    pub fn assistant(content: impl Into<String>) -> Self {
        Self::Assistant {
            content: content.into(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        }
    }

    /// The result of the tool call `call_id`, sent back to the model.
    #[must_use]
    pub fn tool_result(call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self::ToolResult {
            call_id: call_id.into(),
            content: content.into(),
            images: Vec::new(),
        }
    }

    /// An assistant turn made only of tool calls, with the reasoning that came with them.
    #[must_use]
    pub fn tool_calls(calls: Vec<OrnoChatToolCall>, reasoning: Vec<ReasoningPart>) -> Self {
        Self::ToolCalls {
            calls,
            content: String::new(),
            reasoning,
            raw: Vec::new(),
        }
    }
}

/// A model reply.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LlmResponse {
    /// All text blocks in provider order, including prose around tool calls.
    /// No separators are inserted because blocks can split a single JSON value.
    pub content: String,
    /// Provider-reported stop reason, when given.
    #[serde(default)]
    pub finish_reason: Option<String>,
    /// Token accounting, when the provider reports it.
    #[serde(default)]
    pub usage: Option<Usage>,
    /// Provider cache observations, separate from billing and budget accounting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_usage: Option<ReportedUsage>,
    /// Tool calls the model issued on this turn; empty for a plain-text reply.
    #[serde(default)]
    pub tool_calls: Vec<OrnoChatToolCall>,
    /// Reasoning that came with the reply, to send back with it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasoning: Vec<ReasoningPart>,
    /// Provider blocks orno does not model, in reply order. A streamed reply
    /// carries only the blocks whose stream completed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub raw_blocks: Vec<RawBlock>,
}

impl LlmResponse {
    /// A plain-text reply; every other field is empty.
    #[must_use]
    pub fn text(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            ..Self::default()
        }
    }

    /// A reply made only of `calls`, with no text, reasoning or usage.
    #[must_use]
    pub fn tool_calls(calls: Vec<OrnoChatToolCall>) -> Self {
        Self {
            tool_calls: calls,
            ..Self::default()
        }
    }
}

/// Token counts for one LLM call.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Usage {
    /// Tokens in the request. Reads the pre-3.0 name `prompt_tokens` so old tapes replay.
    #[serde(alias = "prompt_tokens")]
    pub input_tokens: u32,
    /// Tokens in the reply. Reads the pre-3.0 name `completion_tokens`.
    #[serde(alias = "completion_tokens")]
    pub output_tokens: u32,
    /// Sum charged against the token budget.
    pub total_tokens: u32,
    /// Part of `input_tokens` served from the provider cache, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u32>,
    /// Part of `input_tokens` written to the provider cache, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u32>,
    /// Part of `cache_write_tokens` written with the one-hour TTL, when the
    /// provider reports the split.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h_tokens: Option<u32>,
}

impl Usage {
    /// The provider total, widened to at least the prompt/completion split so
    /// a short or missing total cannot under-report; never below `input_tokens`.
    #[must_use]
    pub fn raw_total_tokens(&self) -> u64 {
        u64::from(self.total_tokens)
            .max(u64::from(self.input_tokens) + u64::from(self.output_tokens))
    }
}

/// Every LLM call goes through this trait; implementations wrap a
/// provider SDK or decorate another transport.
#[async_trait]
pub trait LlmTransport: Send + Sync {
    /// Send one request and return the model's reply.
    ///
    /// # Errors
    ///
    /// Returns an [`LlmError`] when the provider call, configuration or
    /// response parsing fails.
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError>;

    /// Send one request, hand reply text to `observer` as it arrives, and
    /// return the reply [`complete`](Self::complete) would have returned.
    ///
    /// A transport that streams hands every delta to `observer` before this
    /// returns, and its deltas concatenate to the reply's `content`. The
    /// default calls `complete` and emits none, so the returned reply, not the
    /// deltas, is authoritative.
    ///
    /// # Errors
    ///
    /// Returns an [`LlmError`] when the provider call, configuration or
    /// response parsing fails, including after some deltas were delivered.
    async fn stream(
        &self,
        req: LlmRequest,
        _observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        self.complete(req).await
    }

    /// Prepare any outbound destinations before the agent records a request start.
    /// The returned future sends the prepared request when polled.
    /// Network transports must override this method and check every destination
    /// they will reach against `policy`. The default delegates to an in-process transport.
    ///
    /// # Errors
    ///
    /// Returns an error if preparation fails or `policy` refuses a destination.
    async fn prepare_protected(
        &self,
        req: LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        Ok(self.complete(req))
    }

    /// The effort `req` asks for and the level this transport sends for it;
    /// `None` when the request has no effort. Called after
    /// [`prepare_protected`](Self::prepare_protected) for a protected call, so a
    /// network transport probes only when [`DestinationPolicy::allows_unprepared_probe`]
    /// holds. The default, for in-process transports, reports the endpoint default.
    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Option<EffortResolution> {
        req.effort.map(|requested| EffortResolution {
            requested,
            resolved: None,
        })
    }

    /// Bytes `req` occupies on this transport's wire, for context budgeting.
    /// The default is the generic `OpenAI`-compatible estimate,
    /// [`wire_input_bytes`](crate::middleware::budget::wire_input_bytes).
    fn estimate_input_bytes(&self, req: &LlmRequest) -> usize {
        crate::middleware::budget::wire_input_bytes(req)
    }
}

/// What a transport may reach for one call: destination identity checks
/// (scheme, userinfo, host and the privacy policy's identity rules) and
/// whether an unprepared capability probe may run.
#[derive(Debug, Clone, Default)]
pub struct DestinationPolicy {
    middleware: Arc<ResolvedMiddleware>,
}

impl DestinationPolicy {
    /// No privacy rules: every well-formed http(s) destination passes and unprepared probes may run.
    #[must_use]
    pub fn unrestricted() -> Self {
        Self::default()
    }

    /// The policy an agent's middleware implies; with `pii` set it checks
    /// destinations through the privacy identity boundary and forbids unprepared probes.
    #[must_use]
    pub fn from_middleware(middleware: Arc<ResolvedMiddleware>) -> Self {
        Self { middleware }
    }

    /// Whether a transport may probe an endpoint it did not prepare through `prepare_protected`.
    #[must_use]
    pub fn allows_unprepared_probe(&self) -> bool {
        self.middleware.pii.is_none()
    }

    /// Refuse a destination that is not http(s), carries userinfo, has no host,
    /// or whose URL or host the privacy policy blocks.
    ///
    /// # Errors
    ///
    /// Returns [`AgentError::PrivacyBlocked`], with [`BlockReason::Malformed`]
    /// for a shape problem.
    pub fn check_destination(&self, url: &str) -> Result<(), AgentError> {
        let url = Url::parse(url).map_err(|_| malformed_destination())?;
        self.check_url(&url, None)
    }

    /// [`Self::check_destination`] for a parsed URL, with `secrets` scrubbed
    /// before the identity check so a URL carrying one is refused.
    pub(crate) fn check_url(
        &self,
        url: &Url,
        secrets: Option<&Redactor>,
    ) -> Result<(), AgentError> {
        check_url_shape(url)?;
        let host = url.host_str().ok_or_else(malformed_destination)?;
        self.check(Payload::Text(&mut url.to_string()), secrets)?;
        self.check(Payload::Text(&mut host.to_owned()), secrets)
    }

    /// Run `payload` through the privacy identity boundary.
    pub(crate) fn check(
        &self,
        payload: Payload<'_>,
        secrets: Option<&Redactor>,
    ) -> Result<(), AgentError> {
        let decision = privacy::apply(payload, Boundary::Identity, &self.middleware, secrets);
        if let Disposition::Blocked(reason) = decision.disposition {
            tracing::warn!(privacy.reason = ?reason, privacy.rule_count = decision.rules.len(), "privacy policy blocked provider destination");
            return Err(AgentError::PrivacyBlocked { decision });
        }
        Ok(())
    }
}

/// Refuse a URL that is not http(s), carries userinfo or has no host.
pub(crate) fn check_url_shape(url: &Url) -> Result<(), AgentError> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.host_str().is_none_or(str::is_empty)
    {
        return Err(malformed_destination());
    }
    Ok(())
}

/// The refusal of a destination that cannot be safely checked.
pub(crate) fn malformed_destination() -> AgentError {
    tracing::warn!("provider destination could not be safely prepared");
    AgentError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(BlockReason::Malformed),
            rules: Vec::new(),
        },
    }
}

/// A completion that the transport has prepared but has not started.
pub type PreparedCompletion<'a> =
    Pin<Box<dyn Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_prompt_initializes_tools_to_empty_arc_vec() {
        // Default constructor invariant: a `from_prompt` request carries
        // an empty `Arc<Vec<OrnoChatTool>>`, never a `None` placeholder
        // or a stack-borrowed slice. Subsequent `Arc::clone(&tools)` in
        // the agent loop relies on this shape to cheaply hand the same
        // (empty) definitions to every iteration.
        let req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
        assert!(
            req.tools.is_empty(),
            "from_prompt must yield an empty tools list",
        );
        // A second clone of the request must share the same underlying
        // allocation — proves the field is genuinely `Arc<Vec<...>>` and
        // not, say, an inner `Vec` rebuilt on each clone.
        let cloned = req.clone();
        assert!(
            Arc::ptr_eq(&req.tools, &cloned.tools),
            "from_prompt's empty tools Arc must be shared by Clone",
        );
    }

    #[test]
    fn with_tools_wraps_in_arc_and_replaces_existing() {
        // `with_tools` wraps the owned `Vec` in a fresh `Arc`, replacing
        // any prior tools.
        let tool = OrnoChatTool {
            name: "Bash".into(),
            description: "run a shell command".into(),
            schema: serde_json::json!({"type": "object"}),
        };
        let req = LlmRequest::from_prompt("openai", "gpt-5", "hi").with_tools(vec![tool.clone()]);

        assert_eq!(req.tools.len(), 1);
        assert_eq!(req.tools[0].name, "Bash");

        // Replacement semantics: a second call must drop the prior
        // contents, not append. Without this, a caller that re-uses an
        // `LlmRequest` builder would see stale tool defs leak into the
        // next request.
        let replaced = req.with_tools(vec![]);
        assert!(
            replaced.tools.is_empty(),
            "with_tools must replace the existing list, not append",
        );
    }

    #[test]
    fn with_tools_arc_is_shared_across_clones() {
        // The `Arc` shape is load-bearing for the agent loop's
        // hot-path: every iteration clones the entire `LlmRequest` to
        // hand it to the transport, and a deep `Vec` clone on each
        // iteration would be O(n) over the schema list. `Arc::ptr_eq`
        // proves the bytes are not duplicated on `Clone`.
        let tools = vec![
            OrnoChatTool {
                name: "Bash".into(),
                description: "run".into(),
                schema: serde_json::json!({}),
            },
            OrnoChatTool {
                name: "Read".into(),
                description: "read".into(),
                schema: serde_json::json!({}),
            },
        ];
        let req = LlmRequest::from_prompt("openai", "gpt-5", "hi").with_tools(tools);

        let cloned = req.clone();
        assert!(
            Arc::ptr_eq(&req.tools, &cloned.tools),
            "Clone must share the tools allocation; otherwise every \
             agent-loop iteration deep-clones the schema list",
        );
    }

    #[test]
    fn endpoint_override_hides_destination_and_credentials() {
        let endpoint = Arc::new(EndpointOverride {
            base_url: Some("https://proxy.example".into()),
            headers: BTreeMap::from([("Authorization".into(), "Bearer sk-live-1".into())]),
        });
        let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
        req.endpoint = Some(endpoint);

        let debug = format!("{req:?}");
        assert!(
            debug.contains("Authorization")
                && !debug.contains("sk-live-1")
                && !debug.contains("proxy.example"),
            "{debug}"
        );
        let wire = serde_json::to_string(&req).expect("serializes");
        assert!(
            !wire.contains("sk-live-1") && !wire.contains("proxy.example"),
            "{wire}"
        );
    }

    // Tapes key LLM calls by the serialized request, so the retry policy must stay off the wire.
    #[test]
    fn llm_request_retry_policy_leaves_the_wire_unchanged() {
        let mut req = LlmRequest::from_prompt("anthropic", "claude-sonnet-4-6", "hi");
        req.max_tokens = Some(64);
        let before = serde_json::to_string(&req).expect("serializes");

        req.retry = crate::pipeline::RetryPolicy {
            max_attempts: 7,
            base_delay_ms: 11,
            max_delay_ms: 1_300,
        };
        let after = serde_json::to_string(&req).expect("serializes");

        assert_eq!(after, before);
        assert!(!after.contains("max_attempts"), "{after}");
        let back: LlmRequest = serde_json::from_str(&after).expect("deserializes");
        assert_eq!(back.retry, crate::pipeline::RetryPolicy::default());
    }

    #[test]
    fn text_response_leaves_every_other_field_empty() {
        let resp = LlmResponse::text("x");

        assert_eq!(resp.content, "x");
        assert!(resp.tool_calls.is_empty(), "tool_calls");
        assert!(resp.reasoning.is_empty(), "reasoning");
        assert!(resp.usage.is_none(), "usage");
        assert!(resp.finish_reason.is_none(), "finish_reason");
        assert!(resp.reported_usage.is_none(), "reported_usage");
    }

    #[test]
    fn message_constructors_keep_the_wire_shape() {
        // Pin the exact keys so adding optional fields to these variants stays wire-compatible.
        let tool_result =
            serde_json::to_value(OrnoChatMessage::tool_result("c", "r")).expect("serializes");
        assert_eq!(
            tool_result,
            serde_json::json!({"role": "tool_result", "call_id": "c", "content": "r"})
        );
        let user = serde_json::to_value(OrnoChatMessage::user("u")).expect("serializes");
        assert_eq!(user, serde_json::json!({"role": "user", "content": "u"}));
    }

    fn server_tool_use() -> RawBlock {
        RawBlock {
            provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            data: serde_json::json!({"type": "server_tool_use", "id": "srvtoolu_1",
                "name": "web_search", "input": {"query": "q"}}),
        }
    }

    fn read_call() -> OrnoChatToolCall {
        OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "Read".into(),
            fn_arguments: serde_json::json!({"path": "a"}),
        }
    }

    #[test]
    fn constructors_without_raw_blocks_keep_the_wire_shape() {
        let assistant = serde_json::to_value(OrnoChatMessage::assistant("x")).expect("serializes");
        assert_eq!(
            assistant,
            serde_json::json!({"role": "assistant", "content": "x"})
        );
        let calls =
            serde_json::to_value(OrnoChatMessage::tool_calls(vec![read_call()], Vec::new()))
                .expect("serializes");
        assert_eq!(
            calls,
            serde_json::json!({"role": "tool_calls", "calls": [
                {"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}
            ]})
        );
    }

    #[test]
    fn constructors_leave_raw_blocks_empty() {
        assert!(
            matches!(OrnoChatMessage::assistant("x"), OrnoChatMessage::Assistant { raw, .. } if raw.is_empty()),
            "assistant"
        );
        assert!(
            matches!(
                OrnoChatMessage::tool_calls(vec![read_call()], Vec::new()),
                OrnoChatMessage::ToolCalls { raw, .. } if raw.is_empty()
            ),
            "tool_calls"
        );
        assert!(
            LlmResponse::text("x").raw_blocks.is_empty(),
            "LlmResponse::text"
        );
        assert!(
            LlmResponse::tool_calls(vec![read_call()])
                .raw_blocks
                .is_empty(),
            "LlmResponse::tool_calls"
        );
    }

    #[test]
    fn history_json_without_raw_parses_with_no_raw_blocks() {
        let message: OrnoChatMessage =
            serde_json::from_value(serde_json::json!({"role": "assistant", "content": "x"}))
                .expect("deserializes");

        assert!(
            matches!(&message, OrnoChatMessage::Assistant { content, raw, .. } if content == "x" && raw.is_empty()),
            "{message:?}"
        );
    }

    #[rstest::rstest]
    #[case::assistant(serde_json::json!({
        "role": "assistant", "content": "Found it.",
        "raw": [serde_json::to_value(server_tool_use()).unwrap()],
    }))]
    #[case::tool_calls(serde_json::json!({
        "role": "tool_calls",
        "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}],
        "raw": [serde_json::to_value(server_tool_use()).unwrap()],
    }))]
    fn raw_blocks_round_trip(#[case] wire: serde_json::Value) {
        let message: OrnoChatMessage = serde_json::from_value(wire.clone()).expect("deserializes");

        let raw = match &message {
            OrnoChatMessage::Assistant { raw, .. } | OrnoChatMessage::ToolCalls { raw, .. } => raw,
            other => panic!("unexpected variant {other:?}"),
        };
        assert_eq!(raw.as_slice(), [server_tool_use()]);
        assert_eq!(serde_json::to_value(&message).expect("serializes"), wire);
    }

    #[test]
    fn raw_block_serializes_its_tag_and_data_verbatim() {
        assert_eq!(
            serde_json::to_value(server_tool_use()).expect("serializes"),
            serde_json::json!({
                "provider": "anthropic",
                "model": "claude-sonnet-4-6",
                "data": {"type": "server_tool_use", "id": "srvtoolu_1",
                    "name": "web_search", "input": {"query": "q"}},
            })
        );
    }

    #[test]
    fn response_serializes_raw_blocks_only_when_present() {
        let plain = serde_json::to_value(LlmResponse::text("x")).expect("serializes");
        assert!(plain.get("raw_blocks").is_none(), "{plain}");

        let mut response = LlmResponse::text("x");
        response.raw_blocks = vec![server_tool_use()];
        let wire = serde_json::to_value(&response).expect("serializes");
        assert_eq!(
            wire["raw_blocks"],
            serde_json::json!([serde_json::to_value(server_tool_use()).unwrap()])
        );
        let back: LlmResponse = serde_json::from_value(wire).expect("deserializes");
        assert_eq!(back.raw_blocks, [server_tool_use()]);
    }

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

    #[rstest::rstest]
    #[case::png("image/png")]
    #[case::jpeg("image/jpeg")]
    #[case::gif("image/gif")]
    #[case::webp("image/webp")]
    fn image_part_accepts_supported_media_types(#[case] media_type: &str) {
        let image = ImagePart::base64(media_type, PNG).expect("a supported media type");

        assert_eq!(image.media_type, media_type);
        assert_eq!(image.data, PNG);
    }

    #[rstest::rstest]
    #[case::bmp("image/bmp")]
    #[case::jpg_alias("image/jpg")]
    #[case::svg("image/svg+xml")]
    #[case::pdf("application/pdf")]
    fn image_part_rejects_other_media_types(#[case] media_type: &str) {
        match ImagePart::base64(media_type, PNG) {
            Err(LlmError::ConfigError(message)) => {
                assert!(message.contains(media_type), "{message}");
            },
            other => panic!("expected ConfigError for {media_type}, got {other:?}"),
        }
    }

    #[test]
    fn image_part_rejects_empty_data() {
        let result = ImagePart::base64("image/png", "");

        assert!(
            matches!(result, Err(LlmError::ConfigError(_))),
            "{result:?}"
        );
    }

    #[test]
    fn text_only_messages_carry_no_images() {
        assert!(
            matches!(OrnoChatMessage::user("x"), OrnoChatMessage::User { images, .. } if images.is_empty()),
            "user"
        );
        assert!(
            matches!(OrnoChatMessage::tool_result("c", "r"), OrnoChatMessage::ToolResult { images, .. } if images.is_empty()),
            "tool_result"
        );
        let old: OrnoChatMessage =
            serde_json::from_value(serde_json::json!({"role": "user", "content": "x"}))
                .expect("deserializes");
        assert!(
            matches!(&old, OrnoChatMessage::User { content, images } if content == "x" && images.is_empty()),
            "{old:?}"
        );
    }

    #[rstest::rstest]
    #[case::user(serde_json::json!({
        "role": "user", "content": "what is this?",
        "images": [{"media_type": "image/png", "data": PNG}],
    }))]
    #[case::tool_result(serde_json::json!({
        "role": "tool_result", "call_id": "c1", "content": "screenshot",
        "images": [{"media_type": "image/png", "data": PNG}],
    }))]
    fn images_round_trip(#[case] wire: serde_json::Value) {
        let message: OrnoChatMessage = serde_json::from_value(wire.clone()).expect("deserializes");

        let images = match &message {
            OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => {
                images
            },
            other => panic!("unexpected variant {other:?}"),
        };
        assert_eq!(images.len(), 1, "{images:?}");
        assert_eq!(images[0].media_type, "image/png");
        assert_eq!(images[0].data, PNG);
        assert_eq!(serde_json::to_value(&message).expect("serializes"), wire);
    }

    // Conversation content field tests begin.
    fn signed_thinking() -> Vec<ReasoningPart> {
        vec![
            ReasoningPart::Text {
                text: "the notes say Friday".into(),
            },
            ReasoningPart::Signature {
                signature: "sig-final".into(),
            },
        ]
    }

    #[rstest::rstest]
    #[case::assistant_reasoning(serde_json::json!({
        "role": "assistant", "content": "Friday.",
        "reasoning": [
            {"type": "text", "text": "the notes say Friday"},
            {"type": "signature", "signature": "sig-final"},
        ],
        "raw": [serde_json::to_value(server_tool_use()).unwrap()],
    }))]
    #[case::tool_turn_prose(serde_json::json!({
        "role": "tool_calls",
        "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}],
        "content": "Let me read the notes first.",
        "reasoning": [
            {"type": "text", "text": "the notes say Friday"},
            {"type": "signature", "signature": "sig-final"},
        ],
        "raw": [serde_json::to_value(server_tool_use()).unwrap()],
    }))]
    fn reasoning_and_tool_turn_prose_round_trip(#[case] wire: serde_json::Value) {
        let message: OrnoChatMessage = serde_json::from_value(wire.clone()).expect("deserializes");

        match &message {
            OrnoChatMessage::Assistant {
                content,
                reasoning,
                raw,
            } => {
                assert_eq!(content, "Friday.");
                assert_eq!(reasoning, &signed_thinking());
                assert_eq!(raw.as_slice(), [server_tool_use()]);
            },
            OrnoChatMessage::ToolCalls {
                calls,
                content,
                reasoning,
                raw,
            } => {
                assert_eq!(calls.len(), 1, "{calls:?}");
                assert_eq!(content, "Let me read the notes first.");
                assert_eq!(reasoning, &signed_thinking());
                assert_eq!(raw.as_slice(), [server_tool_use()]);
            },
            other => panic!("unexpected variant {other:?}"),
        }
        assert_eq!(serde_json::to_value(&message).expect("serializes"), wire);
    }

    #[test]
    fn legacy_messages_without_reasoning_or_prose_deserialize_empty() {
        let assistant: OrnoChatMessage =
            serde_json::from_value(serde_json::json!({"role": "assistant", "content": "x"}))
                .expect("deserializes");
        let calls: OrnoChatMessage = serde_json::from_value(serde_json::json!({
            "role": "tool_calls",
            "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}],
            "reasoning": [{"type": "signature", "signature": "sig"}],
        }))
        .expect("deserializes");

        assert!(
            matches!(&assistant, OrnoChatMessage::Assistant { content, reasoning, raw }
                if content == "x" && reasoning.is_empty() && raw.is_empty()),
            "{assistant:?}"
        );
        assert!(
            matches!(&calls, OrnoChatMessage::ToolCalls { content, reasoning, raw, .. }
                if content.is_empty() && reasoning.len() == 1 && raw.is_empty()),
            "{calls:?}"
        );
    }

    #[test]
    fn empty_reasoning_and_prose_keep_the_legacy_wire_shape() {
        let assistant = OrnoChatMessage::Assistant {
            content: "x".into(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        };
        let calls = OrnoChatMessage::ToolCalls {
            calls: vec![read_call()],
            content: String::new(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        };

        assert_eq!(
            serde_json::to_string(&assistant).expect("serializes"),
            r#"{"role":"assistant","content":"x"}"#
        );
        assert_eq!(
            serde_json::to_string(&calls).expect("serializes"),
            r#"{"role":"tool_calls","calls":[{"call_id":"c1","fn_name":"Read","fn_arguments":{"path":"a"}}]}"#
        );
    }
    // Conversation content field tests end.
}

#[cfg(test)]
mod provider_registry_tests {
    use rstest::rstest;

    use crate::llm::{
        KNOWN_PROVIDERS, ProviderDescriptor, ProviderProtocol, is_credential_header,
        provider_api_key_env,
    };

    #[rstest]
    #[case("openai", ProviderProtocol::OpenAi, Some("OPENAI_API_KEY"))]
    #[case("anthropic", ProviderProtocol::Anthropic, Some("ANTHROPIC_API_KEY"))]
    #[case("ollama", ProviderProtocol::Ollama, None)]
    #[case("openrouter", ProviderProtocol::OpenAi, Some("OPENROUTER_API_KEY"))]
    fn builtin_descriptor_reproduces_the_provider_table(
        #[case] name: &str,
        #[case] protocol: ProviderProtocol,
        #[case] key_env: Option<&str>,
    ) {
        let descriptor = ProviderDescriptor::builtin(name).expect("a built-in provider");

        assert_eq!(descriptor.name(), name);
        assert_eq!(descriptor.protocol(), Some(protocol));
        assert_eq!(descriptor.key_env(), key_env);
        assert!(descriptor.is_builtin());
        assert_eq!(provider_api_key_env(name), key_env);
    }

    #[test]
    fn builtins_keep_the_known_provider_order() {
        let names: Vec<&str> = ProviderDescriptor::builtins()
            .iter()
            .map(ProviderDescriptor::name)
            .collect();

        assert_eq!(names, ["openai", "anthropic", "ollama", "openrouter"]);
        assert_eq!(KNOWN_PROVIDERS, names.as_slice());
    }

    #[rstest]
    #[case::custom("mycorp")]
    #[case::typo("opneai")]
    #[case::wrong_case("OpenAI")]
    fn unknown_names_are_not_builtins(#[case] name: &str) {
        assert!(ProviderDescriptor::builtin(name).is_none());
        assert_eq!(provider_api_key_env(name), None);
    }

    #[test]
    fn custom_descriptor_carries_no_builtin_decisions() {
        let descriptor = ProviderDescriptor::custom("mycorp");

        assert_eq!(descriptor.name(), "mycorp");
        assert_eq!(descriptor.protocol(), None);
        assert_eq!(descriptor.key_env(), None);
        assert!(!descriptor.is_builtin());
    }

    #[rstest]
    #[case("authorization")]
    #[case("Authorization")]
    #[case("PROXY-AUTHORIZATION")]
    #[case("proxy-authorization")]
    #[case("x-api-key")]
    #[case("X-Api-Key")]
    #[case("api-key")]
    #[case("Api-Key")]
    fn credential_headers_are_recognized_in_any_case(#[case] name: &str) {
        assert!(is_credential_header(name), "{name}");
    }

    #[rstest]
    #[case("content-type")]
    #[case("x-request-id")]
    #[case("x-api-key-id")]
    #[case("anthropic-version")]
    fn other_headers_are_not_credentials(#[case] name: &str) {
        assert!(!is_credential_header(name), "{name}");
    }
}

#[cfg(test)]
mod destination_policy_tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use rstest::rstest;
    use serde_json::json;

    use crate::error::{AgentError, LlmError};
    use crate::llm::{
        DestinationPolicy, Effort, EffortResolution, LlmRequest, LlmResponse, LlmTransport,
        OrnoChatMessage, OrnoChatTool, OrnoChatToolCall,
    };
    use crate::middleware::ResolvedMiddleware;
    use crate::middleware::budget::wire_input_bytes;
    use crate::middleware::privacy::{BlockReason, Disposition};

    fn blocking(pattern: &str) -> DestinationPolicy {
        let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
            "pii": {"recognizers": [
                {"id": "route_fixture", "kind": "regex", "pattern": pattern, "action": "redact"}
            ]}
        }))
        .unwrap();
        DestinationPolicy::from_middleware(Arc::new(config.resolve(None)))
    }

    fn blocked_reason(result: Result<(), AgentError>) -> Disposition {
        match result {
            Err(AgentError::PrivacyBlocked { decision }) => decision.disposition,
            other => panic!("expected PrivacyBlocked, got {other:?}"),
        }
    }

    #[test]
    fn unrestricted_policy_allows_unprepared_probes() {
        assert!(DestinationPolicy::unrestricted().allows_unprepared_probe());
        assert!(DestinationPolicy::default().allows_unprepared_probe());
        assert!(
            DestinationPolicy::from_middleware(Arc::new(ResolvedMiddleware::default()))
                .allows_unprepared_probe()
        );
    }

    #[test]
    fn pii_policy_forbids_unprepared_probes() {
        assert!(!blocking("never-matching-fixture").allows_unprepared_probe());
    }

    #[rstest]
    #[case::https("https://api.example/v1")]
    #[case::http_with_port_and_query("http://127.0.0.1:8080/v1?api-version=2024-06-01")]
    fn well_formed_destination_passes(#[case] url: &str) {
        DestinationPolicy::unrestricted()
            .check_destination(url)
            .expect("a well-formed http(s) destination");
        blocking("blocked\\.example")
            .check_destination(url)
            .expect("the policy does not match this host");
    }

    #[rstest]
    #[case::ftp("ftp://api.example/v1")]
    #[case::file("file:///etc/passwd")]
    #[case::userinfo("https://user:pw@api.example/v1")]
    #[case::user_only("https://user@api.example/v1")]
    #[case::missing_host("http://")]
    #[case::not_a_url("not a url")]
    fn malformed_destination_is_refused(#[case] url: &str) {
        assert_eq!(
            blocked_reason(DestinationPolicy::unrestricted().check_destination(url)),
            Disposition::Blocked(BlockReason::Malformed),
            "{url}"
        );
    }

    #[test]
    fn host_blocked_by_the_privacy_policy_is_refused() {
        let result = blocking("blocked\\.example").check_destination("https://blocked.example/v1");

        assert_eq!(
            blocked_reason(result),
            Disposition::Blocked(BlockReason::Identity)
        );
    }

    /// An embedder's transport that overrides only `complete`.
    struct CustomTransport;

    #[async_trait]
    impl LlmTransport for CustomTransport {
        async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
            Ok(LlmResponse::text(format!("{} says hi", req.provider)))
        }
    }

    fn rich_request(provider: &str) -> LlmRequest {
        let mut request =
            LlmRequest::from_prompt(provider, "house-model", "Task").with_tools(vec![
                OrnoChatTool {
                    name: "Read".into(),
                    description: "read a file".into(),
                    schema: json!({"type": "object"}),
                },
            ]);
        request.system = Some(Arc::from("System"));
        request.messages = Arc::new(vec![
            OrnoChatMessage::tool_calls(
                vec![OrnoChatToolCall {
                    call_id: "c1".into(),
                    fn_name: "Read".into(),
                    fn_arguments: json!({"path": "a"}),
                }],
                Vec::new(),
            ),
            OrnoChatMessage::tool_result("c1", "contents"),
        ]);
        request
    }

    #[rstest]
    #[case::custom("mycorp")]
    #[case::anthropic_name("anthropic")]
    fn custom_transport_estimate_defaults_to_the_generic_wire_estimate(#[case] provider: &str) {
        let request = rich_request(provider);

        assert_eq!(
            CustomTransport.estimate_input_bytes(&request),
            wire_input_bytes(&request)
        );
    }

    #[tokio::test]
    async fn custom_transport_defaults_serve_a_pii_policy() {
        let policy = blocking("never-matching-fixture");
        let mut request = rich_request("mycorp");
        request.effort = Some(Effort::High);

        let resolution = CustomTransport.resolve_effort(&request, &policy).await;
        let reply = CustomTransport
            .prepare_protected(request, &policy)
            .await
            .expect("an in-process transport has no destination")
            .await
            .expect("the completion runs");

        assert_eq!(
            resolution,
            Some(EffortResolution {
                requested: Effort::High,
                resolved: None,
            })
        );
        assert_eq!(reply.content, "mycorp says hi");
    }
}
