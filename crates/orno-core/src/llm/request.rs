//! Chat-completion request and response types.

use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::vocab::{
    Effort, EndpointOverride, PromptCacheSettings, ReportedUsage, RetryPolicy, Usage,
};

use super::{OrnoChatMessage, OrnoChatTool, OrnoChatToolCall, RawBlock, ReasoningPart};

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
    pub retry: RetryPolicy,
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
            retry: RetryPolicy::default(),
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
