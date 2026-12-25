//! Agent declaration schema and endpoint override projection.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::PipelineError;
use crate::middleware::MiddlewareConfig;
use crate::vocab::{Effort, EndpointOverride, RetryPolicy};

use super::super::secret::{RedactedValues, SecretString};
use super::{AgentPolicy, Price};

/// Named agent configuration. Called from `run()` as `ctx.agent.<name>` and
/// delegated to through `subagent.<name>` entries in another agent's
/// `allowed_tools`.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct AgentConfig {
    /// Provider-side model identifier. For `OpenRouter` this is the
    /// slash-prefixed route (`openai/gpt-5`); for direct-vendor
    /// providers this is the vendor's own model name.
    pub model: String,
    /// Optional reasoning effort for the configured model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<Effort>,
    /// `LlmTransport` provider key. Default in v0.1 is `openrouter`.
    pub provider: String,
    /// Optional system prompt.
    #[serde(default)]
    pub system: Option<String>,
    /// Tool allowlist. Builtin names (`Bash`, `Read`, `Edit`, `Write`,
    /// `Grep`, `Glob`, `WebFetch`, `SetState`), `mcp.<server>.<tool>` / `mcp.<server>.*`, and
    /// `subagent.<agent-name>`. Empty list means the agent has no tools.
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// JSON Schema (an object schema) the agent's final answer must
    /// satisfy. When set, the agent finishes by calling the synthetic
    /// `Respond` tool, whose parameters are this schema; the validated
    /// value is returned as `AgentResult.json`. Remote `$ref`s are not
    /// resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<serde_json::Value>,
    /// Endpoint that replaces the provider's default (`openai`,
    /// `anthropic`, `openrouter`), or `OLLAMA_HOST` for `ollama`. Same
    /// rule as an MCP http url: `https`, or `http` to a loopback host; a
    /// literal blocked IP is rejected. With it set, the
    /// vendor API-key variable is optional, so auth can come from `headers`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Extra request headers. A value may be a secret handle; every value is
    /// redacted from logs, events and recordings like a secret. A
    /// header named like the provider's auth header (`Authorization`,
    /// `x-api-key`) replaces the one built from the API key.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, SecretString>,
    /// What the model costs; required to meter this agent's spend against
    /// `policy.max_cost_usd`. There is no built-in price table, because
    /// prices go stale.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Price>,
    pub policy: AgentPolicy,
    /// Retry policy for this agent's LLM calls; overrides the plan's `retry`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryPolicy>,
    /// Whole-plugin overrides of the pipeline's middleware defaults.
    #[serde(default, skip_serializing_if = "MiddlewareConfig::is_empty")]
    pub middleware: MiddlewareConfig,
}

impl AgentConfig {
    /// Create an `AgentConfig` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(model: impl Into<String>, provider: impl Into<String>, policy: AgentPolicy) -> Self {
        Self {
            model: model.into(),
            effort: None,
            provider: provider.into(),
            system: None,
            allowed_tools: Vec::new(),
            output_schema: None,
            base_url: None,
            headers: BTreeMap::new(),
            price: None,
            policy,
            retry: None,
            middleware: MiddlewareConfig::default(),
        }
    }
}

impl AgentConfig {
    /// The endpoint override this agent's `base_url` and `headers` ask for,
    /// `None` when it uses its provider's default.
    ///
    /// Errors: `PipelineError::UnresolvedSecret` when a header still holds a
    /// secret reference.
    pub fn endpoint(&self) -> Result<Option<Arc<EndpointOverride>>, PipelineError> {
        if self.base_url.is_none() && self.headers.is_empty() {
            return Ok(None);
        }
        let headers = self
            .headers
            .iter()
            .map(|(name, value)| Ok((name.clone(), value.expose()?.to_string())))
            .collect::<Result<_, PipelineError>>()?;
        Ok(Some(Arc::new(EndpointOverride {
            base_url: self.base_url.clone(),
            headers,
        })))
    }
}

impl fmt::Debug for AgentConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentConfig")
            .field("model", &self.model)
            .field("effort", &self.effort)
            .field("provider", &self.provider)
            .field("system", &self.system)
            .field("allowed_tools", &self.allowed_tools)
            .field("output_schema", &self.output_schema)
            .field("base_url", &self.base_url)
            .field("headers", &RedactedValues(&self.headers))
            .field("price", &self.price)
            .field("policy", &self.policy)
            .field("retry", &self.retry)
            .field("middleware", &self.middleware)
            .finish()
    }
}
