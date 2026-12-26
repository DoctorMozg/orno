//! Shared LLM configuration, usage, retry, and prompt-cache value types.

use std::collections::BTreeMap;
use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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

/// Retries of a failed LLM call: up to `max_attempts` attempts in all, with
/// exponential backoff from `base_delay_ms` capped at `max_delay_ms`. Which
/// failures are retried is fixed, not configurable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    /// Attempts including the first, 1 to 10.
    pub max_attempts: u32,
    /// Delay before the first retry, in milliseconds.
    pub base_delay_ms: u64,
    /// Upper bound on any single delay, in milliseconds.
    pub max_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay_ms: 500,
            max_delay_ms: 8000,
        }
    }
}

/// Ask providers whose prompt cache is opt-in to cache each request's prefix.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PromptCacheSettings {
    /// How long a cached prefix lives after its last use. Omission is `5m`.
    #[serde(
        default,
        deserialize_with = "super::deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "CacheTtl")]
    pub ttl: Option<CacheTtl>,
}

/// Lifetime of a cached prefix. Writing a `1h` entry costs more than a `5m` one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub enum CacheTtl {
    #[serde(rename = "5m")]
    FiveMinutes,
    #[serde(rename = "1h")]
    OneHour,
}

impl CacheTtl {
    /// The wire value Anthropic and `OpenRouter` accept.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FiveMinutes => "5m",
            Self::OneHour => "1h",
        }
    }
}

/// Provider-reported token counts for cache telemetry. An absent count is unknown.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReportedUsage {
    /// Logical input tokens, including cache reads and writes when reported separately.
    pub input_tokens: Option<u32>,
    /// Output tokens reported by the provider.
    pub output_tokens: Option<u32>,
    /// Input tokens served from the provider cache.
    pub cache_read_tokens: Option<u32>,
    /// Input tokens written to the provider cache.
    pub cache_write_tokens: Option<u32>,
}
