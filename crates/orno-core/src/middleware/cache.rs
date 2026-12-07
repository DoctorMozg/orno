//! Provider prompt caching and cache telemetry settings.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Opt in to separate reporting of provider cache observations.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheTelemetrySettings {}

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
