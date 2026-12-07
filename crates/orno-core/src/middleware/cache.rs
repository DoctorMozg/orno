//! Provider cache telemetry settings.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Opt in to separate reporting of provider cache observations.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheTelemetrySettings {}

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
