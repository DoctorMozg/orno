//! Provider prompt caching and cache telemetry settings.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub use crate::vocab::{CacheTtl, PromptCacheSettings, ReportedUsage};

/// Opt in to separate reporting of provider cache observations.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheTelemetrySettings {}
