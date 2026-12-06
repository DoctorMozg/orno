//! Provider cache telemetry settings.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Opt in to separate reporting of provider cache observations.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheTelemetrySettings {}
