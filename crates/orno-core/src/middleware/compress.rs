//! Model request compression settings.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Opt in to deterministic compression of eligible tool results.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CompressionSettings {}
