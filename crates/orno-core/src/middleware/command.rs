//! Model-facing command projection settings.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Opt in to projection for supported commands.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CommandFilterSettings {}
