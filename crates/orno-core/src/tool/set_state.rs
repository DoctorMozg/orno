//! `SetState` tool — write a single top-level key of the agent call's
//! `state`, returned as `AgentResult.state`. Effect class
//! [`ToolEffect::ContextSelf`]; gate in [`LoopAgent`](crate::agent::LoopAgent)
//! pre-clears the call against `allow_context_writes`.
//!
//! Semantics are deliberately minimal: one key per call, single-level
//! only (no dotted paths), whole-value replacement. A second call with
//! the same key overwrites the prior value wholesale — no merge. The
//! whole `state` tree is re-serialized after every write and compared
//! against [`ToolError::StateTooLarge`]'s cap; oversize writes are
//! rolled back before the lock is released so the previous state
//! survives intact.

use std::sync::Arc;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
#[cfg(test)]
use serde_json::Map;
use serde_json::Value;
use tracing::{debug, instrument};

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;
use crate::events::Redactor;
use crate::middleware::privacy::{BlockReason, Decision, Disposition};

const TOOL_NAME: &str = "SetState";

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SetStateArgs {
    #[schemars(
        description = "Top-level identifier under `state`. No dots.",
        regex(pattern = r"^[A-Za-z_][A-Za-z0-9_]*$")
    )]
    key: String,
    #[schemars(description = "JSON value to store at `state.<key>`. Any type.")]
    value: Value,
}

/// Handler for the `SetState` builtin. Holds the per-run redactor and
/// the size cap so `invoke` has everything it needs without reaching
/// for globals. The cap is normally `RunnerConfig.max_output_bytes`
/// (shared with excerpt caps).
#[derive(Debug, Clone)]
pub struct SetStateHandler {
    redactor: Arc<Redactor>,
    max_bytes: usize,
}

impl SetStateHandler {
    /// Build a handler bound to this run's redactor and the runner's
    /// byte cap. `Arc<Redactor>` is cloned from the one `LoopAgent`
    /// already holds; there is one redactor per run.
    #[must_use]
    pub fn new(redactor: Arc<Redactor>, max_bytes: usize) -> Self {
        Self {
            redactor,
            max_bytes,
        }
    }
}

#[async_trait]
impl ToolHandler for SetStateHandler {
    fn name(&self) -> &str {
        TOOL_NAME
    }

    fn description(&self) -> &str {
        "Set a single top-level key under this call's `state` object. \
         `key` must match [A-Za-z_][A-Za-z0-9_]*. `value` is any JSON \
         value and replaces the prior value at that key wholesale. \
         The script reads it as `state.<key>` on the agent result."
    }

    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(SetStateArgs)).expect("static schema")
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ContextSelf
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/key".into()]
    }

    #[instrument(
        skip(self, inv, args),
        fields(tool.name = TOOL_NAME, tool.call_id = %inv.call_id, node.id = %inv.node_id),
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let SetStateArgs { key, value } =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
                name: TOOL_NAME.to_string(),
                message: e.to_string(),
            })?;
        if self.redactor.redact(&key) != key {
            return Err(ToolError::PrivacyBlocked {
                decision: Decision {
                    disposition: Disposition::Blocked(BlockReason::Identity),
                    rules: Vec::new(),
                },
            });
        }
        validate_key(&key)?;

        // Redact secret leaves before storage so the returned state
        // never re-materializes a secret that happened to be in
        // the written payload.
        let mut redacted = value;
        self.redactor.redact_json(&mut redacted);

        let handle = inv.state_handle.ok_or_else(|| ToolError::Invocation {
            name: TOOL_NAME.to_string(),
            source: "no state_handle on ToolInvocation — LoopAgent did not plumb the per-node \
                     state buffer (policy gate should have denied first)"
                .into(),
        })?;

        // Lock is synchronous and released before the function returns;
        // it is never held across an `.await`. Poisoning means an earlier
        // SetState panicked mid-write — surface it instead of silently
        // recovering, since the buffer may be in an inconsistent shape.
        let mut guard = handle.buf.lock().map_err(|_| ToolError::Invocation {
            name: TOOL_NAME.to_string(),
            source: "state buffer mutex poisoned".into(),
        })?;

        let map = guard.as_object_mut().ok_or_else(|| ToolError::Invocation {
            name: TOOL_NAME.to_string(),
            source: "state buffer is not a JSON object — LoopAgent initializer invariant violated"
                .into(),
        })?;

        // Insert first so we can measure the tentative new size, then
        // roll back if it exceeds the cap. Keeping the rollback inline
        // avoids a full clone of the map on the happy path.
        let previous = map.insert(key.clone(), redacted.clone());
        let serialized_len =
            serde_json::to_string(&*map)
                .map(|s| s.len())
                .map_err(|e| ToolError::Invocation {
                    name: TOOL_NAME.to_string(),
                    source: Box::new(e),
                })?;

        if serialized_len > self.max_bytes {
            match previous {
                Some(prev) => {
                    map.insert(key.clone(), prev);
                },
                None => {
                    map.remove(&key);
                },
            }
            return Err(ToolError::StateTooLarge {
                name: TOOL_NAME.to_string(),
                bytes: serialized_len,
                cap: self.max_bytes,
            });
        }

        drop(guard);

        // Return the written value so the model has immediate feedback
        // without needing a separate Read tool.
        let value_render =
            serde_json::to_string(&redacted).unwrap_or_else(|_| "<unrenderable>".to_string());
        debug!(
            state.key = %key,
            state.bytes = serialized_len,
            "wrote node-scoped state key",
        );
        Ok(format!("ok: wrote `{key}` = {value_render}"))
    }
}

fn validate_key(k: &str) -> Result<(), ToolError> {
    let mut chars = k.chars();
    let Some(first) = chars.next() else {
        return Err(ToolError::InvalidArgs {
            name: TOOL_NAME.to_string(),
            message: "key must be non-empty".to_string(),
        });
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(ToolError::InvalidArgs {
            name: TOOL_NAME.to_string(),
            message: format!("key must start with an ASCII letter or underscore, got `{first}`"),
        });
    }
    for c in chars {
        if !(c.is_ascii_alphanumeric() || c == '_') {
            return Err(ToolError::InvalidArgs {
                name: TOOL_NAME.to_string(),
                message: format!(
                    "key `{k}` has invalid character `{c}` — only [A-Za-z0-9_] allowed, no dots"
                ),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
