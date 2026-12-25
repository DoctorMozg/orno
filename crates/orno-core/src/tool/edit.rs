//! `Edit` tool — replace a unique substring in a file.
//! Requires `allow_mutations`.

use std::io::Read as _;
use std::path::Path;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{CommitIdentity, MAX_FILE_BYTES, Mutation, mutate_file};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{RecoverableKind, ToolError};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct EditArgs {
    #[schemars(description = "File path to edit.")]
    path: String,
    #[schemars(description = "Unique substring to replace.")]
    old_string: String,
    #[schemars(description = "Replacement text.")]
    new_string: String,
}

#[derive(Debug, Default, Clone)]
pub struct EditHandler;

#[async_trait]
impl ToolHandler for EditHandler {
    fn name(&self) -> &str {
        "Edit"
    }
    fn description(&self) -> &str {
        "Replace old_string with new_string in the file at path. Fails if old_string is not unique or not found."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(EditArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::Mutations
    }

    fn requires_jail(&self) -> bool {
        true
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/path".into()]
    }

    #[instrument(skip(self, args), fields(tool.name = "Edit", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        Self::edit(&inv, args, CommitIdentity::Observed).await
    }
}

impl EditHandler {
    #[cfg(all(test, unix))]
    async fn invoke_with_identity_mismatch(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
    ) -> Result<String, ToolError> {
        Self::edit(&inv, args, CommitIdentity::Mismatch).await
    }

    async fn edit(
        inv: &ToolInvocation<'_>,
        args: Value,
        identity: CommitIdentity,
    ) -> Result<String, ToolError> {
        let EditArgs {
            path,
            old_string,
            new_string,
        } = serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
            name: "Edit".to_string(),
            message: e.to_string(),
        })?;

        let target = mutate_file(inv, path, Mutation::Edit, identity, move |file, target| {
            let file = file.expect("Edit opens the original before transforming it");
            let original = read_for_edit(file, target)?;

            let occurrences = original.matches(&old_string).count();
            if occurrences == 0 {
                return Err(ToolError::Recoverable {
                    name: "Edit".to_string(),
                    kind: RecoverableKind::NoMatch,
                    message: format!("old_string not found in {}", target.display()),
                });
            }
            if occurrences > 1 {
                return Err(ToolError::Recoverable {
                    name: "Edit".to_string(),
                    kind: RecoverableKind::NoMatch,
                    message: format!(
                        "old_string is not unique in {}: found {occurrences} occurrences",
                        target.display(),
                    ),
                });
            }

            Ok(original.replacen(&old_string, &new_string, 1).into_bytes())
        })
        .await?;

        let target_name = target.display();
        debug!(file.path = %target_name, tool.call_id = %inv.call_id, "edited file");
        Ok(format!("Edited {target_name} (replaced 1 occurrence)"))
    }
}

/// Bound the read even if the opened file grows during the edit.
fn read_for_edit(mut file: std::fs::File, path: &Path) -> Result<String, ToolError> {
    let io_failure = |e: std::io::Error| ToolError::from_io("Edit", &path.display().to_string(), e);
    let too_large = |len: u64| ToolError::Recoverable {
        name: "Edit".to_string(),
        kind: RecoverableKind::InvalidData,
        message: format!(
            "{} is {len} bytes; Edit refuses files over {MAX_FILE_BYTES} bytes",
            path.display(),
        ),
    };
    let len = file.metadata().map_err(io_failure)?.len();
    if len > MAX_FILE_BYTES {
        return Err(too_large(len));
    }
    let mut content = String::new();
    file.by_ref()
        .take(MAX_FILE_BYTES + 1)
        .read_to_string(&mut content)
        .map_err(io_failure)?;
    let read = content.len() as u64;
    if read > MAX_FILE_BYTES {
        return Err(too_large(read));
    }
    Ok(content)
}

#[cfg(test)]
mod tests;
