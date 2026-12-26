//! `Write` tool — write a file. Requires `allow_mutations`.

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{CommitIdentity, Mutation, mutate_file};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct WriteArgs {
    #[schemars(description = "File path to write.")]
    path: String,
    #[schemars(description = "Content to write.")]
    content: String,
}

#[derive(Debug, Default, Clone)]
pub struct WriteHandler;

#[async_trait]
impl ToolHandler for WriteHandler {
    fn name(&self) -> &str {
        "Write"
    }
    fn description(&self) -> &str {
        "Write content to a file at the given path, overwriting if it exists."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(WriteArgs)).expect("static schema")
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

    #[instrument(skip(self, args), fields(tool.name = "Write", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        Self::write(&inv, args, CommitIdentity::Observed).await
    }
}

impl WriteHandler {
    #[cfg(all(test, unix))]
    async fn invoke_with_identity_mismatch(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
    ) -> Result<String, ToolError> {
        Self::write(&inv, args, CommitIdentity::Mismatch).await
    }

    async fn write(
        inv: &ToolInvocation<'_>,
        args: Value,
        identity: CommitIdentity,
    ) -> Result<String, ToolError> {
        let WriteArgs { path, content } =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
                name: "Write".to_string(),
                message: e.to_string(),
            })?;

        let bytes = content.len();
        let target = mutate_file(inv, path, Mutation::Write, identity, move |_, _| {
            Ok(content.into_bytes())
        })
        .await?;
        let target_name = target.display();
        debug!(file.path = %target_name, file.bytes = bytes, call_id = %inv.call_id, "wrote file");
        Ok(format!("Wrote {bytes} bytes to {target_name}"))
    }
}

#[cfg(test)]
mod tests;
