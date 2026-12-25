//! `McpToolHandler` — bridges the `ToolHandler` seam to a live MCP server.
//! One instance per (server, tool) pair; plugged into the executor's
//! dispatch table at run start by `orno run`.
//!
//! The effect class is the one the pipeline declares for the server (default
//! `MutationsAndNetwork`): orno cannot inspect an MCP server's internals.

mod privacy;

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;
use tracing::instrument;

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{McpError, RecoverableKind, ToolError};
use crate::events::redactor::Keep;
use crate::events::{Event, EventSink, Redactor};
use crate::mcp::{McpClient, flatten_reply};

/// Static metadata for one MCP tool. Grouped so `McpToolHandler::new` stays
/// under the project's four-parameter threshold (clippy.toml §too-many-arguments).
pub struct McpToolHandlerConfig {
    /// Tool name as the LLM sees it: `mcp.<server>.<tool>`. Built by the
    /// caller with `format!("mcp.{server}.{tool}")`.
    pub tool_name: String,
    /// MCP server name — the key in `Pipeline.mcp_servers`. Echoed verbatim
    /// in `McpToolCallSent / Completed` events for correlation.
    pub server: String,
    /// MCP tool name exactly as advertised by the server's `tools/list`.
    pub tool: String,
    /// Tool description from `tools/list`, shown to the model.
    pub description: String,
    /// JSON Schema received from the server's `tools/list` response.
    pub schema: Value,
    /// How many bytes of input/output JSON to include in excerpt events.
    /// Shared from the runner's `max_output_bytes` cap.
    pub body_excerpt_max_bytes: usize,
    /// Scrubs secrets from the excerpts before they reach the event stream.
    pub redactor: Arc<Redactor>,
    /// The effect the pipeline declares for the owning server; the loop gates
    /// each call on it.
    pub effect: ToolEffect,
}

/// One handler per `(mcp_server_name, tool_name)` pair. Constructed by
/// `orno run` after each MCP server returns its `tools/list`. The `client`
/// is shared across all tools from the same server (wrapped in `Arc`) so
/// only one TCP/stdio connection exists per server per run.
pub struct McpToolHandler {
    config: McpToolHandlerConfig,
    /// Shared client for the owning MCP server. `call_tool` takes `&self`
    /// so sharing via `Arc` is sound.
    client: Arc<dyn McpClient>,
    sink: Arc<dyn EventSink>,
}

impl std::fmt::Debug for McpToolHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpToolHandler")
            .field("tool_name", &self.config.tool_name)
            .field("server", &self.config.server)
            .field("tool", &self.config.tool)
            .finish_non_exhaustive()
    }
}

impl McpToolHandler {
    fn excerpt(&self, text: &str) -> String {
        self.config
            .redactor
            .redact_bounded(text, self.config.body_excerpt_max_bytes, Keep::Head)
    }

    async fn record_completion(&self, inv: &ToolInvocation<'_>, ok: bool, text: &str) {
        self.sink
            .record(Event::McpToolCallCompleted {
                run_id: inv.run_id.to_string(),
                node_id: inv.node_id.to_string(),
                server: self.config.server.clone(),
                tool: self.config.tool.clone(),
                call_id: inv.call_id.to_string(),
                ok,
                output_excerpt: self.excerpt(text),
            })
            .await;
    }

    /// Bind one MCP tool to the shared `client`; calls emit events on `sink`.
    #[must_use]
    pub fn new(
        config: McpToolHandlerConfig,
        client: Arc<dyn McpClient>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        Self {
            config,
            client,
            sink,
        }
    }

    /// `after_secs == 0` means the run deadline stopped the call before it was sent.
    fn timed_out(&self, after_secs: u64) -> ToolError {
        let message = if after_secs == 0 {
            "MCP tool call was not sent: the run's time budget ran out".to_string()
        } else {
            format!(
                "MCP tool call timed out after {after_secs}s; the server was sent a cancel, \
                 but the call may have partly run, so check its effects before retrying"
            )
        };
        ToolError::Recoverable {
            name: self.config.tool_name.clone(),
            kind: RecoverableKind::Timeout,
            message,
        }
    }
}

#[async_trait]
impl ToolHandler for McpToolHandler {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    fn description(&self) -> &str {
        &self.config.description
    }

    fn schema(&self) -> Value {
        self.config.schema.clone()
    }

    fn effect(&self) -> ToolEffect {
        self.config.effect
    }

    fn protect_target_paths(&self) -> bool {
        true
    }

    fn structured_output(&self) -> bool {
        true
    }

    fn validate_protected_arguments(&self) -> bool {
        true
    }

    #[instrument(
        skip(self, args),
        fields(
            mcp.server = %self.config.server,
            mcp.tool = %self.config.tool,
            tool.call_id = %inv.call_id
        )
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        // The loop has already checked and transformed the dispatched arguments.
        if !self.client.has_time_left().await {
            tracing::warn!(sent = false, "MCP tool call not sent: run deadline passed");
            return Err(self.timed_out(0));
        }

        let input_excerpt = self.excerpt(&serde_json::to_string(&args).unwrap_or_default());

        self.sink
            .record(Event::McpToolCallSent {
                run_id: inv.run_id.to_string(),
                node_id: inv.node_id.to_string(),
                server: self.config.server.clone(),
                tool: self.config.tool.clone(),
                call_id: inv.call_id.to_string(),
                input_excerpt,
            })
            .await;

        let pii = inv.middleware.filter(|middleware| middleware.pii.is_some());
        let result = if let Some(middleware) = pii {
            self.client
                .call_tool_with_content(&self.config.tool, args)
                .await
                .map(|reply| self.protect_reply(reply, middleware))
        } else {
            self.client
                .call_tool_with_content(&self.config.tool, args)
                .await
                .map(|reply| Ok(flatten_reply(reply)))
        };

        match result {
            Ok(Err(error)) => {
                self.record_completion(&inv, false, "").await;
                Err(error)
            },
            Ok(Ok(result)) => {
                self.record_completion(&inv, result.ok, &result.content)
                    .await;
                if result.ok {
                    Ok(result.content)
                } else {
                    Err(ToolError::Recoverable {
                        name: self.config.tool_name.clone(),
                        kind: RecoverableKind::ToolReported,
                        message: result.content,
                    })
                }
            },
            Err(McpError::CallTimedOut { after_secs, .. }) => {
                tracing::warn!(
                    timeout_secs = after_secs,
                    sent = after_secs > 0,
                    "MCP tool call timed out"
                );
                let error = self.timed_out(after_secs);
                if let ToolError::Recoverable { message, .. } = &error {
                    self.record_completion(&inv, false, message).await;
                }
                Err(error)
            },
            Err(mut error) => {
                let reason = if let Some(middleware) = pii {
                    match self.protect_error(&mut error, middleware) {
                        Ok(reason) => reason,
                        Err(refusal) => {
                            self.record_completion(&inv, false, "").await;
                            return Err(refusal);
                        },
                    }
                } else {
                    error.to_string()
                };
                self.record_completion(&inv, false, &reason).await;
                Err(ToolError::Invocation {
                    name: self.config.tool_name.clone(),
                    source: Box::new(error),
                })
            },
        }
    }
}

#[cfg(test)]
mod tests;
