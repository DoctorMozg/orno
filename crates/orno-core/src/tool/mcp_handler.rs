//! `McpToolHandler` — bridges the `ToolHandler` seam to a live MCP server.
//! One instance per (server, tool) pair; plugged into the executor's
//! dispatch table at run start by `orno run`.
//!
//! The effect class is the one the pipeline declares for the server (default
//! `MutationsAndNetwork`): orno cannot inspect an MCP server's internals.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;
use tracing::instrument;

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{McpError, RecoverableKind, ToolError};
use crate::events::redactor::Keep;
use crate::events::{Event, EventSink, Redactor};
use crate::mcp::{
    McpClient, McpToolCallResult, McpToolReply, append_structured, flatten_reply, protocol_error,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::privacy::mcp_json::{
    apply_compact_edits, check_rendered_json, json_documents, verify_rendered_json,
};
use crate::util::json_scan::{matches_structured_copy, same_json_shape};
use crate::util::render_error_chain;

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

    fn protect_payload(
        &self,
        payload: Payload<'_>,
        middleware: &ResolvedMiddleware,
    ) -> Result<(), ToolError> {
        let decision = privacy::apply(
            payload,
            Boundary::Content,
            middleware,
            Some(&self.config.redactor),
        );
        if let Disposition::Blocked(reason) = decision.disposition {
            tracing::warn!(
                privacy.reason = ?reason,
                privacy.rule_count = decision.rules.len(),
                "MCP payload blocked by privacy policy"
            );
            return Err(ToolError::PrivacyBlocked { decision });
        }
        Ok(())
    }

    fn protect_document(
        &self,
        original: &Value,
        mut value: Value,
        middleware: &ResolvedMiddleware,
    ) -> Result<Value, ToolError> {
        if !same_json_shape(original, &value) {
            return Err(self.malformed_payload(middleware));
        }
        if *original != value {
            // A text edit must not hide a block decision on the original fields.
            self.protect_payload(Payload::Json(&mut original.clone()), middleware)?;
        }
        self.protect_payload(Payload::Json(&mut value), middleware)?;
        Ok(value)
    }

    fn malformed_payload(&self, middleware: &ResolvedMiddleware) -> ToolError {
        self.protect_payload(Payload::Malformed, middleware)
            .expect_err("MCP reply protection requires an active policy")
    }

    fn protect_reply(
        &self,
        mut reply: McpToolReply,
        middleware: &ResolvedMiddleware,
    ) -> Result<McpToolCallResult, ToolError> {
        let original_structured = reply.structured_content.clone();
        if let Some(value) = &mut reply.structured_content {
            self.protect_payload(Payload::Json(value), middleware)?;
        }

        // Evaluate wire layout before compact serialization erases boundaries
        // that a text recognizer can depend on.
        let original = reply.text_blocks.join("\n");
        let mut content = original.clone();
        self.protect_payload(Payload::Text(&mut content), middleware)?;
        let documents =
            json_documents(&original).map_err(|decision| ToolError::PrivacyBlocked { decision })?;
        let protected_documents =
            json_documents(&content).map_err(|decision| ToolError::PrivacyBlocked { decision })?;
        if documents.len() != protected_documents.len() {
            return Err(self.malformed_payload(middleware));
        }
        let mut has_structured_copy = false;
        let mut canonical = content.clone();
        for (before, protected) in documents.iter().zip(protected_documents).rev() {
            let value =
                self.protect_document(&before.value, protected.value.clone(), middleware)?;
            has_structured_copy |= original_structured.as_ref().is_some_and(|structured| {
                matches_structured_copy(&original[before.range.clone()], structured)
            });
            if before.value.is_number() {
                // A finite number can round during Value decoding. Preserve
                // the checked text token instead of serializing that Value.
                if value != before.value
                    || original[before.range.clone()] != content[protected.range]
                {
                    return Err(self.malformed_payload(middleware));
                }
                continue;
            }
            let serialized = value.to_string();
            canonical.replace_range(protected.range.clone(), &serialized);
            if value != protected.value {
                content.replace_range(protected.range, &serialized);
            }
        }
        if let Some(value) = reply.structured_content
            && !has_structured_copy
        {
            let serialized = value.to_string();
            let has_text = !reply.text_blocks.is_empty();
            append_structured(&mut content, &serialized, has_text);
            append_structured(&mut canonical, &serialized, has_text);
        }

        if canonical != content {
            self.protect_compact_reply(&mut content, &canonical, middleware)?;
        }

        // A recognizer may first match after serialization or across
        // rendered parts. Verify any edit against the same JSON boundaries.
        let rendered = content.clone();
        self.protect_payload(Payload::Text(&mut content), middleware)?;
        check_rendered_json(
            &rendered,
            &content,
            middleware.pii.as_ref(),
            &self.config.redactor,
        )
        .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
        Ok(McpToolCallResult {
            ok: reply.ok,
            content,
        })
    }

    fn protect_compact_reply(
        &self,
        content: &mut String,
        canonical: &str,
        middleware: &ResolvedMiddleware,
    ) -> Result<(), ToolError> {
        // Text rules can match only after downstream serialization.
        let mut checked = canonical.to_owned();
        self.protect_payload(Payload::Text(&mut checked), middleware)?;
        if checked != canonical {
            check_rendered_json(
                canonical,
                &checked,
                middleware.pii.as_ref(),
                &self.config.redactor,
            )
            .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
            let patched = apply_compact_edits(content, canonical, &checked)
                .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
            // Only the mapper may retain source layout in a rewritten document.
            verify_rendered_json(
                content,
                &patched,
                middleware.pii.as_ref(),
                &self.config.redactor,
                false,
            )
            .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
            *content = patched;
        }
        Ok(())
    }

    fn protect_error(
        &self,
        error: &mut McpError,
        middleware: &ResolvedMiddleware,
    ) -> Result<String, ToolError> {
        let protect = |text: &mut String| {
            if self
                .protect_payload(Payload::Text(text), middleware)
                .is_err()
            {
                text.clear();
            }
        };
        let protect_source = |source: &mut Box<dyn std::error::Error + Send + Sync>| {
            // The original transport error can expose its payload through Debug and source().
            let mut diagnostic = render_error_chain(source.as_ref());
            protect(&mut diagnostic);
            *source = Box::new(std::io::Error::other(diagnostic));
        };
        let mut metadata_only = false;
        match error {
            McpError::SpawnFailed { server, source }
            | McpError::HandshakeFailed { server, source } => {
                protect(server);
                protect_source(source);
            },
            McpError::CallFailed {
                server,
                tool,
                source,
            } => {
                protect(server);
                protect(tool);
                if let Some(protocol_metadata_only) =
                    self.protect_protocol_source(source, middleware)?
                {
                    metadata_only = protocol_metadata_only;
                } else {
                    protect_source(source);
                }
            },
            McpError::CallTimedOut { server, tool, .. } => {
                protect(server);
                protect(tool);
            },
        }
        Ok(if metadata_only {
            error.to_string()
        } else {
            render_error_chain(error)
        })
    }

    fn protect_protocol_source(
        &self,
        source: &mut Box<dyn std::error::Error + Send + Sync>,
        middleware: &ResolvedMiddleware,
    ) -> Result<Option<bool>, ToolError> {
        let Some(rejection) = protocol_error(source.as_ref()) else {
            return Ok(None);
        };
        let metadata_only = rejection.data.is_some();
        let reply = McpToolReply {
            ok: false,
            text_blocks: vec![format!(
                "Mcp error: {}: {}",
                rejection.code, rejection.message
            )],
            structured_content: rejection.data.cloned(),
        };
        let diagnostic = self.protect_reply(reply, middleware)?.content;
        let reason = if metadata_only {
            // Keep structured protocol data on the diagnostic surface.
            tracing::debug!(error = %self.excerpt(&diagnostic), "MCP protocol error details");
            "MCP protocol error".into()
        } else {
            diagnostic
        };
        *source = Box::new(std::io::Error::other(reason));
        Ok(Some(metadata_only))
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
}

impl McpToolHandler {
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
