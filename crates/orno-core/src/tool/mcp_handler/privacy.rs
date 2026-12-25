//! Privacy protection for MCP tool replies, compact JSON edits, and protocol errors.

use serde_json::Value;

use crate::error::{McpError, ToolError};
use crate::mcp::{McpToolCallResult, McpToolReply, append_structured, protocol_error};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::privacy::mcp_json::{
    apply_compact_edits, check_rendered_json, json_documents, verify_rendered_json,
};
use crate::util::json_scan::{matches_structured_copy, same_json_shape};
use crate::util::render_error_chain;

use super::McpToolHandler;

impl McpToolHandler {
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
            tracing::event!(
                target: "orno_core::tool::mcp_handler",
                tracing::Level::WARN,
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

    pub(super) fn protect_reply(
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

    pub(super) fn protect_error(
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
            tracing::debug!(
                target: "orno_core::tool::mcp_handler",
                error = %self.excerpt(&diagnostic),
                "MCP protocol error details"
            );
            "MCP protocol error".into()
        } else {
            diagnostic
        };
        *source = Box::new(std::io::Error::other(reason));
        Ok(Some(metadata_only))
    }
}
