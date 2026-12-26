//! `OAuth` credential redaction across MCP tool listings, tool replies, and failures.

use crate::error::McpError;
use crate::events::Redactor;
use crate::events::redactor::Keep;
use crate::middleware::privacy::Boundary;
use crate::util::render_error_chain;

use super::super::super::{McpTool, McpToolReply};
use super::auth_failure;

const MAX_AUTH_DIAGNOSTIC_BYTES: usize = 512;

pub(super) fn auth_diagnostic(redactor: &Redactor, text: &str) -> String {
    redactor.redact_bounded(text, MAX_AUTH_DIAGNOSTIC_BYTES, Keep::Head)
}

pub(in crate::mcp::rmcp_client) fn protect_tools(
    mut tools: Vec<McpTool>,
    server: &str,
    redactor: &Redactor,
) -> Result<Vec<McpTool>, McpError> {
    let matcher = redactor.oauth_matcher();
    let snapshot = matcher.snapshot();
    for tool in &mut tools {
        if snapshot.has_read_match(&tool.name) {
            return Err(McpError::HandshakeFailed {
                server: server.to_string(),
                source: Box::new(auth_failure(
                    "tool listing",
                    "MCP tool name contains an OAuth credential",
                )),
            });
        }
        if let std::borrow::Cow::Owned(clean) = snapshot.redact_read_output(&tool.description) {
            tool.description = clean;
        }
        snapshot.protect_json(&mut tool.schema, Boundary::Content);
    }
    Ok(tools)
}

pub(in crate::mcp::rmcp_client) fn protect_reply(
    mut reply: McpToolReply,
    redactor: &Redactor,
) -> McpToolReply {
    let matcher = redactor.oauth_matcher();
    let snapshot = matcher.snapshot();
    for block in &mut reply.text_blocks {
        if let std::borrow::Cow::Owned(clean) = snapshot.redact_read_output(block) {
            *block = clean;
        }
    }
    if let Some(value) = &mut reply.structured_content {
        snapshot.protect_json(value, Boundary::Content);
    }
    reply
}

pub(in crate::mcp::rmcp_client) fn protect_failure(
    mut error: McpError,
    redactor: &Redactor,
) -> McpError {
    let (McpError::CallFailed { source, .. } | McpError::HandshakeFailed { source, .. }) =
        &mut error
    else {
        return error;
    };
    if let Some(rmcp::ServiceError::McpError(protocol)) =
        source.downcast_mut::<rmcp::ServiceError>()
    {
        if let std::borrow::Cow::Owned(clean) = redactor.redact(&protocol.message) {
            protocol.message = clean.into();
        }
        if let Some(data) = &mut protocol.data {
            redactor.redact_json(data);
        }
        return error;
    }
    let detail = render_error_chain(source.as_ref());
    let clean = auth_diagnostic(redactor, &detail);
    if clean != detail
        || matches!(
            redactor.redact(&format!("{source:?}")),
            std::borrow::Cow::Owned(_)
        )
    {
        *source = Box::new(std::io::Error::other(clean));
    }
    error
}
