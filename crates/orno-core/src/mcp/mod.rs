//! MCP client seam.
//!
//! Callers speak to [`McpClient`], never to `rmcp` directly. The concrete
//! implementation (`RmcpClient`, behind the `mcp` feature) wraps `rmcp` and
//! maps its errors into [`McpError`]. No `rmcp` types reach orno-core's
//! public surface.
//!
//! The trait surface is intentionally minimal: `initialize` collapses
//! spawn + handshake + `tools/list`; `call_tool` handles invocation;
//! `shutdown` terminates cleanly. Lifecycle events are emitted by the
//! run orchestration in `orno-cli/src/commands/run/mod.rs`, NOT inside the
//! client — the client's job is protocol, not observability.

#[cfg(feature = "mcp-auth")]
mod oauth;
#[cfg(feature = "mcp")]
pub mod rmcp_client;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(feature = "mcp")]
pub use rmcp_client::RmcpClient;

use crate::error::McpError;

/// A zero limit passed to an [`RmcpClient`] timeout setter. Zero is not a
/// usable limit; pass `None` to switch that timeout off.
#[cfg(feature = "mcp")]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("`{setting}` cannot be zero; pass `None` to switch it off")]
#[non_exhaustive]
pub struct InvalidMcpTimeout {
    /// The rejected setting: `call_timeout` or `startup_timeout`.
    pub setting: &'static str,
}

/// A tool advertised by an MCP server's `tools/list` response.
///
/// Orno-owned DTO — `rmcp::model::Tool` stays behind the trait boundary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpTool {
    /// Tool name as advertised by the server (used verbatim in `tools/call`).
    pub name: String,
    /// Human-readable description forwarded to the LLM in tool schemas.
    pub description: String,
    /// JSON Schema for the tool's arguments, as returned by `tools/list`.
    pub schema: Value,
}

/// Result of a `tools/call` invocation.
///
/// `ok: false` carries a protocol-level error string (tool returned an error
/// payload); transport-level failures surface as [`McpError`] from the call
/// itself. This mirrors [`crate::events::Event::NodeFinished`]'s `ok` field —
/// protocol errors are data, transport errors are failures.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpToolCallResult {
    /// `false` when the server returned `isError: true`.
    pub ok: bool,
    /// Tool content serialized as a string. Multiple text blocks from the
    /// server are concatenated with a newline separator.
    pub content: String,
}

/// A tool reply before its content is combined for display or model history.
pub struct McpToolReply {
    /// `false` when the server returned `isError: true`.
    pub ok: bool,
    /// Text from each content block in order, including omission markers.
    pub text_blocks: Vec<String>,
    /// The server's optional `structuredContent` value.
    pub structured_content: Option<Value>,
}

/// A protocol rejection projected from a transport error without rendering it.
pub(crate) struct McpProtocolError<'a> {
    pub code: i32,
    pub message: &'a str,
    pub data: Option<&'a Value>,
}

#[cfg(feature = "mcp")]
pub(crate) use rmcp_client::protocol_error;

// Without rmcp no transport error can carry an MCP protocol rejection.
#[cfg(not(feature = "mcp"))]
pub(crate) fn protocol_error<'a>(
    _source: &'a (dyn std::error::Error + 'static),
) -> Option<McpProtocolError<'a>> {
    None
}

/// Protocol client seam. Dispatched as `Arc<dyn McpClient>` for tool
/// invocations (`call_tool` takes `&self`) and as `Box<dyn McpClient>` for
/// lifecycle management (`initialize`/`shutdown` take `&mut self`).
///
/// Exactly one concrete implementation exists in v0.1: `RmcpClient`, which
/// wraps the `rmcp` crate. Swapping to a hand-rolled client requires touching
/// only `rmcp_client.rs`.
#[async_trait]
pub trait McpClient: Send + Sync + std::fmt::Debug {
    /// Server identifier this client was constructed against. Used by
    /// lifecycle event emission so the caller does not carry two aligned
    /// strings.
    fn server_name(&self) -> &str;

    /// Spawn the server (stdio: `Command`; http: establish connection),
    /// perform the MCP `initialize` handshake, call `tools/list`, and return
    /// the cached tool list. Called once per run before any `call_tool`
    /// dispatch; a repeat call on a connected client returns the cached list.
    async fn initialize(&mut self) -> Result<Vec<McpTool>, McpError>;

    /// Invoke `tools/call` for the named tool. `args` is a JSON object
    /// matching the tool's advertised schema. Transport failures surface as
    /// [`McpError`]; protocol-level tool errors (server returned
    /// `isError: true`) surface as [`McpToolCallResult`]`{ ok: false, .. }`.
    /// A call that outlives its limit is [`McpError::CallTimedOut`], which the
    /// tool handler turns into model feedback rather than a terminal error.
    async fn call_tool(&self, tool: &str, args: Value) -> Result<McpToolCallResult, McpError>;

    /// Whether a call starting now would still be sent; `false` once the run
    /// deadline has passed, so callers can skip recording a send that never happens.
    async fn has_time_left(&self) -> bool {
        true
    }

    /// Invoke `tools/call` while retaining content boundaries for privacy checks.
    /// Clients implementing only `call_tool` supply their flattened text as one block.
    async fn call_tool_with_content(
        &self,
        tool: &str,
        args: Value,
    ) -> Result<McpToolReply, McpError> {
        let result = self.call_tool(tool, args).await?;
        Ok(McpToolReply {
            ok: result.ok,
            text_blocks: vec![result.content],
            structured_content: None,
        })
    }

    /// Cancel the rmcp session (closing the transport) within a bounded
    /// timeout. For stdio, a child that outlives the timeout is left to
    /// rmcp's drop-time kill. Idempotent — safe to call twice on a clean run.
    async fn shutdown(&mut self) -> Result<(), McpError>;
}
