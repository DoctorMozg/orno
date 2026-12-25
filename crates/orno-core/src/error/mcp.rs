//! MCP client and `OAuth` handshake errors.

use thiserror::Error;

/// Errors surfaced from [`crate::mcp::McpClient`] implementations.
/// One variant per discernible cause so downstream consumers can branch
/// without regex-matching the chain. No `rmcp` types appear here —
/// `RmcpClient` maps them at the trait boundary.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum McpError {
    #[error("failed to spawn MCP server `{server}`")]
    SpawnFailed {
        server: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("MCP handshake failed with server `{server}`")]
    HandshakeFailed {
        server: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("MCP server `{server}` tool call `{tool}` failed")]
    CallFailed {
        server: String,
        tool: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A `tools/call` ran past its limit (call timeout cut to the run's remaining wall clock).
    /// `after_secs: 0` means the run deadline had passed and nothing was sent.
    #[error("MCP server `{server}` tool `{tool}` {}", call_timed_out_reason(*.after_secs))]
    CallTimedOut {
        server: String,
        tool: String,
        after_secs: u64,
    },
}

fn call_timed_out_reason(after_secs: u64) -> String {
    if after_secs == 0 {
        "was not called: the run's time budget ran out".to_string()
    } else {
        format!("timed out after {after_secs}s")
    }
}

/// The `HandshakeFailed` source when an MCP server's startup (spawn or
/// connect, then `tools/list`) ran past its limit; `limit` names the setting.
#[derive(Debug, Error)]
#[error("MCP server `{server}` did not start within {limit_secs}s (`{limit}`)")]
pub struct McpStartupTimeout {
    pub server: String,
    pub limit_secs: u64,
    pub limit: &'static str,
}

/// The `HandshakeFailed` source when `OAuth` setup for an http MCP server
/// failed. `detail` never carries the client secret or private key.
#[derive(Debug, Error)]
#[error("OAuth {phase} failed: {detail}")]
pub struct McpAuthFailure {
    /// `discovery` or `token exchange`.
    pub phase: &'static str,
    pub detail: String,
}
