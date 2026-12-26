//! No-op `OAuth` guard stubs used when the `mcp-auth` feature is disabled.

#![expect(
    clippy::unused_self,
    reason = "no-op stubs mirror the method signatures of the `mcp-auth` guard types"
)]

use std::future::Future;

use crate::error::McpError;

use super::super::{McpTool, McpToolReply};

/// Placeholder renewal guard when `mcp-auth` is disabled.
pub(super) struct OauthGuard;

/// Placeholder per-call `OAuth` redaction guard when `mcp-auth` is disabled.
pub(super) struct OauthCallGuard;

/// Placeholder history-protection lease when `mcp-auth` is disabled.
pub(super) struct OauthHistoryLease;

impl OauthHistoryLease {
    pub(super) fn none() -> Self {
        Self
    }
}

impl OauthGuard {
    pub(super) fn none() -> Self {
        Self
    }

    pub(super) fn call_guard(&self) -> OauthCallGuard {
        OauthCallGuard
    }

    pub(super) fn protect_failure(&self, error: McpError) -> McpError {
        error
    }

    pub(super) fn protect_tools(
        &self,
        tools: Vec<McpTool>,
        _server: &str,
    ) -> Result<Vec<McpTool>, McpError> {
        Ok(tools)
    }

    pub(super) fn stop(&mut self) -> impl Future<Output = ()> + '_ {
        std::future::ready(())
    }

    pub(super) fn stop_protecting_history(
        &mut self,
    ) -> impl Future<Output = OauthHistoryLease> + '_ {
        std::future::ready(OauthHistoryLease)
    }
}

impl OauthCallGuard {
    pub(super) fn protect_failure(&self, error: McpError) -> McpError {
        error
    }

    pub(super) fn protect_reply(&self, reply: McpToolReply) -> McpToolReply {
        reply
    }
}
