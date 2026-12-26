//! MCP server startup dispatch, handshake completion, and tool listing.

use std::sync::PoisonError;

use rmcp::ServiceExt as _;
use rmcp::service::{RoleClient, RunningService};
use serde_json::Value;

use crate::error::McpError;

use super::super::McpTool;
use super::config::Config;
use super::http::connect_http_client;
use super::oauth::{OauthGuard, OauthHistoryLease};
use super::process::{ServerProcess, spawn_stdio_client};

/// A connected server: its service, and what keeps it alive.
pub(super) struct Started {
    pub(super) service: RunningService<RoleClient, ()>,
    pub(super) process: Option<ServerProcess>,
    pub(super) oauth_history: OauthHistoryLease,
    pub(super) tools: Vec<McpTool>,
}

impl Started {
    /// A handshake-complete server whose tools are not listed yet.
    pub(super) fn new(
        service: RunningService<RoleClient, ()>,
        process: Option<ServerProcess>,
    ) -> Self {
        Self {
            service,
            process,
            oauth_history: OauthHistoryLease::none(),
            tools: Vec::new(),
        }
    }

    async fn list_tools(&mut self, server_name: &str, oauth: &OauthGuard) -> Result<(), McpError> {
        let tools: Vec<McpTool> = self
            .service
            .peer()
            .list_all_tools()
            .await
            .map_err(|e| {
                oauth.protect_failure(McpError::HandshakeFailed {
                    server: server_name.to_string(),
                    source: Box::new(e),
                })
            })?
            .into_iter()
            .map(|tool| McpTool {
                name: tool.name.to_string(),
                description: tool.description.as_deref().unwrap_or("").to_string(),
                schema: Value::Object((*tool.input_schema).clone()),
            })
            .collect();
        self.tools = oauth.protect_tools(tools, server_name)?;
        Ok(())
    }
}

/// Spawn or connect, complete the handshake and list the tools. Unbounded:
/// the caller times the whole startup.
pub(super) async fn start_server(
    server_name: &str,
    config: &Config,
    oauth: &mut OauthGuard,
) -> Result<Started, McpError> {
    let mut started = match config {
        Config::Stdio(stdio) => {
            let (service, process) = spawn_stdio_client(server_name, stdio).await?;
            Started::new(service, Some(process))
        },
        Config::Http(http) => connect_http_client(server_name, http, oauth).await?,
        Config::Pipes(pipes) => {
            let pipes = pipes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .ok_or_else(|| McpError::SpawnFailed {
                    server: server_name.to_string(),
                    source: Box::new(std::io::Error::other(
                        "the host pipes were already used by an earlier initialize",
                    )),
                })?;
            tracing::debug!(
                target: "orno_core::mcp::rmcp_client",
                "connecting to a host-spawned mcp server over its pipes"
            );
            let service =
                ().serve((pipes.reader, pipes.writer)).await.map_err(|e| {
                    McpError::HandshakeFailed {
                        server: server_name.to_string(),
                        source: Box::new(e),
                    }
                })?;
            Started::new(service, None)
        },
    };
    started.list_tools(server_name, oauth).await?;
    Ok(started)
}
