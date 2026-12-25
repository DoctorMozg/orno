//! Connector seam separating MCP session orchestration from `rmcp` transport construction.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::time::Instant;

use crate::error::McpError;
use crate::mcp::{McpClient, McpTool, RmcpClient};
use crate::pipeline::{McpServerConfig, PipelineSpec};

use super::{McpSessionConfig, run_deadline_error};

pub(super) type DiscoveredServer = (Arc<dyn McpClient>, Vec<McpTool>);

/// Inputs for connecting and initializing one configured MCP server.
pub(super) struct ConnectRequest<'a> {
    pub(super) spec: &'a PipelineSpec,
    pub(super) config: &'a McpSessionConfig,
    pub(super) server: &'a str,
    pub(super) cfg: &'a McpServerConfig,
    pub(super) deadline: Instant,
}

/// Builds and initializes an [`McpClient`] for one configured MCP server.
#[async_trait]
pub(super) trait McpConnector: Send + Sync {
    async fn connect(&self, req: ConnectRequest<'_>) -> Result<DiscoveredServer, McpError>;
}

/// Default production connector backed by [`RmcpClient`].
pub(super) struct RmcpConnector;

#[async_trait]
impl McpConnector for RmcpConnector {
    async fn connect(&self, req: ConnectRequest<'_>) -> Result<DiscoveredServer, McpError> {
        let defaults = req.spec.mcp_defaults.as_ref();
        let client = match req.cfg {
            McpServerConfig::Stdio(cfg) => {
                RmcpClient::new_stdio(req.server.to_owned(), cfg, defaults)?
                    .with_stderr_policy(Arc::clone(&req.config.redactor), req.config.metadata_only)
            },
            McpServerConfig::Http(cfg) => {
                RmcpClient::new_http(req.server.to_owned(), cfg, defaults)?
                    .with_redactor(Arc::clone(&req.config.redactor))
            },
        };
        let client = Arc::new(
            client
                .with_run_deadline(req.deadline.into_std())
                .with_metadata_only_tracing(req.config.metadata_only),
        );
        if Instant::now() >= req.deadline {
            return Err(run_deadline_error(req.server, req.spec.budget.timeout_secs));
        }
        let tools = client.initialize().await?;
        Ok((client, tools))
    }
}
