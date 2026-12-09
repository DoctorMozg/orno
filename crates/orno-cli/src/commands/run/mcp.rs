//! MCP server lifecycle for a run: spawn and handshake, wrap each advertised
//! tool in a handler, and drain the servers at the end.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;

use orno_core::events::{Event, EventSink, ORNO_VERSION, Redactor, RunFailure, RunUsage};
use orno_core::mcp::{McpClient, McpTool, McpToolCallResult, McpToolReply, RmcpClient};
use orno_core::pipeline::{McpServerConfig, PipelineSpec};
use orno_core::tool::{McpToolHandler, McpToolHandlerConfig, ToolHandler};
use orno_core::{McpError, McpStartupTimeout};
use serde_json::Value;
use tokio::time::Instant;

/// All state produced by [`spawn_mcp_servers`]: live clients (drained
/// in declaration order at run end), per-tool handlers added to the
/// agent surface, and the per-server tool-name map used to expand
/// `mcp.<server>.*` wildcards.
pub(super) type McpSpawn = (
    Vec<Arc<SharedMcpClient>>,
    Vec<Arc<dyn ToolHandler>>,
    BTreeMap<String, Vec<String>>,
);

/// Maximum time spent draining MCP servers at run end, after a normal
/// finish or a shutdown signal. Bounded so a hung MCP child cannot
/// indefinitely delay exit; a hung server's process group gets `SIGKILL`
/// when the client drops.
const MCP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Mutex-guarded wrapper that lets the orchestrator hold a single MCP
/// client behind `Arc<dyn McpClient>` for `McpToolHandler` dispatch while
/// still calling `initialize()` / `shutdown()` via the mutex.
pub(super) struct SharedMcpClient {
    server: String,
    metadata_only: bool,
    inner: tokio::sync::Mutex<Box<dyn McpClient>>,
}

impl fmt::Debug for SharedMcpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedMcpClient")
            .field("server", &self.server)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl McpClient for SharedMcpClient {
    fn server_name(&self) -> &str {
        &self.server
    }
    async fn initialize(&mut self) -> Result<Vec<McpTool>, McpError> {
        self.inner.lock().await.initialize().await
    }
    async fn call_tool(&self, tool: &str, args: Value) -> Result<McpToolCallResult, McpError> {
        self.inner.lock().await.call_tool(tool, args).await
    }
    async fn call_tool_with_content(
        &self,
        tool: &str,
        args: Value,
    ) -> Result<McpToolReply, McpError> {
        self.inner
            .lock()
            .await
            .call_tool_with_content(tool, args)
            .await
    }
    async fn shutdown(&mut self) -> Result<(), McpError> {
        self.inner.lock().await.shutdown().await
    }
}

/// How MCP tool handlers bound and scrub the excerpts they put on events.
#[derive(Clone, Copy)]
pub(super) struct ExcerptPolicy<'a> {
    pub max_bytes: usize,
    pub redactor: &'a Arc<Redactor>,
    pub metadata_only: bool,
}

/// The run's wall clock, which MCP startup already counts against.
#[derive(Clone, Copy)]
pub(super) struct RunClock {
    pub started: Instant,
    pub timeout_secs: u64,
}

impl RunClock {
    fn remaining(self) -> Duration {
        (self.started + Duration::from_secs(self.timeout_secs))
            .saturating_duration_since(Instant::now())
    }
}

/// The declared servers some agent references; the rest are never started.
pub(super) fn referenced_servers(spec: &PipelineSpec) -> Vec<(&str, &McpServerConfig)> {
    let referenced = spec.referenced_mcp_servers();
    spec.mcp_servers
        .iter()
        .filter(|(name, _)| {
            let used = referenced.contains(name.as_str());
            if !used {
                tracing::info!(mcp.server = %name, "skipping MCP server no agent references");
            }
            used
        })
        .map(|(name, cfg)| (name.as_str(), cfg))
        .collect()
}

/// Spawn the given MCP servers, run the initial handshake, and collect
/// the resulting per-tool handlers plus the per-server tool-name map used to
/// expand `mcp.<server>.*` wildcards. On a handshake failure: emits
/// `McpServerCrashed`, drains already-initialized clients in declaration
/// order, emits the CLI-owned `RunStarted` / `RunFinished { ok: false }`
/// lifecycle pair (since the script never starts), and returns the original
/// error with context.
pub(super) async fn spawn_mcp_servers(
    servers: &[(&str, &McpServerConfig)],
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    excerpts: ExcerptPolicy<'_>,
    clock: RunClock,
) -> Result<McpSpawn> {
    let mut mcp_clients: Vec<Arc<SharedMcpClient>> = Vec::new();
    let mut mcp_tools: Vec<Arc<dyn ToolHandler>> = Vec::new();
    // Wildcard entries (`mcp.<server>.*`) in agent allowlists can only be
    // expanded once every server has handshaked: the real tool list is
    // known after `tools/list` returns.
    let mut server_tool_names: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for &(server_name, server_cfg) in servers {
        match init_one_mcp_server((server_name, server_cfg), sink, run_id, excerpts, clock).await {
            Ok((shared, tools, tool_names)) => {
                mcp_tools.extend(tools);
                server_tool_names.insert(server_name.to_string(), tool_names);
                mcp_clients.push(shared);
            },
            Err((reason, e)) => {
                // Drain already-initialized clients in declaration order
                // so a mid-init crash never leaks live MCP subprocesses.
                drain_mcp_servers(sink, run_id, &mcp_clients).await;
                let failure = RunFailure::McpServerFailed {
                    server: server_name.to_string(),
                    reason,
                };
                emit_run_lifecycle_failure(sink, run_id, failure).await;
                return Err(e);
            },
        }
    }

    Ok((mcp_clients, mcp_tools, server_tool_names))
}

async fn init_one_mcp_server(
    (server_name, server_cfg): (&str, &McpServerConfig),
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    excerpts: ExcerptPolicy<'_>,
    clock: RunClock,
) -> Result<(Arc<SharedMcpClient>, Vec<Arc<dyn ToolHandler>>, Vec<String>), (String, anyhow::Error)>
{
    let transport_label = match server_cfg {
        McpServerConfig::Stdio(_) => "stdio",
        McpServerConfig::Http(_) => "http",
        _ => "unknown",
    };
    sink.record(Event::McpServerStarting {
        run_id: run_id.to_string(),
        server: server_name.to_string(),
        transport: transport_label.to_string(),
    })
    .await;

    let built: Result<Box<dyn McpClient>, McpError> = match server_cfg {
        McpServerConfig::Stdio(cfg) => {
            RmcpClient::new_stdio(server_name.to_string(), cfg).map(|client| {
                Box::new(
                    client
                        .with_stderr_policy(Arc::clone(excerpts.redactor), excerpts.metadata_only),
                ) as Box<dyn McpClient>
            })
        },
        McpServerConfig::Http(cfg) => {
            RmcpClient::new_http(server_name.to_string(), cfg).map(|client| {
                Box::new(client.with_redactor(Arc::clone(excerpts.redactor))) as Box<dyn McpClient>
            })
        },
        _ => {
            let reason = format!("unsupported MCP transport for server `{server_name}`");
            return Err((reason.clone(), anyhow::anyhow!(reason)));
        },
    };
    let raw = match built {
        Ok(client) => client,
        Err(e) => return Err(crashed(sink, run_id, server_name, e, excerpts).await),
    };
    let shared = Arc::new(SharedMcpClient {
        server: server_name.to_string(),
        metadata_only: excerpts.metadata_only,
        inner: tokio::sync::Mutex::new(raw),
    });

    let tools = match initialize_within(&shared, clock).await {
        Ok(tools) => tools,
        Err(e) => return Err(crashed(sink, run_id, server_name, e, excerpts).await),
    };

    let tool_count = u32::try_from(tools.len()).unwrap_or(u32::MAX);
    sink.record(Event::McpServerHandshaked {
        run_id: run_id.to_string(),
        server: server_name.to_string(),
        tool_count,
    })
    .await;

    let (handlers, tool_names) = build_mcp_handlers(server_name, &tools, &shared, sink, excerpts);
    Ok((shared, handlers, tool_names))
}

/// The client bounds startup by its own `startup_timeout_secs`; this clamps
/// it to what is left of the run's wall clock.
async fn initialize_within(
    shared: &SharedMcpClient,
    clock: RunClock,
) -> Result<Vec<McpTool>, McpError> {
    let init = async { shared.inner.lock().await.initialize().await };
    tokio::time::timeout(clock.remaining(), init)
        .await
        .unwrap_or_else(|_| {
            Err(McpError::HandshakeFailed {
                server: shared.server.clone(),
                source: Box::new(McpStartupTimeout {
                    server: shared.server.clone(),
                    limit_secs: clock.timeout_secs,
                    limit: "budget.timeout_secs",
                }),
            })
        })
}

/// Emit `McpServerCrashed` for a server that failed to start or handshake.
/// Returns the redacted reason and the cause wrapped with the server name.
async fn crashed(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    server_name: &str,
    cause: McpError,
    excerpts: ExcerptPolicy<'_>,
) -> (String, anyhow::Error) {
    let reason = mcp_crash_reason(&cause, excerpts.redactor);
    sink.record(Event::McpServerCrashed {
        run_id: run_id.to_string(),
        server: server_name.to_string(),
        reason: reason.clone(),
    })
    .await;
    let cause = if excerpts.metadata_only {
        anyhow::Error::msg(reason.clone())
    } else {
        anyhow::Error::from(cause)
    };
    let err = cause.context(format!("MCP server `{server_name}` failed to initialize"));
    (reason, err)
}

/// `McpServerCrashed.reason` text, naming the limit when startup timed out.
/// Redacted as defense in depth: a server name could carry a rendered secret.
fn mcp_crash_reason(err: &McpError, redactor: &Redactor) -> String {
    let text =
        match std::error::Error::source(err).and_then(|s| s.downcast_ref::<McpStartupTimeout>()) {
            Some(timeout) => timeout.to_string(),
            None => err.to_string(),
        };
    redactor.redact(&text).into_owned()
}

/// Wrap every advertised MCP tool in an `McpToolHandler` bound to the
/// shared client. Returns the handlers in declaration order alongside
/// the captured tool names so the caller can populate the wildcard
/// expansion map.
fn build_mcp_handlers(
    server_name: &str,
    tools: &[McpTool],
    shared: &Arc<SharedMcpClient>,
    sink: &Arc<dyn EventSink>,
    excerpts: ExcerptPolicy<'_>,
) -> (Vec<Arc<dyn ToolHandler>>, Vec<String>) {
    let mut handlers: Vec<Arc<dyn ToolHandler>> = Vec::with_capacity(tools.len());
    let mut tool_names: Vec<String> = Vec::with_capacity(tools.len());
    for tool in tools {
        tool_names.push(tool.name.clone());
        handlers.push(Arc::new(McpToolHandler::new(
            McpToolHandlerConfig {
                tool_name: format!("mcp.{server_name}.{}", tool.name),
                server: server_name.to_string(),
                tool: tool.name.clone(),
                description: tool.description.clone(),
                schema: tool.schema.clone(),
                body_excerpt_max_bytes: excerpts.max_bytes,
                redactor: Arc::clone(excerpts.redactor),
            },
            shared.clone() as Arc<dyn McpClient>,
            sink.clone(),
        )));
    }
    (handlers, tool_names)
}

/// [`shutdown_mcp_servers`] bounded by [`MCP_SHUTDOWN_TIMEOUT`]. A server
/// still draining at the deadline is killed when its client drops.
pub(super) async fn drain_mcp_servers(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    mcp_clients: &[Arc<SharedMcpClient>],
) {
    let shutdown_fut = shutdown_mcp_servers(sink, run_id, mcp_clients);
    if tokio::time::timeout(MCP_SHUTDOWN_TIMEOUT, shutdown_fut)
        .await
        .is_err()
    {
        tracing::warn!(
            timeout_secs = MCP_SHUTDOWN_TIMEOUT.as_secs(),
            "MCP shutdown exceeded grace window"
        );
    }
}

/// Emit the `RunStarted` + `RunFinished { ok: false, .. }` pair the CLI
/// owes when a failure before the script starts (an MCP init crash)
/// prevents the runner from ever emitting them. Keeps the event stream
/// well-formed: every run gets exactly one `RunStarted`.
async fn emit_run_lifecycle_failure(sink: &Arc<dyn EventSink>, run_id: &str, failure: RunFailure) {
    sink.record(Event::RunStarted {
        run_id: run_id.to_string(),
        orno_version: ORNO_VERSION.to_string(),
    })
    .await;
    sink.record(Event::RunFinished {
        run_id: run_id.to_string(),
        ok: false,
        failed_nodes: Vec::new(),
        output: None,
        error: Some(failure),
        kept_worktrees: Vec::new(),
        // The script never started, so nothing was spent.
        usage: RunUsage::default(),
    })
    .await;
}

/// Drain MCP servers in declaration order, emitting the
/// `McpServerShuttingDown` / `McpServerExited` envelope pair for each
/// one. Used by the success path, the MCP-init crash recovery path,
/// and the signal path so all three keep the same wire-level
/// shutdown framing — anything observing the stream sees the same
/// shape regardless of why the run is winding down. Best-effort:
/// a failing `shutdown()` only surfaces as a `tracing::warn!`; the
/// process exits anyway.
async fn shutdown_mcp_servers(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    clients: &[Arc<SharedMcpClient>],
) {
    for client in clients {
        sink.record(Event::McpServerShuttingDown {
            run_id: run_id.to_string(),
            server: client.server.clone(),
        })
        .await;
        if let Err(e) = client.inner.lock().await.shutdown().await {
            if client.metadata_only {
                tracing::warn!(mcp.server = %client.server, "MCP server shutdown failed");
            } else {
                tracing::warn!(mcp.server = %client.server, error = %e, "MCP server shutdown failed");
            }
        }
        sink.record(Event::McpServerExited {
            run_id: run_id.to_string(),
            server: client.server.clone(),
        })
        .await;
    }
}

#[cfg(test)]
mod mcp_crash_reason_tests {
    use super::*;

    #[test]
    fn mcp_crash_reason_redacts_secrets() {
        let redactor = Redactor::new(&BTreeMap::from([("k".to_string(), "hunter2".to_string())]));
        let err = McpError::ToolError {
            server: "s".into(),
            tool: "t".into(),
            message: "leaked hunter2".into(),
        };

        let reason = mcp_crash_reason(&err, &redactor);

        assert!(reason.contains("***"), "{reason}");
        assert!(reason.contains("leaked"), "{reason}");
        assert!(!reason.contains("hunter2"), "{reason}");
    }
}
