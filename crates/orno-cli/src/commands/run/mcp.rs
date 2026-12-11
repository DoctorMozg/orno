//! MCP server lifecycle for a run: spawn and handshake, wrap each advertised
//! tool in a handler, and drain the servers at the end.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;

use orno_core::events::{Event, EventSink, ORNO_VERSION, Redactor, RunFailure, RunUsage};
use orno_core::mcp::{McpClient, McpTool, McpToolCallResult, McpToolReply, RmcpClient};
use orno_core::pipeline::{McpDefaults, McpServerConfig, PipelineSpec};
use orno_core::tool::{McpToolHandler, McpToolHandlerConfig, ToolEffect, ToolHandler};
use orno_core::{McpError, McpStartupTimeout};
use serde_json::Value;
use tokio::time::Instant;

use super::{js::STREAM_WRITE_FAILED, sdk_out::SdkOut};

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
    async fn has_time_left(&self) -> bool {
        self.inner.lock().await.has_time_left().await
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
    fn deadline(self) -> Instant {
        self.started + Duration::from_secs(self.timeout_secs)
    }

    fn remaining(self) -> Duration {
        self.deadline().saturating_duration_since(Instant::now())
    }
}

/// Startup context for the run, including its optional SDK stdout.
#[derive(Clone, Copy)]
pub(super) struct McpLaunch<'a> {
    pub clock: RunClock,
    pub defaults: Option<&'a McpDefaults>,
    sdk_out: Option<&'a SdkOut>,
}

impl<'a> McpLaunch<'a> {
    /// The launch for a run of `spec` whose wall clock began at `started`.
    pub(super) fn for_run(
        spec: &'a PipelineSpec,
        started: Instant,
        sdk_out: Option<&'a SdkOut>,
    ) -> Self {
        Self {
            clock: RunClock {
                started,
                timeout_secs: spec.budget.timeout_secs,
            },
            defaults: spec.mcp_defaults.as_ref(),
            sdk_out,
        }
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
/// Broken SDK stdout cancels the pending handshake and drains initialized clients.
pub(super) async fn spawn_mcp_servers(
    servers: &[(&str, &McpServerConfig)],
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    excerpts: ExcerptPolicy<'_>,
    launch: McpLaunch<'_>,
) -> Result<McpSpawn> {
    let mut mcp_clients: Vec<Arc<SharedMcpClient>> = Vec::new();
    let mut mcp_tools: Vec<Arc<dyn ToolHandler>> = Vec::new();
    // Wildcard entries (`mcp.<server>.*`) in agent allowlists can only be
    // expanded once every server has handshaked: the real tool list is
    // known after `tools/list` returns.
    let mut server_tool_names: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for &(server_name, server_cfg) in servers {
        let init = init_one_mcp_server((server_name, server_cfg), sink, run_id, excerpts, launch);
        let result = match launch.sdk_out {
            Some(out) => tokio::select! {
                biased;
                () = out.broken() => None,
                result = init => Some(result),
            },
            None => Some(init.await),
        };
        let Some(result) = result else {
            // The pending handshake has dropped, so only initialized clients need draining.
            drain_mcp_servers(sink, run_id, &mcp_clients).await;
            bail!(STREAM_WRITE_FAILED);
        };
        match result {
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
    launch: McpLaunch<'_>,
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

    let built = match server_cfg {
        McpServerConfig::Stdio(cfg) => {
            RmcpClient::new_stdio(server_name.to_string(), cfg, launch.defaults).map(|client| {
                client.with_stderr_policy(Arc::clone(excerpts.redactor), excerpts.metadata_only)
            })
        },
        McpServerConfig::Http(cfg) => {
            RmcpClient::new_http(server_name.to_string(), cfg, launch.defaults)
                .map(|client| client.with_redactor(Arc::clone(excerpts.redactor)))
        },
        _ => {
            let reason = format!("unsupported MCP transport for server `{server_name}`");
            return Err((reason.clone(), anyhow::anyhow!(reason)));
        },
    };
    let raw: Box<dyn McpClient> = match built {
        Ok(client) => Box::new(client.with_run_deadline(launch.clock.deadline().into_std())),
        Err(e) => return Err(crashed(sink, run_id, server_name, e, excerpts).await),
    };
    let shared = Arc::new(SharedMcpClient {
        server: server_name.to_string(),
        metadata_only: excerpts.metadata_only,
        inner: tokio::sync::Mutex::new(raw),
    });

    let tools = match initialize_within(&shared, launch.clock).await {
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

    let (handlers, tool_names) =
        build_mcp_handlers((server_name, server_cfg), &tools, &shared, sink, excerpts);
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
/// shared client and carrying the server's declared effect. Returns the
/// handlers in declaration order alongside the captured tool names so the
/// caller can populate the wildcard expansion map.
fn build_mcp_handlers(
    (server_name, server_cfg): (&str, &McpServerConfig),
    tools: &[McpTool],
    shared: &Arc<SharedMcpClient>,
    sink: &Arc<dyn EventSink>,
    excerpts: ExcerptPolicy<'_>,
) -> (Vec<Arc<dyn ToolHandler>>, Vec<String>) {
    let mut handlers: Vec<Arc<dyn ToolHandler>> = Vec::with_capacity(tools.len());
    let mut tool_names: Vec<String> = Vec::with_capacity(tools.len());
    let effect = ToolEffect::from(server_cfg.effect());
    tracing::debug!(mcp.server = %server_name, mcp.effect = ?effect, "binding MCP tools to the declared effect");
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
                effect,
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

#[cfg(test)]
mod mcp_launch_tests {
    use orno_core::events::InMemorySink;
    use orno_core::tool::ToolEffect;
    use serde_json::json;

    use super::*;

    /// Stdio MCP server advertising one tool, `slow`, that answers after
    /// `argv[1]` seconds.
    const SLOW_MCP_SERVER: &str = r#"
import json, sys, time

delay = float(sys.argv[1])

def send(mid, result):
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": result}), flush=True)

for line in sys.stdin:
    if not line.strip():
        continue
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        send(msg["id"], {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                         "serverInfo": {"name": "slow-fixture", "version": "1"}})
    elif method == "tools/list":
        send(msg["id"], {"tools": [{"name": "slow", "description": "slow",
                                    "inputSchema": {"type": "object"}}]})
    elif method == "tools/call":
        time.sleep(delay)
        send(msg["id"], {"content": [], "isError": False})
"#;

    const SERVER: &str = "slowsrv";
    const RUN_ID: &str = "run_x";
    /// Far beyond every limit under test, so only a timeout can end the call early.
    const SLOW_CALL_SECS: u64 = 10;

    /// Under CI a missing python3 is a failure, so these tests cannot skip there.
    fn python3_available() -> bool {
        let found = std::process::Command::new("python3")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success());
        assert!(
            found || std::env::var_os("CI").is_none(),
            "python3 is required when CI is set"
        );
        found
    }

    /// A validated plan with one `read_only` server without its own call
    /// timeout, the given `mcp_defaults` and run budget.
    fn plan(mcp_defaults: Option<Value>, run_timeout_secs: u64) -> PipelineSpec {
        let mut value = json!({
            "budget": { "max_agent_calls": 1, "timeout_secs": run_timeout_secs },
            "agents": {},
            "mcp_servers": { SERVER: {
                "transport": "stdio",
                "command": ["python3", "-c", SLOW_MCP_SERVER, SLOW_CALL_SECS.to_string()],
                "effect": "read_only",
            } },
        });
        if let Some(defaults) = mcp_defaults {
            value["mcp_defaults"] = defaults;
        }
        PipelineSpec::from_plan_value(value, &[]).expect("plan is valid")
    }

    #[test]
    fn mcp_launch_for_run_takes_defaults_and_clock_from_the_spec() {
        let spec = plan(Some(json!({ "call_timeout_secs": 7 })), 123);
        let started = Instant::now();

        let launch = McpLaunch::for_run(&spec, started, None);

        let defaults = launch
            .defaults
            .expect("the plan's mcp_defaults reach the launch");
        assert!(
            std::ptr::eq(
                defaults,
                spec.mcp_defaults.as_ref().expect("plan sets them")
            ),
            "defaults must be the spec's own mcp_defaults"
        );
        assert_eq!(defaults.call_timeout_secs, Some(7));
        assert_eq!(launch.clock.timeout_secs, spec.budget.timeout_secs);
        assert_eq!(launch.clock.timeout_secs, 123);
        assert_eq!(launch.clock.started, started);
    }

    #[test]
    fn mcp_launch_for_run_without_mcp_defaults_has_none() {
        let spec = plan(None, 60);

        let launch = McpLaunch::for_run(&spec, Instant::now(), None);

        assert!(launch.defaults.is_none());
        assert_eq!(launch.clock.timeout_secs, 60);
    }

    /// Spawns the plan's server through the CLI path with a run clock starting now.
    async fn launch_slow_server(
        default_call_secs: u64,
        run_timeout_secs: u64,
    ) -> (Arc<dyn EventSink>, McpSpawn) {
        let spec = plan(
            Some(json!({ "call_timeout_secs": default_call_secs })),
            run_timeout_secs,
        );
        let cfg = &spec.mcp_servers[SERVER];
        let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
        let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
        let spawn = spawn_mcp_servers(
            &[(SERVER, cfg)],
            &sink,
            RUN_ID,
            ExcerptPolicy {
                max_bytes: 1024,
                redactor: &redactor,
                metadata_only: false,
            },
            McpLaunch::for_run(&spec, Instant::now(), None),
        )
        .await
        .expect("the fake MCP server starts");
        (sink, spawn)
    }

    #[cfg(unix)]
    fn plan_with_pending_handshake(handshake_entered: &std::path::Path) -> PipelineSpec {
        PipelineSpec::from_plan_value(
            json!({
                "budget": {"max_agent_calls": 1, "timeout_secs": 60},
                "mcp_servers": {
                    "first": {
                        "transport": "stdio",
                        "command": ["python3", "-c", SLOW_MCP_SERVER, "0"]
                    },
                    "pending": {
                        "transport": "stdio",
                        "command": ["sh", "-c", "read -r line && touch \"$1\" && exec sleep 60",
                                    "mcp", handshake_entered],
                        "startup_timeout_secs": 45
                    }
                }
            }),
            &[],
        )
        .expect("plan is valid")
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdout_failure_cancels_pending_mcp_handshake_and_drains_started_clients() {
        use std::net::Shutdown;
        use std::os::unix::net::UnixStream;

        if !python3_available() {
            return;
        }
        let dir = tempfile::tempdir().expect("MCP fixture directory");
        let handshake_entered = dir.path().join("initializing");
        let spec = plan_with_pending_handshake(&handshake_entered);
        let servers = [
            ("first", &spec.mcp_servers["first"]),
            ("pending", &spec.mcp_servers["pending"]),
        ];
        let events = Arc::new(InMemorySink::new());
        let sink: Arc<dyn EventSink> = events.clone();
        let redactor = Arc::new(Redactor::default());
        let (host, writer) = UnixStream::pair().expect("stdout socket pair");
        let out = SdkOut::new(writer, 1024).expect("start writer");
        let mut launch = std::pin::pin!(spawn_mcp_servers(
            &servers,
            &sink,
            RUN_ID,
            ExcerptPolicy {
                max_bytes: 1024,
                redactor: &redactor,
                metadata_only: false,
            },
            McpLaunch::for_run(&spec, Instant::now(), Some(&out)),
        ));
        let wait_for_handshake = async {
            while !handshake_entered.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = &mut launch => panic!("launch returned early: {:?}", result.err()),
            entered = tokio::time::timeout(Duration::from_secs(5), wait_for_handshake) => {
                entered.expect("pending server should receive initialize");
            }
        }

        host.shutdown(Shutdown::Read).expect("close SDK stdout");
        out.enqueue(br#"{"type":"event"}"#.to_vec());
        let err = tokio::time::timeout(Duration::from_secs(7), &mut launch)
            .await
            .expect("broken stdout must cancel the pending handshake")
            .err()
            .expect("MCP launch must report the stdout error");
        assert_eq!(err.to_string(), STREAM_WRITE_FAILED);

        let lifecycle = events.snapshot();
        let shutdowns: Vec<_> = lifecycle
            .iter()
            .filter_map(|entry| match &entry.event {
                Event::McpServerShuttingDown { server, .. } => Some(("shutdown", server.as_str())),
                Event::McpServerExited { server, .. } => Some(("exit", server.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(shutdowns, [("shutdown", "first"), ("exit", "first")]);
    }

    /// Launches the server, calls `slow` on the returned client, drains, and
    /// returns the call's `(server, tool, after_secs)` timeout and duration.
    async fn timed_out_slow_call(
        default_call_secs: u64,
        run_timeout_secs: u64,
    ) -> ((String, String, u64), Duration) {
        let (sink, (clients, _, _)) = launch_slow_server(default_call_secs, run_timeout_secs).await;
        let started = Instant::now();
        let err = clients[0]
            .call_tool("slow", json!({}))
            .await
            .expect_err("the slow tool must be cut before it answers");
        let elapsed = started.elapsed();
        drain_mcp_servers(&sink, RUN_ID, &clients).await;
        let timed_out = match err {
            McpError::CallTimedOut {
                server,
                tool,
                after_secs,
                ..
            } => (server, tool, after_secs),
            other => panic!("expected CallTimedOut, got {other:?}"),
        };
        (timed_out, elapsed)
    }

    #[tokio::test]
    async fn mcp_launch_gives_each_handler_its_server_declared_effect() {
        if !python3_available() {
            return;
        }
        let command = json!(["python3", "-c", SLOW_MCP_SERVER, SLOW_CALL_SECS.to_string()]);
        // `dflt` omits `effect`, so it must get the schema default, not a hardcoded one.
        let spec = PipelineSpec::from_plan_value(
            json!({
                "budget": { "max_agent_calls": 1, "timeout_secs": 600 },
                "agents": {},
                "mcp_servers": {
                    "ro": { "transport": "stdio", "command": command, "effect": "read_only" },
                    "net": { "transport": "stdio", "command": command, "effect": "network" },
                    "dflt": { "transport": "stdio", "command": command },
                },
            }),
            &[],
        )
        .expect("plan is valid");
        let servers: Vec<(&str, &McpServerConfig)> = spec
            .mcp_servers
            .iter()
            .map(|(name, cfg)| (name.as_str(), cfg))
            .collect();
        let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
        let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
        let excerpts = ExcerptPolicy {
            max_bytes: 1024,
            redactor: &redactor,
            metadata_only: false,
        };
        let (clients, handlers, _) = spawn_mcp_servers(
            &servers,
            &sink,
            RUN_ID,
            excerpts,
            McpLaunch::for_run(&spec, Instant::now(), None),
        )
        .await
        .expect("the fake MCP servers start");
        drain_mcp_servers(&sink, RUN_ID, &clients).await;

        let effects: BTreeMap<String, ToolEffect> = handlers
            .iter()
            .map(|h| (h.name().to_string(), h.effect()))
            .collect();
        let expected = BTreeMap::from([
            ("mcp.dflt.slow".to_string(), ToolEffect::MutationsAndNetwork),
            ("mcp.net.slow".to_string(), ToolEffect::Network),
            ("mcp.ro.slow".to_string(), ToolEffect::ReadOnly),
        ]);
        assert_eq!(
            effects, expected,
            "each handler must carry its own server's declared effect"
        );
    }

    #[tokio::test]
    async fn mcp_launch_applies_the_plan_default_call_timeout() {
        if !python3_available() {
            return;
        }

        let (timed_out, elapsed) = timed_out_slow_call(1, 600).await;

        assert_eq!(timed_out, (SERVER.to_string(), "slow".to_string(), 1));
        assert!(
            elapsed < Duration::from_millis(2500),
            "the 1s plan default did not cut the call: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn mcp_launch_clamps_calls_to_the_run_deadline() {
        if !python3_available() {
            return;
        }

        // Startup eats part of the 4s run clock, so the clamp lands anywhere in 1..=4s.
        let (timed_out, elapsed) = timed_out_slow_call(30, 4).await;

        let (server, tool, after_secs) = timed_out;
        assert_eq!((server.as_str(), tool.as_str()), (SERVER, "slow"));
        assert!(
            (1..=4).contains(&after_secs),
            "the 30s plan default must be clamped to the 4s run clock, got {after_secs}s"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "the run deadline did not cut the 30s call: {elapsed:?}"
        );
    }
}
