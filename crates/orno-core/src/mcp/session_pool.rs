//! Run-scoped discovery, tool assembly and cleanup for configured MCP servers.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::instrument;

use super::{McpClient, McpTool, RmcpClient};
use crate::error::{McpAuthFailure, McpError, McpStartupTimeout};
use crate::events::{Event, EventSink, Redactor};
use crate::pipeline::{McpServerConfig, PipelineSpec, expand_agent_wildcards};
use crate::tool::{McpToolHandler, McpToolHandlerConfig, ToolEffect, ToolHandler};

type DiscoveredServer = (Arc<dyn McpClient>, Vec<McpTool>);

const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const EXIT_PUBLICATION_GRACE: Duration = Duration::from_millis(500);

/// Run context shared by all configured MCP servers.
pub struct McpSessionConfig {
    /// Run identifier added to lifecycle events.
    pub run_id: String,
    /// Start of the run budget, including MCP discovery.
    pub started_at: Instant,
    /// Receives MCP lifecycle and tool-call events.
    pub sink: Arc<dyn EventSink>,
    /// Protects declared credentials in diagnostics.
    pub redactor: Arc<Redactor>,
    /// Byte cap for tool call excerpts on events.
    pub body_excerpt_max_bytes: usize,
    /// Omit MCP payloads from pool diagnostics and inline transport startup tracing.
    /// Hosts must also disable the `rmcp` tracing target and its descendants for spawned tasks.
    pub metadata_only: bool,
}

/// A run could not finish starting its MCP sessions.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum McpSessionStartError {
    /// The host cancelled startup. Previously initialized sessions have been drained.
    #[error("MCP session startup cancelled")]
    Cancelled,
    /// A referenced server could not be initialized.
    #[error("MCP server `{server}` failed to initialize")]
    Server {
        /// The configured server name.
        server: String,
        /// Redacted summary suitable for a run failure event.
        reason: String,
        /// Typed startup details with protected transport diagnostics.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// Live sessions and tool handlers for the MCP servers a plan references.
pub struct McpSessionPool {
    config: McpSessionConfig,
    clients: Vec<Arc<dyn McpClient>>,
    handlers: Vec<Arc<dyn ToolHandler>>,
}

impl McpSessionPool {
    /// Start referenced servers, then expand wildcard allowlists in the plan.
    /// On failure or cancellation, drain the sessions that already initialized.
    ///
    /// # Errors
    ///
    /// Returns [`McpSessionStartError`] if a server fails or cancellation is signaled.
    pub async fn start(
        spec: &mut PipelineSpec,
        config: McpSessionConfig,
        cancelled: impl Future<Output = ()>,
    ) -> Result<Self, McpSessionStartError> {
        let startup_deadline = config.started_at + Duration::from_secs(spec.budget.timeout_secs);
        let mut pool = Self {
            config,
            clients: Vec::new(),
            handlers: Vec::new(),
        };
        let mut cancelled = std::pin::pin!(cancelled);
        let result = tokio::select! {
            biased;
            () = &mut cancelled => Err(McpSessionStartError::Cancelled),
            result = pool.initialize(spec, startup_deadline) => result,
        };
        match result {
            Ok(names) => {
                expand_agent_wildcards(&mut spec.agents, &names);
                Ok(pool)
            },
            Err(error @ McpSessionStartError::Cancelled) => {
                pool.shutdown().await;
                Err(error)
            },
            Err(McpSessionStartError::Server {
                server,
                reason,
                source,
            }) => {
                let crash = Event::McpServerCrashed {
                    run_id: pool.config.run_id.clone(),
                    server: server.clone(),
                    reason: reason.clone(),
                };
                let sink = Arc::clone(&pool.config.sink);
                let deadline = Instant::now() + SHUTDOWN_GRACE;
                let mut drain = std::pin::pin!(async {
                    let _ = tokio::join!(
                        biased;
                        tokio::time::timeout_at(deadline.min(startup_deadline), sink.record(crash)),
                        pool.shutdown_until(deadline),
                    );
                });
                tokio::select! {
                    biased;
                    () = &mut cancelled => {
                        drain.await;
                        Err(McpSessionStartError::Cancelled)
                    },
                    () = &mut drain => Err(McpSessionStartError::Server { server, reason, source }),
                }
            },
        }
    }

    /// Transfer the assembled tool handlers to the caller's tool registry.
    pub fn take_tool_handlers(&mut self) -> Vec<Arc<dyn ToolHandler>> {
        std::mem::take(&mut self.handlers)
    }

    async fn initialize(
        &mut self,
        spec: &PipelineSpec,
        deadline: Instant,
    ) -> Result<BTreeMap<String, Vec<String>>, McpSessionStartError> {
        let referenced = spec.referenced_mcp_servers();
        let mut names = BTreeMap::new();
        for (server, cfg) in &spec.mcp_servers {
            if !referenced.contains(server.as_str()) {
                tracing::info!(mcp.server = %server, "skipping MCP server no agent references");
                continue;
            }
            let deadline_error = || run_deadline_error(server, spec.budget.timeout_secs);
            let result = tokio::select! {
                biased;
                () = tokio::time::sleep_until(deadline) => Err(deadline_error()),
                result = self.initialize_server(spec, server, cfg, deadline) => result,
            };
            let tool_names = result
                .and_then(|names| {
                    if Instant::now() < deadline {
                        Ok(names)
                    } else {
                        Err(deadline_error())
                    }
                })
                .map_err(|error| self.start_error(server, &error))?;
            names.insert(server.clone(), tool_names);
        }
        Ok(names)
    }

    async fn initialize_server(
        &mut self,
        spec: &PipelineSpec,
        server: &str,
        cfg: &McpServerConfig,
        deadline: Instant,
    ) -> Result<Vec<String>, McpError> {
        let (client, tools) = self.connect(spec, server, cfg, deadline).await?;
        // Own the connected client before publishing anything that can await.
        self.clients.push(Arc::clone(&client));
        self.config
            .sink
            .record(Event::McpServerHandshaked {
                run_id: self.config.run_id.clone(),
                server: server.to_owned(),
                tool_count: u32::try_from(tools.len()).unwrap_or(u32::MAX),
            })
            .await;
        let effect = ToolEffect::from(cfg.effect());
        tracing::debug!(mcp.server = %server, mcp.effect = ?effect, "binding MCP tools to the declared effect");
        let mut tool_names = Vec::with_capacity(tools.len());
        for tool in tools {
            self.handlers.push(Arc::new(McpToolHandler::new(
                McpToolHandlerConfig {
                    tool_name: format!("mcp.{server}.{}", tool.name),
                    server: server.to_owned(),
                    tool: tool.name.clone(),
                    description: tool.description,
                    schema: tool.schema,
                    body_excerpt_max_bytes: self.config.body_excerpt_max_bytes,
                    redactor: Arc::clone(&self.config.redactor),
                    effect,
                },
                Arc::clone(&client),
                Arc::clone(&self.config.sink),
            )));
            tool_names.push(tool.name);
        }
        Ok(tool_names)
    }

    #[instrument(skip_all, fields(mcp.server = %server))]
    async fn connect(
        &self,
        spec: &PipelineSpec,
        server: &str,
        cfg: &McpServerConfig,
        deadline: Instant,
    ) -> Result<DiscoveredServer, McpError> {
        let transport = match cfg {
            McpServerConfig::Stdio(_) => "stdio",
            McpServerConfig::Http(_) => "http",
        };
        self.config
            .sink
            .record(Event::McpServerStarting {
                run_id: self.config.run_id.clone(),
                server: server.to_owned(),
                transport: transport.to_owned(),
            })
            .await;

        if Instant::now() >= deadline {
            return Err(run_deadline_error(server, spec.budget.timeout_secs));
        }
        let defaults = spec.mcp_defaults.as_ref();
        let client = match cfg {
            McpServerConfig::Stdio(cfg) => RmcpClient::new_stdio(server.to_owned(), cfg, defaults)?
                .with_stderr_policy(Arc::clone(&self.config.redactor), self.config.metadata_only),
            McpServerConfig::Http(cfg) => RmcpClient::new_http(server.to_owned(), cfg, defaults)?
                .with_redactor(Arc::clone(&self.config.redactor)),
        };

        let client = Arc::new(
            client
                .with_run_deadline(deadline.into_std())
                .with_metadata_only_tracing(self.config.metadata_only),
        );
        if Instant::now() >= deadline {
            return Err(run_deadline_error(server, spec.budget.timeout_secs));
        }
        let tools = client.initialize().await?;
        Ok((client, tools))
    }

    fn start_error(&self, server: &str, error: &McpError) -> McpSessionStartError {
        let server = self.config.redactor.redact(server).into_owned();
        let underlying = std::error::Error::source(error);
        let source = self.safe_start_source(underlying, &server);
        let reason = if source.is::<McpStartupTimeout>() {
            source.to_string()
        } else {
            self.config.redactor.redact(&error.to_string()).into_owned()
        };
        let source = if matches!(error, McpError::SpawnFailed { .. }) {
            McpError::SpawnFailed {
                server: server.clone(),
                source,
            }
        } else {
            McpError::HandshakeFailed {
                server: server.clone(),
                source,
            }
        };
        McpSessionStartError::Server {
            server,
            reason,
            source: Box::new(source),
        }
    }

    fn safe_start_source(
        &self,
        source: Option<&(dyn std::error::Error + 'static)>,
        server: &str,
    ) -> Box<dyn std::error::Error + Send + Sync> {
        if let Some(timeout) = source.and_then(|error| error.downcast_ref::<McpStartupTimeout>()) {
            return Box::new(McpStartupTimeout {
                server: server.to_owned(),
                limit_secs: timeout.limit_secs,
                limit: timeout.limit,
            });
        }
        if let Some(auth) = source.and_then(|error| error.downcast_ref::<McpAuthFailure>()) {
            return Box::new(McpAuthFailure {
                phase: auth.phase,
                detail: if self.config.metadata_only {
                    "details omitted by privacy policy".to_owned()
                } else {
                    self.config.redactor.redact(&auth.detail).into_owned()
                },
            });
        }
        if let Some(io) = source.and_then(|error| error.downcast_ref::<std::io::Error>()) {
            return Box::new(std::io::Error::from(io.kind()));
        }
        if !self.config.metadata_only
            && let Some(protocol) = source.and_then(super::protocol_error)
        {
            let message = self.config.redactor.redact(protocol.message).into_owned();
            return Box::new(std::io::Error::other(message));
        }
        Box::new(std::io::Error::other("MCP transport details omitted"))
    }

    /// Close every session concurrently under a shared five-second deadline.
    /// Lifecycle recording is best effort within that deadline and can stall independently of closing.
    ///
    /// `McpServerExited` records local teardown completion or cutoff.
    #[instrument(skip_all, fields(pipeline.run_id = %self.config.run_id))]
    pub async fn shutdown(self) {
        self.shutdown_until(Instant::now() + SHUTDOWN_GRACE).await;
    }

    async fn shutdown_until(self, deadline: Instant) {
        let mut drains = JoinSet::new();
        let close_deadline = deadline - EXIT_PUBLICATION_GRACE;
        for client in self.clients {
            let sink = Arc::clone(&self.config.sink);
            let redactor = Arc::clone(&self.config.redactor);
            let run_id = self.config.run_id.clone();
            let metadata_only = self.config.metadata_only;
            drains.spawn(async move {
                let server = client.server_name();
                let starting = sink.record(Event::McpServerShuttingDown {
                    run_id: run_id.clone(),
                    server: server.to_owned(),
                });
                let (_, result) = tokio::join!(
                    tokio::time::timeout_at(close_deadline, starting),
                    tokio::time::timeout_at(close_deadline, client.shutdown()),
                );
                match result {
                    Ok(Ok(())) => {},
                    Ok(Err(error)) if !metadata_only => {
                        let detail = error.to_string();
                        tracing::warn!(mcp.server = %server, error = %redactor.redact(&detail), "MCP server shutdown failed");
                    },
                    Ok(Err(_)) => tracing::warn!(mcp.server = %server, "MCP server shutdown failed"),
                    Err(_) => {
                        tracing::warn!(mcp.server = %server, "MCP shutdown exceeded grace window");
                    },
                }
                let _ = tokio::time::timeout_at(deadline, sink.record(Event::McpServerExited {
                    run_id,
                    server: server.to_owned(),
                })).await;
            });
        }
        while let Some(result) = drains.join_next().await {
            if let Err(error) = result {
                tracing::warn!(cancelled = error.is_cancelled(), "MCP shutdown task failed");
            }
        }
    }
}

fn run_deadline_error(server: &str, limit_secs: u64) -> McpError {
    McpError::HandshakeFailed {
        server: server.to_owned(),
        source: Box::new(McpStartupTimeout {
            server: server.to_owned(),
            limit_secs,
            limit: "budget.timeout_secs",
        }),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::events::InMemorySink;

    const SERVER: &str = r#"
import json, signal, sys, time

mode = sys.argv[1]
if mode == "resist":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
waiting = []

def send(mid, result):
    print(json.dumps({"jsonrpc":"2.0","id":mid,"result":result}), flush=True)

for line in sys.stdin:
    msg = json.loads(line)
    method = msg["method"]
    if method == "initialize":
        send(msg["id"], {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                         "serverInfo":{"name":"fixture","version":"1"}})
    elif method == "tools/list":
        send(msg["id"], {"tools":[{"name":"test","description":"fixture",
                                   "inputSchema":{"type":"object"}}]})
    elif method == "tools/call":
        if mode == "barrier":
            waiting.append(msg["id"])
            if len(waiting) == 2:
                for mid in waiting:
                    send(mid, {"content":[{"type":"text","text":str(mid)}]})
        else:
            time.sleep(15)
if mode == "resist":
    time.sleep(60)
"#;

    fn python_available() -> bool {
        let found = std::process::Command::new("python3")
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success());
        assert!(
            found || std::env::var_os("CI").is_none(),
            "python3 is required in CI"
        );
        found
    }

    fn server(mode: &str) -> Value {
        json!({
            "transport":"stdio",
            "command":["python3","-c",SERVER,mode],
            "effect":"read_only"
        })
    }

    fn plan(servers: &Value, allowed: &[&str], budget_secs: u64) -> PipelineSpec {
        PipelineSpec::from_plan_value(
            json!({
                "budget":{"max_agent_calls":1,"timeout_secs":budget_secs},
                "mcp_defaults":{"call_timeout_secs":2},
                "agents":{"a": {
                    "provider":"openai", "model":"fixture", "allowed_tools":allowed,
                    "policy":{"max_iterations":1,"max_total_tokens":1000,"max_tool_calls":1,
                              "max_subagent_depth":0,"allow_mutations":false,"allow_network":false}
                }},
                "mcp_servers": servers,
            }),
            &[],
        )
        .unwrap()
    }

    fn config(sink: Arc<dyn EventSink>) -> McpSessionConfig {
        McpSessionConfig {
            run_id: "run_fixture".into(),
            started_at: Instant::now(),
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 1024,
            metadata_only: false,
        }
    }

    #[tokio::test]
    async fn pool_multiplexes_one_session_and_expands_only_referenced_servers() {
        if !python_available() {
            return;
        }
        let mut spec = plan(
            &json!({
                "first":server("barrier"),
                "unreferenced":{"transport":"stdio","command":["false"]}
            }),
            &["mcp.first.*", "mcp.first.test"],
            60,
        );
        let sink = Arc::new(InMemorySink::new());
        let mut pool =
            McpSessionPool::start(&mut spec, config(sink.clone()), std::future::pending())
                .await
                .unwrap();
        assert_eq!(spec.agents["a"].allowed_tools, ["mcp.first.test"]);
        let handlers = pool.take_tool_handlers();
        assert_eq!(handlers.len(), 1);
        assert_eq!(handlers[0].effect(), ToolEffect::ReadOnly);
        let client = &pool.clients[0];
        let (first, second) = tokio::join!(
            client.call_tool("test", json!({})),
            client.call_tool("test", json!({}))
        );
        pool.shutdown().await;
        let (first, second) = (first.unwrap(), second.unwrap());
        assert!(first.ok && second.ok);
        assert_ne!(first.content, second.content);
        assert_eq!(
            lifecycle(&sink),
            [
                ("starting", "first".into()),
                ("handshaked", "first".into()),
                ("shutdown", "first".into()),
                ("exit", "first".into()),
            ]
        );
    }

    #[rstest::rstest]
    #[case::failure(false)]
    #[case::cancel(true)]
    #[tokio::test]
    async fn pool_drains_initialized_servers_when_later_startup_stops(#[case] cancel: bool) {
        if !python_available() {
            return;
        }
        let directory = tempfile::tempdir().unwrap();
        let entered = directory.path().join("initializing");
        let later = if cancel {
            json!({"transport":"stdio","effect":"read_only","command":["sh","-c",
                "read -r line && touch \"$1\" && exec sleep 60", "mcp", entered]})
        } else {
            json!({"transport":"stdio","effect":"read_only","command":["false"]})
        };
        let mut spec = plan(
            &json!({"first":server("resist"), "later":later}),
            &["mcp.first.*", "mcp.later.*"],
            60,
        );
        let sink = Arc::new(InMemorySink::new());
        let cancelled = async {
            while !entered.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let outcome = tokio::time::timeout(
            Duration::from_secs(7),
            McpSessionPool::start(&mut spec, config(sink.clone()), cancelled),
        )
        .await
        .expect("startup abort and partial drain are bounded");
        if cancel {
            assert!(matches!(outcome, Err(McpSessionStartError::Cancelled)));
        } else {
            assert!(
                matches!(outcome, Err(McpSessionStartError::Server { server, .. }) if server == "later")
            );
        }
        let mut expected = vec![
            ("starting", "first".into()),
            ("handshaked", "first".into()),
            ("starting", "later".into()),
        ];
        if !cancel {
            expected.push(("crashed", "later".into()));
        }
        expected.extend([("shutdown", "first".into()), ("exit", "first".into())]);
        assert_eq!(lifecycle(&sink), expected);
        assert_eq!(
            spec.agents["a"].allowed_tools,
            ["mcp.first.*", "mcp.later.*"]
        );
    }

    struct StalledStartupSink {
        inner: InMemorySink,
        handshake: bool,
    }

    #[async_trait::async_trait]
    impl EventSink for StalledStartupSink {
        async fn record(&self, event: Event) {
            if (self.handshake && matches!(event, Event::McpServerHandshaked { .. }))
                || (!self.handshake && matches!(event, Event::McpServerStarting { .. }))
            {
                std::future::pending::<()>().await;
            }
            self.inner.record(event).await;
        }
    }

    #[rstest::rstest]
    #[case::starting(false)]
    #[case::handshaked(true)]
    #[tokio::test]
    async fn startup_deadline_includes_lifecycle_publication(#[case] handshake: bool) {
        if handshake && !python_available() {
            return;
        }
        let command = if handshake {
            server("normal")
        } else {
            json!({"transport":"stdio","command":["false"],"effect":"read_only"})
        };
        let mut spec = plan(&json!({"first":command}), &["mcp.first.*"], 1);
        let sink = Arc::new(StalledStartupSink {
            inner: InMemorySink::new(),
            handshake,
        });
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            McpSessionPool::start(&mut spec, config(sink.clone()), std::future::pending()),
        )
        .await
        .expect("startup respects the run deadline");
        let Err(error) = result else {
            panic!("startup exceeded its deadline")
        };
        let source = std::error::Error::source(&error).unwrap();
        let timeout = source
            .source()
            .unwrap()
            .downcast_ref::<McpStartupTimeout>()
            .unwrap();
        assert_eq!(timeout.limit, "budget.timeout_secs");
        assert_eq!(timeout.limit_secs, 1);
        let events = lifecycle(&sink.inner);
        assert!(events.contains(&("crashed", "first".into())));
        assert_eq!(events.contains(&("exit", "first".into())), handshake);
        assert_eq!(spec.agents["a"].allowed_tools, ["mcp.first.*"]);
    }

    #[rstest::rstest]
    #[case::default(false)]
    #[case::metadata_only(true)]
    #[test]
    fn pool_start_error_has_a_safe_typed_chain(#[case] metadata_only: bool) {
        const CANARY: &str = "fixture-local-credential";
        let mut config = config(Arc::new(InMemorySink::new()));
        config.metadata_only = metadata_only;
        config.redactor.register(CANARY);
        let pool = McpSessionPool {
            config,
            clients: Vec::new(),
            handlers: Vec::new(),
        };
        let error = pool.start_error(
            "first",
            &McpError::SpawnFailed {
                server: "first".into(),
                source: Box::new(std::io::Error::new(std::io::ErrorKind::NotFound, CANARY)),
            },
        );
        let source = std::error::Error::source(&error).unwrap();
        assert!(matches!(
            source.downcast_ref::<McpError>(),
            Some(McpError::SpawnFailed { .. })
        ));
        let io = source
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap();
        assert_eq!(io.kind(), std::io::ErrorKind::NotFound);
        assert!(!format!("{error:?}").contains(CANARY));
        for err in [source, io] {
            assert!(!err.to_string().contains(CANARY));
        }
    }

    struct StalledCrashSink(InMemorySink);

    #[async_trait::async_trait]
    impl EventSink for StalledCrashSink {
        async fn record(&self, event: Event) {
            if matches!(event, Event::McpServerCrashed { .. }) {
                std::future::pending::<()>().await;
            }
            self.0.record(event).await;
        }
    }

    #[tokio::test]
    async fn pool_drains_started_servers_even_when_crash_record_stalls() {
        if !python_available() {
            return;
        }
        let mut spec = plan(
            &json!({
                "first":server("normal"),
                "later":{"transport":"stdio","effect":"read_only","command":["false"]}
            }),
            &["mcp.first.*", "mcp.later.*"],
            60,
        );
        let sink = Arc::new(StalledCrashSink(InMemorySink::new()));
        let result = tokio::time::timeout(
            SHUTDOWN_GRACE + Duration::from_secs(2),
            McpSessionPool::start(&mut spec, config(sink.clone()), std::future::pending()),
        )
        .await
        .expect("crash publication and partial cleanup must complete within the grace period");
        assert!(matches!(result, Err(McpSessionStartError::Server { .. })));
        assert_eq!(lifecycle(&sink.0).last(), Some(&("exit", "first".into())));
    }

    fn lifecycle(sink: &InMemorySink) -> Vec<(&'static str, String)> {
        sink.snapshot()
            .into_iter()
            .filter_map(|entry| match entry.event {
                Event::McpServerStarting { server, .. } => Some(("starting", server)),
                Event::McpServerHandshaked { server, .. } => Some(("handshaked", server)),
                Event::McpServerCrashed { server, .. } => Some(("crashed", server)),
                Event::McpServerShuttingDown { server, .. } => Some(("shutdown", server)),
                Event::McpServerExited { server, .. } => Some(("exit", server)),
                _ => None,
            })
            .collect()
    }

    #[rstest::rstest]
    #[case::plan_default(60, 2)]
    #[case::run_deadline(1, 1)]
    #[tokio::test]
    async fn pool_applies_call_defaults_and_run_deadline(#[case] budget: u64, #[case] limit: u64) {
        if !python_available() {
            return;
        }
        let mut spec = plan(&json!({"first":server("slow")}), &["mcp.first.*"], budget);
        let sink = Arc::new(InMemorySink::new());
        let pool = McpSessionPool::start(&mut spec, config(sink), std::future::pending())
            .await
            .unwrap();
        let result = pool.clients[0].call_tool("test", json!({})).await;
        pool.shutdown().await;
        assert!(
            matches!(result, Err(McpError::CallTimedOut { after_secs, .. }) if after_secs == limit)
        );
    }
}
