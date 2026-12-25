//! Run-scoped discovery, tool assembly and cleanup for configured MCP servers.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use tracing::instrument;

use crate::error::{McpAuthFailure, McpError, McpStartupTimeout};
use crate::events::{Event, EventSink, Redactor};
use crate::mcp::{McpClient, McpTool, RmcpClient};
use crate::pipeline::{McpServerConfig, PipelineSpec, expand_agent_wildcards};
use crate::tool::{McpToolHandler, McpToolHandlerConfig, ToolEffect, ToolHandler};

type DiscoveredServer = (Arc<dyn McpClient>, Vec<McpTool>);
type DrainFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const EXIT_PUBLICATION_GRACE: Duration = Duration::from_millis(500);

/// Cancellation state watched during MCP startup and partial-pool teardown.
/// A `Cancelled(None)` signal can later upgrade to `Cancelled(Some(deadline))`
/// when run teardown assigns a shared shutdown deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum McpStartupCancel {
    Active,
    Cancelled(Option<Instant>),
}

enum StartAbort {
    Cancelled(Option<Instant>),
    Error(McpSessionStartError),
}

struct ServerFailure {
    server: String,
    reason: String,
    source: Box<dyn std::error::Error + Send + Sync>,
}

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
        let (tx, rx) = watch::channel(McpStartupCancel::Active);
        let work = Self::start_with_cancel_watch(spec, config, rx);
        let forward = async move {
            cancelled.await;
            let _ = tx.send(McpStartupCancel::Cancelled(None));
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            () = forward => unreachable!(),
            result = work => result,
        }
    }

    /// Start referenced servers while watching a cancellation channel that can
    /// upgrade from `Cancelled(None)` to `Cancelled(Some(deadline))` during teardown.
    ///
    /// # Errors
    ///
    /// Returns [`McpSessionStartError`] if a server fails or cancellation is signaled.
    pub(crate) async fn start_with_cancel_watch(
        spec: &mut PipelineSpec,
        config: McpSessionConfig,
        mut cancel_rx: watch::Receiver<McpStartupCancel>,
    ) -> Result<Self, McpSessionStartError> {
        let startup_deadline = config.started_at + Duration::from_secs(spec.budget.timeout_secs);
        let mut pool = Self {
            config,
            clients: Vec::new(),
            handlers: Vec::new(),
        };
        let result = tokio::select! {
            biased;
            deadline = wait_startup_cancel(&mut cancel_rx) => Err(StartAbort::Cancelled(deadline)),
            result = pool.initialize(spec, startup_deadline) => result.map_err(StartAbort::Error),
        };
        match result {
            Ok(names) => {
                expand_agent_wildcards(&mut spec.agents, &names);
                Ok(pool)
            },
            Err(StartAbort::Cancelled(deadline)) => {
                pool.shutdown_observing_cancel(deadline, cancel_rx).await;
                Err(McpSessionStartError::Cancelled)
            },
            Err(StartAbort::Error(McpSessionStartError::Cancelled)) => {
                pool.shutdown_observing_cancel(None, cancel_rx).await;
                Err(McpSessionStartError::Cancelled)
            },
            Err(StartAbort::Error(McpSessionStartError::Server {
                server,
                reason,
                source,
            })) => {
                pool.finish_server_failure(
                    ServerFailure {
                        server,
                        reason,
                        source,
                    },
                    startup_deadline,
                    cancel_rx,
                )
                .await
            },
        }
    }

    async fn shutdown_observing_cancel(
        self,
        initial_deadline: Option<Instant>,
        cancel_rx: watch::Receiver<McpStartupCancel>,
    ) {
        let default_deadline = initial_deadline.unwrap_or_else(|| Instant::now() + SHUTDOWN_GRACE);
        let (deadline_tx, deadline_rx) = watch::channel(default_deadline);
        let was_cancelled = AtomicBool::new(true);
        tokio::select! {
            biased;
            () = observe_cancel_updates(cancel_rx, deadline_tx, &was_cancelled) => unreachable!(),
            () = self.shutdown_until_watch(deadline_rx) => {},
        }
    }

    async fn finish_server_failure(
        self,
        failure: ServerFailure,
        startup_deadline: Instant,
        cancel_rx: watch::Receiver<McpStartupCancel>,
    ) -> Result<Self, McpSessionStartError> {
        let crash = Event::McpServerCrashed {
            run_id: self.config.run_id.clone(),
            server: failure.server.clone(),
            reason: failure.reason.clone(),
        };
        let sink = Arc::clone(&self.config.sink);
        let default_deadline = Instant::now() + SHUTDOWN_GRACE;
        let (deadline_tx, deadline_rx) = watch::channel(default_deadline);
        let crash_rx = deadline_rx.clone();
        let was_cancelled = AtomicBool::new(false);
        let drain = async {
            let _ = tokio::join!(
                biased;
                timeout_until_watch(&crash_rx, Duration::ZERO, Some(startup_deadline), sink.record(crash)),
                self.shutdown_until_watch(deadline_rx),
            );
        };
        tokio::select! {
            biased;
            () = observe_cancel_updates(cancel_rx, deadline_tx, &was_cancelled) => unreachable!(),
            () = drain => {},
        }
        if was_cancelled.load(Ordering::SeqCst) {
            Err(McpSessionStartError::Cancelled)
        } else {
            Err(McpSessionStartError::Server {
                server: failure.server,
                reason: failure.reason,
                source: failure.source,
            })
        }
    }

    /// Construct a session pool directly from test clients for shutdown tests.
    #[cfg(all(test, feature = "script"))]
    pub(crate) fn from_test_clients(
        config: McpSessionConfig,
        clients: Vec<Arc<dyn McpClient>>,
    ) -> Self {
        Self {
            config,
            clients,
            handlers: Vec::new(),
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
            && let Some(protocol) = source.and_then(crate::mcp::protocol_error)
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

    /// Close every session concurrently under `deadline`, polling all per-server
    /// drain futures inline so aborting or dropping this future synchronously
    /// drops every `sink.record(...)` future and every `McpClient`.
    pub(crate) async fn shutdown_until(self, deadline: Instant) {
        let (_tx, deadline_rx) = watch::channel(deadline);
        self.shutdown_until_watch(deadline_rx).await;
    }

    async fn shutdown_until_watch(self, deadline_rx: watch::Receiver<Instant>) {
        drop(self.handlers);
        let config = Arc::new(self.config);
        let mut drains: Vec<Option<DrainFuture>> = self
            .clients
            .into_iter()
            .map(|client| {
                let config = Arc::clone(&config);
                let rx = deadline_rx.clone();
                let fut: DrainFuture = Box::pin(drain_client(client, config, rx));
                Some(fut)
            })
            .collect();
        poll_all_inline(&mut drains).await;
    }
}

async fn wait_startup_cancel(cancel_rx: &mut watch::Receiver<McpStartupCancel>) -> Option<Instant> {
    let outcome = cancel_rx
        .wait_for(|state| !matches!(state, McpStartupCancel::Active))
        .await
        .ok()
        .map(|guard| *guard);
    match outcome {
        Some(McpStartupCancel::Cancelled(deadline)) => deadline,
        Some(McpStartupCancel::Active) => None,
        None => std::future::pending().await,
    }
}

async fn observe_cancel_updates(
    mut cancel_rx: watch::Receiver<McpStartupCancel>,
    deadline_tx: watch::Sender<Instant>,
    was_cancelled: &AtomicBool,
) {
    loop {
        if let McpStartupCancel::Cancelled(limit) = *cancel_rx.borrow_and_update() {
            was_cancelled.store(true, Ordering::SeqCst);
            if let Some(limit) = limit {
                deadline_tx.send_if_modified(|current| {
                    if limit < *current {
                        *current = limit;
                        true
                    } else {
                        false
                    }
                });
            }
        }
        if cancel_rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn drain_client(
    client: Arc<dyn McpClient>,
    config: Arc<McpSessionConfig>,
    deadline_rx: watch::Receiver<Instant>,
) {
    let server = client.server_name().to_owned();
    let starting = config.sink.record(Event::McpServerShuttingDown {
        run_id: config.run_id.clone(),
        server: server.clone(),
    });
    let (_, result) = tokio::join!(
        timeout_until_watch(&deadline_rx, EXIT_PUBLICATION_GRACE, None, starting),
        timeout_until_watch(
            &deadline_rx,
            EXIT_PUBLICATION_GRACE,
            None,
            client.shutdown()
        ),
    );
    drop(client);
    match result {
        Ok(Ok(())) => {},
        Ok(Err(error)) if !config.metadata_only => {
            let detail = error.to_string();
            tracing::warn!(
                mcp.server = %server,
                error = %config.redactor.redact(&detail),
                "MCP server shutdown failed"
            );
        },
        Ok(Err(_)) => tracing::warn!(mcp.server = %server, "MCP server shutdown failed"),
        Err(()) => {
            tracing::warn!(mcp.server = %server, "MCP shutdown exceeded grace window");
        },
    }
    let _ = timeout_until_watch(
        &deadline_rx,
        Duration::ZERO,
        None,
        config.sink.record(Event::McpServerExited {
            run_id: config.run_id.clone(),
            server,
        }),
    )
    .await;
}

async fn timeout_until_watch<F: Future>(
    deadline_rx: &watch::Receiver<Instant>,
    subtract: Duration,
    cap: Option<Instant>,
    future: F,
) -> Result<F::Output, ()> {
    let mut rx = deadline_rx.clone();
    let mut future = std::pin::pin!(future);
    let mut rx_open = true;
    loop {
        let current = *rx.borrow_and_update();
        let base = current.checked_sub(subtract).unwrap_or(current);
        let target = cap.map_or(base, |limit| base.min(limit));
        let sleep = tokio::time::sleep_until(target);
        tokio::select! {
            biased;
            output = &mut future => return Ok(output),
            () = sleep => return Err(()),
            changed = rx.changed(), if rx_open => {
                if changed.is_err() {
                    rx_open = false;
                }
            },
        }
    }
}

async fn poll_all_inline(futures: &mut [Option<DrainFuture>]) {
    std::future::poll_fn(|cx| {
        let mut all_ready = true;
        for slot in futures.iter_mut() {
            if let Some(fut) = slot.as_mut() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(()) => *slot = None,
                    Poll::Pending => all_ready = false,
                }
            }
        }
        if all_ready {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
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
mod tests;
