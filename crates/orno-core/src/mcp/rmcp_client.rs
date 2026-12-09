//! Concrete `McpClient` implementation backed by the `rmcp` crate.
//!
//! No `rmcp::*` types appear in `pub` items — all rmcp interaction is hidden
//! behind `McpClient`. Errors from rmcp are mapped into [`McpError`] variants
//! at this boundary so callers never depend on rmcp's error hierarchy.
//!
//! # Lifecycle
//! 1. Construct with [`new_stdio`][RmcpClient::new_stdio] or
//!    [`new_http`][RmcpClient::new_http].
//! 2. Call [`initialize`][super::McpClient::initialize] to spawn/connect and
//!    cache tools, all within the server's `startup_timeout_secs`; a repeat
//!    call returns the cached list.
//!    Optionally bound every call by the run's end with
//!    [`with_run_deadline`][RmcpClient::with_run_deadline].
//! 3. Call [`call_tool`][super::McpClient::call_tool] any number of times.
//! 4. Call [`shutdown`][super::McpClient::shutdown] at run end.

use std::collections::{BTreeMap, HashMap};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
#[cfg(unix)]
use process_wrap::tokio::ProcessGroup;
use process_wrap::tokio::{ChildWrapper, CommandWrap, KillOnDrop};
use reqwest::header::{HeaderName, HeaderValue};
use rmcp::ServiceExt as _;
use rmcp::model::{CallToolRequestParams, ContentBlock};
use rmcp::service::{Peer, RoleClient, RunningService};
use rmcp::transport::auth::ClientCredentialsConfig;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::{StreamableHttpClientTransport, Transport};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tracing::instrument;

use super::oauth::{self, Authorized, RenewalTask};
use crate::error::{McpError, McpStartupTimeout};
use crate::events::Redactor;
use crate::pipeline::schema::{McpAuthConfig, McpDefaults, McpHttpConfig, McpStdioConfig};
use crate::pipeline::secret::SecretString;

use super::{McpClient, McpProtocolError, McpTool, McpToolCallResult, McpToolReply};

pub(crate) fn protocol_error<'a>(
    source: &'a (dyn std::error::Error + 'static),
) -> Option<McpProtocolError<'a>> {
    let rmcp::ServiceError::McpError(error) = source.downcast_ref()? else {
        return None;
    };
    Some(McpProtocolError {
        code: error.code.0,
        message: &error.message,
        data: error.data.as_ref(),
    })
}

/// Default bound on a server's whole startup when the config sets no
/// `startup_timeout_secs`.
const DEFAULT_STARTUP_TIMEOUT_SECS: u64 = 30;
/// How long the shutdown `cancel` may run, so a wedged rmcp task cannot
/// hang the end of a run.
const MCP_CANCEL_TIMEOUT_SECS: u64 = 30;
/// Default `tools/call` timeout when neither the server config nor the
/// plan's `mcp_defaults` sets `call_timeout_secs`.
const DEFAULT_CALL_TIMEOUT_SECS: u64 = 30;
/// How long a stdio server may take to exit on its own once its stdin
/// closes, and again after `SIGTERM`, before its group gets `SIGKILL`.
const STDIO_EXIT_GRACE: Duration = Duration::from_secs(1);

struct StdioConfig {
    command: Vec<String>,
    env: BTreeMap<String, String>,
    stderr_policy: StderrPolicy,
}

#[derive(Clone, Default)]
struct StderrPolicy {
    redactor: Option<Arc<Redactor>>,
    metadata_only: bool,
}

struct HttpConfig {
    url: String,
    bearer: Option<String>,
    /// Set for the `oauth_*` auth kinds; the token then comes from the exchange.
    oauth: Option<ClientCredentialsConfig>,
    /// Learns each token the exchange issues.
    redactor: Option<Arc<Redactor>>,
    /// Basic auth lands here as an `authorization` entry.
    headers: BTreeMap<String, String>,
}

pub(super) fn expose<'a>(server: &str, text: &'a SecretString) -> Result<&'a str, McpError> {
    text.expose().map_err(|e| McpError::HandshakeFailed {
        server: server.to_string(),
        source: Box::new(e),
    })
}

fn expose_all(
    server: &str,
    values: &BTreeMap<String, SecretString>,
) -> Result<BTreeMap<String, String>, McpError> {
    values
        .iter()
        .map(|(key, text)| Ok((key.clone(), expose(server, text)?.to_string())))
        .collect()
}

enum State {
    Pending(Config),
    Connected {
        /// Cloned from `RunningService` at initialize time; `call_tool` uses it.
        peer: Peer<RoleClient>,
        /// `tools/list` result, returned again if `initialize` is repeated.
        tools: Vec<McpTool>,
        /// Held so `shutdown` can call `cancel()`. Taken on first shutdown.
        service: Option<RunningService<RoleClient, ()>>,
        /// The stdio server's process; `None` for HTTP.
        process: Option<ServerProcess>,
        /// Keeps an `OAuth` token fresh; `None` without `OAuth`.
        #[expect(dead_code, reason = "held so dropping the state stops renewal")]
        renewal: Option<RenewalTask>,
    },
    Disconnected,
}

enum Config {
    Stdio(StdioConfig),
    Http(HttpConfig),
}

/// MCP client backed by `rmcp`. The concrete transport (stdio or HTTP) is
/// selected at construction time; connecting is deferred to
/// [`initialize`][McpClient::initialize] so callers can construct the client
/// before the runner starts and then open connections as a batch.
pub struct RmcpClient {
    server: String,
    call_timeout: Duration,
    /// When set, no call runs past this instant, whatever `call_timeout` says.
    run_deadline: Option<Instant>,
    startup_timeout: Duration,
    state: State,
}

impl std::fmt::Debug for RmcpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (transport_label, connected) = match &self.state {
            State::Pending(Config::Stdio(_)) => ("stdio", false),
            State::Pending(Config::Http(_)) => ("http", false),
            State::Connected { .. } => ("connected", true),
            State::Disconnected => ("disconnected", false),
        };
        f.debug_struct("RmcpClient")
            .field("server", &self.server)
            .field("transport", &transport_label)
            .field("call_timeout", &self.call_timeout)
            .field("run_deadline", &self.run_deadline)
            .field("startup_timeout", &self.startup_timeout)
            .field("connected", &connected)
            .finish()
    }
}

impl RmcpClient {
    /// Construct for a stdio-transport server. Spawning is deferred to `initialize`.
    /// The call timeout is the server's `call_timeout_secs`, else the plan's
    /// `defaults`, else 30s.
    ///
    /// Errors: `McpError::HandshakeFailed` when an `env` value is a secret
    /// reference that was never resolved.
    pub fn new_stdio(
        server: String,
        cfg: &McpStdioConfig,
        defaults: Option<&McpDefaults>,
    ) -> Result<Self, McpError> {
        let env = expose_all(&server, &cfg.env)?;
        Ok(Self {
            server,
            call_timeout: call_timeout(cfg.call_timeout_secs, defaults),
            run_deadline: None,
            startup_timeout: Duration::from_secs(
                cfg.startup_timeout_secs
                    .unwrap_or(DEFAULT_STARTUP_TIMEOUT_SECS),
            ),
            state: State::Pending(Config::Stdio(StdioConfig {
                command: cfg.command.clone(),
                env,
                stderr_policy: StderrPolicy::default(),
            })),
        })
    }

    /// Configure diagnostics for a shared stdio server before starting it.
    #[must_use]
    pub fn with_stderr_policy(mut self, redactor: Arc<Redactor>, metadata_only: bool) -> Self {
        if let State::Pending(Config::Stdio(config)) = &mut self.state {
            config.stderr_policy = StderrPolicy {
                redactor: Some(redactor),
                metadata_only,
            };
        }
        self
    }

    /// Cut every later call at `deadline` when that comes before the call
    /// timeout runs out; the timeout then reports the shorter limit.
    #[must_use]
    pub fn with_run_deadline(mut self, deadline: Instant) -> Self {
        self.run_deadline = Some(deadline);
        self
    }

    /// Have an http server's `OAuth` tokens registered with the run's redactor.
    #[must_use]
    pub fn with_redactor(mut self, redactor: Arc<Redactor>) -> Self {
        if let State::Pending(Config::Http(config)) = &mut self.state {
            config.redactor = Some(redactor);
        }
        self
    }

    /// Construct for an HTTP-transport server. Connection is deferred to
    /// `initialize`. Uses rmcp's streamable-HTTP client (the current MCP
    /// transport — SSE-only is gone). Bearer auth, basic auth and custom
    /// headers are applied via the rmcp transport config. The call timeout
    /// resolves as in [`new_stdio`](Self::new_stdio).
    ///
    /// Errors: `McpError::HandshakeFailed` when a header or the auth token
    /// is a secret reference that was never resolved.
    pub fn new_http(
        server: String,
        cfg: &McpHttpConfig,
        defaults: Option<&McpDefaults>,
    ) -> Result<Self, McpError> {
        let mut headers = expose_all(&server, &cfg.headers)?;
        let mut bearer = None;
        match &cfg.auth {
            Some(McpAuthConfig::Bearer { token }) => {
                bearer = Some(expose(&server, token)?.to_string());
            },
            Some(McpAuthConfig::Basic { user, password }) => {
                let credentials = format!("{user}:{}", expose(&server, password)?);
                headers.insert(
                    "authorization".to_string(),
                    format!("Basic {}", BASE64_STANDARD.encode(credentials)),
                );
            },
            // The `oauth_*` kinds get their token from the exchange in `connect_http_client`.
            Some(
                McpAuthConfig::None
                | McpAuthConfig::OauthClientSecret { .. }
                | McpAuthConfig::OauthPrivateKeyJwt { .. },
            )
            | None => {},
        }
        let oauth = match &cfg.auth {
            Some(auth) => oauth::credentials(&server, &cfg.url, auth)?,
            None => None,
        };
        Ok(Self {
            server,
            call_timeout: call_timeout(cfg.call_timeout_secs, defaults),
            run_deadline: None,
            startup_timeout: Duration::from_secs(
                cfg.startup_timeout_secs
                    .unwrap_or(DEFAULT_STARTUP_TIMEOUT_SECS),
            ),
            state: State::Pending(Config::Http(HttpConfig {
                url: cfg.url.clone(),
                bearer,
                oauth,
                redactor: None,
                headers,
            })),
        })
    }

    /// The limit for a call starting now: the call timeout, cut to what is
    /// left before the run deadline.
    fn effective_call_timeout(&self) -> Duration {
        self.run_deadline.map_or(self.call_timeout, |deadline| {
            self.call_timeout
                .min(deadline.saturating_duration_since(Instant::now()))
        })
    }
}

#[async_trait]
impl McpClient for RmcpClient {
    fn server_name(&self) -> &str {
        &self.server
    }

    async fn has_time_left(&self) -> bool {
        !self.effective_call_timeout().is_zero()
    }

    #[instrument(skip(self), fields(mcp.server = %self.server))]
    async fn initialize(&mut self) -> Result<Vec<McpTool>, McpError> {
        let config = match &self.state {
            State::Pending(cfg) => cfg,
            State::Connected { tools, .. } => {
                tracing::warn!("initialize called on already-connected client");
                return Ok(tools.clone());
            },
            State::Disconnected => {
                return Err(McpError::SpawnFailed {
                    server: self.server.clone(),
                    source: Box::new(std::io::Error::other(
                        "cannot re-initialize a disconnected client",
                    )),
                });
            },
        };

        // Dropping the startup on timeout drops the half-started process,
        // which kills its group.
        let started =
            tokio::time::timeout(self.startup_timeout, start_server(&self.server, config))
                .await
                .map_err(|_| McpError::HandshakeFailed {
                    server: self.server.clone(),
                    source: Box::new(McpStartupTimeout {
                        server: self.server.clone(),
                        limit_secs: self.startup_timeout.as_secs(),
                        limit: "startup_timeout_secs",
                    }),
                })??;
        let peer = started.service.peer().clone();

        let mcp_tools: Vec<McpTool> = started
            .tools
            .into_iter()
            .map(|t| McpTool {
                name: t.name.to_string(),
                description: t.description.as_deref().unwrap_or("").to_string(),
                schema: Value::Object((*t.input_schema).clone()),
            })
            .collect();

        tracing::debug!(tool_count = mcp_tools.len(), "mcp server initialized");
        self.state = State::Connected {
            peer,
            tools: mcp_tools.clone(),
            service: Some(started.service),
            process: started.process,
            renewal: started.renewal,
        };
        Ok(mcp_tools)
    }

    async fn call_tool(&self, tool: &str, args: Value) -> Result<McpToolCallResult, McpError> {
        let reply = self.call_tool_with_content(tool, args).await?;
        Ok(McpToolCallResult {
            ok: reply.ok,
            content: reply.text_blocks.join("\n"),
        })
    }

    #[instrument(name = "call_tool", skip(self, args), fields(mcp.server = %self.server, mcp.tool = %tool))]
    async fn call_tool_with_content(
        &self,
        tool: &str,
        args: Value,
    ) -> Result<McpToolReply, McpError> {
        let State::Connected { peer, .. } = &self.state else {
            return Err(McpError::CallFailed {
                server: self.server.clone(),
                tool: tool.to_string(),
                source: Box::new(std::io::Error::other(
                    "client is not connected — call initialize() first",
                )),
            });
        };

        let mut param = CallToolRequestParams::new(tool.to_owned());
        match args {
            Value::Object(obj) => param = param.with_arguments(obj),
            Value::Null => {},
            other => {
                return Err(McpError::CallFailed {
                    server: self.server.clone(),
                    tool: tool.to_string(),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "tool arguments must be a JSON object, got {}",
                            json_kind(&other)
                        ),
                    )),
                });
            },
        }

        // A zero-length timeout still lets a fast round trip finish, so a call
        // with no time left must not be sent at all.
        let limit = self.effective_call_timeout();
        if limit.is_zero() {
            tracing::debug!("run deadline already passed; tool call not sent");
            return Err(McpError::CallTimedOut {
                server: self.server.clone(),
                tool: tool.to_string(),
                after_secs: 0,
            });
        }

        // Dropping the in-flight call on timeout makes rmcp send
        // `notifications/cancelled` to the server.
        let result = tokio::time::timeout(limit, peer.call_tool(param))
            .await
            .map_err(|_| McpError::CallTimedOut {
                server: self.server.clone(),
                tool: tool.to_string(),
                after_secs: whole_secs_rounded_up(limit),
            })?
            .map_err(|e| McpError::CallFailed {
                server: self.server.clone(),
                tool: tool.to_string(),
                source: Box::new(e),
            })?;

        Ok(McpToolReply {
            ok: !result.is_error.unwrap_or(false),
            text_blocks: result.content.into_iter().map(content_text).collect(),
            structured_content: result.structured_content,
        })
    }

    #[instrument(skip(self), fields(mcp.server = %self.server))]
    async fn shutdown(&mut self) -> Result<(), McpError> {
        let (service, process) = match std::mem::replace(&mut self.state, State::Disconnected) {
            State::Connected {
                service, process, ..
            } => (service, process),
            State::Pending(_) | State::Disconnected => return Ok(()),
        };

        if let Some(svc) = service {
            // cancel() consumes the service; a JoinError means the task
            // panicked. Treat as a crash but don't propagate — shutdown
            // is best-effort. The bounded timeout protects against a
            // wedged child task that never returns from `cancel()`.
            match tokio::time::timeout(Duration::from_secs(MCP_CANCEL_TIMEOUT_SECS), svc.cancel())
                .await
            {
                Ok(Err(error)) => {
                    tracing::warn!(
                        mcp.server = %self.server,
                        cancelled = error.is_cancelled(),
                        "mcp shutdown task did not finish normally"
                    );
                },
                Err(_) => {
                    tracing::error!(
                        mcp.server = %self.server,
                        timeout_secs = MCP_CANCEL_TIMEOUT_SECS,
                        "MCP shutdown timed out; stopping the server process",
                    );
                },
                Ok(Ok(_quit_reason)) => {},
            }
        }
        if let Some(process) = process {
            process.stop(&self.server).await;
        }
        Ok(())
    }
}

/// A stdio server process, led by itself as a process group on Unix.
///
/// The leader stays unreaped until its group has been killed: reaping frees
/// its pid, and a group kill after that could hit whoever reuses the number.
/// Dropping it without [`stop`](Self::stop) kills the group at once.
#[derive(Debug)]
struct ServerProcess {
    child: Option<Box<dyn ChildWrapper>>,
}

impl ServerProcess {
    /// Give the server [`STDIO_EXIT_GRACE`] to exit on its own, then again
    /// after `SIGTERM`, then `SIGKILL` the group and reap the leader.
    async fn stop(mut self, server: &str) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if !exited_within(child.as_mut(), STDIO_EXIT_GRACE).await {
            terminate(child.as_ref(), server);
            exited_within(child.as_mut(), STDIO_EXIT_GRACE).await;
        }
        // Even after a clean exit the leader's reparented helpers
        // (`npx` -> `node`) are still in the group; this is what stops them.
        if let Err(e) = child.start_kill() {
            tracing::debug!(mcp.server = %server, error = %e, "killing mcp server group failed");
        }
        match tokio::time::timeout(STDIO_EXIT_GRACE, child.wait()).await {
            Ok(Ok(status)) => tracing::debug!(mcp.server = %server, %status, "mcp server reaped"),
            Ok(Err(e)) => {
                tracing::warn!(mcp.server = %server, error = %e, "reaping mcp server failed");
            },
            Err(_) => tracing::warn!(mcp.server = %server, "mcp server not reaped after SIGKILL"),
        }
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        // Still unreaped here, so the group id cannot have been reused.
        if let Some(child) = self.child.as_mut()
            && let Err(e) = child.start_kill()
        {
            tracing::debug!(error = %e, "killing mcp server group on drop failed");
        }
    }
}

/// Poll until the leader has exited or `limit` passes, without reaping it.
async fn exited_within(child: &mut dyn ChildWrapper, limit: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if has_exited(child) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Reports an exit without reaping. Where that is impossible (no `waitid`)
/// the grace period is skipped.
#[cfg(unix)]
fn has_exited(child: &mut dyn ChildWrapper) -> bool {
    use rustix::process::Pid;
    child
        .id()
        .and_then(|raw| i32::try_from(raw).ok())
        .and_then(Pid::from_raw)
        .and_then(crate::util::process_group::exited_unreaped)
        .unwrap_or(true)
}

/// No process groups to kill off Unix, so reaping early is harmless.
#[cfg(not(unix))]
fn has_exited(child: &mut dyn ChildWrapper) -> bool {
    child.try_wait().map_or(true, |status| status.is_some())
}

#[cfg(unix)]
fn terminate(child: &dyn ChildWrapper, server: &str) {
    use rustix::process::Signal;
    if let Err(e) = child.signal(Signal::TERM.as_raw()) {
        tracing::debug!(mcp.server = %server, error = %e, "SIGTERM to mcp server group failed");
    }
}

#[cfg(not(unix))]
fn terminate(_child: &dyn ChildWrapper, _server: &str) {}

/// A connected server: its service, and what keeps it alive.
struct Started {
    service: RunningService<RoleClient, ()>,
    process: Option<ServerProcess>,
    renewal: Option<RenewalTask>,
    tools: Vec<rmcp::model::Tool>,
}

/// Spawn or connect, complete the handshake and list the tools. Unbounded:
/// the caller times the whole startup.
async fn start_server(server_name: &str, config: &Config) -> Result<Started, McpError> {
    let (service, process, renewal) = match config {
        Config::Stdio(stdio) => {
            let (service, process) = spawn_stdio_client(server_name, stdio).await?;
            (service, Some(process), None)
        },
        Config::Http(http) => {
            let (service, renewal) = connect_http_client(server_name, http).await?;
            (service, None, renewal)
        },
    };
    let tools = service
        .peer()
        .list_all_tools()
        .await
        .map_err(|e| McpError::HandshakeFailed {
            server: server_name.to_string(),
            source: Box::new(e),
        })?;
    Ok(Started {
        service,
        process,
        renewal,
        tools,
    })
}

/// Spawn the server as a process-group leader and complete the handshake.
/// On a handshake failure the returned process is dropped here, so the
/// server and its helpers die with the error.
async fn spawn_stdio_client(
    server_name: &str,
    cfg: &StdioConfig,
) -> Result<(RunningService<RoleClient, ()>, ServerProcess), McpError> {
    if cfg.command.is_empty() {
        return Err(McpError::SpawnFailed {
            server: server_name.to_string(),
            source: Box::new(std::io::Error::other("command vector is empty")),
        });
    }

    let mut wrap = CommandWrap::from(server_command(cfg));
    #[cfg(unix)]
    wrap.wrap(ProcessGroup::leader());
    wrap.wrap(KillOnDrop);
    let mut child = wrap.spawn().map_err(|e| McpError::SpawnFailed {
        server: server_name.to_string(),
        source: Box::new(e),
    })?;
    tracing::debug!(process.pid = ?child.id(), "spawned mcp server as process-group leader");
    let (stdin, stdout, stderr) = (
        child.stdin().take(),
        child.stdout().take(),
        child.stderr().take(),
    );
    let process = ServerProcess { child: Some(child) };
    if let Some(stderr) = stderr {
        tokio::spawn(forward_stderr(
            server_name.to_string(),
            stderr,
            cfg.stderr_policy.clone(),
        ));
    }
    let (Some(stdin), Some(stdout)) = (stdin, stdout) else {
        return Err(McpError::SpawnFailed {
            server: server_name.to_string(),
            source: Box::new(std::io::Error::other(
                "server stdio pipes were not captured",
            )),
        });
    };

    let service =
        ().serve((stdout, stdin))
            .await
            .map_err(|e| McpError::HandshakeFailed {
                server: server_name.to_string(),
                source: Box::new(e),
            })?;

    Ok((service, process))
}

/// The server command with a scrubbed env and every stdio stream piped.
fn server_command(cfg: &StdioConfig) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(&cfg.command[0]);
    if cfg.command.len() > 1 {
        cmd.args(&cfg.command[1..]);
    }
    // Hard-isolate the child env from the parent's: the parent process
    // may carry secrets, build-artifact paths, or test harness state that
    // an MCP server has no business reading. Strip everything, then
    // re-introduce only the keys the operator declared in
    // `mcp_servers.<name>.env`. `PATH` is the one mandatory exception —
    // without it the kernel cannot resolve a bare command name like
    // `npx` or `uvx`, which is how every reference MCP server ships.
    cmd.env_clear();
    if let Ok(path_val) = std::env::var("PATH") {
        cmd.env("PATH", path_val);
    }
    for (k, v) in &cfg.env {
        cmd.env(k, v);
    }
    // stderr must not reach orno's own stderr (tracing JSON only), so pipe it
    // into debug logs; it can carry secrets, hence debug level.
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

async fn forward_stderr(server: String, stderr: tokio::process::ChildStderr, policy: StderrPolicy) {
    if policy.metadata_only {
        return forward_stderr_metadata(&server, stderr).await;
    }
    let mut lines = BufReader::new(stderr).lines();
    loop {
        match lines.next_line().await {
            Ok(Some(line)) => {
                let line = policy.redactor.as_ref().map_or_else(
                    || std::borrow::Cow::Borrowed(line.as_str()),
                    |redactor| redactor.redact(&line),
                );
                tracing::debug!(mcp.server = %server, line = %line, "mcp server stderr");
            },
            Ok(None) => break,
            Err(e) => {
                tracing::debug!(mcp.server = %server, error = %e, "mcp stderr read failed");
                break;
            },
        }
    }
}

async fn forward_stderr_metadata(server: &str, stderr: tokio::process::ChildStderr) {
    let mut reader = BufReader::new(stderr);
    let mut partial = 0usize;
    loop {
        let buffer = match reader.fill_buf().await {
            Ok(buffer) => buffer,
            Err(error) => {
                tracing::debug!(mcp.server = %server, error.kind = ?error.kind(), "mcp stderr read failed");
                break;
            },
        };
        if buffer.is_empty() {
            if partial > 0 {
                tracing::debug!(mcp.server = %server, stderr.bytes = partial, "mcp server stderr");
            }
            break;
        }
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let consumed = newline.map_or(buffer.len(), |offset| offset + 1);
        partial = partial.saturating_add(consumed);
        reader.consume(consumed);
        if newline.is_some() {
            tracing::debug!(mcp.server = %server, stderr.bytes = partial, "mcp server stderr");
            partial = 0;
        }
    }
}

fn call_timeout(server_secs: Option<u64>, defaults: Option<&McpDefaults>) -> Duration {
    let secs = server_secs
        .or_else(|| defaults.and_then(|defaults| defaults.call_timeout_secs))
        .unwrap_or(DEFAULT_CALL_TIMEOUT_SECS);
    Duration::from_secs(secs)
}

/// A deadline cut leaves a fractional limit; reporting it rounded down could say `0s`.
fn whole_secs_rounded_up(limit: Duration) -> u64 {
    limit.as_secs() + u64::from(limit.subsec_nanos() > 0)
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

fn content_text(block: ContentBlock) -> String {
    match block {
        ContentBlock::Text(content) => content.text,
        ContentBlock::Image(_) => "[image content omitted]".into(),
        ContentBlock::Audio(_) => "[audio content omitted]".into(),
        _ => "[non-text content omitted]".into(),
    }
}

/// Open a streamable-HTTP MCP session against `cfg.url` and complete the
/// MCP handshake. Bearer tokens are passed as the rmcp transport's
/// `auth_header` (rmcp prepends `Bearer ` itself); `cfg.headers`, basic
/// auth included, are forwarded as `custom_headers` on every request.
async fn connect_http_client(
    server_name: &str,
    cfg: &HttpConfig,
) -> Result<(RunningService<RoleClient, ()>, Option<RenewalTask>), McpError> {
    let mut transport_cfg = StreamableHttpClientTransportConfig::with_uri(cfg.url.as_str());

    if let Some(token) = &cfg.bearer {
        transport_cfg = transport_cfg.auth_header(token.clone());
    }

    if !cfg.headers.is_empty() {
        let custom = build_custom_headers(server_name, &cfg.headers)?;
        transport_cfg = transport_cfg.custom_headers(custom);
    }

    let Some(credentials) = &cfg.oauth else {
        let service = serve_transport(server_name, build_http_transport(transport_cfg)).await?;
        return Ok((service, None));
    };
    // A failed handshake drops `renewal` with this frame, which stops the task.
    let Authorized { client, renewal } = oauth::authorize(
        server_name,
        &cfg.url,
        credentials.clone(),
        cfg.redactor.clone(),
    )
    .await?;
    let transport = StreamableHttpClientTransport::with_client(client, transport_cfg);
    Ok((
        serve_transport(server_name, transport).await?,
        Some(renewal),
    ))
}

async fn serve_transport(
    server_name: &str,
    transport: impl Transport<RoleClient> + 'static,
) -> Result<RunningService<RoleClient, ()>, McpError> {
    ().serve(transport)
        .await
        .map_err(|e| McpError::HandshakeFailed {
            server: server_name.to_string(),
            source: Box::new(e),
        })
}

/// Convert the schema's `BTreeMap<String, String>` headers into rmcp's
/// `HashMap<HeaderName, HeaderValue>`. Either an invalid header name or
/// a non-ASCII / control-character value surfaces as a single
/// `HandshakeFailed` so the caller sees the same failure shape as a
/// real connection-time rejection — handlers don't need a separate
/// "bad config" branch.
fn build_custom_headers(
    server_name: &str,
    headers: &BTreeMap<String, String>,
) -> Result<HashMap<HeaderName, HeaderValue>, McpError> {
    let mut out = HashMap::with_capacity(headers.len());
    for (k, v) in headers {
        let name = HeaderName::try_from(k.as_str()).map_err(|e| McpError::HandshakeFailed {
            server: server_name.to_string(),
            source: Box::new(std::io::Error::other(format!(
                "invalid http header name `{k}`: {e}"
            ))),
        })?;
        let value = HeaderValue::try_from(v.as_str()).map_err(|e| McpError::HandshakeFailed {
            server: server_name.to_string(),
            source: Box::new(std::io::Error::other(format!(
                "invalid http header value for `{k}`: {e}"
            ))),
        })?;
        out.insert(name, value);
    }
    Ok(out)
}

/// Concrete reqwest-backed transport construction kept in its own
/// function so the generic parameter on `StreamableHttpClientTransport`
/// stays out of `connect_http_client`'s signature.
fn build_http_transport(
    config: StreamableHttpClientTransportConfig,
) -> impl Transport<RoleClient> + 'static {
    StreamableHttpClientTransport::<reqwest::Client>::from_config(config)
}
