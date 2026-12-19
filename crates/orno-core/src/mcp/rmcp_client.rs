//! Concrete `McpClient` implementation backed by the `rmcp` crate.
//!
//! No `rmcp::*` types appear in `pub` items — all rmcp interaction is hidden
//! behind `McpClient`. Errors from rmcp are mapped into [`McpError`] variants
//! at this boundary so callers never depend on rmcp's error hierarchy.
//!
//! # Lifecycle
//! 1. Construct with [`new_stdio`][RmcpClient::new_stdio],
//!    [`new_http`][RmcpClient::new_http], or
//!    [`from_pipes`][RmcpClient::from_pipes] for a server the host spawned.
//! 2. Call [`initialize`][super::McpClient::initialize] to spawn/connect and
//!    cache tools, all within the server's `startup_timeout_secs`; a repeat
//!    call returns the cached list.
//!    Optionally bound every call by the run's end with
//!    [`with_run_deadline`][RmcpClient::with_run_deadline].
//! 3. Call [`call_tool`][super::McpClient::call_tool] any number of times.
//! 4. Call [`shutdown`][super::McpClient::shutdown] at run end.

use std::collections::{BTreeMap, HashMap};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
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
use rmcp::service::{RoleClient, RunningService};
#[cfg(feature = "mcp-auth")]
use rmcp::transport::auth::ClientCredentialsConfig;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::{StreamableHttpClientTransport, Transport};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncWrite, BufReader};
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use tracing::instrument;
use tracing::instrument::WithSubscriber as _;

#[cfg(feature = "mcp-auth")]
mod oauth;
#[cfg(feature = "mcp-auth")]
use self::oauth::RenewalTask;
use crate::error::{McpError, McpStartupTimeout};
use crate::events::Redactor;
use crate::pipeline::schema::{McpAuthConfig, McpDefaults, McpHttpConfig, McpStdioConfig};
use crate::pipeline::secret::SecretString;

use super::{
    InvalidMcpTimeout, McpClient, McpProtocolError, McpTool, McpToolCallResult, McpToolReply,
};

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
const STDERR_DRAIN_GRACE: Duration = Duration::from_millis(250);
const STDERR_PREFIX_BYTES: usize = 4096;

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
    #[cfg(feature = "mcp-auth")]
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
    Pending,
    Connected {
        /// `tools/list` result, returned again if `initialize` is repeated.
        tools: Vec<McpTool>,
        service: Box<RunningService<RoleClient, ()>>,
        /// The stdio server's process; `None` for HTTP.
        process: Option<ServerProcess>,
        /// Keeps an `OAuth` token fresh; `None` without `OAuth`.
        #[cfg(feature = "mcp-auth")]
        renewal: Option<RenewalTask>,
    },
    Disconnected,
}

enum Config {
    Stdio(StdioConfig),
    Http(HttpConfig),
    /// A host-owned server's stdout and stdin; the first `initialize` takes them.
    Pipes(Mutex<Option<HostPipes>>),
}

struct HostPipes {
    reader: Box<dyn AsyncRead + Send + Unpin>,
    writer: Box<dyn AsyncWrite + Send + Unpin>,
}

/// MCP client backed by `rmcp`. The concrete transport (stdio or HTTP) is
/// selected at construction time; connecting is deferred to
/// [`initialize`][McpClient::initialize] so callers can construct the client
/// before the runner starts and then open connections as a batch.
pub struct RmcpClient {
    server: String,
    /// `None` leaves a call bounded only by `run_deadline`, if set.
    call_timeout: Option<Duration>,
    /// When set, no call runs past this instant, whatever `call_timeout` says.
    run_deadline: Option<Instant>,
    /// `None` leaves the startup unbounded.
    startup_timeout: Option<Duration>,
    metadata_only_tracing: bool,
    config: Config,
    // Tool calls only take the state lock while cloning the connected peer.
    lifecycle: AsyncMutex<()>,
    state: Mutex<State>,
}

/// Debug-prints a limit as a bare duration (`2s`), or `off` when switched off.
struct Limit(Option<Duration>);

impl std::fmt::Debug for Limit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(limit) => limit.fmt(f),
            None => f.write_str("off"),
        }
    }
}

impl std::fmt::Debug for RmcpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let transport = match &self.config {
            Config::Stdio(_) => "stdio",
            Config::Http(_) => "http",
            Config::Pipes(_) => "pipes",
        };
        let connected = matches!(*self.lock_state(), State::Connected { .. });
        f.debug_struct("RmcpClient")
            .field("server", &self.server)
            .field("transport", &transport)
            .field("call_timeout", &Limit(self.call_timeout))
            .field("run_deadline", &self.run_deadline)
            .field("startup_timeout", &Limit(self.startup_timeout))
            .field("connected", &connected)
            .finish_non_exhaustive()
    }
}

impl RmcpClient {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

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
            call_timeout: Some(call_timeout(cfg.call_timeout_secs, defaults)),
            run_deadline: None,
            startup_timeout: Some(startup_timeout(cfg.startup_timeout_secs)),
            metadata_only_tracing: false,
            config: Config::Stdio(StdioConfig {
                command: cfg.command.clone(),
                env,
                stderr_policy: StderrPolicy::default(),
            }),
            lifecycle: AsyncMutex::new(()),
            state: Mutex::new(State::Pending),
        })
    }

    /// Construct over the stdio pipes of a server the host spawned: `reader` is
    /// its stdout, `writer` its stdin. Call and startup timeouts default to 30s.
    ///
    /// orno never spawns, signals, waits on or kills that process and does not
    /// read its stderr; the host owns its lifecycle. `shutdown` only closes
    /// orno's ends of the pipes, and the pipes serve one `initialize` attempt.
    #[must_use]
    pub fn from_pipes<R, W>(server: String, reader: R, writer: W) -> Self
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        Self {
            server,
            call_timeout: Some(Duration::from_secs(DEFAULT_CALL_TIMEOUT_SECS)),
            run_deadline: None,
            startup_timeout: Some(Duration::from_secs(DEFAULT_STARTUP_TIMEOUT_SECS)),
            metadata_only_tracing: false,
            config: Config::Pipes(Mutex::new(Some(HostPipes {
                reader: Box::new(reader),
                writer: Box::new(writer),
            }))),
            lifecycle: AsyncMutex::new(()),
            state: Mutex::new(State::Pending),
        }
    }

    /// Replace the resolved per-call timeout. `None` switches it off, leaving a
    /// call bounded only by [`with_run_deadline`](Self::with_run_deadline), if set.
    ///
    /// Errors: [`InvalidMcpTimeout`] for `Some(Duration::ZERO)`.
    pub fn with_call_timeout(mut self, limit: Option<Duration>) -> Result<Self, InvalidMcpTimeout> {
        self.call_timeout = non_zero(limit, "call_timeout")?;
        Ok(self)
    }

    /// Replace the resolved startup timeout. `None` switches it off, so spawn,
    /// handshake and tool listing may take as long as the server needs.
    ///
    /// Errors: [`InvalidMcpTimeout`] for `Some(Duration::ZERO)`.
    pub fn with_startup_timeout(
        mut self,
        limit: Option<Duration>,
    ) -> Result<Self, InvalidMcpTimeout> {
        self.startup_timeout = non_zero(limit, "startup_timeout")?;
        Ok(self)
    }

    /// Configure diagnostics for a shared stdio server before starting it.
    #[must_use]
    pub fn with_stderr_policy(mut self, redactor: Arc<Redactor>, metadata_only: bool) -> Self {
        if let Config::Stdio(config) = &mut self.config {
            config.stderr_policy = StderrPolicy {
                redactor: Some(redactor),
                metadata_only,
            };
        }
        self
    }

    pub(crate) fn with_metadata_only_tracing(mut self, enabled: bool) -> Self {
        self.metadata_only_tracing = enabled;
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
    /// Without the `mcp-auth` feature there are no such tokens, so it does nothing.
    #[must_use]
    pub fn with_redactor(mut self, redactor: Arc<Redactor>) -> Self {
        if let Config::Http(config) = &mut self.config {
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
    /// is a secret reference that was never resolved, or for an `oauth_*`
    /// auth kind in a build without the `mcp-auth` feature.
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
            #[cfg(not(feature = "mcp-auth"))]
            Some(McpAuthConfig::OauthClientSecret { .. }) => {
                return Err(oauth_refused(server, "oauth_client_secret"));
            },
            #[cfg(not(feature = "mcp-auth"))]
            Some(McpAuthConfig::OauthPrivateKeyJwt { .. }) => {
                return Err(oauth_refused(server, "oauth_private_key_jwt"));
            },
            // The `oauth_*` kinds get their token from the exchange in `connect_http_client`.
            #[cfg(feature = "mcp-auth")]
            Some(
                McpAuthConfig::OauthClientSecret { .. } | McpAuthConfig::OauthPrivateKeyJwt { .. },
            ) => {},
            Some(McpAuthConfig::None) | None => {},
        }
        #[cfg(feature = "mcp-auth")]
        let oauth = match &cfg.auth {
            Some(auth) => oauth::credentials(&server, &cfg.url, auth)?,
            None => None,
        };
        Ok(Self {
            server,
            call_timeout: Some(call_timeout(cfg.call_timeout_secs, defaults)),
            run_deadline: None,
            startup_timeout: Some(startup_timeout(cfg.startup_timeout_secs)),
            metadata_only_tracing: false,
            config: Config::Http(HttpConfig {
                url: cfg.url.clone(),
                bearer,
                #[cfg(feature = "mcp-auth")]
                oauth,
                redactor: None,
                headers,
            }),
            lifecycle: AsyncMutex::new(()),
            state: Mutex::new(State::Pending),
        })
    }

    /// The limit for a call starting now: the call timeout, cut to what is
    /// left before the run deadline; `None` when neither bounds the call.
    fn effective_call_timeout(&self) -> Option<Duration> {
        let left = self
            .run_deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()));
        match (self.call_timeout, left) {
            (Some(limit), Some(left)) => Some(limit.min(left)),
            (limit, left) => limit.or(left),
        }
    }
}

#[async_trait]
impl McpClient for RmcpClient {
    fn server_name(&self) -> &str {
        &self.server
    }

    async fn has_time_left(&self) -> bool {
        self.effective_call_timeout()
            .is_none_or(|limit| !limit.is_zero())
    }

    #[instrument(skip(self), fields(mcp.server = %self.server))]
    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        let _lifecycle = self.lifecycle.lock().await;
        match &*self.lock_state() {
            State::Pending => {},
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
        }

        #[cfg(feature = "mcp-auth")]
        let mut renewal = None;
        let start = start_server(
            &self.server,
            &self.config,
            #[cfg(feature = "mcp-auth")]
            &mut renewal,
        );
        let start = async {
            if self.metadata_only_tracing {
                // rmcp's spawned tasks still use the host's global subscriber.
                start.with_subscriber(tracing::Dispatch::none()).await
            } else {
                start.await
            }
        };
        let started = match self.startup_timeout {
            Some(limit) => tokio::time::timeout(limit, start)
                .await
                .unwrap_or_else(|_| {
                    Err(McpError::HandshakeFailed {
                        server: self.server.clone(),
                        source: Box::new(McpStartupTimeout {
                            server: self.server.clone(),
                            limit_secs: whole_secs_rounded_up(limit),
                            limit: "startup_timeout_secs",
                        }),
                    })
                }),
            None => start.await,
        };
        #[cfg(feature = "mcp-auth")]
        if started.is_err()
            && let Some(renewal) = &mut renewal
        {
            renewal.stop().await;
        }
        let started = started?;
        #[cfg(feature = "mcp-auth")]
        let _history = started.oauth_history;

        let mcp_tools = started.tools;
        tracing::debug!(tool_count = mcp_tools.len(), "mcp server initialized");
        *self.lock_state() = State::Connected {
            tools: mcp_tools.clone(),
            service: Box::new(started.service),
            process: started.process,
            #[cfg(feature = "mcp-auth")]
            renewal,
        };
        Ok(mcp_tools)
    }

    async fn call_tool(&self, tool: &str, args: Value) -> Result<McpToolCallResult, McpError> {
        let reply = self.call_tool_with_content(tool, args).await?;
        Ok(crate::tool::mcp_handler::flatten_reply(reply))
    }

    #[instrument(name = "call_tool", skip(self, args), fields(mcp.server = %self.server, mcp.tool = %tool))]
    async fn call_tool_with_content(
        &self,
        tool: &str,
        args: Value,
    ) -> Result<McpToolReply, McpError> {
        #[cfg(feature = "mcp-auth")]
        let oauth;
        let peer = {
            let state = self.lock_state();
            let State::Connected {
                service,
                #[cfg(feature = "mcp-auth")]
                renewal,
                ..
            } = &*state
            else {
                return Err(McpError::CallFailed {
                    server: self.server.clone(),
                    tool: tool.to_string(),
                    source: Box::new(std::io::Error::other(
                        "client is not connected — call initialize() first",
                    )),
                });
            };
            #[cfg(feature = "mcp-auth")]
            {
                oauth = renewal.as_ref().map(|renewal| {
                    (
                        Arc::clone(&renewal.redactor),
                        renewal.redactor.protect_oauth_history(),
                    )
                });
            }
            service.peer().clone()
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
        if limit.is_some_and(|limit| limit.is_zero()) {
            tracing::debug!("run deadline already passed; tool call not sent");
            return Err(McpError::CallTimedOut {
                server: self.server.clone(),
                tool: tool.to_string(),
                after_secs: 0,
            });
        }

        // Dropping the in-flight call on timeout makes rmcp send
        // `notifications/cancelled` to the server.
        #[cfg(feature = "mcp-auth")]
        let oauth_redactor = oauth.as_ref().map(|(redactor, _)| redactor.as_ref());
        let call = peer.call_tool(param);
        let result = match limit {
            Some(limit) => {
                tokio::time::timeout(limit, call)
                    .await
                    .map_err(|_| McpError::CallTimedOut {
                        server: self.server.clone(),
                        tool: tool.to_string(),
                        after_secs: whole_secs_rounded_up(limit),
                    })?
            },
            None => call.await,
        }
        .map_err(|e| {
            let error = McpError::CallFailed {
                server: self.server.clone(),
                tool: tool.to_string(),
                source: Box::new(e),
            };
            #[cfg(feature = "mcp-auth")]
            let error = if let Some(redactor) = oauth_redactor {
                oauth::protect_failure(error, redactor)
            } else {
                error
            };
            error
        })?;

        let reply = McpToolReply {
            ok: !result.is_error.unwrap_or(false),
            text_blocks: result.content.into_iter().map(content_text).collect(),
            structured_content: result.structured_content,
        };
        #[cfg(feature = "mcp-auth")]
        let reply = if let Some(redactor) = oauth_redactor {
            oauth::protect_reply(reply, redactor)
        } else {
            reply
        };
        Ok(reply)
    }

    #[instrument(skip(self), fields(mcp.server = %self.server))]
    async fn shutdown(&self) -> Result<(), McpError> {
        let _lifecycle = self.lifecycle.lock().await;
        if let Config::Pipes(pipes) = &self.config {
            pipes.lock().unwrap_or_else(PoisonError::into_inner).take();
        }
        let State::Connected {
            service,
            process,
            #[cfg(feature = "mcp-auth")]
            mut renewal,
            ..
        } = std::mem::replace(&mut *self.lock_state(), State::Disconnected)
        else {
            return Ok(());
        };
        #[cfg(feature = "mcp-auth")]
        let _history = if let Some(renewal) = &mut renewal {
            let history = renewal.redactor.protect_oauth_history();
            renewal.stop().await;
            Some(history)
        } else {
            None
        };

        // cancel() consumes the service; a JoinError means the task
        // panicked. Treat as a crash but don't propagate — shutdown
        // is best-effort. The bounded timeout protects against a
        // wedged child task that never returns from `cancel()`.
        match tokio::time::timeout(
            Duration::from_secs(MCP_CANCEL_TIMEOUT_SECS),
            service.cancel(),
        )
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
    stderr: Option<StderrReader>,
}

impl ServerProcess {
    /// Give the server [`STDIO_EXIT_GRACE`] to exit on its own, then again
    /// after `SIGTERM`, then `SIGKILL` the group and reap the leader.
    async fn stop(mut self, server: &str) {
        let Some(child) = self.child.as_mut() else {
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
        self.child = None;
        if let Some(stderr) = self.stderr.take() {
            stderr.join().await;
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
    #[cfg(feature = "mcp-auth")]
    oauth_history: Option<Arc<()>>,
    tools: Vec<McpTool>,
}

impl Started {
    /// A handshake-complete server whose tools are not listed yet.
    fn new(service: RunningService<RoleClient, ()>, process: Option<ServerProcess>) -> Self {
        Self {
            service,
            process,
            #[cfg(feature = "mcp-auth")]
            oauth_history: None,
            tools: Vec::new(),
        }
    }

    async fn list_tools(
        &mut self,
        server_name: &str,
        #[cfg(feature = "mcp-auth")] redactor: Option<&Redactor>,
    ) -> Result<(), McpError> {
        let tools: Vec<McpTool> = self
            .service
            .peer()
            .list_all_tools()
            .await
            .map_err(|e| {
                let error = McpError::HandshakeFailed {
                    server: server_name.to_string(),
                    source: Box::new(e),
                };
                #[cfg(feature = "mcp-auth")]
                let error = if let Some(redactor) = redactor {
                    oauth::protect_failure(error, redactor)
                } else {
                    error
                };
                error
            })?
            .into_iter()
            .map(|tool| McpTool {
                name: tool.name.to_string(),
                description: tool.description.as_deref().unwrap_or("").to_string(),
                schema: Value::Object((*tool.input_schema).clone()),
            })
            .collect();
        #[cfg(feature = "mcp-auth")]
        let tools = if let Some(redactor) = redactor {
            oauth::protect_tools(tools, server_name, redactor)?
        } else {
            tools
        };
        self.tools = tools;
        Ok(())
    }
}

/// Spawn or connect, complete the handshake and list the tools. Unbounded:
/// the caller times the whole startup.
async fn start_server(
    server_name: &str,
    config: &Config,
    #[cfg(feature = "mcp-auth")] renewal: &mut Option<RenewalTask>,
) -> Result<Started, McpError> {
    let mut started = match config {
        Config::Stdio(stdio) => {
            let (service, process) = spawn_stdio_client(server_name, stdio).await?;
            Started::new(service, Some(process))
        },
        Config::Http(http) => {
            connect_http_client(
                server_name,
                http,
                #[cfg(feature = "mcp-auth")]
                renewal,
            )
            .await?
        },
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
            tracing::debug!("connecting to a host-spawned mcp server over its pipes");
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
    started
        .list_tools(
            server_name,
            #[cfg(feature = "mcp-auth")]
            renewal.as_ref().map(|task| task.redactor.as_ref()),
        )
        .await?;
    Ok(started)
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
    let process = ServerProcess {
        child: Some(child),
        stderr: stderr.map(|stderr| {
            StderrReader(tokio::spawn(forward_stderr(
                server_name.to_string(),
                stderr,
                cfg.stderr_policy.clone(),
            )))
        }),
    };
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

#[derive(Debug)]
struct StderrReader(JoinHandle<()>);

impl StderrReader {
    async fn join(mut self) {
        if tokio::time::timeout(STDERR_DRAIN_GRACE, &mut self.0)
            .await
            .is_err()
        {
            self.0.abort();
            drop((&mut self.0).await);
        }
    }
}

impl Drop for StderrReader {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn forward_stderr(server: String, stderr: tokio::process::ChildStderr, policy: StderrPolicy) {
    let mut reader = BufReader::new(stderr);
    let mut prefix = Vec::new();
    let mut bytes = 0usize;
    loop {
        let buffer = match reader.fill_buf().await {
            Ok(buffer) => buffer,
            Err(error) => {
                tracing::debug!(mcp.server = %server, error.kind = ?error.kind(), "mcp stderr read failed");
                break;
            },
        };
        if buffer.is_empty() {
            if bytes > 0 {
                log_stderr_line(&server, &policy, &prefix, bytes, false);
            }
            break;
        }
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let length = newline.unwrap_or(buffer.len());
        if !policy.metadata_only {
            let keep = length.min(STDERR_PREFIX_BYTES - prefix.len());
            prefix.extend_from_slice(&buffer[..keep]);
        }
        let consumed = length + usize::from(newline.is_some());
        bytes = bytes.saturating_add(consumed);
        reader.consume(consumed);
        if newline.is_some() {
            log_stderr_line(&server, &policy, &prefix, bytes, true);
            prefix.clear();
            bytes = 0;
        }
    }
}

fn log_stderr_line(
    server: &str,
    policy: &StderrPolicy,
    prefix: &[u8],
    bytes: usize,
    newline: bool,
) {
    let truncated = bytes - usize::from(newline) > prefix.len();
    // A clipped secret can evade matching against the full value.
    if policy.metadata_only || (truncated && policy.redactor.as_ref().is_some_and(|r| !r.is_noop()))
    {
        tracing::debug!(mcp.server = %server, stderr.bytes = bytes, "mcp server stderr");
        return;
    }
    let prefix = if newline && !truncated {
        prefix.strip_suffix(b"\r").unwrap_or(prefix)
    } else {
        prefix
    };
    let line = String::from_utf8_lossy(prefix);
    let line = policy.redactor.as_ref().map_or_else(
        || std::borrow::Cow::Borrowed(line.as_ref()),
        |redactor| redactor.redact(&line),
    );
    tracing::debug!(mcp.server = %server, stderr.bytes = bytes, stderr.truncated = truncated, %line, "mcp server stderr");
}

fn call_timeout(server_secs: Option<u64>, defaults: Option<&McpDefaults>) -> Duration {
    let secs = server_secs
        .or_else(|| defaults.and_then(|defaults| defaults.call_timeout_secs))
        .unwrap_or(DEFAULT_CALL_TIMEOUT_SECS);
    Duration::from_secs(secs)
}

fn startup_timeout(server_secs: Option<u64>) -> Duration {
    Duration::from_secs(server_secs.unwrap_or(DEFAULT_STARTUP_TIMEOUT_SECS))
}

/// A zero limit would cut every step at once, so only `None` means off.
fn non_zero(
    limit: Option<Duration>,
    setting: &'static str,
) -> Result<Option<Duration>, InvalidMcpTimeout> {
    if limit.is_some_and(|limit| limit.is_zero()) {
        return Err(InvalidMcpTimeout { setting });
    }
    Ok(limit)
}

/// Why an `oauth_*` server is refused; compiled under `mcp` so the default build tests it.
#[cfg_attr(
    all(feature = "mcp-auth", not(test)),
    expect(dead_code, reason = "only the build without `mcp-auth` refuses OAuth")
)]
fn missing_mcp_auth_message(server: &str, auth_kind: &str) -> String {
    format!(
        "MCP server `{server}` uses `{auth_kind}` auth but this orno-core build lacks \
         the `mcp-auth` cargo feature"
    )
}

#[cfg(not(feature = "mcp-auth"))]
fn oauth_refused(server: String, auth_kind: &str) -> McpError {
    let message = missing_mcp_auth_message(&server, auth_kind);
    McpError::HandshakeFailed {
        server,
        source: Box::new(std::io::Error::other(message)),
    }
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
    #[cfg(feature = "mcp-auth")] renewal: &mut Option<RenewalTask>,
) -> Result<Started, McpError> {
    let mut transport_cfg = StreamableHttpClientTransportConfig::with_uri(cfg.url.as_str());

    if let Some(token) = &cfg.bearer {
        transport_cfg = transport_cfg.auth_header(token.clone());
    }

    if !cfg.headers.is_empty() {
        let custom = build_custom_headers(server_name, &cfg.headers)?;
        transport_cfg = transport_cfg.custom_headers(custom);
    }

    #[cfg(feature = "mcp-auth")]
    if let Some(credentials) = &cfg.oauth {
        let redactor = cfg.redactor.clone().unwrap_or_default();
        let client = oauth::authorize(
            server_name,
            &cfg.url,
            credentials.clone(),
            Arc::clone(&redactor),
            renewal,
        )
        .await?;
        // Before the first transport request, only live leases need to stay registered.
        let history = redactor.protect_oauth_history();
        let transport = StreamableHttpClientTransport::with_client(client, transport_cfg);
        let service = serve_transport(server_name, transport)
            .await
            .map_err(|error| oauth::protect_failure(error, &redactor))?;
        let mut started = Started::new(service, None);
        started.oauth_history = Some(history);
        return Ok(started);
    }
    let service = serve_transport(server_name, build_http_transport(transport_cfg)).await?;
    Ok(Started::new(service, None))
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

#[cfg(test)]
mod tests {
    use super::{StderrReader, missing_mcp_auth_message};

    #[tokio::test]
    async fn shutdown_joins_or_aborts_stderr_reader() {
        for hung in [false, true] {
            let (entered, started) = tokio::sync::oneshot::channel();
            let (finished, mut dropped) = tokio::sync::oneshot::channel::<()>();
            let task = tokio::spawn(async move {
                let _finish_on_drop = finished;
                entered.send(()).unwrap();
                if hung {
                    std::future::pending::<()>().await;
                }
            });
            started.await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(2), StderrReader(task).join())
                .await
                .expect("reader teardown is bounded");
            assert!(matches!(
                dropped.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed)
            ));
        }
    }

    // Runs in the default build, where the refusal itself is compiled out.
    #[rstest::rstest]
    #[case::client_secret("oauth_client_secret")]
    #[case::private_key_jwt("oauth_private_key_jwt")]
    fn missing_mcp_auth_message_names_server_kind_and_feature(#[case] auth_kind: &str) {
        let message = missing_mcp_auth_message("search-api", auth_kind);

        assert!(message.contains("search-api"), "{message}");
        assert!(message.contains(auth_kind), "{message}");
        assert!(message.contains("mcp-auth"), "{message}");
        assert!(
            !message.to_lowercase().contains("rmcp"),
            "the refusal must not leak the transport crate: {message}"
        );
    }
}
