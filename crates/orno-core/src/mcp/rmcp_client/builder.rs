//! Constructors, builder methods, and `Debug` implementation for [`RmcpClient`].

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Mutex as AsyncMutex;

use crate::error::McpError;
use crate::events::Redactor;
use crate::pipeline::schema::{McpAuthConfig, McpDefaults, McpHttpConfig, McpStdioConfig};

use super::super::InvalidMcpTimeout;
#[cfg(not(feature = "mcp-auth"))]
use super::config::oauth_refused;
use super::config::{
    Config, DEFAULT_CALL_TIMEOUT_SECS, DEFAULT_STARTUP_TIMEOUT_SECS, HostPipes, HttpConfig,
    StderrPolicy, StdioConfig, call_timeout, expose, expose_all, non_zero, startup_timeout,
};
#[cfg(feature = "mcp-auth")]
use super::oauth;
use super::{RmcpClient, State};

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
}
