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

mod builder;
mod config;
mod http;
#[cfg(feature = "mcp-auth")]
mod oauth;
mod process;
mod start;

#[cfg(feature = "mcp-auth")]
use std::sync::Arc;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rmcp::model::CallToolRequestParams;
use rmcp::service::{RoleClient, RunningService};
use serde_json::Value;
use tokio::sync::Mutex as AsyncMutex;
use tracing::instrument;
use tracing::instrument::WithSubscriber as _;

#[cfg(feature = "mcp-auth")]
use self::oauth::RenewalTask;
use crate::error::{McpError, McpStartupTimeout};

use super::{McpClient, McpProtocolError, McpTool, McpToolCallResult, McpToolReply};
use config::{Config, MCP_CANCEL_TIMEOUT_SECS, content_text, json_kind, whole_secs_rounded_up};
use process::ServerProcess;
use start::start_server;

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

impl RmcpClient {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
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
        Ok(super::flatten_reply(reply))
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

#[cfg(test)]
mod tests;
