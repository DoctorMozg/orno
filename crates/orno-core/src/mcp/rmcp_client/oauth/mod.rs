//! `OAuth` 2.0 client credentials for http MCP servers.
//!
//! The exchange driver discovers the token endpoint and renews credentials.
//! The MCP transport draws only from the independently installed token.

mod driver;
mod http_client;
mod protect;

use std::sync::Arc;

use rmcp::transport::JwtSigningAlgorithm;
use rmcp::transport::auth::ClientCredentialsConfig;
use tokio::sync::oneshot;
use tracing::instrument::WithSubscriber as _;

use super::super::{McpTool, McpToolReply};
use super::config::expose;
use crate::error::{McpAuthFailure, McpError};
use crate::events::Redactor;
use crate::pipeline::schema::{JwtAlgorithm, McpAuthConfig};

use driver::Driver;
pub(super) use http_client::AuthorizedHttpClient;
pub(super) use protect::protect_failure;
use protect::{protect_reply, protect_tools};

/// The rmcp config for an `oauth_*` auth block, or `None` for other kinds.
///
/// Errors: `McpError::HandshakeFailed` when a secret handle is unresolved.
pub(super) fn credentials(
    server: &str,
    url: &str,
    auth: &McpAuthConfig,
) -> Result<Option<ClientCredentialsConfig>, McpError> {
    let config = match auth {
        McpAuthConfig::OauthClientSecret {
            client_id,
            client_secret,
            scopes,
            resource,
        } => ClientCredentialsConfig::ClientSecret {
            client_id: client_id.clone(),
            client_secret: expose(server, client_secret)?.to_string(),
            scopes: scopes.clone(),
            resource: Some(resource.clone().unwrap_or_else(|| url.to_string())),
        },
        McpAuthConfig::OauthPrivateKeyJwt {
            client_id,
            private_key,
            algorithm,
            audience,
            scopes,
            resource,
        } => ClientCredentialsConfig::PrivateKeyJwt {
            client_id: client_id.clone(),
            signing_key: expose(server, private_key)?.as_bytes().to_vec(),
            signing_algorithm: signing_algorithm(*algorithm),
            token_endpoint_audience: audience.clone(),
            scopes: scopes.clone(),
            resource: Some(resource.clone().unwrap_or_else(|| url.to_string())),
        },
        _ => return Ok(None),
    };
    Ok(Some(config))
}

fn signing_algorithm(algorithm: JwtAlgorithm) -> JwtSigningAlgorithm {
    match algorithm {
        JwtAlgorithm::Rs256 => JwtSigningAlgorithm::RS256,
        JwtAlgorithm::Rs384 => JwtSigningAlgorithm::RS384,
        JwtAlgorithm::Rs512 => JwtSigningAlgorithm::RS512,
        JwtAlgorithm::Es256 => JwtSigningAlgorithm::ES256,
        JwtAlgorithm::Es384 => JwtSigningAlgorithm::ES384,
    }
}

/// Holds the optional background `OAuth` token-renewal task and redaction policy.
pub(super) struct OauthGuard(Option<RenewalTask>);

/// Per-call `OAuth` redaction handle and history lease captured under the state lock.
pub(super) struct OauthCallGuard(Option<(Arc<Redactor>, Arc<()>)>);

/// Keeps historical `OAuth` tokens registered with the redactor while held.
pub(super) struct OauthHistoryLease {
    _lease: Option<Arc<()>>,
}

impl OauthHistoryLease {
    pub(super) fn none() -> Self {
        Self { _lease: None }
    }

    pub(super) fn new(lease: Arc<()>) -> Self {
        Self {
            _lease: Some(lease),
        }
    }
}

impl OauthGuard {
    pub(super) fn none() -> Self {
        Self(None)
    }

    pub(super) fn call_guard(&self) -> OauthCallGuard {
        OauthCallGuard(self.0.as_ref().map(|renewal| {
            (
                Arc::clone(&renewal.redactor),
                renewal.redactor.protect_oauth_history(),
            )
        }))
    }

    pub(super) fn protect_failure(&self, error: McpError) -> McpError {
        if let Some(renewal) = &self.0 {
            protect_failure(error, &renewal.redactor)
        } else {
            error
        }
    }

    pub(super) fn protect_tools(
        &self,
        tools: Vec<McpTool>,
        server: &str,
    ) -> Result<Vec<McpTool>, McpError> {
        if let Some(renewal) = &self.0 {
            protect_tools(tools, server, &renewal.redactor)
        } else {
            Ok(tools)
        }
    }

    pub(super) async fn stop(&mut self) {
        if let Some(renewal) = &mut self.0 {
            renewal.stop().await;
        }
    }

    pub(super) async fn stop_protecting_history(&mut self) -> OauthHistoryLease {
        let Some(renewal) = &mut self.0 else {
            return OauthHistoryLease::none();
        };
        let history = renewal.redactor.protect_oauth_history();
        renewal.stop().await;
        OauthHistoryLease::new(history)
    }
}

impl OauthCallGuard {
    pub(super) fn protect_failure(&self, error: McpError) -> McpError {
        if let Some((redactor, _)) = &self.0 {
            protect_failure(error, redactor)
        } else {
            error
        }
    }

    pub(super) fn protect_reply(&self, reply: McpToolReply) -> McpToolReply {
        if let Some((redactor, _)) = &self.0 {
            protect_reply(reply, redactor)
        } else {
            reply
        }
    }
}

struct RenewalTask {
    cancel: Option<oneshot::Sender<()>>,
    done: oneshot::Receiver<()>,
    thread: Option<std::thread::JoinHandle<()>>,
    redactor: Arc<Redactor>,
}

impl RenewalTask {
    async fn stop(&mut self) {
        self.cancel.take();
        let _ = (&mut self.done).await;
        self.join();
    }

    fn join(&mut self) {
        if self
            .thread
            .take()
            .is_some_and(|thread| thread.join().is_err())
        {
            tracing::warn!("oauth renewal driver did not finish normally");
        }
    }
}

impl Drop for RenewalTask {
    fn drop(&mut self) {
        // An aborted startup cannot await stop, but must still reap the driver.
        self.cancel.take();
        self.join();
    }
}

pub(super) async fn authorize(
    server: &str,
    url: &str,
    config: ClientCredentialsConfig,
    redactor: Arc<Redactor>,
    oauth: &mut OauthGuard,
) -> Result<AuthorizedHttpClient, McpError> {
    let fail = |failure: McpAuthFailure| McpError::HandshakeFailed {
        server: server.to_string(),
        source: Box::new(failure),
    };
    let (cancel, cancelled) = oneshot::channel();
    let (finished, done) = oneshot::channel();
    let (ready, authorized) = oneshot::channel();
    let driver = Driver {
        url: url.to_string(),
        config,
        redactor: Arc::clone(&redactor),
    };
    let runtime = tokio::runtime::Handle::current();
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    // rmcp's assertion exchange holds a non-Send form encoder across an await.
    let thread = std::thread::Builder::new()
        .name("orno-mcp-oauth".into())
        .spawn(move || {
            tracing::dispatcher::with_default(&dispatch, || {
                runtime.block_on(async move {
                    tokio::select! {
                        biased;
                        _ = cancelled => {},
                        () = driver.run(ready) => {},
                    }
                });
            });
            let _ = finished.send(());
        })
        .map_err(|_| {
            fail(auth_failure(
                "discovery",
                "could not start the OAuth driver",
            ))
        })?;
    oauth.0 = Some(RenewalTask {
        cancel: Some(cancel),
        done,
        thread: Some(thread),
        redactor,
    });
    authorized
        .await
        .unwrap_or_else(|_| {
            Err(auth_failure(
                "discovery",
                "the OAuth driver stopped before authorization",
            ))
        })
        .map_err(fail)
}

fn auth_failure(phase: &'static str, detail: &str) -> McpAuthFailure {
    McpAuthFailure {
        phase,
        detail: detail.to_string(),
    }
}

fn quiet<F: Future>(future: F) -> impl Future<Output = F::Output> {
    // Upstream diagnostics can include provider bodies, URLs or credentials.
    future.with_subscriber(tracing::Dispatch::none())
}

#[cfg(test)]
mod tests;
