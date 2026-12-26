//! `OAuth` metadata discovery, client-credentials token exchange, and renewal loop.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use reqwest::header::HeaderValue;
use rmcp::transport::auth::{AuthError, AuthorizationManager, ClientCredentialsConfig};
use tokio::sync::oneshot;

use crate::error::McpAuthFailure;
use crate::events::Redactor;

use super::http_client::{AuthorizedHttpClient, HttpError, http_client};
use super::{auth_failure, quiet};

/// Used when the server omits `expires_in`; the token is then renewed anyway.
const FALLBACK_LIFETIME: Duration = Duration::from_mins(15);
/// Wait before retrying a failed renewal; the old token is still valid.
const RETRY_DELAY: Duration = Duration::from_secs(5);
/// Floor for the renewal wait, so a server issuing near-zero lifetimes cannot
/// turn renewal into a busy loop.
const MIN_RENEWAL_DELAY: Duration = Duration::from_millis(250);
const OAUTH_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct Driver {
    pub(super) url: String,
    pub(super) config: ClientCredentialsConfig,
    pub(super) redactor: Arc<Redactor>,
}

type Started = (AuthorizationManager, AuthorizedHttpClient);

impl Driver {
    pub(super) async fn run(
        self,
        ready: oneshot::Sender<Result<AuthorizedHttpClient, McpAuthFailure>>,
    ) {
        let (exchange, client) = match self.start().await {
            Ok(started) => started,
            Err(error) => {
                drop(ready.send(Err(error)));
                return;
            },
        };
        let store = client.installed.clone();
        let first = match self.exchange_and_install(&exchange, &store).await {
            Ok(first) => first,
            Err(detail) => {
                drop(ready.send(Err(auth_failure("token exchange", detail))));
                return;
            },
        };
        if ready.send(Ok(client)).is_err() {
            return;
        }
        tracing::info!(
            target: "orno_core::mcp::rmcp_client::oauth",
            "oauth token acquired"
        );

        let mut wait = first;
        loop {
            tokio::time::sleep(wait).await;
            match self.exchange_and_install(&exchange, &store).await {
                Ok(delay) => {
                    wait = delay;
                    tracing::debug!(
                        target: "orno_core::mcp::rmcp_client::oauth",
                        "oauth token renewed"
                    );
                },
                Err(detail) => {
                    wait = RETRY_DELAY;
                    tracing::warn!(
                        target: "orno_core::mcp::rmcp_client::oauth",
                        reason = detail,
                        "oauth token renewal failed"
                    );
                },
            }
        }
    }

    async fn start(&self) -> Result<Started, McpAuthFailure> {
        let discovery = async {
            let rejected =
                |_| auth_failure("discovery", "OAuth metadata discovery or validation failed");
            let mut exchange = AuthorizationManager::new(self.url.as_str())
                .await
                .map_err(rejected)?;
            let resolution = exchange.resolve_metadata().await.map_err(rejected)?;
            if !resolution.source.is_discovered() {
                return Err(auth_failure(
                    "discovery",
                    "the server publishes no OAuth metadata, so its token endpoint is unknown",
                ));
            }
            exchange.set_metadata(resolution.metadata);
            exchange
                .validate_client_credentials_metadata(&self.config)
                .map_err(rejected)?;
            exchange
                .configure_client_credentials(&self.config)
                .map_err(rejected)?;

            Ok((
                exchange,
                AuthorizedHttpClient {
                    http: http_client(),
                    installed: InstalledCredentials::default(),
                    redactor: Arc::clone(&self.redactor),
                },
            ))
        };
        tokio::time::timeout(OAUTH_OPERATION_TIMEOUT, quiet(discovery))
            .await
            .map_err(|_| auth_failure("discovery", "OAuth discovery timed out"))?
    }

    async fn exchange_and_install(
        &self,
        exchange: &AuthorizationManager,
        store: &InstalledCredentials,
    ) -> Result<Duration, &'static str> {
        let response = tokio::time::timeout(
            OAUTH_OPERATION_TIMEOUT,
            quiet(exchange.exchange_client_credentials(&self.config)),
        )
        .await
        .map_err(|_| "OAuth exchange timed out")?
        .map_err(|_| "OAuth exchange failed")?;
        // A delayed registration cannot extend the token.
        let received_at = tokio::time::Instant::now();
        let issued = serde_json::to_value(&response).map_err(|_| "invalid OAuth token response")?;
        if !issued["token_type"]
            .as_str()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("bearer"))
        {
            return Err("OAuth provider did not issue a bearer token");
        }
        let access = issued["access_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("invalid OAuth access token")?;
        HeaderValue::from_str(&format!("Bearer {access}"))
            .map_err(|_| "invalid OAuth bearer header")?;
        let lifetime = issued["expires_in"].as_u64().map(Duration::from_secs);
        tracing::debug!(
            target: "orno_core::mcp::rmcp_client::oauth",
            "registering oauth access token"
        );
        let lease = tokio::time::timeout(
            OAUTH_OPERATION_TIMEOUT,
            self.redactor.register_oauth_bounded(access),
        )
        .await
        .map_err(|_| "OAuth redaction registration timed out")?
        .ok_or("OAuth redaction capacity exhausted or credential exceeds size limit")?;
        if lifetime.is_some_and(|lifetime| received_at.elapsed() >= lifetime) {
            return Err("OAuth credential expired before installation");
        }
        store.install(InstalledToken {
            bearer: access.to_string(),
            received_at,
            lifetime,
            lease,
        });
        Ok((lifetime.unwrap_or(FALLBACK_LIFETIME) / 5 * 2)
            .saturating_sub(received_at.elapsed())
            .max(MIN_RENEWAL_DELAY))
    }
}

#[derive(Clone, Default)]
pub(super) struct InstalledCredentials(Arc<Mutex<Option<InstalledToken>>>);

struct InstalledToken {
    bearer: String,
    received_at: tokio::time::Instant,
    lifetime: Option<Duration>,
    lease: Arc<()>,
}

impl InstalledCredentials {
    fn install(&self, token: InstalledToken) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(token);
    }

    #[cfg(test)]
    pub(super) fn install_for_test(
        &self,
        bearer: &str,
        lifetime: Option<Duration>,
        lease: Arc<()>,
    ) {
        self.install(InstalledToken {
            bearer: bearer.to_owned(),
            received_at: tokio::time::Instant::now(),
            lifetime,
            lease,
        });
    }

    pub(super) fn current(&self) -> Result<(String, Arc<()>), HttpError> {
        let guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let token = guard
            .as_ref()
            .filter(|token| {
                token
                    .lifetime
                    .is_none_or(|lifetime| token.received_at.elapsed() < lifetime)
            })
            .ok_or_else(|| {
                AuthError::AuthorizationFailed("no valid installed OAuth access token".into())
            })?;
        Ok((token.bearer.clone(), Arc::clone(&token.lease)))
    }
}

#[cfg(test)]
mod tests;
