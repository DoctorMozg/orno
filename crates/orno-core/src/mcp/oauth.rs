//! `OAuth` 2.0 client credentials for http MCP servers.
//!
//! The token endpoint comes from the server's own metadata. rmcp never
//! renews a client-credentials token (the grant carries no refresh token),
//! so a task here repeats the exchange before rmcp's refresh window opens.

use std::sync::Arc;
use std::time::Duration;

use reqwest::redirect::Policy;
use rmcp::transport::JwtSigningAlgorithm;
use rmcp::transport::auth::{
    AuthClient, AuthError, AuthorizationManager, ClientCredentialsConfig, OAuthTokenResponse,
};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use super::rmcp_client::expose;
use crate::error::{McpAuthFailure, McpError};
use crate::events::Redactor;
use crate::pipeline::schema::{JwtAlgorithm, McpAuthConfig};

/// Used when the server omits `expires_in`; the token is then renewed anyway.
const FALLBACK_LIFETIME: Duration = Duration::from_mins(15);
/// Wait before retrying a failed renewal; the old token is still valid.
const RETRY_DELAY: Duration = Duration::from_secs(5);
/// Floor for the renewal wait, so a server issuing near-zero lifetimes cannot
/// turn renewal into a busy loop.
const MIN_RENEWAL_DELAY: Duration = Duration::from_millis(250);
/// Hops the transport follows, as in rmcp's own default client.
const MAX_REDIRECTS: usize = 10;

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

/// Stops the renewal task when the server connection goes away.
pub(super) struct RenewalTask(JoinHandle<()>);

impl Drop for RenewalTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A transport client that carries the `OAuth` token, and the task renewing it.
pub(super) struct Authorized {
    pub client: AuthClient<reqwest::Client>,
    pub renewal: RenewalTask,
}

/// Discover the token endpoint, fetch the first token and start renewal.
///
/// Errors: `McpError::HandshakeFailed` carrying a [`McpAuthFailure`].
pub(super) async fn authorize(
    server: &str,
    url: &str,
    config: ClientCredentialsConfig,
    redactor: Option<Arc<Redactor>>,
) -> Result<Authorized, McpError> {
    let fail = |phase: &'static str, detail: String| McpError::HandshakeFailed {
        server: server.to_string(),
        source: Box::new(McpAuthFailure { phase, detail }),
    };

    let mut manager = AuthorizationManager::new(url)
        .await
        .map_err(|e| fail("discovery", e.to_string()))?;
    let resolution = manager
        .resolve_metadata()
        .await
        .map_err(|e| fail("discovery", e.to_string()))?;
    // rmcp otherwise guesses `<origin>/token`; a client secret or signed
    // assertion must not go to an endpoint the server never advertised.
    if !resolution.source.is_discovered() {
        return Err(fail(
            "discovery",
            "the server publishes no OAuth metadata, so its token endpoint is unknown".to_string(),
        ));
    }
    manager.set_metadata(resolution.metadata);
    manager
        .validate_client_credentials_metadata(&config)
        .map_err(|e| fail("discovery", e.to_string()))?;
    manager
        .configure_client_credentials(&config)
        .map_err(|e| fail("discovery", e.to_string()))?;
    let client = AuthClient::new(http_client(), manager);
    let source = TokenSource {
        server: server.to_string(),
        manager: Arc::clone(&client.auth_manager),
        config,
        redactor,
    };
    let first_lifetime = source
        .fetch()
        .await
        .map_err(|e| fail("token exchange", e.to_string()))?;
    tracing::info!(mcp.server = %server, "oauth token acquired");

    let renewal = RenewalTask(tokio::spawn(source.renew_forever(first_lifetime)));
    Ok(Authorized { client, renewal })
}

/// Where tokens come from: one exchange, repeated for renewal.
struct TokenSource {
    server: String,
    manager: Arc<Mutex<AuthorizationManager>>,
    config: ClientCredentialsConfig,
    redactor: Option<Arc<Redactor>>,
}

impl TokenSource {
    /// Exchange once, register the token for redaction, and return its lifetime.
    async fn fetch(&self) -> Result<Duration, AuthError> {
        let token = exchange(&self.manager, &self.config).await?;
        let issued = serde_json::to_value(&token).unwrap_or_default();
        if let (Some(redactor), Some(access)) = (&self.redactor, issued["access_token"].as_str()) {
            redactor.register(access);
        }
        Ok(issued["expires_in"]
            .as_u64()
            .map_or(FALLBACK_LIFETIME, Duration::from_secs))
    }

    async fn renew_forever(self, first_lifetime: Duration) {
        let mut wait = renewal_delay(first_lifetime);
        loop {
            tokio::time::sleep(wait).await;
            match self.fetch().await {
                Ok(lifetime) => {
                    wait = renewal_delay(lifetime);
                    tracing::debug!(mcp.server = %self.server, "oauth token renewed");
                },
                Err(error) => {
                    wait = RETRY_DELAY;
                    tracing::warn!(mcp.server = %self.server, error = %error, "oauth token renewal failed; retrying");
                },
            }
        }
    }
}

/// 40% of the lifetime. rmcp stops serving a token once less than
/// `min(30s, lifetime / 2)` remains, so renewing at or past the half-life
/// would leave a window with no usable token.
fn renewal_delay(lifetime: Duration) -> Duration {
    (lifetime * 2 / 5).max(MIN_RENEWAL_DELAY)
}

/// rmcp's JWT exchange keeps a non-`Send` serializer across an await, so
/// its future cannot run as a task or inside an `async_trait` method. A
/// blocking thread drives it instead.
async fn exchange(
    manager: &Arc<Mutex<AuthorizationManager>>,
    config: &ClientCredentialsConfig,
) -> Result<OAuthTokenResponse, AuthError> {
    let manager = Arc::clone(manager);
    let config = config.clone();
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        runtime.block_on(async move {
            manager
                .lock()
                .await
                .exchange_client_credentials(&config)
                .await
        })
    })
    .await
    .map_err(|e| AuthError::InternalError(format!("token exchange task failed: {e}")))?
}

/// rmcp's own default client policy, which is private: pooling off, and only
/// same-origin 307/308 redirects, so the bearer token never follows a hop to
/// another host.
fn http_client() -> reqwest::Client {
    let policy = Policy::custom(|attempt| {
        let same_origin = attempt
            .previous()
            .first()
            .is_some_and(|first| first.origin() == attempt.url().origin());
        if attempt.previous().len() >= MAX_REDIRECTS {
            attempt.error("too many redirects")
        } else if same_origin && matches!(attempt.status().as_u16(), 307 | 308) {
            attempt.follow()
        } else {
            attempt.stop()
        }
    });
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .redirect(policy)
        .build()
        .expect("static reqwest client config is valid")
}
