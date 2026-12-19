//! `OAuth` 2.0 client credentials for http MCP servers.
//!
//! The exchange driver discovers the token endpoint and renews credentials.
//! The MCP transport draws only from the independently installed token.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use reqwest::header::{HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use rmcp::model::ClientJsonRpcMessage;
use rmcp::transport::JwtSigningAlgorithm;
use rmcp::transport::auth::{AuthError, AuthorizationManager, ClientCredentialsConfig};
use rmcp::transport::common::client_side_sse::BoxedSseResponse;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    StreamableHttpResponseLimits,
};
use tokio::sync::oneshot;
use tracing::instrument::WithSubscriber as _;

use super::{McpTool, McpToolReply, expose};
use crate::error::{McpAuthFailure, McpError};
use crate::events::Redactor;
use crate::events::redactor::Keep;
use crate::execution::render_error_chain;
use crate::middleware::privacy::Boundary;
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
const MAX_AUTH_DIAGNOSTIC_BYTES: usize = 512;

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

pub(super) struct RenewalTask {
    cancel: Option<oneshot::Sender<()>>,
    done: oneshot::Receiver<()>,
    thread: Option<std::thread::JoinHandle<()>>,
    pub(super) redactor: Arc<Redactor>,
}

impl RenewalTask {
    pub(super) async fn stop(&mut self) {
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
    renewal: &mut Option<RenewalTask>,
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
    *renewal = Some(RenewalTask {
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

struct Driver {
    url: String,
    config: ClientCredentialsConfig,
    redactor: Arc<Redactor>,
}

type Started = (AuthorizationManager, AuthorizedHttpClient);
const OAUTH_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

impl Driver {
    async fn run(self, ready: oneshot::Sender<Result<AuthorizedHttpClient, McpAuthFailure>>) {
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
        tracing::info!("oauth token acquired");

        let mut wait = first;
        loop {
            tokio::time::sleep(wait).await;
            match self.exchange_and_install(&exchange, &store).await {
                Ok(delay) => {
                    wait = delay;
                    tracing::debug!("oauth token renewed");
                },
                Err(detail) => {
                    wait = RETRY_DELAY;
                    tracing::warn!(reason = detail, "oauth token renewal failed");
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
        tracing::debug!("registering oauth access token");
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
struct InstalledCredentials(Arc<Mutex<Option<InstalledToken>>>);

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

    fn current(&self) -> Result<(String, Arc<()>), HttpError> {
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

type HttpError = StreamableHttpError<reqwest::Error>;
type Headers = HashMap<HeaderName, HeaderValue>;

#[derive(Clone)]
pub(super) struct AuthorizedHttpClient {
    http: reqwest::Client,
    installed: InstalledCredentials,
    redactor: Arc<Redactor>,
}

impl AuthorizedHttpClient {
    fn protect_http_error(&self, error: HttpError) -> HttpError {
        let redact = |text: &str| auth_diagnostic(&self.redactor, text);
        match error {
            StreamableHttpError::AuthRequired(mut auth) => {
                auth.www_authenticate_header = redact(&auth.www_authenticate_header);
                StreamableHttpError::AuthRequired(auth)
            },
            StreamableHttpError::InsufficientScope(mut auth) => {
                auth.www_authenticate_header = redact(&auth.www_authenticate_header);
                auth.required_scope = auth.required_scope.as_deref().map(redact);
                StreamableHttpError::InsufficientScope(auth)
            },
            StreamableHttpError::Client(client)
                if client.status().is_some_and(|status| {
                    matches!(
                        status,
                        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                    )
                }) =>
            {
                StreamableHttpError::Client(client.without_url())
            },
            StreamableHttpError::UnexpectedServerResponse(message) => {
                // rmcp includes the response body after the status for unchallenged denials.
                let diagnostic = match message.split_once(": ") {
                    Some((status @ ("HTTP 401 Unauthorized" | "HTTP 403 Forbidden"), _)) => {
                        status.to_owned()
                    },
                    _ => redact(&message),
                };
                StreamableHttpError::UnexpectedServerResponse(diagnostic.into())
            },
            error => error,
        }
    }
}

fn auth_diagnostic(redactor: &Redactor, text: &str) -> String {
    redactor.redact_bounded(text, MAX_AUTH_DIAGNOSTIC_BYTES, Keep::Head)
}

impl StreamableHttpClient for AuthorizedHttpClient {
    type Error = reqwest::Error;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        _auth_header: Option<String>,
        custom_headers: Headers,
    ) -> Result<StreamableHttpPostResponse, HttpError> {
        self.post_message_with_response_limits(
            uri,
            message,
            session_id,
            None,
            custom_headers,
            StreamableHttpResponseLimits::default(),
        )
        .await
    }

    async fn post_message_with_response_limits(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        _auth_header: Option<String>,
        custom_headers: Headers,
        limits: StreamableHttpResponseLimits,
    ) -> Result<StreamableHttpPostResponse, HttpError> {
        let (bearer, lease) = self.installed.current()?;
        let reply = self
            .http
            .post_message_with_response_limits(
                uri,
                message,
                session_id,
                Some(bearer),
                custom_headers,
                limits,
            )
            .await
            .map_err(|error| self.protect_http_error(error))?;
        Ok(match reply {
            StreamableHttpPostResponse::Sse(stream, session_id) => {
                StreamableHttpPostResponse::Sse(protect_stream(stream, lease), session_id)
            },
            reply => reply,
        })
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        _auth_header: Option<String>,
        custom_headers: Headers,
    ) -> Result<(), HttpError> {
        let (bearer, _lease) = self.installed.current()?;
        self.http
            .delete_session(uri, session_id, Some(bearer), custom_headers)
            .await
            .map_err(|error| self.protect_http_error(error))
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        _auth_header: Option<String>,
        custom_headers: Headers,
    ) -> Result<BoxedSseResponse, HttpError> {
        let (bearer, lease) = self.installed.current()?;
        let stream = self
            .http
            .get_stream(uri, session_id, last_event_id, Some(bearer), custom_headers)
            .await
            .map_err(|error| self.protect_http_error(error))?;
        Ok(protect_stream(stream, lease))
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        _auth_header: Option<String>,
        custom_headers: Headers,
        max_sse_event_size: usize,
    ) -> Result<BoxedSseResponse, HttpError> {
        let (bearer, lease) = self.installed.current()?;
        let stream = self
            .http
            .get_stream_with_max_sse_event_size(
                uri,
                session_id,
                last_event_id,
                Some(bearer),
                custom_headers,
                max_sse_event_size,
            )
            .await
            .map_err(|error| self.protect_http_error(error))?;
        Ok(protect_stream(stream, lease))
    }
}

fn protect_stream(stream: BoxedSseResponse, lease: Arc<()>) -> BoxedSseResponse {
    Box::pin(ProtectedStream {
        stream,
        _lease: lease,
    })
}

struct ProtectedStream {
    stream: BoxedSseResponse,
    _lease: Arc<()>,
}

impl Stream for ProtectedStream {
    type Item = <BoxedSseResponse as Stream>::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.stream.as_mut().poll_next(cx)
    }
}

pub(super) fn protect_tools(
    mut tools: Vec<McpTool>,
    server: &str,
    redactor: &Redactor,
) -> Result<Vec<McpTool>, McpError> {
    let matcher = redactor.oauth_matcher();
    let snapshot = matcher.snapshot();
    for tool in &mut tools {
        if snapshot.has_read_match(&tool.name) {
            return Err(McpError::HandshakeFailed {
                server: server.to_string(),
                source: Box::new(auth_failure(
                    "tool listing",
                    "MCP tool name contains an OAuth credential",
                )),
            });
        }
        if let std::borrow::Cow::Owned(clean) = snapshot.redact_read_output(&tool.description) {
            tool.description = clean;
        }
        snapshot.protect_json(&mut tool.schema, Boundary::Content);
    }
    Ok(tools)
}

pub(super) fn protect_reply(mut reply: McpToolReply, redactor: &Redactor) -> McpToolReply {
    let matcher = redactor.oauth_matcher();
    let snapshot = matcher.snapshot();
    for block in &mut reply.text_blocks {
        if let std::borrow::Cow::Owned(clean) = snapshot.redact_read_output(block) {
            *block = clean;
        }
    }
    if let Some(value) = &mut reply.structured_content {
        snapshot.protect_json(value, Boundary::Content);
    }
    reply
}

pub(super) fn protect_failure(mut error: McpError, redactor: &Redactor) -> McpError {
    let (McpError::CallFailed { source, .. } | McpError::HandshakeFailed { source, .. }) =
        &mut error
    else {
        return error;
    };
    if let Some(rmcp::ServiceError::McpError(protocol)) =
        source.downcast_mut::<rmcp::ServiceError>()
    {
        if let std::borrow::Cow::Owned(clean) = redactor.redact(&protocol.message) {
            protocol.message = clean.into();
        }
        if let Some(data) = &mut protocol.data {
            redactor.redact_json(data);
        }
        return error;
    }
    let detail = render_error_chain(source.as_ref());
    let clean = auth_diagnostic(redactor, &detail);
    if clean != detail
        || matches!(
            redactor.redact(&format!("{source:?}")),
            std::borrow::Cow::Owned(_)
        )
    {
        *source = Box::new(std::io::Error::other(clean));
    }
    error
}

fn quiet<F: Future>(future: F) -> impl Future<Output = F::Output> {
    // Upstream diagnostics can include provider bodies, URLs or credentials.
    future.with_subscriber(tracing::Dispatch::none())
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
