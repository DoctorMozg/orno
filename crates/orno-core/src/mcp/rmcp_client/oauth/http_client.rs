//! `StreamableHttpClient` wrapper that injects installed `OAuth` tokens and holds redaction leases.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_core::Stream;
use reqwest::header::{HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use rmcp::model::ClientJsonRpcMessage;
use rmcp::transport::common::client_side_sse::BoxedSseResponse;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    StreamableHttpResponseLimits,
};

use crate::events::Redactor;

use super::driver::InstalledCredentials;
use super::protect::auth_diagnostic;

/// Hops the transport follows, as in rmcp's own default client.
const MAX_REDIRECTS: usize = 10;

pub(super) type HttpError = StreamableHttpError<reqwest::Error>;
type Headers = HashMap<HeaderName, HeaderValue>;

#[derive(Clone)]
pub(in crate::mcp::rmcp_client) struct AuthorizedHttpClient {
    pub(super) http: reqwest::Client,
    pub(super) installed: InstalledCredentials,
    pub(super) redactor: Arc<Redactor>,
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

/// rmcp's own default client policy, which is private: pooling off, and only
/// same-origin 307/308 redirects, so the bearer token never follows a hop to
/// another host.
pub(super) fn http_client() -> reqwest::Client {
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

#[cfg(test)]
mod tests;
