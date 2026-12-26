//! Streamable-HTTP MCP transport setup and custom header validation.

use std::collections::{BTreeMap, HashMap};
#[cfg(feature = "mcp-auth")]
use std::sync::Arc;

use reqwest::header::{HeaderName, HeaderValue};
use rmcp::ServiceExt as _;
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::{StreamableHttpClientTransport, Transport};

use crate::error::McpError;

use super::config::HttpConfig;
use super::oauth::OauthGuard;
#[cfg(feature = "mcp-auth")]
use super::oauth::{self, OauthHistoryLease};
use super::start::Started;

/// Open a streamable-HTTP MCP session against `cfg.url` and complete the
/// MCP handshake. Bearer tokens are passed as the rmcp transport's
/// `auth_header` (rmcp prepends `Bearer ` itself); `cfg.headers`, basic
/// auth included, are forwarded as `custom_headers` on every request.
pub(super) async fn connect_http_client(
    server_name: &str,
    cfg: &HttpConfig,
    oauth: &mut OauthGuard,
) -> Result<Started, McpError> {
    #[cfg(not(feature = "mcp-auth"))]
    let _ = oauth;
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
            oauth,
        )
        .await?;
        // Before the first transport request, only live leases need to stay registered.
        let history = redactor.protect_oauth_history();
        let transport = StreamableHttpClientTransport::with_client(client, transport_cfg);
        let service = serve_transport(server_name, transport)
            .await
            .map_err(|error| oauth::protect_failure(error, &redactor))?;
        let mut started = Started::new(service, None);
        started.oauth_history = OauthHistoryLease::new(history);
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
