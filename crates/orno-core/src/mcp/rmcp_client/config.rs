//! Transport configuration, timeout resolution, and wire-reply helpers for `RmcpClient`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rmcp::model::ContentBlock;
#[cfg(feature = "mcp-auth")]
use rmcp::transport::auth::ClientCredentialsConfig;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::error::McpError;
use crate::events::Redactor;
use crate::pipeline::schema::McpDefaults;
use crate::pipeline::secret::SecretString;

use super::super::InvalidMcpTimeout;

/// Default bound on a server's whole startup when the config sets no
/// `startup_timeout_secs`.
pub(super) const DEFAULT_STARTUP_TIMEOUT_SECS: u64 = 30;
/// How long the shutdown `cancel` may run, so a wedged rmcp task cannot
/// hang the end of a run.
pub(super) const MCP_CANCEL_TIMEOUT_SECS: u64 = 30;
/// Default `tools/call` timeout when neither the server config nor the
/// plan's `mcp_defaults` sets `call_timeout_secs`.
pub(super) const DEFAULT_CALL_TIMEOUT_SECS: u64 = 30;

pub(super) struct StdioConfig {
    pub(super) command: Vec<String>,
    pub(super) env: BTreeMap<String, String>,
    pub(super) stderr_policy: StderrPolicy,
}

#[derive(Clone, Default)]
pub(super) struct StderrPolicy {
    pub(super) redactor: Option<Arc<Redactor>>,
    pub(super) metadata_only: bool,
}

pub(super) struct HttpConfig {
    pub(super) url: String,
    pub(super) bearer: Option<String>,
    /// Set for the `oauth_*` auth kinds; the token then comes from the exchange.
    #[cfg(feature = "mcp-auth")]
    pub(super) oauth: Option<ClientCredentialsConfig>,
    /// Learns each token the exchange issues.
    pub(super) redactor: Option<Arc<Redactor>>,
    /// Basic auth lands here as an `authorization` entry.
    pub(super) headers: BTreeMap<String, String>,
}

pub(super) enum Config {
    Stdio(StdioConfig),
    Http(HttpConfig),
    /// A host-owned server's stdout and stdin; the first `initialize` takes them.
    Pipes(Mutex<Option<HostPipes>>),
}

pub(super) struct HostPipes {
    pub(super) reader: Box<dyn AsyncRead + Send + Unpin>,
    pub(super) writer: Box<dyn AsyncWrite + Send + Unpin>,
}

pub(super) fn expose<'a>(server: &str, text: &'a SecretString) -> Result<&'a str, McpError> {
    text.expose().map_err(|e| McpError::HandshakeFailed {
        server: server.to_string(),
        source: Box::new(e),
    })
}

pub(super) fn expose_all(
    server: &str,
    values: &BTreeMap<String, SecretString>,
) -> Result<BTreeMap<String, String>, McpError> {
    values
        .iter()
        .map(|(key, text)| Ok((key.clone(), expose(server, text)?.to_string())))
        .collect()
}

pub(super) fn call_timeout(server_secs: Option<u64>, defaults: Option<&McpDefaults>) -> Duration {
    let secs = server_secs
        .or_else(|| defaults.and_then(|defaults| defaults.call_timeout_secs))
        .unwrap_or(DEFAULT_CALL_TIMEOUT_SECS);
    Duration::from_secs(secs)
}

pub(super) fn startup_timeout(server_secs: Option<u64>) -> Duration {
    Duration::from_secs(server_secs.unwrap_or(DEFAULT_STARTUP_TIMEOUT_SECS))
}

/// A zero limit would cut every step at once, so only `None` means off.
pub(super) fn non_zero(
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
pub(super) fn missing_mcp_auth_message(server: &str, auth_kind: &str) -> String {
    format!(
        "MCP server `{server}` uses `{auth_kind}` auth but this orno-core build lacks \
         the `mcp-auth` cargo feature"
    )
}

#[cfg(not(feature = "mcp-auth"))]
pub(super) fn oauth_refused(server: String, auth_kind: &str) -> McpError {
    let message = missing_mcp_auth_message(&server, auth_kind);
    McpError::HandshakeFailed {
        server,
        source: Box::new(std::io::Error::other(message)),
    }
}

/// A deadline cut leaves a fractional limit; reporting it rounded down could say `0s`.
pub(super) fn whole_secs_rounded_up(limit: Duration) -> u64 {
    limit.as_secs() + u64::from(limit.subsec_nanos() > 0)
}

pub(super) fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

pub(super) fn content_text(block: ContentBlock) -> String {
    match block {
        ContentBlock::Text(content) => content.text,
        ContentBlock::Image(_) => "[image content omitted]".into(),
        ContentBlock::Audio(_) => "[audio content omitted]".into(),
        _ => "[non-text content omitted]".into(),
    }
}
