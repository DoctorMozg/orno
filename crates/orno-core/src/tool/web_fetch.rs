//! `WebFetch` tool — HTTP GET a URL. Requires `allow_network`.
//! `LoopAgent` gates the first URL; this handler gates every redirect hop.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::instrument;

use super::net_guard::{
    BlockedResolution, DomainRules, DomainVerdict, GuardedDns, SystemResolver, is_blocked_ip,
    literal_ip,
};
use super::{ToolEffect, ToolHandler, ToolInvocation, request_timed_out};
use crate::error::{RecoverableKind, ToolError};
use crate::events::ToolDenialCode;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};
use crate::util::child_guard::utf8_safe_len;

/// Cap on the number of redirects this client will follow. Lower than
/// reqwest's default of 10 so a redirect-amplification chain does not
/// burn the per-request timeout before the gate's IP block-list has a
/// chance to interrupt it.
const MAX_REDIRECTS: usize = 5;

// Response bodies above this cap are truncated before being returned to
// the agent. Keeps a runaway page from blowing out the LLM context
// window on the next turn.
const MAX_BODY_BYTES: usize = 1_048_576;

const DEFAULT_TIMEOUT_SECS: u64 = 30;
const MIN_TIMEOUT_SECS: u64 = 1;
const MAX_TIMEOUT_SECS: u64 = 600;

fn valid_timeout_secs(secs: u64) -> bool {
    (MIN_TIMEOUT_SECS..=MAX_TIMEOUT_SECS).contains(&secs)
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct WebFetchArgs {
    #[schemars(description = "URL to fetch.")]
    url: String,
    #[schemars(
        description = "Total timeout across DNS, redirects and body in seconds (1-600). Defaults to 30."
    )]
    #[serde(default)]
    timeout_secs: Option<u64>,
}

/// List the top-level field names of a JSON-object argument bundle
/// without echoing their values, for inclusion in `InvalidArgs`
/// messages.
fn arg_field_names(args: &Value) -> String {
    args.as_object()
        .map(|o| o.keys().map(String::as_str).collect::<Vec<_>>().join(", "))
        .unwrap_or_default()
}

/// HTTP GET handler with a shared `reqwest::Client` reused across calls.
///
/// The client follows no redirects itself: `invoke` walks each hop and
/// applies the calling agent's domain lists (`ToolInvocation::domains`)
/// plus the literal-IP block list before the next GET. Hostnames are
/// vetted at connect time by `GuardedDns`, so the address that passes
/// the block list is the one dialed. Proxies are disabled because a
/// proxy resolves the destination itself and would sidestep both checks.
#[derive(Debug, Clone)]
pub struct WebFetchHandler {
    client: reqwest::Client,
    default_timeout: Duration,
}

impl WebFetchHandler {
    /// Construct a handler with a single shared `reqwest::Client`.
    ///
    /// `default_timeout` is the timeout applied to a request that does
    /// not supply its own `timeout_secs` argument; passing `None` falls
    /// back to the built-in 30-second default.
    #[must_use]
    pub fn new(default_timeout: Option<Duration>) -> Self {
        let dns = GuardedDns::new(Arc::new(SystemResolver));
        Self::build(default_timeout, dns)
    }

    fn build(default_timeout: Option<Duration>, dns: GuardedDns) -> Self {
        let default_timeout =
            default_timeout.unwrap_or_else(|| Duration::from_secs(DEFAULT_TIMEOUT_SECS));
        // `build()` only fails when TLS backend init fails, which is a
        // startup-fatal misconfiguration, same as `Client::new()`.
        // Some APIs (GitHub's among them) refuse requests that carry no User-Agent.
        let client = reqwest::Client::builder()
            .user_agent(concat!("orno/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(dns)
            .no_proxy()
            .build()
            .expect("default reqwest client must build");
        Self {
            client,
            default_timeout,
        }
    }

    /// Handler whose DNS is replaced and unfiltered, so a test can point
    /// fake hostnames at a loopback server. Literal IPs stay blocked.
    #[cfg(test)]
    fn for_test(resolver: Arc<dyn super::net_guard::HostResolver>) -> Self {
        fn allow_all(_: std::net::IpAddr) -> bool {
            false
        }
        let dns = GuardedDns::with_filter(resolver, allow_all);
        Self::build(None, dns)
    }

    /// Reject a URL the handler must not request, whether it is the
    /// initial one or a redirect target.
    fn check_url(url: &reqwest::Url, domains: DomainRules<'_>) -> Result<(), ToolError> {
        let deny = |code, reason| ToolError::Denied { code, reason };
        let scheme = url.scheme();
        if scheme != "http" && scheme != "https" {
            return Err(deny(
                ToolDenialCode::SchemeNotPermitted,
                format!("scheme `{scheme}` not permitted"),
            ));
        }
        if let Some(ip) = literal_ip(url)
            && is_blocked_ip(ip)
        {
            return Err(deny(
                ToolDenialCode::BlockedAddress,
                format!("`{ip}` is a blocked address"),
            ));
        }
        let host = url.host_str().unwrap_or_default();
        match domains.check(host) {
            DomainVerdict::Blocked => Err(deny(
                ToolDenialCode::DomainBlocked,
                format!("`{host}` matches blocked_domains"),
            )),
            DomainVerdict::NotAllowed => Err(deny(
                ToolDenialCode::DomainNotAllowed,
                format!("`{host}` is outside allowed_domains"),
            )),
            _ => Ok(()),
        }
    }

    /// Evaluate the wire representation and the decoded destination before
    /// authorization diagnostics can publish parts of the target.
    pub(crate) fn check_target_privacy(
        target: &str,
        inv: &ToolInvocation<'_>,
    ) -> Result<(), Decision> {
        let pii = inv.middleware.filter(|policy| policy.pii.is_some());
        let redactor = inv.redactor.filter(|redactor| !redactor.is_noop());
        if pii.is_none() && redactor.is_none() {
            return Ok(());
        }
        let normalized = reqwest::Url::parse(target).ok();
        let candidates = std::iter::once(target).chain(
            normalized
                .as_ref()
                .map(reqwest::Url::as_str)
                .filter(|normalized| *normalized != target),
        );
        for candidate in candidates {
            for mut value in std::iter::once(candidate.to_owned()).chain(decode_target(candidate)) {
                let decision = if let Some(middleware) = pii {
                    privacy::apply(
                        Payload::Text(&mut value),
                        Boundary::Identity,
                        middleware,
                        redactor,
                    )
                } else if redactor.is_some_and(|redactor| redactor.redact(&value).as_ref() != value)
                {
                    Decision {
                        disposition: Disposition::Blocked(BlockReason::Identity),
                        rules: Vec::new(),
                    }
                } else {
                    continue;
                };
                if matches!(decision.disposition, Disposition::Blocked(_)) {
                    tracing::warn!(
                        privacy.disposition = ?decision.disposition,
                        privacy.rule_count = decision.rules.len(),
                        "WebFetch target blocked by privacy policy"
                    );
                    return Err(decision);
                }
            }
        }
        Ok(())
    }
}

/// Decode one layer of URI escapes. The server receives the original
/// representation, so both forms are evaluated for privacy.
fn decode_target(target: &str) -> Option<String> {
    if !target.contains('%') {
        return None;
    }
    let bytes = target.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut offset = 0;
    while offset < bytes.len() {
        if bytes[offset] == b'%'
            && let Some([high, low]) = bytes.get(offset + 1..offset + 3)
            && let (Some(high), Some(low)) = (
                char::from(*high).to_digit(16),
                char::from(*low).to_digit(16),
            )
        {
            decoded.push(u8::try_from(high * 16 + low).expect("two hex digits fit in a byte"));
            offset += 3;
        } else {
            decoded.push(bytes[offset]);
            offset += 1;
        }
    }
    (decoded != bytes).then(|| String::from_utf8_lossy(&decoded).into_owned())
}

impl Default for WebFetchHandler {
    fn default() -> Self {
        Self::new(None)
    }
}

#[async_trait]
impl ToolHandler for WebFetchHandler {
    fn name(&self) -> &str {
        "WebFetch"
    }
    fn description(&self) -> &str {
        "HTTP GET a URL and return the response body and content-type. Up to 1 MiB."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(WebFetchArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::Network
    }
    fn request_timeout(&self, args: &Value) -> Option<Duration> {
        let Ok(WebFetchArgs { timeout_secs, .. }) = WebFetchArgs::deserialize(args) else {
            return None;
        };
        match timeout_secs {
            None => Some(self.default_timeout),
            Some(secs) if valid_timeout_secs(secs) => Some(Duration::from_secs(secs)),
            Some(_) => None,
        }
    }
    fn check_argument_target(
        &self,
        inv: &ToolInvocation<'_>,
        args: &Value,
    ) -> Result<(), Decision> {
        if let Some(url) = args.get("url").and_then(Value::as_str) {
            Self::check_target_privacy(url, inv)?;
        }
        Ok(())
    }

    #[instrument(skip(self, inv, args), fields(tool.name = "WebFetch", tool.call_id = %inv.call_id))]
    async fn invoke(&self, mut inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        // Retain the args' field names (not values) so the error message
        // pins the offending field even when serde only reports a
        // type-level mismatch. Values are omitted to avoid echoing
        // caller-supplied payloads into the log.
        let fields = arg_field_names(&args);
        let WebFetchArgs { url, timeout_secs } =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
                name: "WebFetch".to_string(),
                message: format!("{e} (fields: {fields})"),
            })?;
        Self::check_target_privacy(&url, &inv)
            .map_err(|decision| ToolError::PrivacyBlocked { decision })?;

        if timeout_secs.is_some_and(|secs| !valid_timeout_secs(secs)) {
            return Err(ToolError::InvalidArgs {
                name: "WebFetch".to_string(),
                message: format!(
                    "timeout_secs must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS}"
                ),
            });
        }
        let request_timeout = timeout_secs.map_or(self.default_timeout, Duration::from_secs);

        let current_url = reqwest::Url::parse(&url).map_err(|e| ToolError::Invocation {
            name: "WebFetch".to_string(),
            source: Box::new(e),
        })?;
        Self::check_url(&current_url, inv.domains)?;

        let result = match inv.effective_timeout(self.name(), Some(request_timeout)) {
            Ok(timeout) => {
                let deadline = RequestDeadline {
                    at: inv.cap_deadline(request_timeout).map(Into::into),
                    fallback: timeout.unwrap_or(request_timeout),
                };
                self.fetch(current_url, &inv, deadline).await
            },
            Err(error) => Err(error),
        };
        result.inspect_err(|error| {
            if matches!(
                error,
                ToolError::Recoverable {
                    kind: RecoverableKind::Timeout,
                    ..
                }
            ) {
                tracing::warn!(fetch.outcome = "timeout", "WebFetch request timed out");
            }
        })
    }
}

#[derive(Clone, Copy)]
struct RequestDeadline {
    at: Option<tokio::time::Instant>,
    fallback: Duration,
}

impl RequestDeadline {
    async fn wait<F: Future>(self, future: F) -> Result<F::Output, tokio::time::error::Elapsed> {
        match self.at {
            Some(at) => tokio::time::timeout_at(at, future).await,
            None => tokio::time::timeout(self.fallback, future).await,
        }
    }
}

impl WebFetchHandler {
    async fn fetch(
        &self,
        mut current_url: reqwest::Url,
        inv: &ToolInvocation<'_>,
        deadline: RequestDeadline,
    ) -> Result<String, ToolError> {
        let mut hops: usize = 0;
        let response = loop {
            let response = deadline
                .wait(self.client.get(current_url.as_str()).send())
                .await
                .map_err(|_| request_timed_out(self.name()))?
                .map_err(request_failure)?;

            if !response.status().is_redirection() {
                break response;
            }

            if hops >= MAX_REDIRECTS {
                return Err(ToolError::Invocation {
                    name: "WebFetch".to_string(),
                    source: Box::new(std::io::Error::other(format!(
                        "too many redirects (>{MAX_REDIRECTS})"
                    ))),
                });
            }

            let next_url = redirect_target(&current_url, &response)?;

            Self::check_target_privacy(next_url.as_str(), inv)
                .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
            Self::check_url(&next_url, inv.domains).inspect_err(|err| {
                if let ToolError::Denied { code, .. } = err {
                    tracing::warn!(
                        redirect.from_host = diagnostic_host(&current_url),
                        redirect.to_host = diagnostic_host(&next_url),
                        redirect.reason = ?code,
                        "WebFetch redirect denied",
                    );
                }
            })?;

            tracing::debug!(
                redirect.from_host = diagnostic_host(&current_url),
                redirect.to_host = diagnostic_host(&next_url),
                redirect.hop = hops + 1,
                "WebFetch following redirect",
            );

            current_url = next_url;
            hops += 1;
        };

        read_response(response, deadline).await
    }
}

fn redirect_target(
    current_url: &reqwest::Url,
    response: &reqwest::Response,
) -> Result<reqwest::Url, ToolError> {
    let location = response
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ToolError::Invocation {
            name: "WebFetch".to_string(),
            source: Box::new(std::io::Error::other(
                "redirect response missing Location header",
            )),
        })?
        .to_string();

    current_url
        .join(&location)
        .map_err(|e| ToolError::Invocation {
            name: "WebFetch".to_string(),
            source: Box::new(std::io::Error::other(format!(
                "invalid redirect Location header: {e}"
            ))),
        })
}

async fn read_response(
    mut response: reqwest::Response,
    deadline: RequestDeadline,
) -> Result<String, ToolError> {
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    // Stream the capped prefix and inspect only enough overflow to classify a cut-off scalar.
    let mut buf = Vec::with_capacity(MAX_BODY_BYTES.min(65_536));
    let mut truncated = false;
    while let Some(chunk) = deadline
        .wait(response.chunk())
        .await
        .map_err(|_| request_timed_out("WebFetch"))?
        .map_err(request_failure)?
    {
        let take = chunk.len().min(MAX_BODY_BYTES - buf.len());
        buf.extend_from_slice(&chunk[..take]);
        if take < chunk.len() {
            truncated = true;
            drop_valid_cutoff_scalar(&mut response, &mut buf, &chunk[take..], deadline).await;
            break;
        }
    }
    let body = String::from_utf8_lossy(&buf);

    let mut out = format!("status: {status}\ncontent-type: {content_type}\n\n{body}");
    if truncated {
        out.push_str("\n[truncated at 1 MiB]");
    }
    Ok(out)
}

async fn drop_valid_cutoff_scalar(
    response: &mut reqwest::Response,
    buf: &mut Vec<u8>,
    overflow: &[u8],
    deadline: RequestDeadline,
) {
    let cut = utf8_safe_len(buf);
    let suffix = &buf[cut..];
    if !std::str::from_utf8(suffix).is_err_and(|error| error.error_len().is_none()) {
        return;
    }

    let mut scalar = Vec::with_capacity(4);
    scalar.extend_from_slice(suffix);
    let mut remaining = overflow;
    let mut next_chunk;
    loop {
        for &byte in remaining {
            scalar.push(byte);
            match std::str::from_utf8(&scalar) {
                Ok(_) => {
                    buf.truncate(cut);
                    return;
                },
                Err(error) if error.error_len().is_some() => return,
                Err(_) => {},
            }
        }
        // The captured prefix is usable even if optional lookahead fails.
        let Ok(Ok(Some(chunk))) = deadline.wait(response.chunk()).await else {
            return;
        };
        next_chunk = chunk;
        remaining = &next_chunk;
    }
}

fn diagnostic_host(url: &reqwest::Url) -> &str {
    let host = url.host_str().unwrap_or_default();
    &host[..host.floor_char_boundary(253)]
}

/// A request timeout is something the model can retry with a longer
/// `timeout_secs`; a connect-time DNS refusal is a policy denial, and
/// every other transport failure stays terminal.
fn request_failure(err: reqwest::Error) -> ToolError {
    if err.is_timeout() {
        return request_timed_out("WebFetch");
    }
    let blocked = std::iter::successors(std::error::Error::source(&err), |e| e.source())
        .find_map(|e| e.downcast_ref::<BlockedResolution>());
    if let Some(blocked) = blocked {
        return ToolError::Denied {
            code: ToolDenialCode::BlockedAddress,
            reason: blocked.to_string(),
        };
    }
    ToolError::Invocation {
        name: "WebFetch".to_string(),
        source: Box::new(err.without_url()),
    }
}

#[cfg(test)]
mod tests;
