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
mod tests {
    use super::*;
    use crate::tool::net_guard::HostResolver;
    use rstest::rstest;
    use serde_json::json;
    use std::net::IpAddr;

    #[tokio::test]
    async fn missing_url_arg_returns_invalid_args() {
        let handler = WebFetchHandler::default();
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), json!({}))
            .await
            .unwrap_err();
        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "WebFetch");
                assert!(message.contains("url"), "unexpected message: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn non_string_url_returns_invalid_args() {
        let handler = WebFetchHandler::default();
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), json!({ "url": 42 }))
            .await
            .unwrap_err();
        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "WebFetch");
                assert!(message.contains("url"), "unexpected message: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[test]
    fn schema_contains_expected_fields() {
        let schema = WebFetchHandler::default().schema();

        assert_eq!(
            schema["type"].as_str(),
            Some("object"),
            "schema root must be an object: {schema}"
        );

        let properties = schema["properties"]
            .as_object()
            .expect("schema must expose a properties object");
        assert!(
            properties.contains_key("url"),
            "properties missing url: {schema}"
        );
        assert!(
            properties.contains_key("timeout_secs"),
            "properties missing timeout_secs: {schema}"
        );

        let required: Vec<&str> = schema["required"]
            .as_array()
            .expect("schema must expose a required array")
            .iter()
            .map(|v| v.as_str().expect("required entries are strings"))
            .collect();
        assert!(
            required.contains(&"url"),
            "`url` must be required: {required:?}"
        );
        assert!(
            !required.contains(&"timeout_secs"),
            "timeout_secs must be optional: {required:?}"
        );
    }

    #[test]
    fn default_timeout_used_when_unset() {
        let args: WebFetchArgs = serde_json::from_value(json!({ "url": "https://example.com" }))
            .expect("WebFetchArgs must accept a body without timeout_secs");
        assert_eq!(args.url, "https://example.com");
        assert!(
            args.timeout_secs.is_none(),
            "timeout_secs must default to None when omitted"
        );
    }

    #[test]
    fn new_with_custom_default_timeout_is_retained() {
        let handler = WebFetchHandler::new(Some(Duration::from_secs(7)));
        assert_eq!(handler.default_timeout, Duration::from_secs(7));
    }

    #[test]
    fn new_with_none_falls_back_to_30_seconds() {
        let handler = WebFetchHandler::new(None);
        assert_eq!(
            handler.default_timeout,
            Duration::from_secs(DEFAULT_TIMEOUT_SECS)
        );
    }

    #[tokio::test]
    async fn invalid_url_returns_invocation_error() {
        let handler = WebFetchHandler::default();
        let err = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "url": "not-a-url" }),
            )
            .await
            .unwrap_err();
        match err {
            ToolError::Invocation { name, .. } => assert_eq!(name, "WebFetch"),
            other => panic!("expected Invocation, got {other:?}"),
        }
    }

    #[rstest]
    #[case::zero(0)]
    #[case::above_max(601)]
    #[case::u64_max(u64::MAX)]
    #[tokio::test]
    async fn timeout_secs_out_of_range_is_invalid_args(#[case] timeout_secs: u64) {
        // Port 9 on loopback refuses fast, so a missing range check fails
        // with a transport error rather than hanging.
        let err = loopback_handler()
            .invoke(
                ToolInvocation::for_test("call-timeout"),
                json!({ "url": "http://x.test:9/", "timeout_secs": timeout_secs }),
            )
            .await
            .expect_err("out-of-range timeout must be rejected");
        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "WebFetch");
                assert!(message.contains("between 1 and 600"), "got: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[rstest]
    #[case::min(1)]
    #[case::max(600)]
    #[tokio::test]
    async fn timeout_secs_bounds_are_accepted(#[case] timeout_secs: u64) {
        let err = WebFetchHandler::default()
            .invoke(
                ToolInvocation::for_test("call-timeout"),
                json!({ "url": "not-a-url", "timeout_secs": timeout_secs }),
            )
            .await
            .expect_err("a malformed URL still fails");
        assert!(
            matches!(err, ToolError::Invocation { .. }),
            "a boundary timeout must pass validation and fail on the URL, got {err:?}",
        );
    }

    #[expect(
        clippy::await_holding_lock,
        reason = "TRACE_CAPTURE_LOCK guards a `()` and serializes readers of the global capture buffer; the current_thread runtime has no other task to contend for it."
    )]
    #[tokio::test(flavor = "current_thread")]
    async fn denied_redirect_log_omits_userinfo_and_query() {
        use crate::util::trace_capture::{
            TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
        };
        let _capture_lock = TRACE_CAPTURE_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = server_redirecting_to("http://user:s3cret@ms5-evil.example/p?token=abc").await;
        let allowed = vec!["good.test".to_string()];
        let mut inv = ToolInvocation::for_test("call-redirect-log");
        inv.domains = DomainRules {
            allowed: &allowed,
            blocked: &[],
        };
        // Literal loopback IPs stay blocked, so the start host is a name the
        // fake resolver sends to wiremock.
        let url = format!("http://good.test:{}/start", server.address().port());
        let buf = install_global_capture();

        let err = loopback_handler()
            .invoke(inv, json!({ "url": url }))
            .await
            .expect_err("redirect outside the allowlist must be denied");

        let logs = capture_drain(&buf);
        assert!(
            logs.contains("ms5-evil.example"),
            "denied redirect must log the target host: {logs}"
        );
        assert!(
            !logs.contains("s3cret") && !logs.contains("token=abc"),
            "redirect log leaked userinfo or query: {logs}"
        );
        let msg = failure_message(err);
        assert!(!msg.contains("s3cret"), "error leaked userinfo: {msg}");
    }

    /// Maps every hostname to one fixed address.
    #[derive(Debug)]
    struct FixedResolver(IpAddr);

    #[async_trait]
    impl HostResolver for FixedResolver {
        async fn resolve(&self, _host: &str) -> std::io::Result<Vec<IpAddr>> {
            Ok(vec![self.0])
        }
    }

    fn loopback_handler() -> WebFetchHandler {
        WebFetchHandler::for_test(Arc::new(FixedResolver(IpAddr::from([127, 0, 0, 1]))))
    }

    /// Server that 302s every GET to `location`, with `{port}` replaced
    /// by the server's own port.
    async fn server_redirecting_to(location: &str) -> wiremock::MockServer {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let location = location.replace("{port}", &server.address().port().to_string());
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(302).insert_header("Location", location))
            .mount(&server)
            .await;
        server
    }

    fn failure_message(err: ToolError) -> String {
        match err {
            ToolError::Invocation { name, source } => {
                assert_eq!(name, "WebFetch");
                source.to_string()
            },
            ToolError::Denied { reason, .. } => reason,
            other => panic!("expected Invocation or Denied, got {other:?}"),
        }
    }

    #[rstest]
    #[case::outside_allowlist("http://other.test/x", &["good.test"], &[], "outside allowed_domains")]
    #[case::blocked_domain("http://evil.test/x", &["good.test", "evil.test"], &["evil.test"], "blocked_domains")]
    #[case::blocked_domain_trailing_dot("http://evil.test./x", &[], &["evil.test"], "blocked_domains")]
    #[case::metadata_ip("http://169.254.169.254/x", &[], &[], "blocked address")]
    #[case::ipv6_loopback("http://[::1]/x", &[], &[], "blocked address")]
    #[tokio::test]
    async fn redirect_from_allowlisted_host_is_denied(
        #[case] target: &str,
        #[case] allowed: &[&str],
        #[case] blocked: &[&str],
        #[case] expected: &str,
    ) {
        let server = server_redirecting_to(target).await;
        let allowed: Vec<String> = allowed.iter().map(ToString::to_string).collect();
        let blocked: Vec<String> = blocked.iter().map(ToString::to_string).collect();
        let mut inv = ToolInvocation::for_test("call-redirect");
        inv.domains = DomainRules {
            allowed: &allowed,
            blocked: &blocked,
        };
        // `good.test` is allowlisted; the fake resolver sends it to wiremock.
        let url = format!("http://good.test:{}/start", server.address().port());

        let err = loopback_handler()
            .invoke(inv, json!({ "url": url }))
            .await
            .expect_err("redirect off the policy must be denied");

        let msg = failure_message(err);
        assert!(msg.contains(expected), "got: {msg}");
        let requests = server.received_requests().await.expect("recording is on");
        assert_eq!(requests.len(), 1, "the redirect target must not be fetched");
    }

    /// GitHub's API answers 403 to any request without a User-Agent.
    #[tokio::test]
    async fn requests_carry_an_orno_user_agent() {
        use wiremock::matchers::{header_regex, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(header_regex("user-agent", r"^orno/\d+\.\d+\.\d+"))
            .respond_with(ResponseTemplate::new(200).set_body_string("hello"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;

        let port = server.address().port();
        let out = loopback_handler()
            .invoke(
                ToolInvocation::for_test("call-ua"),
                json!({ "url": format!("http://api.test:{port}/zen") }),
            )
            .await
            .expect("fetch succeeds");
        assert!(out.starts_with("status: 200"), "{out}");
    }

    #[tokio::test]
    async fn allowlisted_redirect_within_the_allowlist_is_followed() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let port = server.address().port();
        Mock::given(method("GET"))
            .and(path("/start"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("Location", format!("http://api.good.test:{port}/end")),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/end"))
            .respond_with(ResponseTemplate::new(200).set_body_string("arrived"))
            .mount(&server)
            .await;

        let allowed = vec!["good.test".to_string()];
        let mut inv = ToolInvocation::for_test("call-ok");
        inv.domains = DomainRules {
            allowed: &allowed,
            blocked: &[],
        };
        let out = loopback_handler()
            .invoke(
                inv,
                json!({ "url": format!("http://good.test:{port}/start") }),
            )
            .await
            .expect("in-policy redirect must be followed");
        assert!(
            out.starts_with("status: 200") && out.contains("arrived"),
            "{out}"
        );
    }

    const REDIRECT_CANARY: &str = "redirect-sensitive@example.test";
    const ENCODED_REDIRECT_CANARY: &str = "redirect-sensitive%40example.test";
    const REDIRECT_HOST_CANARY: &str = "privacy-host-canary.test";

    async fn privacy_redirect_server(query: &str, multiple_hops: bool) -> wiremock::MockServer {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let location = format!("end?tag={query}");
        let first_location = if multiple_hops {
            "/changed/deeper/step"
        } else {
            &location
        };
        Mock::given(method("GET"))
            .and(path("/nested/start"))
            .respond_with(ResponseTemplate::new(302).insert_header("Location", first_location))
            .mount(&server)
            .await;
        let final_path = if multiple_hops {
            Mock::given(method("GET"))
                .and(path("/changed/deeper/step"))
                .respond_with(ResponseTemplate::new(302).insert_header("Location", location))
                .mount(&server)
                .await;
            "/changed/deeper/end"
        } else {
            "/nested/end"
        };
        Mock::given(method("GET"))
            .and(path(final_path))
            .respond_with(ResponseTemplate::new(200).set_body_string("arrived"))
            .mount(&server)
            .await;
        server
    }

    #[rstest]
    #[case(REDIRECT_CANARY)]
    #[case(ENCODED_REDIRECT_CANARY)]
    #[tokio::test]
    async fn review_regression_redirect_protects_secrets_with_pii_off(#[case] query: &str) {
        use std::collections::BTreeMap;

        let server = privacy_redirect_server(query, false).await;
        let redactor = crate::events::Redactor::new(&BTreeMap::from([(
            "FIXTURE_SECRET".to_owned(),
            REDIRECT_CANARY.to_owned(),
        )]));
        let allowed = vec!["good.test".to_owned()];
        let mut invocation = ToolInvocation::for_test("credential-only");
        invocation.redactor = Some(&redactor);
        invocation.domains = DomainRules {
            allowed: &allowed,
            blocked: &[],
        };
        let port = server.address().port();
        let result = loopback_handler()
            .invoke(
                invocation,
                json!({"url":format!("http://good.test:{port}/nested/start")}),
            )
            .await;
        let requests = server.received_requests().await.unwrap();
        let paths: Vec<_> = requests.iter().map(|request| request.url.path()).collect();
        assert_eq!(paths, ["/nested/start"]);
        let error = result.expect_err("configured secret must block the next request");
        assert!(matches!(error, ToolError::PrivacyBlocked { .. }));
        assert!(!error.to_string().contains(REDIRECT_CANARY));
    }

    fn privacy_redirect_request(pattern: &str) -> crate::agent::AgentRequest {
        use crate::agent::loop_agent::tests::helpers;
        use crate::middleware::MiddlewareConfig;

        let policy = serde_json::from_value(json!({
            "max_iterations":2,"max_total_tokens":1000,"max_tool_calls":1,
            "max_subagent_depth":0,"allow_mutations":false,"allow_network":true,
            "max_parse_retries":0,"allowed_domains":["good.test"]
        }))
        .unwrap();
        let middleware: MiddlewareConfig = serde_json::from_value(json!({
            "pii":{"recognizers":[{
                "id":"resolved_effect_target","kind":"regex","action":"redact",
                "pattern":pattern
            }]}
        }))
        .unwrap();
        let mut req = helpers::request();
        req.agent_name = "redirect_fixture".into();
        req.initial_prompt = Arc::from("Read the synthetic redirect");
        req.model = Arc::from("gpt-5-mini");
        req.policy = policy;
        req.allowed_tools = vec!["WebFetch".into()];
        req.middleware = Arc::new(middleware.resolve(None));
        req
    }

    async fn fetch_through_agent(
        url: &str,
        sink: Arc<crate::events::InMemorySink>,
        pattern: &str,
    ) -> (
        Result<crate::agent::AgentOutput, crate::error::AgentError>,
        String,
    ) {
        use crate::agent::{Agent, LoopAgent, LoopAgentConfig};
        use crate::events::Redactor;
        use crate::llm::ScriptedTransport;
        use std::io::{Read as _, Seek as _};
        use tracing::instrument::WithSubscriber as _;

        let transport = ScriptedTransport::new(vec![
            ScriptedTransport::tool_call_response("redirect", "WebFetch", json!({"url":url})),
            ScriptedTransport::text_response("done"),
        ]);
        // The policy pre-check receives a fake routable address. Only the
        // handler's separate test resolver controls the actual loopback send.
        let agent = LoopAgent::new(LoopAgentConfig {
            transport: Arc::new(transport),
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 2048,
            tools: vec![Arc::new(loopback_handler())],
        })
        .with_resolver(Arc::new(FixedResolver(IpAddr::from([93, 184, 216, 34]))));
        let mut trace = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
            .with_writer(trace.try_clone().unwrap())
            .finish();
        let result = async {
            tracing::trace!("redirect fixture trace capture");
            agent
                .run(
                    "redirect_run",
                    "redirect_node",
                    privacy_redirect_request(pattern),
                )
                .await
                .result
        }
        .with_subscriber(subscriber)
        .await;
        trace.rewind().unwrap();
        let mut logs = String::new();
        trace.read_to_string(&mut logs).unwrap();
        assert!(logs.contains("redirect fixture trace capture"));
        (result, logs)
    }

    #[rstest]
    #[case::clean("clean", false, false, &["/nested/start", "/nested/end"])]
    #[case::protected_target(REDIRECT_CANARY, true, false, &["/nested/start"])]
    #[case::clean_later_hop("clean", false, true, &[
        "/nested/start", "/changed/deeper/step", "/changed/deeper/end"
    ])]
    #[case::protected_later_hop(REDIRECT_CANARY, true, true, &[
        "/nested/start", "/changed/deeper/step"
    ])]
    #[tokio::test]
    async fn effective_privacy_checks_each_resolved_redirect_before_sending(
        #[case] query: &str,
        #[case] blocked: bool,
        #[case] multiple_hops: bool,
        #[case] expected_paths: &[&str],
    ) {
        use crate::error::AgentError;
        use crate::events::InMemorySink;

        let server = privacy_redirect_server(query, multiple_hops).await;
        let final_dir = if multiple_hops {
            "/changed/deeper"
        } else {
            "/nested"
        };
        let canary = regex::escape(REDIRECT_CANARY);
        let pattern = format!(r"good\.test:\d+{final_dir}/end\?tag={canary}");
        let port = server.address().port();
        let url = format!("http://good.test:{port}/nested/start");
        let sink = Arc::new(InMemorySink::new());
        let (result, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;
        let requests = server.received_requests().await.unwrap();
        let paths: Vec<_> = requests.iter().map(|r| r.url.path()).collect();
        assert_eq!(paths, expected_paths);
        let events = serde_json::to_string(&sink.snapshot()).unwrap();
        if blocked {
            let error = result.expect_err("protected redirect must fail closed");
            assert!(
                matches!(error, AgentError::PrivacyBlocked { .. }),
                "{error:?}"
            );
            let refusal = format!("{error:?} {error:#}");
            assert!(!refusal.contains(REDIRECT_CANARY), "{refusal}");
            assert!(!events.contains(REDIRECT_CANARY), "{events}");
            assert!(!traces.contains(REDIRECT_CANARY), "{traces}");
        } else {
            assert_eq!(result.unwrap().content, "done");
            assert!(events.contains("arrived"), "{events}");
            assert_eq!(requests.last().unwrap().url.query(), Some("tag=clean"));
        }
    }

    #[rstest]
    #[case::encoded(false)]
    #[case::decoded(true)]
    #[tokio::test]
    async fn checks_both_representations_of_resolved_redirect_before_sending(
        #[case] match_decoded: bool,
    ) {
        use crate::error::AgentError;
        use crate::events::InMemorySink;

        for protect in [false, true] {
            let server = privacy_redirect_server(ENCODED_REDIRECT_CANARY, match_decoded).await;
            let port = server.address().port();
            let url = format!("http://good.test:{port}/nested/start");
            let end_path = if match_decoded {
                "/changed/deeper/end"
            } else {
                "/nested/end"
            };
            let target = format!("http://good.test:{port}{end_path}?tag={ENCODED_REDIRECT_CANARY}");
            let decoded = format!("http://good.test:{port}{end_path}?tag={REDIRECT_CANARY}");
            let (matched, unmatched) = if match_decoded {
                (&decoded, &target)
            } else {
                (&target, &decoded)
            };
            let pattern = if protect {
                format!("^{}$", regex::escape(matched))
            } else {
                "unrelated".into()
            };
            assert!(!regex::Regex::new(&pattern).unwrap().is_match(unmatched));
            let sink = Arc::new(InMemorySink::new());
            let (outcome, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;
            let requests = server.received_requests().await.unwrap();
            let mut expected_paths = vec!["/nested/start"];
            if match_decoded {
                expected_paths.push("/changed/deeper/step");
            }
            if !protect {
                expected_paths.push(end_path);
            }
            let paths: Vec<_> = requests.iter().map(|request| request.url.path()).collect();
            assert_eq!(paths, expected_paths);
            if protect {
                let error = outcome.expect_err("the matched redirect must be blocked");
                assert!(
                    matches!(error, AgentError::PrivacyBlocked { .. }),
                    "{error:?}"
                );
                let events = serde_json::to_string(&sink.snapshot()).unwrap();
                for raw in [
                    target.as_str(),
                    decoded.as_str(),
                    ENCODED_REDIRECT_CANARY,
                    REDIRECT_CANARY,
                ] {
                    let mut cause: Option<&dyn std::error::Error> = Some(&error);
                    while let Some(current) = cause {
                        let diagnostic = format!("{current:?} {current:#}");
                        assert!(!diagnostic.contains(raw), "{diagnostic}");
                        cause = current.source();
                    }
                    assert!(!events.contains(raw), "{events}");
                    assert!(!traces.contains(raw), "{traces}");
                }
            } else {
                assert_eq!(outcome.unwrap().content, "done");
                let final_url = &requests.last().unwrap().url;
                assert_eq!(
                    final_url.query(),
                    Some("tag=redirect-sensitive%40example.test")
                );
                assert_eq!(final_url.query_pairs().next().unwrap().1, REDIRECT_CANARY);
            }
        }
    }

    #[rstest]
    #[case::raw(REDIRECT_CANARY)]
    #[case::encoded(ENCODED_REDIRECT_CANARY)]
    #[tokio::test]
    async fn effective_privacy_allows_unmatched_initial_query(#[case] query: &str) {
        let server = privacy_redirect_server("clean", false).await;
        let port = server.address().port();
        let url = format!("http://good.test:{port}/nested/start?tag={query}");
        let sink = Arc::new(crate::events::InMemorySink::new());
        let (result, _) = fetch_through_agent(&url, sink, "unrelated-canary").await;

        assert_eq!(result.unwrap().content, "done");
        let requests = server.received_requests().await.unwrap();
        let [initial, end] = requests.as_slice() else {
            panic!("expected initial hit and redirect: {requests:?}");
        };
        assert_eq!(initial.url.path(), "/nested/start");
        assert_eq!(initial.url.query().unwrap(), format!("tag={query}"));
        assert_eq!(end.url.path(), "/nested/end");
    }

    #[rstest]
    #[case::authorized_query("good.test", REDIRECT_CANARY, REDIRECT_CANARY)]
    #[case::decoded_query("good.test", ENCODED_REDIRECT_CANARY, REDIRECT_CANARY)]
    #[case::encoded_query("good.test", ENCODED_REDIRECT_CANARY, ENCODED_REDIRECT_CANARY)]
    #[case::denied_host(REDIRECT_HOST_CANARY, "clean", REDIRECT_HOST_CANARY)]
    #[tokio::test]
    async fn effective_privacy_refuses_the_initial_web_fetch_target_before_sending(
        #[case] host: &str,
        #[case] query: &str,
        #[case] canary: &str,
    ) {
        use crate::error::AgentError;
        use crate::events::InMemorySink;

        let server = privacy_redirect_server("clean", false).await;
        let port = server.address().port();
        let url = format!("http://{host}:{port}/nested/start?tag={query}");
        let pattern = regex::escape(canary);
        let sink = Arc::new(InMemorySink::new());
        let (result, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;

        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "the protected initial URL must never reach the listener"
        );
        let error = result.expect_err("the protected initial URL must fail closed");
        assert!(
            matches!(error, AgentError::PrivacyBlocked { .. }),
            "{error:?}"
        );
        let events = serde_json::to_string(&sink.snapshot()).unwrap();
        for raw in [
            url.as_str(),
            canary,
            REDIRECT_CANARY,
            ENCODED_REDIRECT_CANARY,
        ] {
            let mut cause: Option<&dyn std::error::Error> = Some(&error);
            while let Some(error) = cause {
                let diagnostic = format!("{error:?} {error:#}");
                assert!(!diagnostic.contains(raw), "{diagnostic}");
                cause = error.source();
            }
            assert!(!events.contains(raw), "{events}");
            assert!(!traces.contains(raw), "{traces}");
        }
    }

    #[rstest]
    #[case::clean_host("other.test", false)]
    #[case::protected_host(REDIRECT_HOST_CANARY, true)]
    #[tokio::test]
    async fn privacy_enabled_redirect_still_checks_the_resolved_domain(
        #[case] target_host: &str,
        #[case] matches_pii: bool,
    ) {
        use crate::error::AgentError;
        use crate::events::InMemorySink;

        let location = format!("//{target_host}:{{port}}/nested/end?tag=clean");
        let server = server_redirecting_to(&location).await;
        let port = server.address().port();
        let url = format!("http://good.test:{port}/nested/start");
        let sink = Arc::new(InMemorySink::new());
        let pattern = regex::escape(REDIRECT_HOST_CANARY);
        let (result, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;
        let requests = server.received_requests().await.unwrap();
        let [initial] = requests.as_slice() else {
            panic!("only the authorized initial request should reach the listener: {requests:?}");
        };
        assert_eq!(initial.url.path(), "/nested/start");
        assert_eq!(
            initial.headers["host"].to_str().unwrap(),
            format!("good.test:{port}")
        );
        let error = result.expect_err("the redirect domain must be denied");
        match &error {
            AgentError::Tool {
                name,
                source: ToolError::Denied { code, reason },
            } => {
                assert_eq!(name, "WebFetch");
                assert_eq!(*code, ToolDenialCode::DomainNotAllowed);
                assert!(reason.contains("outside allowed_domains"), "{reason}");
            },
            AgentError::PrivacyBlocked { .. } if matches_pii => {},
            other => panic!("expected WebFetch to refuse the redirect, got {other:?}"),
        }
        if matches_pii {
            let mut cause: Option<&dyn std::error::Error> = Some(&error);
            while let Some(error) = cause {
                let diagnostic = format!("{error:?} {error:#}");
                assert!(!diagnostic.contains(REDIRECT_HOST_CANARY), "{diagnostic}");
                cause = error.source();
            }
            let events = serde_json::to_string(&sink.snapshot()).unwrap();
            assert!(!events.contains(REDIRECT_HOST_CANARY), "{events}");
            assert!(!traces.contains(REDIRECT_HOST_CANARY), "{traces}");
        }
    }

    #[tokio::test]
    async fn redirect_chain_stops_at_the_hop_limit() {
        // Every request 302s to itself, so only MAX_REDIRECTS ends the walk.
        let server = server_redirecting_to("http://loop.test:{port}/next").await;
        let url = format!("http://loop.test:{}/start", server.address().port());

        let err = loopback_handler()
            .invoke(ToolInvocation::for_test("call-loop"), json!({ "url": url }))
            .await
            .expect_err("a redirect loop must not return Ok");

        let msg = failure_message(err);
        assert!(msg.contains("too many redirects"), "got: {msg}");
        let requests = server.received_requests().await.expect("recording is on");
        assert_eq!(requests.len(), MAX_REDIRECTS + 1);
    }

    /// A connect-time DNS refusal is a `BlockedAddress` denial naming host and IP.
    #[tokio::test]
    async fn default_resolver_refuses_loopback_hostnames() {
        // `localhost` passes check_url as a name; only the connect-time
        // DNS guard can stop it.
        let err = WebFetchHandler::default()
            .invoke(
                ToolInvocation::for_test("call-localhost"),
                json!({ "url": "http://localhost:9/" }),
            )
            .await
            .expect_err("loopback hostname must not connect");
        let ToolError::Denied { code, reason } = err else {
            panic!("expected Denied, got {err:?}");
        };
        assert_eq!(code, ToolDenialCode::BlockedAddress, "reason: {reason}");
        let ip = reason
            .strip_prefix("host `localhost` resolved to blocked IP `")
            .and_then(|rest| rest.strip_suffix('`'))
            .unwrap_or_else(|| panic!("reason must name host and IP, got: {reason}"));
        let ip: IpAddr = ip.parse().expect("reason must carry a parseable IP");
        assert!(
            ip.is_loopback(),
            "localhost must resolve to loopback, got {ip}"
        );
    }

    /// Maps each listed hostname to its address; unknown names fail like NXDOMAIN.
    #[derive(Debug)]
    struct MapResolver(Vec<(&'static str, IpAddr)>);

    #[async_trait]
    impl HostResolver for MapResolver {
        async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
            self.0
                .iter()
                .find(|(name, _)| *name == host)
                .map(|(_, ip)| vec![*ip])
                .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, host.to_string()))
        }
    }

    /// A redirect hop to a name resolving to a blocked IP is a `BlockedAddress` denial.
    #[tokio::test]
    async fn redirect_to_name_resolving_to_blocked_ip_is_denied_as_blocked_address() {
        // Only wiremock's 127.0.0.1 is dialable, so the first hop connects and
        // the redirect target (127.0.0.2) is refused by the guard, not check_url.
        fn only_wiremock_allowed(ip: IpAddr) -> bool {
            ip != IpAddr::from([127, 0, 0, 1])
        }
        let resolver = MapResolver(vec![
            ("start.test", IpAddr::from([127, 0, 0, 1])),
            ("internal.test", IpAddr::from([127, 0, 0, 2])),
        ]);
        let handler = WebFetchHandler::build(
            None,
            GuardedDns::with_filter(Arc::new(resolver), only_wiremock_allowed),
        );
        let server = server_redirecting_to("http://internal.test:{port}/secret").await;
        let url = format!("http://start.test:{}/start", server.address().port());

        let err = handler
            .invoke(
                ToolInvocation::for_test("call-rebind"),
                json!({ "url": url }),
            )
            .await
            .expect_err("redirect to a blocked-resolving name must not connect");

        let ToolError::Denied { code, reason } = err else {
            panic!("expected Denied, got {err:?}");
        };
        assert_eq!(code, ToolDenialCode::BlockedAddress, "reason: {reason}");
        assert_eq!(
            reason,
            "host `internal.test` resolved to blocked IP `127.0.0.2`"
        );
        let requests = server.received_requests().await.expect("recording is on");
        assert_eq!(requests.len(), 1, "only the first hop may reach the server");
    }

    /// A refused connection to an allowed host stays an `Invocation` failure.
    #[tokio::test]
    async fn connection_refused_to_allowed_host_stays_invocation() {
        // Bind then drop to get a loopback port with no listener.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("bind ephemeral port")
            .port();

        let err = loopback_handler()
            .invoke(
                ToolInvocation::for_test("call-refused"),
                json!({ "url": format!("http://closed.test:{port}/") }),
            )
            .await
            .expect_err("closed port must fail");

        assert!(
            matches!(&err, ToolError::Invocation { name, .. } if name == "WebFetch"),
            "connection refused must stay Invocation, got {err:?}"
        );
    }

    // U14 web fetch regression tests begin
    #[derive(Debug)]
    struct SyntheticAnswers {
        ips: Vec<IpAddr>,
        delay: Duration,
        completed: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl HostResolver for SyntheticAnswers {
        async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
            assert!(matches!(host, "fixture.test" | "body.test"), "{host}");
            tokio::time::sleep(self.delay).await;
            self.completed
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(self.ips.clone())
        }
    }

    #[rstest]
    #[case::denies_mixed(&["1.1.1.1", "127.0.0.1"], true)]
    #[case::accepts_safe(&["1.1.1.1", "2606:4700:4700::1111"], false)]
    #[case::blocks_mapped(&["::ffff:101:101"], true)]
    #[case::allows_next_to_mapped(&["::1:0:0:0"], false)]
    #[case::blocks_discard(&["100::ffff:ffff:ffff:ffff"], true)]
    #[case::allows_next_to_discard(&["100:0:0:1::"], false)]
    #[case::blocks_benchmark(&["2001:2:0:ffff:ffff:ffff:ffff:ffff"], true)]
    #[case::allows_next_to_benchmark(&["2001:2:1::"], false)]
    #[case::blocks_site_local(&["feff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"], true)]
    #[case::blocks_adjacent_multicast(&["ff00::"], true)]
    #[case::blocks_documentation(&["3fff:fff:ffff:ffff:ffff:ffff:ffff:ffff"], true)]
    #[case::allows_next_to_documentation(&["3fff:1000::"], false)]
    #[tokio::test]
    async fn u14_policy_classifies_stub_answers(#[case] ips: &[&str], #[case] blocked: bool) {
        use crate::agent::loop_agent::tests::helpers;
        use crate::agent::{Agent, LoopAgent, LoopAgentConfig};
        use crate::events::{Event, InMemorySink, Redactor};
        use crate::llm::ScriptedTransport;
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        Mock::given(path("/summary"))
            .respond_with(ResponseTemplate::new(200).set_body_string("fixture response"))
            .mount(&server)
            .await;
        let url = format!("http://fixture.test:{}/summary", server.address().port());
        let transport = ScriptedTransport::new(vec![
            ScriptedTransport::tool_call_response("fetch", "WebFetch", json!({"url": url})),
            ScriptedTransport::text_response("done"),
        ]);
        let sink = Arc::new(InMemorySink::new());
        let agent = LoopAgent::new(LoopAgentConfig {
            transport: Arc::new(transport),
            sink: sink.clone(),
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 2048,
            tools: vec![Arc::new(loopback_handler())],
        })
        .with_resolver(Arc::new(SyntheticAnswers {
            ips: ips.iter().map(|ip| ip.parse().unwrap()).collect(),
            delay: Duration::ZERO,
            completed: Default::default(),
        }));
        let mut request = helpers::request();
        request.policy.max_iterations = 2;
        request.policy.max_tool_calls = 1;
        request.policy.allow_network = true;
        request.allowed_tools = vec!["WebFetch".into()];

        let result = agent.run("fetch_run", "fetch_node", request).await.result;
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), usize::from(!blocked));
        let events = sink.snapshot();
        assert_eq!(
            events.iter().any(|envelope| matches!(
                &envelope.event,
                Event::ToolDenied {
                    tool_name,
                    reason_code: ToolDenialCode::BlockedAddress,
                    ..
                } if tool_name == "WebFetch"
            )),
            blocked
        );
        if !blocked {
            assert_eq!(result.unwrap().content, "done");
            assert!(events.iter().any(|envelope| matches!(
                &envelope.event,
                Event::ToolCallRecorded { tool_name, call_id, output_excerpt, .. }
                    if tool_name == "WebFetch" && call_id == "fetch"
                        && output_excerpt.contains("fixture response")
            )));
        }
    }

    async fn u14_body_fixture(
        chunks: Vec<Vec<u8>>,
        body_delay: Duration,
        terminator: Option<&'static [u8]>,
    ) -> (
        String,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<std::time::Instant>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://body.test:{}/summary",
            listener.local_addr().unwrap().port()
        );
        let (headers_sent, headers_received) = tokio::sync::oneshot::channel();
        let (write_started, write_received) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            loop {
                if socket.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
                line.clear();
            }

            let socket = socket.get_mut();
            socket.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            ).await?;
            let _ = headers_sent.send(());
            tokio::time::sleep(body_delay).await;
            let mut body = Vec::new();
            for chunk in chunks {
                body.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
                body.extend_from_slice(&chunk);
                body.extend_from_slice(b"\r\n");
            }
            body.extend_from_slice(terminator.unwrap_or_default());
            let _ = write_started.send(std::time::Instant::now());
            socket.write_all(&body).await?;
            if terminator.is_none() {
                std::future::pending::<()>().await;
            }
            Ok(())
        });
        (url, headers_received, write_received, task)
    }

    fn u14_timeout(error: ToolError) -> String {
        match error {
            ToolError::Recoverable {
                name,
                kind: RecoverableKind::Timeout,
                message,
            } => {
                assert_eq!(name, "WebFetch");
                message
            },
            other => panic!("expected recoverable fetch timeout, got {other:?}"),
        }
    }

    #[rstest]
    #[case::request_shorter(3, 5, true)]
    #[case::invocation_shorter(5, 3, true)]
    #[case::sufficient_budget(5, 5, false)]
    #[tokio::test]
    async fn u14_deadline_spans_dns_redirect_and_body(
        #[case] request_secs: u64,
        #[case] invocation_secs: u64,
        #[case] expires: bool,
    ) {
        use std::sync::atomic::Ordering;
        use std::time::Instant;
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        // All four waits total 3.45 s. Omitting any one leaves at most 2.60 s.
        let (body_url, headers_sent, write_started, mut body_task) = u14_body_fixture(
            vec![b"ready".to_vec()],
            Duration::from_millis(900),
            Some(b"0\r\n\r\n"),
        )
        .await;
        let server = MockServer::start().await;
        Mock::given(path("/summary"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("Location", body_url)
                    .set_delay(Duration::from_millis(850)),
            )
            .mount(&server)
            .await;
        let resolver = Arc::new(SyntheticAnswers {
            ips: vec![IpAddr::from([127, 0, 0, 1])],
            delay: Duration::from_millis(850),
            completed: Default::default(),
        });
        let handler = WebFetchHandler::for_test(resolver.clone());
        let mut inv = ToolInvocation::for_test("shared-fetch-deadline");
        inv.deadline = Some(Instant::now() + Duration::from_secs(invocation_secs));
        let fetch = handler.invoke(
            inv,
            json!({
                "url": format!("http://fixture.test:{}/summary", server.address().port()),
                "timeout_secs": request_secs,
            }),
        );

        let outcomes = tokio::time::timeout(Duration::from_secs(7), async {
            tokio::join!(headers_sent, write_started, &mut body_task, async {
                (fetch.await, Instant::now())
            })
        })
        .await;
        let Ok((headers, write, body_result, (result, settled_at))) = outcomes else {
            if !body_task.is_finished() {
                body_task.abort();
                drop(body_task.await);
            }
            panic!("fetch and fixture did not settle before the watchdog");
        };
        headers.expect("the redirect target must start body streaming");
        let write_at = write.expect("the body fixture must attempt to write the response");
        let body_result = body_result.expect("body task must not panic");
        assert_eq!(resolver.completed.load(Ordering::Relaxed), 2);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);

        if expires {
            assert!(
                settled_at < write_at,
                "fetch must expire before the body write"
            );
            if let Err(error) = body_result {
                assert!(
                    matches!(
                        error.kind(),
                        std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                    ),
                    "unexpected body write failure: {error}"
                );
            }
            u14_timeout(result.unwrap_err());
        } else {
            body_result.unwrap();
            assert_eq!(
                result.unwrap(),
                "status: 200\ncontent-type: text/plain\n\nready"
            );
        }
    }

    #[derive(Debug, Default)]
    struct HeldResolver {
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        completed: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl HostResolver for HeldResolver {
        async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
            assert_eq!(host, "fixture.test");
            self.entered.notify_one();
            self.release.notified().await;
            self.completed
                .store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(vec![IpAddr::from([127, 0, 0, 1])])
        }
    }

    #[rstest]
    #[case::request_shorter(1, 4)]
    #[case::invocation_shorter(4, 1)]
    #[tokio::test]
    async fn u14_short_deadline_applies_to_dns_with_safe_diagnostics(
        #[case] request_secs: u64,
        #[case] invocation_secs: u64,
    ) {
        use std::io::{Read as _, Seek as _};
        use std::sync::atomic::Ordering;
        use std::time::Instant;
        use tracing::instrument::WithSubscriber as _;

        let server = wiremock::MockServer::start().await;
        let resolver = Arc::new(HeldResolver::default());
        let handler = WebFetchHandler::for_test(resolver.clone());
        let mut inv = ToolInvocation::for_test("short-fetch-deadline");
        let mut trace = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter("orno_core=trace")
            .json()
            .with_writer(trace.try_clone().unwrap())
            .finish();
        inv.deadline = Some(Instant::now() + Duration::from_secs(invocation_secs));
        let path = format!("path-canary-{}", "x".repeat(1024));
        let url = format!(
            "http://username-canary:password-canary@fixture.test:{}/{path}?tag=query-canary#fragment-canary",
            server.address().port(),
        );
        let fetch = handler
            .invoke(inv, json!({"url": url, "timeout_secs": request_secs}))
            .with_subscriber(subscriber);
        let ((), result) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(resolver.entered.notified(), fetch)
        })
        .await
        .expect("the shorter deadline must expire while the lookup is held");

        assert!(!resolver.completed.load(Ordering::Relaxed));
        assert!(server.received_requests().await.unwrap().is_empty());
        let message = u14_timeout(result.unwrap_err());
        trace.rewind().unwrap();
        let mut logs = String::new();
        trace.read_to_string(&mut logs).unwrap();
        let decision = logs
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|record| record["fields"]["fetch.outcome"] == "timeout")
            .expect("expected structured timeout decision trace");
        assert_eq!(decision["span"]["tool.name"], "WebFetch");
        let fields = decision["fields"].as_object().unwrap();
        assert!(
            fields
                .keys()
                .all(|name| matches!(name.as_str(), "message" | "fetch.outcome")),
            "unexpected timeout decision fields: {fields:?}"
        );
        for canary in [
            "username-canary",
            "password-canary",
            "path-canary",
            "query-canary",
            "fragment-canary",
        ] {
            assert!(!message.contains(canary), "{message}");
            assert!(!logs.contains(canary), "{logs}");
        }
        assert!(logs.len() <= 1024, "timeout diagnostics exceed 1 KiB");
        assert!(message.len() <= 256, "timeout error exceeds 256 bytes");
    }

    #[derive(Debug)]
    struct DeadlineFixtureDns {
        delay: Duration,
        answer: Option<IpAddr>,
        entered: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl HostResolver for DeadlineFixtureDns {
        async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
            assert_eq!(host, "fixture.test");
            self.entered
                .store(true, std::sync::atomic::Ordering::Relaxed);
            tokio::time::sleep(self.delay).await;
            self.answer
                .map(|ip| vec![ip])
                .ok_or_else(|| std::io::Error::other("fixture lookup failure"))
        }
    }

    #[rstest]
    #[case::expired(true)]
    #[case::unrepresentable_default(false)]
    #[tokio::test]
    async fn u14_repair_direct_fetch_preserves_timeout_edges(#[case] expired: bool) {
        let dns = Arc::new(DeadlineFixtureDns {
            delay: Duration::ZERO,
            answer: None,
            entered: Default::default(),
        });
        let handler = WebFetchHandler::build(Some(Duration::MAX), GuardedDns::new(dns.clone()));
        let mut inv = ToolInvocation::for_test("direct-fetch");
        inv.deadline = expired.then(std::time::Instant::now);

        let error = handler
            .invoke(inv, json!({"url": "http://fixture.test/summary"}))
            .await
            .expect_err("the deadline or the fake resolver refuses the request");

        assert_eq!(
            dns.entered.load(std::sync::atomic::Ordering::Relaxed),
            !expired
        );
        if expired {
            assert_eq!(
                u14_timeout(error),
                "not started: the calling agent's deadline has passed"
            );
        } else {
            assert!(matches!(error, ToolError::Invocation { .. }), "{error:?}");
        }
    }

    #[rstest]
    #[case::explicit((1500, None), Some(1), None, None, false)]
    #[case::default((500, None), None, None, None, false)]
    #[case::agent_deadline((1500, None), Some(4), Some(500), None, false)]
    #[case::shared((1300, Some(1300)), Some(2), None, None, false)]
    #[case::dns_failure((0, None), Some(1), None, Some(ToolDenialCode::DnsFailed), false)]
    #[case::invalid_timeout((500, Some(0)), Some(0), None, None, false)]
    #[case::positional_shared((500, Some(1300)), Some(1), None, None, true)]
    #[case::positional_invalid_timeout((500, Some(0)), Some(0), None, None, true)]
    #[tokio::test]
    async fn u14_repair_agent_policy_dns_uses_the_fetch_deadline(
        #[case] dns_delays: (u64, Option<u64>),
        #[case] timeout_secs: Option<u64>,
        #[case] agent_deadline_ms: Option<u64>,
        #[case] reason_code: Option<ToolDenialCode>,
        #[case] positional: bool,
    ) {
        use crate::agent::loop_agent::tests::helpers;
        use crate::agent::{Agent, LoopAgent, LoopAgentConfig};
        use crate::events::{Event, InMemorySink, Redactor};
        use crate::llm::ScriptedTransport;
        use std::sync::atomic::Ordering;

        let (policy_ms, connect_ms) = dns_delays;
        let policy_dns = Arc::new(DeadlineFixtureDns {
            delay: Duration::from_millis(policy_ms),
            answer: connect_ms.map(|_| IpAddr::from([93, 184, 216, 34])),
            entered: Default::default(),
        });
        let connect_dns = Arc::new(DeadlineFixtureDns {
            delay: Duration::from_millis(connect_ms.unwrap_or_default()),
            answer: None,
            entered: Default::default(),
        });
        let handler = WebFetchHandler::build(
            Some(Duration::from_millis(100)),
            GuardedDns::new(connect_dns.clone()),
        );
        let args = if positional {
            match timeout_secs {
                Some(secs) => json!(["http://fixture.test/summary", secs]),
                None => json!(["http://fixture.test/summary"]),
            }
        } else {
            let mut args = json!({"url": "http://fixture.test/summary"});
            if let Some(secs) = timeout_secs {
                args["timeout_secs"] = json!(secs);
            }
            args
        };
        let sink = Arc::new(InMemorySink::new());
        let transport = ScriptedTransport::new(vec![
            ScriptedTransport::tool_call_response("fetch", "WebFetch", args),
            ScriptedTransport::text_response("done"),
        ]);
        let agent = LoopAgent::new(LoopAgentConfig {
            transport: Arc::new(transport),
            sink: sink.clone(),
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            tools: vec![Arc::new(handler)],
        })
        .with_resolver(policy_dns.clone());
        let mut req = helpers::request();
        req.policy.allow_network = true;
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        req.allowed_tools = vec!["WebFetch".into()];
        req.deadline =
            agent_deadline_ms.map(|ms| std::time::Instant::now() + Duration::from_millis(ms));

        let result = tokio::time::timeout(
            Duration::from_secs(4),
            agent.run("fetch_run", "fetch_node", req),
        )
        .await
        .expect("the agent should settle")
        .result;

        assert!(policy_dns.entered.load(Ordering::Relaxed));
        if timeout_secs == Some(0) {
            assert!(!connect_dns.entered.load(Ordering::Relaxed));
            assert!(matches!(
                result,
                Err(crate::error::AgentError::ParseFailed { tool, error })
                    if tool == "WebFetch" && error.contains("timeout_secs must be between")
            ));
            return;
        }
        assert_eq!(
            connect_dns.entered.load(Ordering::Relaxed),
            connect_ms.is_some()
        );
        assert_eq!(result.expect("the loop continues").content, "done");
        let events = sink.snapshot();
        let denials: Vec<_> = events
            .iter()
            .filter_map(|envelope| match &envelope.event {
                Event::ToolDenied {
                    reason_code,
                    terminal,
                    ..
                } => Some((*reason_code, *terminal)),
                _ => None,
            })
            .collect();
        assert_eq!(denials, reason_code.map(|code| (code, false)).as_slice());
        assert!(events.iter().any(|envelope| matches!(
            &envelope.event,
            Event::ToolCallRecorded { tool_name, output_excerpt, reason_code: recorded, .. }
                if tool_name == "WebFetch" && *recorded == reason_code
                    && match reason_code {
                        Some(_) => output_excerpt.starts_with("denied: tool `WebFetch`"),
                        None => output_excerpt == "error: request timed out",
                    }
        )));
    }

    #[tokio::test]
    async fn u14_body_cap_keeps_the_exact_complete_utf8_prefix() {
        let mut first_chunk = vec![b'a'; MAX_BODY_BYTES - 5];
        first_chunk.push(0xe2);
        let remainder = vec![0x82, 0xac, 0xf0, 0x9f, 0x98, 0x80];
        let (url, _, _, task) = u14_body_fixture(
            vec![first_chunk, remainder],
            Duration::ZERO,
            Some(b"0\r\n\r\n"),
        )
        .await;
        let result = loopback_handler()
            .invoke(ToolInvocation::for_test("utf8-cap"), json!({"url": url}))
            .await
            .unwrap();

        task.await.unwrap().unwrap();
        let expected = format!(
            "status: 200\ncontent-type: text/plain\n\n{}€\n[truncated at 1 MiB]",
            "a".repeat(MAX_BODY_BYTES - 5)
        );
        assert_eq!(result.len(), expected.len());
        assert!(
            result == expected,
            "truncation must preserve the exact complete characters"
        );
    }

    #[tokio::test]
    async fn u14_body_uses_lossy_decoding_only_for_malformed_bytes() {
        let (url, _, _, task) = u14_body_fixture(
            vec![vec![b'a', 0xff, 0xe2], vec![0x82, 0xac, 0xf0]],
            Duration::ZERO,
            Some(b"0\r\n\r\n"),
        )
        .await;
        let result = loopback_handler()
            .invoke(
                ToolInvocation::for_test("malformed-body"),
                json!({"url": url}),
            )
            .await
            .unwrap();

        task.await.unwrap().unwrap();
        assert_eq!(result, "status: 200\ncontent-type: text/plain\n\na�€�");
    }

    #[rstest]
    #[case::valid_scalar(&[b"\x9f".as_slice(), b"\x98\x80\xff".as_slice()], "\n[truncated at 1 MiB]")]
    #[case::invalid_first_overflow_byte(&[b"a".as_slice()], "�\n[truncated at 1 MiB]")]
    #[case::invalid_later_overflow_byte(&[b"\x9f".as_slice(), b"a".as_slice()], "�\n[truncated at 1 MiB]")]
    #[case::incomplete_at_eof(&[b"\x9f".as_slice()], "�\n[truncated at 1 MiB]")]
    #[case::exact_cap_at_eof(&[], "�")]
    #[tokio::test]
    async fn u14_repair_body_cap_distinguishes_incomplete_and_malformed_scalars(
        #[case] overflow: &[&[u8]],
        #[case] ending: &str,
    ) {
        let mut prefix = vec![b'a'; MAX_BODY_BYTES - 2];
        prefix.extend_from_slice(b"\xff\xf0");
        let mut chunks = vec![prefix];
        chunks.extend(overflow.iter().map(|part| part.to_vec()));
        let (url, _, _, task) = u14_body_fixture(chunks, Duration::ZERO, Some(b"0\r\n\r\n")).await;
        let result = loopback_handler()
            .invoke(ToolInvocation::for_test("utf8-cap"), json!({"url": url}))
            .await
            .unwrap();

        task.await.unwrap().unwrap();
        let expected = format!(
            "status: 200\ncontent-type: text/plain\n\n{}�{ending}",
            "a".repeat(MAX_BODY_BYTES - 2)
        );
        assert_eq!(result.len(), expected.len());
        assert!(result == expected, "unexpected bytes at the response cap");
    }

    #[tokio::test]
    async fn u14_body_framing_error_after_cap_keeps_truncated_prefix() {
        let mut chunk = vec![b'a'; MAX_BODY_BYTES - 1];
        chunk.extend_from_slice(b"\xf0\x9f");
        let (url, _, _, task) = u14_body_fixture(vec![chunk], Duration::ZERO, Some(b"")).await;
        let result = loopback_handler()
            .invoke(
                ToolInvocation::for_test("interrupted-lookahead"),
                json!({"url": url}),
            )
            .await;
        task.await.unwrap().unwrap();

        let result = result.expect("the capped body must survive a lookahead error");
        let expected = format!(
            "status: 200\ncontent-type: text/plain\n\n{}�\n[truncated at 1 MiB]",
            "a".repeat(MAX_BODY_BYTES - 1)
        );
        assert_eq!(result.len(), expected.len());
        assert!(
            result == expected,
            "unexpected bytes in the capped response"
        );
    }

    #[tokio::test]
    async fn u14_body_framing_error_before_cap_fails_the_fetch() {
        let (url, _, _, task) =
            u14_body_fixture(vec![b"partial".to_vec()], Duration::ZERO, Some(b"")).await;
        let result = loopback_handler()
            .invoke(
                ToolInvocation::for_test("interrupted-body"),
                json!({"url": url}),
            )
            .await;
        task.await.unwrap().unwrap();

        let error = result.expect_err("a pre-cap body read must propagate framing errors");
        assert!(matches!(error, ToolError::Invocation { ref name, .. } if name == "WebFetch"));
    }

    #[rstest]
    #[case::after_cap(true)]
    #[case::before_cap(false)]
    #[tokio::test]
    async fn u14_stalled_body_deadline(#[case] crosses_cap: bool) {
        let chunk = if crosses_cap {
            let mut chunk = vec![b'a'; MAX_BODY_BYTES - 1];
            chunk.extend_from_slice(b"\xf0\x9f");
            chunk
        } else {
            b"partial".to_vec()
        };
        let (url, _, write_started, task) =
            u14_body_fixture(vec![chunk], Duration::ZERO, None).await;
        let handler = loopback_handler();
        let mut inv = ToolInvocation::for_test("stalled-body");
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        inv.deadline = Some(deadline);
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            handler.invoke(inv, json!({"url": url})),
        )
        .await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let result = result.expect("fetch must settle while the socket is held open");
        assert!(write_started.await.unwrap() < deadline);
        assert!(std::time::Instant::now() >= deadline);

        if crosses_cap {
            let body = result.expect("the capped body must survive a lookahead timeout");
            let expected = format!(
                "status: 200\ncontent-type: text/plain\n\n{}\u{FFFD}\n[truncated at 1 MiB]",
                "a".repeat(MAX_BODY_BYTES - 1)
            );
            assert!(body == expected, "unexpected bytes in the capped response");
        } else {
            let error = result.expect_err("a pre-cap stall must time out");
            assert_eq!(u14_timeout(error), "request timed out");
        }
    }

    #[rstest]
    #[case::within_limit(5)]
    #[case::over_limit(6)]
    #[tokio::test]
    async fn u14_preserves_the_redirect_hop_limit(#[case] redirects: usize) {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        for hop in 0..redirects {
            Mock::given(path(format!("/page/{hop}")))
                .respond_with(
                    ResponseTemplate::new(302)
                        .insert_header("Location", format!("/page/{}", hop + 1)),
                )
                .mount(&server)
                .await;
        }
        Mock::given(path(format!("/page/{redirects}")))
            .respond_with(ResponseTemplate::new(200).set_body_string("last page"))
            .mount(&server)
            .await;

        let url = format!("http://fixture.test:{}/page/0", server.address().port());
        let result = loopback_handler()
            .invoke(ToolInvocation::for_test("hop-limit"), json!({"url": url}))
            .await;

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 6);
        if redirects == 5 {
            assert!(result.unwrap().ends_with("last page"));
        } else {
            let error = result.unwrap_err();
            assert!(matches!(error, ToolError::Invocation { .. }), "{error:?}");
            assert!(failure_message(error).contains("too many redirects (>5)"));
        }
    }

    // U14 web fetch regression tests end
}
