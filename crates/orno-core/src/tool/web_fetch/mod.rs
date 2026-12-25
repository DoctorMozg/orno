//! `WebFetch` tool — HTTP GET a URL. Requires `allow_network`.
//! `LoopAgent` gates the first URL; this handler gates every redirect hop.

mod privacy;
mod response;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::instrument;

use super::net_guard::{GuardedDns, SystemResolver};
use super::{ToolEffect, ToolHandler, ToolInvocation, request_timed_out};
use crate::error::{RecoverableKind, ToolError};
use crate::middleware::privacy::Decision;

use response::{read_response, redirect_target, request_failure};

/// Cap on the number of redirects this client will follow. Lower than
/// reqwest's default of 10 so a redirect-amplification chain does not
/// burn the per-request timeout before the gate's IP block-list has a
/// chance to interrupt it.
const MAX_REDIRECTS: usize = 5;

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

fn diagnostic_host(url: &reqwest::Url) -> &str {
    let host = url.host_str().unwrap_or_default();
    &host[..host.floor_char_boundary(253)]
}

#[cfg(test)]
mod tests;
