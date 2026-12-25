//! Network URL extraction and domain/DNS gating for tool arguments.

use serde_json::Value;

use crate::error::ToolError;
use crate::events::ToolDenialCode;
use crate::tool::net_guard::{first_blocked_ip, is_blocked_ip, literal_ip};
use crate::tool::{DomainRules, DomainVerdict, ToolInvocation, request_timed_out};

use super::super::LoopAgent;
use super::ToolCall;

macro_rules! policy_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::policy", tracing::Level::WARN, $($tt)*)
    };
}

/// Argument names tools conventionally use for their destination. A
/// value under one of them is gated whatever its scheme, so `file://`
/// is denied rather than ignored.
pub(super) const URL_KEYS: [&str; 5] = ["url", "endpoint", "uri", "target", "link"];

/// Every http(s) URL in a tool call's arguments, at any nesting depth,
/// so a tool that hides its destination under an unexpected key or
/// inside an array still goes through the gate. `Url::parse` lowercases
/// the scheme, which makes `HTTP://` count too.
pub(super) fn extract_network_urls(args: &Value) -> Vec<reqwest::Url> {
    let mut urls = Vec::new();
    collect_urls(args, None, &mut urls);
    urls
}

fn collect_urls(value: &Value, key: Option<&str>, out: &mut Vec<reqwest::Url>) {
    match value {
        Value::String(s) => {
            if let Some(url) = network_url(s, key) {
                out.push(url);
            }
        },
        Value::Array(items) => items.iter().for_each(|v| collect_urls(v, key, out)),
        Value::Object(map) => map.iter().for_each(|(k, v)| collect_urls(v, Some(k), out)),
        _ => {},
    }
}

pub(super) fn network_url(value: &str, key: Option<&str>) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(value).ok()?;
    (matches!(url.scheme(), "http" | "https") || key.is_some_and(|k| URL_KEYS.contains(&k)))
        .then_some(url)
}

impl LoopAgent {
    pub(super) async fn gate_network_urls(
        &self,
        call: &ToolCall<'_>,
        inv: &mut ToolInvocation<'_>,
        args: &Value,
    ) -> Result<Option<(ToolDenialCode, String)>, ToolError> {
        let name = call.handler.name();
        let network_check = async {
            if !call.handler.gate_network_arguments() {
                return None;
            }
            if call.policy.allowed_domains.is_empty() {
                policy_warn!(
                    tool.name = %name,
                    "allow_network=true but allowed_domains is empty; every non-blocked domain is reachable",
                );
            }
            for url in extract_network_urls(args) {
                if let Some(denial) = self.url_denial(&url, call).await {
                    return Some(denial);
                }
            }
            None
        };
        let deadline = call
            .handler
            .request_timeout(args)
            .and_then(|timeout| inv.cap_deadline(timeout));
        if let Some(deadline) = deadline {
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(deadline.into()) => Err(request_timed_out(name)),
                denial = network_check => Ok(denial),
            }
        } else {
            Ok(network_check.await)
        }
    }

    /// Why `url` must not be requested under `policy`, or `None` when it
    /// may proceed.
    async fn url_denial(
        &self,
        url: &reqwest::Url,
        call: &ToolCall<'_>,
    ) -> Option<(ToolDenialCode, String)> {
        let policy = call.policy;
        let scheme = url.scheme();
        if scheme != "http" && scheme != "https" {
            return Some((
                ToolDenialCode::SchemeNotPermitted,
                format!("scheme `{scheme}` not permitted; only http and https are allowed"),
            ));
        }
        let host = url.host_str()?;
        // Literal IPs are rejected before the domain lists so a blocked
        // address never costs a DNS round-trip.
        let literal = literal_ip(url);
        if let Some(ip) = literal
            && is_blocked_ip(ip)
        {
            return Some((
                ToolDenialCode::BlockedAddress,
                format!("IP `{ip}` is not a routable public address"),
            ));
        }
        let verdict = DomainRules {
            allowed: &policy.allowed_domains,
            blocked: &policy.blocked_domains,
        }
        .check(host);
        match verdict {
            DomainVerdict::Blocked => {
                return Some((
                    ToolDenialCode::DomainBlocked,
                    format!("blocked_domains contains `{host}`"),
                ));
            },
            DomainVerdict::NotAllowed => {
                return Some((
                    ToolDenialCode::DomainNotAllowed,
                    format!("allowed_domains does not contain `{host}`"),
                ));
            },
            _ => {},
        }
        if literal.is_some() {
            return None;
        }
        self.resolved_denial(host, verdict).await
    }

    /// Pre-resolve so the denial names the offending address. Open
    /// egress fails closed on DNS errors; an allowlisted host is
    /// trusted by the operator and its lookup failure only warns (the
    /// connect-time guard still filters what is dialed).
    async fn resolved_denial(
        &self,
        host: &str,
        verdict: DomainVerdict,
    ) -> Option<(ToolDenialCode, String)> {
        match self.resolver.resolve(host).await {
            Ok(addrs) => first_blocked_ip(&addrs, is_blocked_ip).map(|ip| {
                (
                    ToolDenialCode::BlockedAddress,
                    format!("host `{host}` resolved to blocked IP `{ip}`"),
                )
            }),
            Err(_) if verdict == DomainVerdict::Allowlisted => {
                policy_warn!(
                    net.outcome = "allowlisted_dns_failed",
                    "DNS resolution failed for allowlisted host; allowing request",
                );
                None
            },
            Err(e) => {
                policy_warn!(
                    net.outcome = "dns_failed",
                    "DNS resolution failed; denying request",
                );
                Some((
                    ToolDenialCode::DnsFailed,
                    format!("DNS resolution failed for host `{host}`: {e}"),
                ))
            },
        }
    }
}
