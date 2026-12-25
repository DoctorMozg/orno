//! URL policy checks and wire/decoded target privacy evaluation for `WebFetch`.

use crate::error::ToolError;
use crate::events::ToolDenialCode;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};

use super::super::ToolInvocation;
use super::super::net_guard::{DomainRules, DomainVerdict, is_blocked_ip, literal_ip};
use super::WebFetchHandler;

impl WebFetchHandler {
    /// Reject a URL the handler must not request, whether it is the
    /// initial one or a redirect target.
    pub(super) fn check_url(url: &reqwest::Url, domains: DomainRules<'_>) -> Result<(), ToolError> {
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
                    tracing::event!(
                        target: "orno_core::tool::web_fetch",
                        tracing::Level::WARN,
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
