//! Endpoint, MCP server, and callback tool validation.

use std::collections::BTreeMap;
use std::net::IpAddr;

use crate::error::PipelineError;
use crate::pipeline::schema::{McpAuthConfig, McpDefaults, McpServerConfig};
use crate::pipeline::secret::SecretString;
use crate::pipeline::spec::CallbackToolSpec;
use crate::tool::net_guard::{is_blocked_ip, literal_ip};

/// Stdio needs a non-empty argv; HTTP needs an http(s) url that is
/// loopback when plain `http`, not a blocked literal IP over https, and
/// at most one source of `Authorization`.
fn mcp_server_error(name: &str, server: &McpServerConfig) -> Option<String> {
    let prefix = format!("mcp_servers.`{name}`");
    match server {
        McpServerConfig::Stdio(stdio) => {
            if stdio.call_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `call_timeout_secs` must be greater than zero"
                ));
            }
            if stdio.startup_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `startup_timeout_secs` must be greater than zero"
                ));
            }
            stdio
                .command
                .is_empty()
                .then(|| format!("{prefix}: stdio transport requires a non-empty `command:` argv"))
        },
        McpServerConfig::Http(http) => {
            if http.call_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `call_timeout_secs` must be greater than zero"
                ));
            }
            if http.startup_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `startup_timeout_secs` must be greater than zero"
                ));
            }
            let auth_set = !matches!(http.auth, None | Some(McpAuthConfig::None));
            if auth_set
                && http
                    .headers
                    .keys()
                    .any(|k| k.eq_ignore_ascii_case("authorization"))
            {
                return Some(format!(
                    "{prefix}: set either `auth` or an `Authorization` header, not both"
                ));
            }
            if let Some(msg) = http.auth.as_ref().and_then(oauth_error) {
                return Some(format!("{prefix}: {msg}"));
            }
            http_url_error(&http.url).map(|msg| format!("{prefix}: {msg}"))
        },
    }
}

/// Shape checks for the `oauth_*` kinds. Key and secret text is not
/// inspected here: it may still be a handle, and messages must not echo it.
fn oauth_error(auth: &McpAuthConfig) -> Option<String> {
    let (client_id, scopes, resource, audience) = match auth {
        McpAuthConfig::OauthClientSecret {
            client_id,
            scopes,
            resource,
            ..
        } => (client_id, scopes, resource, None),
        McpAuthConfig::OauthPrivateKeyJwt {
            client_id,
            scopes,
            resource,
            audience,
            ..
        } => (client_id, scopes, resource, audience.as_ref()),
        _ => return None,
    };
    if client_id.is_empty() {
        return Some("`auth.client_id` must not be empty".to_string());
    }
    if scopes
        .iter()
        .any(|s| s.is_empty() || s.chars().any(char::is_whitespace))
    {
        return Some(
            "`auth.scopes` entries must be non-empty and contain no whitespace".to_string(),
        );
    }
    if let Some(resource) = resource
        && !reqwest::Url::parse(resource).is_ok_and(|u| u.fragment().is_none())
    {
        return Some("`auth.resource` must be an absolute url without a fragment".to_string());
    }
    audience
        .filter(|a| a.is_empty())
        .map(|_| "`auth.audience` must not be empty".to_string())
}

fn http_url_error(url: &str) -> Option<String> {
    let parsed = match reqwest::Url::parse(url) {
        Ok(parsed) => parsed,
        Err(e) => return Some(format!("invalid url: {e}")),
    };
    let scheme = parsed.scheme();
    if scheme != "https" && scheme != "http" {
        return Some(format!(
            "url scheme `{scheme}` not permitted; use https or http://localhost"
        ));
    }
    // A url is printed by `orno plan` and echoed by transport errors, and its
    // userinfo is not a secret handle, so redaction cannot reach it.
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Some(
            "url must not carry credentials (`user:pass@`); use `auth` or `headers` with `secret()`"
                .to_string(),
        );
    }
    let host = parsed.host_str().unwrap_or("");
    let host_ip = literal_ip(&parsed);
    // Plain http is only safe over loopback, so credentials in
    // `Authorization` headers never travel in clear.
    if scheme == "http" {
        let is_loopback = match host_ip {
            Some(IpAddr::V4(v4)) => v4.is_loopback(),
            Some(IpAddr::V6(v6)) => v6.is_loopback(),
            None => host == "localhost" || host == "localhost.",
        };
        return (!is_loopback).then(|| {
            "`http://` is only allowed for loopback hosts; use `https://` for remote servers"
                .to_string()
        });
    }
    // Loopback is in the blocked set too, but over https a literal loopback
    // IP is just as wrong a target as the other private ranges.
    host_ip.filter(|&ip| is_blocked_ip(ip)).map(|ip| {
        format!(
            "url host `{ip}` is in a blocked range \
             (loopback / private / link-local / CGNAT / documentation / metadata)"
        )
    })
}

/// Check an agent's endpoint override: the url rule is the one MCP http
/// servers use, and every header must be a valid HTTP header. Messages never
/// quote the url or a header value, because either can carry a secret. A
/// header that is still a secret reference has no text to check yet.
///
/// Errors: `PipelineError::Validation` naming the agent and the problem.
pub fn check_endpoint(
    agent: &str,
    base_url: Option<&str>,
    headers: &BTreeMap<String, SecretString>,
) -> Result<(), PipelineError> {
    let mut errors = Vec::new();
    endpoint_errors(agent, base_url, headers, &mut errors);
    match errors.len() {
        0 => Ok(()),
        _ => Err(PipelineError::Validation(errors.join("; "))),
    }
}

pub(super) fn endpoint_errors(
    agent: &str,
    base_url: Option<&str>,
    headers: &BTreeMap<String, SecretString>,
    errors: &mut Vec<String>,
) {
    if let Some(msg) = base_url.and_then(http_url_error) {
        errors.push(format!("agent `{agent}`: base_url: {msg}"));
    }
    for (name, value) in headers {
        if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_err() {
            errors.push(format!(
                "agent `{agent}`: `{name}` is not a valid header name"
            ));
        }
        if let Some(text) = value.literal()
            && reqwest::header::HeaderValue::from_str(text).is_err()
        {
            errors.push(format!(
                "agent `{agent}`: header `{name}` has a value that is not valid in an HTTP header"
            ));
        }
    }
}

pub(super) fn validate_mcp_servers(
    mcp_servers: &BTreeMap<String, McpServerConfig>,
    errors: &mut Vec<String>,
) {
    for (name, server) in mcp_servers {
        errors.extend(mcp_server_error(name, server));
    }

    // `mcp.<server>.<tool>` names are flattened with underscores on the
    // wire, so `foo` and `foo_bar` could not be routed back to one server.
    let names: Vec<&str> = mcp_servers.keys().map(String::as_str).collect();
    for (i, a) in names.iter().enumerate() {
        for b in &names[i + 1..] {
            if a.starts_with(&format!("{b}_")) || b.starts_with(&format!("{a}_")) {
                errors.push(format!(
                    "MCP server names `{a}` and `{b}` share an underscore-prefix relationship \
                     that produces ambiguous wire-form tool names at replay time. \
                     Rename one server."
                ));
            }
        }
    }
}

pub(super) fn validate_mcp_defaults(defaults: &McpDefaults, errors: &mut Vec<String>) {
    if defaults.call_timeout_secs == Some(0) {
        errors.push("mcp_defaults: `call_timeout_secs` must be greater than zero".to_string());
    }
}

/// Callback tool names reach the SDK host and the provider's wire name `callback_<name>`,
/// so they keep to the characters every provider accepts.
pub(super) fn validate_callback_tools(
    tools: &BTreeMap<String, CallbackToolSpec>,
    errors: &mut Vec<String>,
) {
    for (name, tool) in tools {
        if name.is_empty() {
            errors.push("callback_tools: a callback tool name must not be empty".to_string());
        } else if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            errors.push(format!(
                "callback_tools: `{name}` is not a valid callback tool name; \
                 use only ASCII letters, digits, `_` and `-`"
            ));
        }
        let at = format!("callback_tools.{name}");
        if tool.description.trim().is_empty() {
            errors.push(format!("{at}.description must not be empty"));
        }
        if !tool.input_schema.is_object() {
            errors.push(format!("{at}.input_schema must be a JSON Schema object"));
        } else if let Err(problem) = jsonschema::validator_for(&tool.input_schema) {
            errors.push(format!("{at}.input_schema does not compile: {problem}"));
        }
        if tool.timeout_secs == Some(0) {
            errors.push(format!("{at}.timeout_secs must be greater than zero"));
        }
    }
}
