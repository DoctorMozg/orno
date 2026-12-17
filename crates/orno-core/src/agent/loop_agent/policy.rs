//! Policy gate and parse-error retry for [`LoopAgent`].
//!
//! Effect-based denials are non-terminal: the denial string goes back
//! to the model as a `ToolResult` and the loop continues.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use jsonschema::Validator;
use serde_json::Value;

use crate::error::{AgentError, RecoverableKind, ToolError};
use crate::events::redactor::Keep;
use crate::events::{Event, ToolDenialCode};
use crate::llm::{ImagePart, OrnoChatToolCall};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{BlockReason, Boundary, Decision, Disposition, Payload};
use crate::pipeline::{AgentPolicy, DenialRecovery};
use crate::tool::mcp_handler::{check_json_cap, check_rendered_json};
use crate::tool::net_guard::{DomainRules, DomainVerdict, is_blocked_ip, literal_ip};
use crate::tool::{
    JAILED_BUILTINS, ToolEffect, ToolHandler, ToolInvocation, ToolOutput, WebFetchHandler,
};

use super::{LoopAgent, SUBAGENT_PREFIX};

/// Argument names tools conventionally use for their destination. A
/// value under one of them is gated whatever its scheme, so `file://`
/// is denied rather than ignored.
const URL_KEYS: [&str; 5] = ["url", "endpoint", "uri", "target", "link"];
const TOOL_ERROR_PREFIX: &str = "error: ";

// Per-call MiB bounds after Anthropic's 5 MB of base64 per image on Bedrock (10 MB on the Claude
// API), stricter above 20 images per request; history re-sends images, so requests can exceed them.
/// Largest base64 payload, in bytes, one tool-returned image may carry.
pub(super) const MAX_TOOL_IMAGE_BYTES: usize = 5 * 1024 * 1024;
/// Most images one tool call may return.
pub(super) const MAX_TOOL_IMAGES: usize = 20;
/// Largest sum of base64 bytes over all images one tool call may return.
pub(super) const MAX_TOOL_IMAGES_TOTAL_BYTES: usize = 20 * 1024 * 1024;

/// Every http(s) URL in a tool call's arguments, at any nesting depth,
/// so a tool that hides its destination under an unexpected key or
/// inside an array still goes through the gate. `Url::parse` lowercases
/// the scheme, which makes `HTTP://` count too.
fn extract_network_urls(args: &Value) -> Vec<reqwest::Url> {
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

fn network_url(value: &str, key: Option<&str>) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(value).ok()?;
    (matches!(url.scheme(), "http" | "https") || key.is_some_and(|k| URL_KEYS.contains(&k)))
        .then_some(url)
}

/// One model-issued tool call with everything the policy gate needs.
pub(super) struct ToolCall<'a> {
    pub(super) handler: &'a dyn ToolHandler,
    pub(super) tool_call: &'a OrnoChatToolCall,
    pub(super) policy: &'a AgentPolicy,
    pub(super) middleware: &'a ResolvedMiddleware,
    pub(super) model_cap: usize,
    pub(super) validators: &'a ArgumentValidators,
}

/// Each tool's argument validator, built on its first checked call and kept for the run.
#[derive(Default)]
pub(super) struct ArgumentValidators(Mutex<HashMap<String, Arc<Validator>>>);

impl ArgumentValidators {
    fn for_tool(&self, handler: &dyn ToolHandler) -> Option<Arc<Validator>> {
        let name = handler.name();
        if let Some(validator) = self.cached(name) {
            return Some(validator);
        }
        #[cfg(test)]
        crate::middleware::pipeline::counters::record(|c| c.validator_compiles += 1);
        let validator = Arc::new(jsonschema::validator_for(&handler.schema()).ok()?);
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), Arc::clone(&validator));
        Some(validator)
    }

    fn cached(&self, name: &str) -> Option<Arc<Validator>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }
}

/// One refused call, as the `ToolDenied` event reports it.
pub(super) struct Denial<'a> {
    pub(super) run_id: &'a str,
    pub(super) node_id: &'a str,
    pub(super) declared: &'a str,
    pub(super) reason: &'a str,
    pub(super) code: ToolDenialCode,
    pub(super) terminal: bool,
}

pub(super) struct ToolFeedback {
    pub(super) call: OrnoChatToolCall,
    pub(super) content: String,
    /// Only a handler's own output carries images; loop-written feedback has none.
    pub(super) images: Vec<ImagePart>,
    /// Set when the call was refused and `content` is the denial fed back.
    pub(super) denial: Option<ToolDenialCode>,
}

impl ToolFeedback {
    /// Feedback the loop writes itself, with no images and no policy denial.
    pub(super) fn from_loop(call: OrnoChatToolCall, content: String) -> Self {
        Self {
            call,
            content,
            images: Vec::new(),
            denial: None,
        }
    }
}

fn protected_arguments(handler: &dyn ToolHandler, args: &Value) -> Vec<String> {
    let name = handler.name();
    let fields: &[&str] = match name {
        "Bash" => &["/command", "/cwd"],
        "SetState" => &["/key"],
        "Glob" => &["/path", "/pattern"],
        "Grep" => &["/path", "/glob"],
        name if JAILED_BUILTINS.contains(&name) => &["/path"],
        _ => &[],
    };
    let mut pointers = fields.iter().map(ToString::to_string).collect::<Vec<_>>();
    // Each `cmd.*` argv entry is executable input, like Bash's `command`: never substitute one.
    if name.starts_with("cmd.")
        && let Some(items) = args.get("args").and_then(Value::as_array)
    {
        pointers.extend((0..items.len()).map(|index| format!("/args/{index}")));
    }
    let network = handler.effect().requires_network() && !name.starts_with(SUBAGENT_PREFIX);
    let remote_paths = name.starts_with("mcp.");
    if network || remote_paths {
        collect_targets(args, "", None, (network, remote_paths), &mut pointers);
    }
    pointers
}

fn collect_targets(
    value: &Value,
    pointer: &str,
    key: Option<&str>,
    effects: (bool, bool),
    pointers: &mut Vec<String>,
) {
    let (network, remote_paths) = effects;
    let target_key = key.is_some_and(|key| {
        (network && URL_KEYS.contains(&key))
            || (remote_paths && matches!(key, "path" | "paths" | "cwd" | "directory"))
    });
    if target_key
        || (network
            && value
                .as_str()
                .is_some_and(|text| network_url(text, key).is_some()))
    {
        pointers.push(pointer.to_owned());
        return;
    }
    match value {
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_targets(item, &format!("{pointer}/{index}"), key, effects, pointers);
            }
        },
        Value::Object(entries) => {
            for (key, item) in entries {
                let token = key.replace('~', "~0").replace('/', "~1");
                collect_targets(
                    item,
                    &format!("{pointer}/{token}"),
                    Some(key),
                    effects,
                    pointers,
                );
            }
        },
        _ => {},
    }
}

fn args_schema_error(name: &str, message: &str) -> AgentError {
    AgentError::Tool {
        name: name.to_owned(),
        source: ToolError::InvalidArgs {
            name: name.to_owned(),
            message: message.to_owned(),
        },
    }
}

fn privacy_refusal(reason: BlockReason) -> AgentError {
    AgentError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(reason),
            rules: Vec::new(),
        },
    }
}

/// Why the policy flags forbid `effect`, or `None` when it may run.
fn effect_denial(effect: ToolEffect, policy: &AgentPolicy) -> Option<&'static str> {
    match effect {
        ToolEffect::Mutations | ToolEffect::MutationsAndNetwork if !policy.allow_mutations => {
            Some("allow_mutations=false")
        },
        ToolEffect::Network | ToolEffect::MutationsAndNetwork if !policy.allow_network => {
            Some("allow_network=false")
        },
        ToolEffect::ContextSelf if !policy.allow_context_writes => {
            Some("allow_context_writes=false")
        },
        _ => None,
    }
}

/// Why `tool`'s images cannot reach the model, or `None` when all of them may.
/// The reason names counts and indexes only, never image data.
fn image_refusal(tool: &str, images: &[ImagePart]) -> Option<String> {
    let count = images.len();
    if count > MAX_TOOL_IMAGES {
        tracing::warn!(tool.name = %tool, image.count = count, image.max_count = MAX_TOOL_IMAGES, "tool returned too many images");
        return Some(format!(
            "tool `{tool}` returned {count} images; at most {MAX_TOOL_IMAGES} are allowed per call"
        ));
    }
    let total: usize = images.iter().map(ImagePart::byte_len).sum();
    if total > MAX_TOOL_IMAGES_TOTAL_BYTES {
        tracing::warn!(tool.name = %tool, image.total_bytes = total, image.max_total_bytes = MAX_TOOL_IMAGES_TOTAL_BYTES, "tool returned too many image bytes");
        return Some(format!(
            "tool `{tool}` returned images of {total} bytes in total; \
             at most {MAX_TOOL_IMAGES_TOTAL_BYTES} base64 bytes are allowed per call"
        ));
    }
    images.iter().enumerate().find_map(|(index, image)| {
        if let Err(reason) = image.validate() {
            tracing::warn!(tool.name = %tool, image.index = index, "tool returned an invalid image");
            return Some(format!(
                "tool `{tool}` returned an invalid image at index {index}: {reason}"
            ));
        }
        let len = image.byte_len();
        (len > MAX_TOOL_IMAGE_BYTES).then(|| {
            tracing::warn!(tool.name = %tool, image.index = index, image.bytes = len, image.max_bytes = MAX_TOOL_IMAGE_BYTES, "tool returned an oversized image");
            format!(
                "tool `{tool}` returned an image at index {index} of {len} bytes; \
                 at most {MAX_TOOL_IMAGE_BYTES} base64 bytes are allowed"
            )
        })
    })
}

impl LoopAgent {
    /// One refused image, too many, or too many bytes fails the whole call as a recoverable error,
    /// so a partial image set never reaches the model.
    fn validate_images(
        &self,
        call: &ToolCall<'_>,
        output: ToolOutput,
    ) -> Result<ToolOutput, AgentError> {
        let tool = call.handler.name();
        let Some(message) = image_refusal(tool, &output.images) else {
            return Ok(output);
        };
        let err = ToolError::Recoverable {
            name: tool.to_owned(),
            kind: RecoverableKind::InvalidData,
            message,
        };
        self.recoverable_feedback(call, &err).map(ToolOutput::from)
    }

    fn recoverable_feedback(
        &self,
        call: &ToolCall<'_>,
        err: &ToolError,
    ) -> Result<String, AgentError> {
        let tool = call.handler.name();
        let kind = match err {
            ToolError::Recoverable { kind, .. } => kind.to_string(),
            _ => "not_implemented".to_string(),
        };
        // The message can echo user data, so only the kind is logged.
        tracing::warn!(tool.name = %tool, error.kind = %kind, "tool failed; feeding the error back to the model");
        let mut feedback = match err {
            ToolError::Recoverable { message, .. } => format!("{TOOL_ERROR_PREFIX}{message}"),
            ToolError::NotImplemented { name, feature } => {
                format!("error: tool `{name}` not yet implemented: {feature}")
            },
            other => format!("error: {other}"),
        };
        if call.middleware.pii.is_some()
            && tool.starts_with("mcp.")
            && let ToolError::Recoverable {
                kind: RecoverableKind::ToolReported,
                message,
                ..
            } = err
        {
            // The error prefix can introduce a match that was absent
            // when the MCP handler checked its structured reply.
            let original = feedback.clone();
            self.protect_text(call.middleware, &mut feedback)?;
            if let Some(prefix) = feedback.strip_suffix(message) {
                if prefix != TOOL_ERROR_PREFIX && feedback.len() > call.model_cap {
                    // The body is unchanged, but the rewritten prefix can
                    // obscure a standalone scalar from the full-text scanner.
                    let capped =
                        self.config
                            .redactor
                            .redact_bounded(&feedback, call.model_cap, Keep::Head);
                    check_json_cap(message, capped.strip_prefix(prefix).unwrap_or_default())
                        .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
                    let bounded =
                        self.bound_mcp_feedback(call.middleware, &feedback, call.model_cap)?;
                    check_rendered_json(
                        message,
                        bounded.strip_prefix(prefix).unwrap_or_default(),
                        call.middleware,
                        &self.config.redactor,
                    )
                    .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
                }
            } else {
                check_rendered_json(&original, &feedback, call.middleware, &self.config.redactor)
                    .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
            }
        }
        Ok(feedback)
    }

    /// Record the one `ToolDenied` event a refused call gets.
    pub(super) async fn record_denial(&self, denial: Denial<'_>) {
        self.config
            .sink
            .record(Event::ToolDenied {
                run_id: denial.run_id.to_string(),
                node_id: denial.node_id.to_string(),
                tool_name: denial.declared.to_string(),
                reason: denial.reason.to_owned(),
                reason_code: denial.code,
                terminal: denial.terminal,
            })
            .await;
    }

    /// Emit a non-terminal policy denial using the declared tool name.
    async fn deny(
        &self,
        inv: &ToolInvocation<'_>,
        declared: &str,
        code: ToolDenialCode,
        reason: &str,
    ) -> String {
        self.record_denial(Denial {
            run_id: inv.run_id,
            node_id: inv.node_id,
            declared,
            reason,
            code,
            terminal: false,
        })
        .await;
        format!("denied: tool `{declared}` blocked by {reason}")
    }

    async fn gate_network_urls(
        &self,
        call: &ToolCall<'_>,
        args: &Value,
    ) -> Option<(ToolDenialCode, String)> {
        let name = call.handler.name();
        // A subagent's arguments describe a task. Its own loop gates its effects.
        if !call.handler.effect().requires_network() || name.starts_with(SUBAGENT_PREFIX) {
            return None;
        }
        if call.policy.allowed_domains.is_empty() {
            tracing::warn!(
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
        self.resolved_denial(host, verdict, call).await
    }

    /// Pre-resolve so the denial names the offending address. Open
    /// egress fails closed on DNS errors; an allowlisted host is
    /// trusted by the operator and its lookup failure only warns (the
    /// connect-time guard still filters what is dialed).
    async fn resolved_denial(
        &self,
        host: &str,
        verdict: DomainVerdict,
        call: &ToolCall<'_>,
    ) -> Option<(ToolDenialCode, String)> {
        match self.resolver.resolve(host).await {
            Ok(addrs) => addrs.iter().find(|ip| is_blocked_ip(**ip)).map(|ip| {
                (
                    ToolDenialCode::BlockedAddress,
                    format!("host `{host}` resolved to blocked IP `{ip}`"),
                )
            }),
            Err(e) if verdict == DomainVerdict::Allowlisted => {
                tracing::warn!(
                    net.host = %self.safe_diagnostic(call.middleware, host),
                    error = %self.safe_diagnostic(call.middleware, &e.to_string()),
                    "DNS resolution failed for allowlisted host; allowing request",
                );
                None
            },
            Err(e) => {
                tracing::warn!(
                    net.host = %self.safe_diagnostic(call.middleware, host),
                    error = %self.safe_diagnostic(call.middleware, &e.to_string()),
                    "DNS resolution failed; denying request",
                );
                Some((
                    ToolDenialCode::DnsFailed,
                    format!("DNS resolution failed for host `{host}`: {e}"),
                ))
            },
        }
    }

    pub(super) fn protect_denied_arguments(
        &self,
        middleware: &ResolvedMiddleware,
        args: &mut Value,
    ) {
        if self
            .apply_privacy(middleware, Payload::Json(args), Boundary::Content)
            .is_err()
        {
            *args = Value::Object(serde_json::Map::new());
        }
        self.config.redactor.redact_json(args);
    }

    fn prepare_arguments(&self, call: &ToolCall<'_>, args: &mut Value) -> Result<(), AgentError> {
        let name = call.handler.name();
        let mcp = name.starts_with("mcp.");
        let pii = call.middleware.pii.is_some();
        // Legacy Bash needs the original executable text and cwd. Its
        // recorded arguments and diagnostics still use the credential redactor.
        if !pii && name == "Bash" {
            return Ok(());
        }

        let secret_candidate = (!pii && !self.config.redactor.is_noop())
            .then(|| {
                let mut candidate = args.clone();
                self.config.redactor.redact_json(&mut candidate);
                candidate
            })
            .filter(|candidate| candidate != args);
        if !pii && secret_candidate.is_none() {
            return Ok(());
        }

        // The handler's full declaration is authoritative even if tool selection
        // omitted it from the provider request.
        let wire_name = &call.tool_call.fn_name;
        let validator = call
            .validators
            .for_tool(call.handler)
            .ok_or_else(|| args_schema_error(wire_name, "tool has an invalid argument schema"))?;
        let protected = protected_arguments(call.handler, args);
        let is_valid = |value: &Value| validator.is_valid(value);
        if pii {
            let pointers = protected.iter().map(String::as_str).collect::<Vec<_>>();
            self.apply_privacy(
                call.middleware,
                Payload::Json(args),
                Boundary::Structured {
                    protected: &pointers,
                    is_valid: &is_valid,
                },
            )?;
        } else if let Some(candidate) = secret_candidate {
            if protected
                .iter()
                .any(|path| args.pointer(path) != candidate.pointer(path))
            {
                return Err(privacy_refusal(BlockReason::Identity));
            }
            if !is_valid(&candidate) {
                return Err(privacy_refusal(BlockReason::Schema));
            }
            *args = candidate;
        }
        let original = &call.tool_call.fn_arguments;
        if args != original
            && protected_arguments(call.handler, args)
                .iter()
                .any(|path| args.pointer(path) != original.pointer(path))
        {
            return Err(privacy_refusal(BlockReason::Identity));
        }

        if mcp && !is_valid(args) {
            return Err(args_schema_error(
                wire_name,
                "arguments do not match the tool schema",
            ));
        }
        Ok(())
    }

    /// The tool's output, or the denial text with its code when the policy gate refused the call.
    async fn check_policy_and_invoke(
        &self,
        call: &ToolCall<'_>,
        inv: ToolInvocation<'_>,
        args: &mut Value,
    ) -> Result<(ToolOutput, Option<ToolDenialCode>), AgentError> {
        let name = call.handler.name();
        if let Some(reason) = effect_denial(call.handler.effect(), call.policy) {
            self.protect_denied_arguments(call.middleware, args);
            let code = ToolDenialCode::EffectDisallowed;
            let denied = self.deny(&inv, name, code, reason).await;
            return Ok((denied.into(), Some(code)));
        }
        if name == "WebFetch"
            && let Some(url) = args.get("url").and_then(Value::as_str)
        {
            WebFetchHandler::check_target_privacy(url, &inv)
                .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
        }
        self.prepare_arguments(call, args)?;

        if let Some((code, reason)) = self.gate_network_urls(call, args).await {
            let safe = self.safe_diagnostic(call.middleware, &reason);
            let reason = if safe.is_empty() {
                "network policy"
            } else {
                &safe
            };
            return Ok((self.deny(&inv, name, code, reason).await.into(), Some(code)));
        }

        let ids = (inv.run_id, inv.node_id);
        let output = match call
            .handler
            .invoke_output(inv, args.clone(), call.model_cap)
            .await
        {
            Ok(output) => self.validate_images(call, output),
            Err(ToolError::PrivacyBlocked { decision }) => {
                Err(AgentError::PrivacyBlocked { decision })
            },
            Err(err) if err.is_recoverable() => {
                self.recoverable_feedback(call, &err).map(ToolOutput::from)
            },
            Err(ToolError::Denied { code, reason }) => {
                let denied = self.handler_denial(call, ids, code, &reason).await?;
                return Ok((denied.into(), Some(code)));
            },
            Err(source) => Err(AgentError::Tool {
                name: call.tool_call.fn_name.clone(),
                source,
            }),
        };
        output.map(|output| (output, None))
    }

    /// A denial the handler raised. It ends the call unless `on_tool_denied`
    /// is `feedback` and the model can fix it by changing its request.
    async fn handler_denial(
        &self,
        call: &ToolCall<'_>,
        (run_id, node_id): (&str, &str),
        code: ToolDenialCode,
        reason: &str,
    ) -> Result<String, AgentError> {
        let name = call.handler.name();
        let reason = self.safe_diagnostic(call.middleware, reason);
        let fed_back =
            call.policy.on_tool_denied == DenialRecovery::Feedback && code.model_can_fix();
        self.record_denial(Denial {
            run_id,
            node_id,
            declared: name,
            reason: &reason,
            code,
            terminal: !fed_back,
        })
        .await;
        if fed_back {
            return Ok(format!("denied: tool `{name}` blocked by {reason}"));
        }
        Err(AgentError::Tool {
            name: name.to_owned(),
            source: ToolError::Denied { code, reason },
        })
    }

    /// Invalid argument sets are fed back as paired results until
    /// `max_parse_retries` is spent; the next one terminates.
    pub(super) async fn invoke_with_parse_retry(
        &self,
        call: &ToolCall<'_>,
        inv: ToolInvocation<'_>,
        parse_retries_used: &mut u8,
    ) -> Result<ToolFeedback, AgentError> {
        let mut recorded = call.tool_call.clone();
        let args = &mut recorded.fn_arguments;
        let (output, denial) = match self.check_policy_and_invoke(call, inv, args).await {
            Ok(checked) => checked,
            Err(AgentError::Tool {
                name,
                source: ToolError::InvalidArgs { message, .. },
            }) => {
                let safe = self.safe_diagnostic(call.middleware, &message);
                let error = if safe.is_empty() {
                    "invalid arguments".to_owned()
                } else {
                    safe
                };
                if *parse_retries_used >= call.policy.max_parse_retries {
                    return Err(AgentError::ParseFailed { tool: name, error });
                }
                *parse_retries_used += 1;
                self.protect_denied_arguments(call.middleware, args);
                (
                    ToolOutput::from(format!("tool args invalid: {error}")),
                    None,
                )
            },
            Err(e) => return Err(e),
        };
        self.config.redactor.redact_json(args);
        Ok(ToolFeedback {
            call: recorded,
            content: output.text,
            images: output.images,
            denial,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::extract_network_urls;
    use rstest::rstest;
    use serde_json::{Value, json};

    fn found(args: &Value) -> Vec<String> {
        extract_network_urls(args)
            .iter()
            .map(|u| u.as_str().to_string())
            .collect()
    }

    #[rstest]
    #[case::conventional_key(json!({ "endpoint": "https://api.example.com/data" }), &["https://api.example.com/data"])]
    #[case::unconventional_key(json!({ "my_url": "https://api.example.com/data" }), &["https://api.example.com/data"])]
    #[case::uppercase_scheme(json!({ "x": "HTTP://Example.com/a" }), &["http://example.com/a"])]
    #[case::nested_object(json!({ "req": { "opts": { "dest": "http://169.254.169.254/" } } }), &["http://169.254.169.254/"])]
    #[case::inside_array(json!({ "hosts": ["http://a.test/", "plain", "https://b.test/"] }), &["http://a.test/", "https://b.test/"])]
    #[case::non_http_under_url_key(json!({ "url": "file:///etc/passwd" }), &["file:///etc/passwd"])]
    #[case::non_http_under_other_key(json!({ "note": "file:///etc/passwd" }), &[])]
    #[case::no_urls(json!({ "name": "foo", "count": 42, "flag": true }), &[])]
    #[case::primitive_args(json!("just a string"), &[])]
    fn urls_are_found_at_any_depth(#[case] args: Value, #[case] expected: &[&str]) {
        assert_eq!(found(&args), expected);
    }
}
