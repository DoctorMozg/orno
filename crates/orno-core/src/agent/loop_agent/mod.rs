//! `LoopAgent`, the iteration-loop implementation of [`crate::agent::Agent`].
//!
//! It enforces the five strictness dimensions in one loop. Effect and
//! tool-error denials feed back to the model as tool-result strings; a
//! transport failure emits a typed `LlmRequestFailed` next to the
//! dangling `LlmRequestStarted`.
//!
//! Entries named `subagent.<child>` in `allowed_tools` map to
//! [`crate::tool::SubagentHandler`]s holding a `Weak<LoopAgent>`. Depth is
//! gated here, before any child loop starts. Dotted declared names become
//! `subagent_<child>` on the wire because some providers reject dots in
//! `function.name`, and are mapped back when routing a tool call.
//!
//! `mod.rs` owns the struct and tests, `policy.rs` the effect gate and
//! parse retry, `run.rs` the loop, `turns.rs` the seeded history and transcript,
//! `hooks.rs` the embedder hooks.

mod compaction;
mod history;
mod hooks;
pub(crate) mod policy;
mod run;
mod turns;

pub use hooks::{AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopHooks, NoopHooks};

use std::borrow::Cow;
use std::sync::Arc;

use reqwest::header::HeaderValue;
use serde_json::{Value, json};

use crate::error::{AgentError, LlmError};
use crate::events::redactor::Keep;
use crate::events::{EventSink, Redactor};
use crate::llm::{
    ImagePart, LlmRequest, LlmTransport, OrnoChatMessage, RawBlock, is_credential_header,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};
use crate::tool::ToolHandler;
use crate::tool::net_guard::{HostResolver, SystemResolver};

/// Default cap on the body excerpt captured into `LlmFailure::ApiError`
/// when the agent was constructed without a caller-supplied bound.
/// Mirrors `RunnerConfig::default().max_output_bytes` so an embedder
/// that builds the agent in isolation gets the same truncation policy
/// the CLI threads through.
const DEFAULT_BODY_EXCERPT_BYTES: usize = 2048;

/// declared subagent prefix. A tool name in `allowed_tools` that
/// starts with this string is routed through the recursion-depth gate
/// before dispatch. Kept as a constant so a typo in one place does
/// not silently bypass the gate.
const SUBAGENT_PREFIX: &str = "subagent.";

/// Configuration bundle for [`LoopAgent`]. Keeps the constructor below
/// the four-parameter threshold per the project's config-struct
/// convention (CLAUDE.md). Fields are `pub` so embedders can construct
/// the struct with standard field-init syntax.
pub struct LoopAgentConfig {
    pub transport: Arc<dyn LlmTransport>,
    pub sink: Arc<dyn EventSink>,
    /// Redacts secret values out of prompt, response, and tool
    /// excerpts before they reach the wire.
    pub redactor: Arc<Redactor>,
    /// Cap for body excerpts captured into `LlmFailure::ApiError` and
    /// the `prompt_excerpt` / `system_excerpt` / `content_excerpt` /
    /// tool-call excerpt fields. Shared with the runner's
    /// `max_output_bytes` so every truncated field looks alike to log
    /// readers.
    pub body_excerpt_max_bytes: usize,
    /// Handlers for tools the agent is allowed to invoke. An empty
    /// vector means the agent can only converse — it will receive no
    /// tool definitions and any tool-call turn from the model will
    /// route through [`crate::error::AgentError::UnknownToolCalled`] since every
    /// name validates against this set.
    pub tools: Vec<Arc<dyn ToolHandler>>,
}

pub struct LoopAgent {
    config: LoopAgentConfig,
    resolver: Arc<dyn HostResolver>,
    hooks: Arc<dyn LoopHooks>,
}

impl LoopAgent {
    #[must_use]
    pub fn new(config: LoopAgentConfig) -> Self {
        Self {
            config,
            resolver: Arc::new(SystemResolver),
            hooks: Arc::new(NoopHooks),
        }
    }

    /// Attach embedder hooks; subagent loops driven by this agent share them.
    #[must_use]
    pub fn with_hooks(mut self, hooks: Arc<dyn LoopHooks>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Swap the DNS used by the network policy gate for a fake.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_resolver(mut self, resolver: Arc<dyn HostResolver>) -> Self {
        self.resolver = resolver;
        self
    }

    /// Convenience constructor for embedders and tests that do not
    /// thread an `RunnerConfig` or a live secret map through. Picks
    /// the same default the runner ships with for the body cap and a
    /// no-op redactor; the wire format stays consistent across
    /// construction sites, and a test without secrets pays no
    /// redaction cost (`Redactor::is_noop() == true`).
    #[must_use]
    pub fn with_defaults(transport: Arc<dyn LlmTransport>, sink: Arc<dyn EventSink>) -> Self {
        Self::new(LoopAgentConfig {
            transport,
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: DEFAULT_BODY_EXCERPT_BYTES,
            tools: Vec::new(),
        })
    }

    /// Redact + head-truncate a user-visible string for emission into
    /// an excerpt field on an event envelope. Head truncation because
    /// prompts lead with the instruction and responses lead with the
    /// answer.
    fn excerpt_for_wire(&self, s: &str) -> String {
        self.config
            .redactor
            .redact_bounded(s, self.config.body_excerpt_max_bytes, Keep::Head)
    }

    pub(super) fn apply_privacy(
        &self,
        middleware: &ResolvedMiddleware,
        payload: Payload<'_>,
        boundary: Boundary<'_>,
    ) -> Result<Decision, AgentError> {
        let decision = privacy::apply(payload, boundary, middleware, Some(&self.config.redactor));
        Self::check_privacy_decision(decision)
    }

    fn check_privacy_decision(decision: Decision) -> Result<Decision, AgentError> {
        match decision.disposition {
            Disposition::Blocked(reason) => {
                tracing::warn!(
                    privacy.reason = ?reason,
                    privacy.rules = ?decision.rules,
                    "privacy policy blocked payload",
                );
                Err(AgentError::PrivacyBlocked { decision })
            },
            Disposition::Redacted => {
                tracing::debug!(privacy.rules = ?decision.rules, "privacy policy redacted payload");
                Ok(decision)
            },
            Disposition::Unchanged => Ok(decision),
        }
    }

    pub(super) fn protect_text(
        &self,
        middleware: &ResolvedMiddleware,
        text: &mut String,
    ) -> Result<(), AgentError> {
        self.apply_privacy(middleware, Payload::Text(text), Boundary::Content)?;
        Ok(())
    }

    /// Protect the full diagnostic so consumers can safely bound its excerpt.
    pub(super) fn safe_diagnostic(&self, middleware: &ResolvedMiddleware, text: &str) -> String {
        let mut safe = text.to_owned();
        if self.protect_text(middleware, &mut safe).is_ok() {
            self.config.redactor.redact(&safe).into_owned()
        } else {
            String::new()
        }
    }

    /// Protect the request copy, keeping transport credentials and local history intact.
    pub(super) fn protect_provider_request(
        &self,
        middleware: &ResolvedMiddleware,
        request: &mut LlmRequest,
    ) -> Result<(), AgentError> {
        if middleware.pii.is_none() {
            return Ok(());
        }
        self.protect_request_string(middleware, &mut request.provider, Boundary::Identity)?;
        self.protect_request_string(middleware, &mut request.model, Boundary::Identity)?;
        self.protect_provider_headers(middleware, request)?;
        self.protect_request_string(middleware, &mut request.prompt, Boundary::Content)?;
        if let Some(system) = &mut request.system {
            self.protect_request_string(middleware, system, Boundary::Content)?;
        }
        for message in Arc::make_mut(&mut request.messages) {
            self.protect_request_message(middleware, message)?;
        }
        for tool in Arc::make_mut(&mut request.tools) {
            for text in [&mut tool.name, &mut tool.description] {
                self.apply_privacy(middleware, Payload::Text(text), Boundary::Identity)?;
            }
            self.apply_privacy(
                middleware,
                Payload::Json(&mut tool.schema),
                Boundary::Identity,
            )?;
        }
        Ok(())
    }

    fn protect_provider_headers(
        &self,
        middleware: &ResolvedMiddleware,
        request: &mut LlmRequest,
    ) -> Result<(), AgentError> {
        let Some(endpoint) = &mut request.endpoint else {
            return Ok(());
        };
        let header_policy = canonical_header_policy(middleware);
        let mut rewritten = Vec::new();
        for (name, value) in &endpoint.headers {
            // Credential bytes must reach the provider verbatim; redaction covers them instead.
            if is_credential_header(name) {
                continue;
            }
            if let Some(value) = self.protect_provider_header(&header_policy, name, value)? {
                rewritten.push((name.clone(), value));
            }
        }
        if !rewritten.is_empty() {
            Arc::make_mut(endpoint).headers.extend(rewritten);
        }
        Ok(())
    }

    fn protect_provider_header(
        &self,
        middleware: &ResolvedMiddleware,
        name: &str,
        value: &str,
    ) -> Result<Option<String>, AgentError> {
        let wire_name = name.to_ascii_lowercase();
        self.apply_privacy(
            middleware,
            Payload::Text(&mut wire_name.clone()),
            Boundary::Identity,
        )?;
        if wire_name != name {
            self.apply_privacy(
                middleware,
                Payload::Text(&mut name.to_owned()),
                Boundary::Identity,
            )?;
        }
        // Apply field pointers to canonical names without merging multiple
        // declarations of the same header or changing their wire ordering.
        let mut projection = json!({"headers": { (wire_name.as_str()): value }});
        let is_valid = |candidate: &Value| {
            candidate["headers"][&wire_name]
                .as_str()
                .is_some_and(|value| HeaderValue::from_str(value).is_ok())
        };
        let boundary = if wire_name == "host" {
            Boundary::Identity
        } else {
            Boundary::Structured {
                protected: &[],
                is_valid: &is_valid,
            }
        };
        // The diagnostic redactor registers all declared header literals.
        // Only configured middleware rules rewrite wire header values.
        let decision = Self::check_privacy_decision(privacy::apply(
            Payload::Json(&mut projection),
            boundary,
            middleware,
            None,
        ))?;
        let candidate = projection["headers"][&wire_name].as_str();
        Ok(candidate
            .filter(|_| decision.disposition == Disposition::Redacted)
            .map(str::to_owned))
    }

    fn protect_request_string(
        &self,
        middleware: &ResolvedMiddleware,
        text: &mut Arc<str>,
        boundary: Boundary<'_>,
    ) -> Result<(), AgentError> {
        let mut candidate = text.to_string();
        let decision = self.apply_privacy(middleware, Payload::Text(&mut candidate), boundary)?;
        if decision.disposition == Disposition::Redacted {
            *text = Arc::from(candidate);
        }
        Ok(())
    }

    fn protect_request_message(
        &self,
        middleware: &ResolvedMiddleware,
        message: &mut OrnoChatMessage,
    ) -> Result<(), AgentError> {
        match message {
            OrnoChatMessage::User { content, images } => {
                Self::refuse_images(images)?;
                self.protect_text(middleware, content)?;
            },
            // Reasoning goes back verbatim: the provider wrote it and may have signed it.
            OrnoChatMessage::Assistant { content, raw, .. } => {
                self.protect_text(middleware, content)?;
                self.protect_raw_blocks(middleware, raw)?;
            },
            OrnoChatMessage::ToolResult {
                call_id,
                content,
                images,
            } => {
                Self::refuse_images(images)?;
                self.apply_privacy(middleware, Payload::Text(call_id), Boundary::Identity)?;
                self.protect_text(middleware, content)?;
            },
            OrnoChatMessage::ToolCalls {
                calls,
                content,
                raw,
                ..
            } => {
                self.protect_text(middleware, content)?;
                self.protect_raw_blocks(middleware, raw)?;
                for call in calls {
                    for text in [&mut call.call_id, &mut call.fn_name] {
                        self.apply_privacy(middleware, Payload::Text(text), Boundary::Identity)?;
                    }
                    self.apply_privacy(
                        middleware,
                        Payload::Json(&mut call.fn_arguments),
                        Boundary::Content,
                    )?;
                }
            },
        }
        Ok(())
    }

    /// Images cannot be scanned for PII, so a request carrying any is blocked
    /// as a payload type the policy cannot inspect.
    fn refuse_images(images: &[ImagePart]) -> Result<(), AgentError> {
        if images.is_empty() {
            return Ok(());
        }
        Self::check_privacy_decision(Decision {
            disposition: Disposition::Blocked(BlockReason::RequiredType),
            rules: Vec::new(),
        })?;
        Ok(())
    }

    /// Scans a raw block's readable strings under `raw_block`, opaque keys skipped at any depth,
    /// and writes redactions back in place; non-object data is scanned whole.
    fn protect_raw_blocks(
        &self,
        middleware: &ResolvedMiddleware,
        raw: &mut [RawBlock],
    ) -> Result<(), AgentError> {
        for block in raw {
            let Some(mut projection) = turns::raw_block_text(&block.data) else {
                continue;
            };
            let decision = self.apply_privacy(
                middleware,
                Payload::Json(&mut projection),
                Boundary::Content,
            )?;
            if decision.disposition == Disposition::Redacted {
                turns::write_raw_block_text(&mut block.data, projection);
            }
        }
        Ok(())
    }

    /// Keep the provider failure classification while protecting its diagnostics.
    pub(super) fn protect_llm_error(
        &self,
        middleware: &ResolvedMiddleware,
        error: LlmError,
    ) -> LlmError {
        if middleware.pii.is_none() {
            return error;
        }
        let safe = |text: &str| self.safe_diagnostic(middleware, text);
        match error {
            LlmError::Rejected(message) => LlmError::Rejected(safe(&message)),
            LlmError::AuthFailed { provider } => LlmError::AuthFailed {
                provider: safe(&provider),
            },
            LlmError::RateLimited { provider } => LlmError::RateLimited {
                provider: safe(&provider),
            },
            LlmError::ModelNotFound { provider, model } => LlmError::ModelNotFound {
                provider: safe(&provider),
                model: safe(&model),
            },
            LlmError::ApiError {
                provider,
                status,
                body,
            } => LlmError::ApiError {
                provider: safe(&provider),
                status,
                body: safe(&body),
            },
            LlmError::Transport(source) => {
                // Keeping the original source could expose raw contents via Debug or source().
                LlmError::Transport(Box::new(std::io::Error::other(safe(&format!(
                    "{source:#}"
                )))))
            },
            LlmError::ConfigError(message) => LlmError::ConfigError(safe(&message)),
            LlmError::ParseError(message) => LlmError::ParseError(safe(&message)),
        }
    }

    /// Locate the handler for a tool by its declared name. Returns
    /// `None` only when the name slipped past the `allowed_tools`
    /// cross-check — treated as `AgentError::UnknownToolCalled` at the
    /// call site.
    fn find_handler(&self, tool_name: &str) -> Option<&Arc<dyn ToolHandler>> {
        self.config.tools.iter().find(|h| h.name() == tool_name)
    }
}

fn canonical_header_policy(middleware: &ResolvedMiddleware) -> Cow<'_, ResolvedMiddleware> {
    const PREFIX: &str = "/headers/";
    let mut normalized = Cow::Borrowed(middleware);
    if let Some(settings) = &middleware.pii {
        for (index, field) in settings.fields.iter().enumerate() {
            let Some(suffix) = field.pointer.strip_prefix(PREFIX) else {
                continue;
            };
            let name = suffix.split('/').next().unwrap_or_default();
            if name.bytes().any(|byte| byte.is_ascii_uppercase())
                && let Some(settings) = &mut normalized.to_mut().pii
            {
                let name_range = PREFIX.len()..PREFIX.len() + name.len();
                settings.fields[index].pointer[name_range].make_ascii_lowercase();
            }
        }
    }
    normalized
}

/// Translate a declared tool name (possibly containing dots, as
/// in `subagent.contributor_vibes`) into the wire-safe form the LLM
/// schema presents. Dotless names are returned unchanged; a new
/// allocation only happens for the subagent case.
///
/// Lives at module level so callers outside `LoopAgent` (e.g.
/// `orno replay`'s MCP stub registration) can produce the same wire
/// form without duplicating the logic.
#[must_use]
pub fn wire_name(tool_name: &str) -> String {
    if tool_name.contains('.') {
        tool_name.replace('.', "_")
    } else {
        tool_name.to_string()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    mod arc_invariant;
    mod cancel;
    mod command_tools;
    mod cost_budget;
    mod events;
    pub(crate) mod helpers;
    mod history_compaction;
    mod hooks;
    mod images;
    mod llm_request_fields;
    mod output_schema;
    mod parse_retry;
    mod raw_blocks;
    mod streaming;
    mod strictness_effects;
    mod strictness_iteration;
    mod strictness_resources;
    mod strictness_tools;
    mod subagent;
    mod tool_denials;
    mod tool_errors;
    mod tool_images;
    mod transcript;

    use super::wire_name;

    #[test]
    fn wire_name_replaces_dots_with_underscores() {
        assert_eq!(
            wire_name("mcp.filesystem.read_file"),
            "mcp_filesystem_read_file"
        );
    }

    #[test]
    fn wire_name_passes_through_dotless_names() {
        assert_eq!(wire_name("Bash"), "Bash");
    }
}
