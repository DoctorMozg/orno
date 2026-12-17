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
    ImagePart, LlmRequest, LlmTransport, OrnoChatMessage, OrnoChatToolCall, RawBlock,
    ReasoningPart, is_credential_header,
};
use crate::middleware::pipeline::{HistoryShift, MiddlewarePipeline};
use crate::middleware::privacy::{
    self, BlockReason, Boundary, Decision, Disposition, Payload, PiiSettings,
};
use crate::middleware::{MiddlewareStage, ResolvedMiddleware};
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
    stages: MiddlewarePipeline,
}

impl LoopAgent {
    #[must_use]
    pub fn new(config: LoopAgentConfig) -> Self {
        Self {
            config,
            resolver: Arc::new(SystemResolver),
            hooks: Arc::new(NoopHooks),
            stages: MiddlewarePipeline::default(),
        }
    }

    /// Attach embedder hooks; subagent loops driven by this agent share them.
    #[must_use]
    pub fn with_hooks(mut self, hooks: Arc<dyn LoopHooks>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Add a middleware stage after those already added; subagent loops driven by this agent
    /// run it too. Built-in privacy checks what it adds to requests and replies.
    #[must_use]
    pub fn with_middleware_stage(mut self, stage: Arc<dyn MiddlewareStage>) -> Self {
        self.stages.push(stage);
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
                    privacy.rule_count = decision.rules.len(),
                    "privacy policy blocked payload",
                );
                Err(AgentError::PrivacyBlocked { decision })
            },
            Disposition::Redacted => {
                tracing::debug!(
                    privacy.rule_count = decision.rules.len(),
                    "privacy policy redacted payload"
                );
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
    /// Shared history and tool lists stay shared until a message actually needs rewriting.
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
        self.protect_messages(middleware, &mut request.messages)?;
        // Declarations are identities: a match blocks, so the list is never rewritten.
        for tool in request.tools.iter() {
            for text in [&tool.name, &tool.description] {
                self.protected_text(middleware, text, Boundary::Identity)?;
            }
            self.protected_json(middleware, &tool.schema, Boundary::Identity)?;
        }
        Ok(())
    }

    /// Protect stage-written reasoning before the provider copy goes through the ordinary gate.
    pub(super) fn protect_staged_reasoning(
        &self,
        middleware: &ResolvedMiddleware,
        messages: &mut Arc<Vec<OrnoChatMessage>>,
        before: &[OrnoChatMessage],
        shift: HistoryShift,
    ) -> Result<(), AgentError> {
        let changed = shift.changed_input(before);
        for index in 0..messages.len() {
            if shift.input_index(index).is_some() {
                continue;
            }
            let message = &messages[index];
            let Some(staged) = reasoning_of(message) else {
                continue;
            };
            let original = changed
                .iter()
                .find(|original| *original == message)
                .or_else(|| {
                    if let [original] = changed {
                        return (std::mem::discriminant(original)
                            == std::mem::discriminant(message))
                        .then_some(original);
                    }
                    changed
                        .iter()
                        .find(|original| same_reasoning_turn(original, message))
                });
            let original = original.and_then(reasoning_of).unwrap_or_default();
            if let Some(protected) = self.protected_reasoning(middleware, original, staged)? {
                match &mut Arc::make_mut(messages)[index] {
                    OrnoChatMessage::Assistant { reasoning, .. }
                    | OrnoChatMessage::ToolCalls { reasoning, .. } => *reasoning = protected,
                    _ => unreachable!("only assistant messages carry reasoning"),
                }
            }
        }
        Ok(())
    }

    /// Rewrites only the messages a rule changes, copying a shared list once, on the first one.
    fn protect_messages(
        &self,
        middleware: &ResolvedMiddleware,
        messages: &mut Arc<Vec<OrnoChatMessage>>,
    ) -> Result<(), AgentError> {
        for index in 0..messages.len() {
            let message = &messages[index];
            let Some(protected) = self.protected_message(middleware, message)? else {
                continue;
            };
            #[cfg(test)]
            if Arc::strong_count(messages) > 1 || Arc::weak_count(messages) > 0 {
                crate::middleware::pipeline::counters::record(|c| c.message_clones += 1);
            }
            Arc::make_mut(messages)[index] = protected;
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
        if let Some(protected) = self.protected_text(middleware, text, boundary)? {
            *text = Arc::from(protected);
        }
        Ok(())
    }

    /// The redacted form of `text`, or `None` when the policy leaves it unchanged.
    fn protected_text(
        &self,
        middleware: &ResolvedMiddleware,
        text: &str,
        boundary: Boundary<'_>,
    ) -> Result<Option<String>, AgentError> {
        let (decision, protected) =
            privacy::evaluate_text(text, boundary, middleware, Some(&self.config.redactor));
        Self::check_privacy_decision(decision)?;
        Ok(protected)
    }

    /// The redacted form of `value`, or `None` when the policy leaves it unchanged.
    fn protected_json(
        &self,
        middleware: &ResolvedMiddleware,
        value: &Value,
        boundary: Boundary<'_>,
    ) -> Result<Option<Value>, AgentError> {
        let (decision, protected) =
            privacy::evaluate_json(value, boundary, middleware, Some(&self.config.redactor));
        Self::check_privacy_decision(decision)?;
        Ok(protected)
    }

    /// The protected form of `message`, or `None` when the policy leaves it unchanged.
    fn protected_message(
        &self,
        middleware: &ResolvedMiddleware,
        message: &OrnoChatMessage,
    ) -> Result<Option<OrnoChatMessage>, AgentError> {
        let content = |text: &str| self.protected_text(middleware, text, Boundary::Content);
        Ok(match message {
            OrnoChatMessage::User {
                content: text,
                images,
            } => {
                Self::refuse_images(images)?;
                content(text)?.map(|content| OrnoChatMessage::User {
                    content,
                    images: images.clone(),
                })
            },
            OrnoChatMessage::Assistant {
                content: text,
                reasoning,
                raw,
            } => self
                .protected_turn(middleware, (text, reasoning, raw))?
                .map(|(content, reasoning, raw)| OrnoChatMessage::Assistant {
                    content,
                    reasoning,
                    raw,
                }),
            OrnoChatMessage::ToolResult {
                call_id,
                content: text,
                images,
            } => {
                Self::refuse_images(images)?;
                self.protected_text(middleware, call_id, Boundary::Identity)?;
                content(text)?.map(|content| OrnoChatMessage::ToolResult {
                    call_id: call_id.clone(),
                    content,
                    images: images.clone(),
                })
            },
            OrnoChatMessage::ToolCalls {
                calls,
                content: text,
                reasoning,
                raw,
            } => {
                let turn = self.protected_turn(middleware, (text, reasoning, raw))?;
                let calls_out = self.protected_calls(middleware, calls)?;
                (turn.is_some() || calls_out.is_some()).then(|| {
                    let (content, reasoning, raw) =
                        turn.unwrap_or_else(|| (text.clone(), reasoning.clone(), raw.clone()));
                    OrnoChatMessage::ToolCalls {
                        calls: calls_out.unwrap_or_else(|| calls.clone()),
                        content,
                        reasoning,
                        raw,
                    }
                })
            },
        })
    }

    /// Protects assistant text and raw blocks, keeping its reasoning verbatim.
    fn protected_turn(
        &self,
        middleware: &ResolvedMiddleware,
        (text, reasoning, raw): (&String, &Vec<ReasoningPart>, &Vec<RawBlock>),
    ) -> Result<Option<AssistantParts>, AgentError> {
        let text_out = self.protected_text(middleware, text, Boundary::Content)?;
        let raw_out = self.protected_raw_blocks(middleware, raw)?;
        Ok((text_out.is_some() || raw_out.is_some()).then(|| {
            (
                text_out.unwrap_or_else(|| text.clone()),
                reasoning.clone(),
                raw_out.unwrap_or_else(|| raw.clone()),
            )
        }))
    }

    /// Checks only stage-written parts. A signed group must still be exactly as received.
    pub(super) fn protected_reasoning(
        &self,
        middleware: &ResolvedMiddleware,
        before: &[ReasoningPart],
        parts: &[ReasoningPart],
    ) -> Result<Option<Vec<ReasoningPart>>, AgentError> {
        if before == parts {
            return Ok(None);
        }
        let abort = || AgentError::HookAborted {
            hook: "middleware.reasoning".into(),
            reason: "stage edited a signed reasoning group".into(),
        };
        let signature_leads = leading_reasoning_signature(before);
        let mut signed_before =
            reasoning_groups(before, signature_leads).filter(|parts| signed_reasoning_group(parts));
        let mut unsigned_before = reasoning_groups(before, signature_leads)
            .filter(|parts| !signed_reasoning_group(parts))
            .map(Some)
            .collect::<Vec<_>>();
        let mut rewritten: Option<Vec<ReasoningPart>> = None;
        let mut index = 0;
        for staged in reasoning_groups(parts, signature_leads) {
            let start = index;
            index += staged.len();
            if signed_reasoning_group(staged) {
                if signed_before.next() != Some(staged) {
                    return Err(abort());
                }
                continue;
            }
            if let Some(original) = unsigned_before
                .iter_mut()
                .find(|part| **part == Some(staged))
            {
                *original = None;
                continue;
            }
            if middleware.pii.is_none() {
                continue;
            }
            let protected = match &staged[0] {
                ReasoningPart::Text { text } => self
                    .protected_text(middleware, text, Boundary::Content)?
                    .map(|text| ReasoningPart::Text { text }),
                ReasoningPart::Block { data } => self
                    .protected_json(middleware, data, Boundary::Content)?
                    .map(|data| ReasoningPart::Block { data }),
                ReasoningPart::Signature { .. } => {
                    unreachable!("signatures belong to signed groups")
                },
            };
            if let Some(protected) = protected {
                rewritten.get_or_insert_with(|| parts.to_vec())[start] = protected;
            }
        }
        if signed_before.next().is_some() {
            return Err(abort());
        }
        Ok(rewritten)
    }

    /// Call names and ids are identities; only arguments can be rewritten.
    fn protected_calls(
        &self,
        middleware: &ResolvedMiddleware,
        calls: &[OrnoChatToolCall],
    ) -> Result<Option<Vec<OrnoChatToolCall>>, AgentError> {
        let mut rewritten: Option<Vec<OrnoChatToolCall>> = None;
        for (index, call) in calls.iter().enumerate() {
            for text in [&call.call_id, &call.fn_name] {
                self.protected_text(middleware, text, Boundary::Identity)?;
            }
            if let Some(arguments) =
                self.protected_json(middleware, &call.fn_arguments, Boundary::Content)?
            {
                rewritten.get_or_insert_with(|| calls.to_vec())[index].fn_arguments = arguments;
            }
        }
        Ok(rewritten)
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
        raw: &mut Vec<RawBlock>,
    ) -> Result<(), AgentError> {
        if let Some(protected) = self.protected_raw_blocks(middleware, raw)? {
            *raw = protected;
        }
        Ok(())
    }

    /// The blocks with redactions written in, or `None` when no block changed.
    fn protected_raw_blocks(
        &self,
        middleware: &ResolvedMiddleware,
        raw: &[RawBlock],
    ) -> Result<Option<Vec<RawBlock>>, AgentError> {
        let mut rewritten: Option<Vec<RawBlock>> = None;
        for (index, block) in raw.iter().enumerate() {
            let Some(projection) = turns::raw_block_text(&block.data) else {
                continue;
            };
            if let Some(projection) =
                self.protected_json(middleware, &projection, Boundary::Content)?
            {
                let blocks = rewritten.get_or_insert_with(|| raw.to_vec());
                turns::write_raw_block_text(&mut blocks[index].data, projection);
            }
        }
        Ok(rewritten)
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

/// An assistant turn's text, reasoning and raw blocks.
type AssistantParts = (String, Vec<ReasoningPart>, Vec<RawBlock>);

fn reasoning_of(message: &OrnoChatMessage) -> Option<&[ReasoningPart]> {
    match message {
        OrnoChatMessage::Assistant { reasoning, .. }
        | OrnoChatMessage::ToolCalls { reasoning, .. } => Some(reasoning),
        OrnoChatMessage::User { .. } | OrnoChatMessage::ToolResult { .. } => None,
    }
}

// Genai returns signatures first; embedders can also supply a trailing signature.
fn leading_reasoning_signature(parts: &[ReasoningPart]) -> bool {
    let Some(index) = parts
        .iter()
        .position(|part| matches!(part, ReasoningPart::Signature { .. }))
    else {
        return true;
    };
    matches!(parts.get(index + 1), Some(ReasoningPart::Text { .. }))
        || !matches!(
            index.checked_sub(1).and_then(|index| parts.get(index)),
            Some(ReasoningPart::Text { .. })
        )
}

fn reasoning_groups(
    parts: &[ReasoningPart],
    signature_leads: bool,
) -> impl Iterator<Item = &[ReasoningPart]> {
    parts.chunk_by(move |left, right| {
        let (signature, text) = if signature_leads {
            (left, right)
        } else {
            (right, left)
        };
        matches!(signature, ReasoningPart::Signature { .. })
            && matches!(text, ReasoningPart::Text { .. })
    })
}

fn signed_reasoning_group(parts: &[ReasoningPart]) -> bool {
    parts.iter().any(|part| match part {
        ReasoningPart::Signature { .. } => true,
        ReasoningPart::Block { data } => {
            data.get("signature").is_some()
                || matches!(
                    data["type"].as_str(),
                    Some("redacted_thinking" | "reasoning.encrypted")
                )
        },
        ReasoningPart::Text { .. } => false,
    })
}

fn same_reasoning_turn(a: &OrnoChatMessage, b: &OrnoChatMessage) -> bool {
    match (a, b) {
        (
            OrnoChatMessage::Assistant {
                content: a,
                raw: a_raw,
                ..
            },
            OrnoChatMessage::Assistant {
                content: b,
                raw: b_raw,
                ..
            },
        ) => a == b && a_raw == b_raw,
        (
            OrnoChatMessage::ToolCalls { calls: a, .. },
            OrnoChatMessage::ToolCalls { calls: b, .. },
        ) => a
            .iter()
            .map(|call| &call.call_id)
            .eq(b.iter().map(|call| &call.call_id)),
        _ => false,
    }
}

fn canonical_header_policy(middleware: &ResolvedMiddleware) -> Cow<'_, ResolvedMiddleware> {
    let lowered = middleware
        .pii
        .as_ref()
        .and_then(PiiSettings::with_lowercase_header_fields);
    match lowered {
        Some(pii) => Cow::Owned(ResolvedMiddleware {
            pii: Some(pii),
            ..middleware.clone()
        }),
        None => Cow::Borrowed(middleware),
    }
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
