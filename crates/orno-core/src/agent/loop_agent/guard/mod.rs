//! Privacy guard for [`LoopAgent`](super::LoopAgent): provider requests,
//! messages, headers, errors, tool feedback, and transcript reasoning.

mod messages;
mod payloads;

use std::borrow::Cow;
use std::sync::Arc;

use reqwest::header::HeaderValue;
use serde_json::{Value, json};

use crate::error::{AgentError, LlmError};
use crate::events::Redactor;
use crate::llm::{LlmRequest, OrnoChatMessage, is_credential_header};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Decision, Disposition, Payload, PiiSettings};

/// Applies privacy and redaction rules using only the run's [`Redactor`].
pub(super) struct PrivacyGuard {
    redactor: Arc<Redactor>,
}

impl PrivacyGuard {
    pub(super) fn new(redactor: Arc<Redactor>) -> Self {
        Self { redactor }
    }

    pub(super) fn apply_privacy(
        &self,
        middleware: &ResolvedMiddleware,
        payload: Payload<'_>,
        boundary: Boundary<'_>,
    ) -> Result<Decision, AgentError> {
        let decision = privacy::apply(payload, boundary, middleware, Some(&self.redactor));
        Self::check_privacy_decision(decision)
    }

    fn check_privacy_decision(decision: Decision) -> Result<Decision, AgentError> {
        match decision.disposition {
            Disposition::Blocked(reason) => {
                tracing::event!(
                    target: "orno_core::agent::loop_agent",
                    tracing::Level::WARN,
                    privacy.reason = ?reason,
                    privacy.rule_count = decision.rules.len(),
                    "privacy policy blocked payload",
                );
                Err(AgentError::PrivacyBlocked { decision })
            },
            Disposition::Redacted => {
                tracing::event!(
                    target: "orno_core::agent::loop_agent",
                    tracing::Level::DEBUG,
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
            self.redactor.redact(&safe).into_owned()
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
        self.protect_messages(middleware, &mut request.messages, 0)?;
        // Declarations are identities: a match blocks, so the list is never rewritten.
        for tool in request.tools.iter() {
            for text in [&tool.name, &tool.description] {
                self.protected_text(middleware, text, Boundary::Identity)?;
            }
            self.protected_json(middleware, &tool.schema, Boundary::Identity)?;
        }
        Ok(())
    }

    /// Rewrites only the messages a rule changes, copying a shared list once, on the first one.
    pub(super) fn protect_messages(
        &self,
        middleware: &ResolvedMiddleware,
        messages: &mut Arc<Vec<OrnoChatMessage>>,
        start: usize,
    ) -> Result<(), AgentError> {
        for index in start..messages.len() {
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

    pub(super) fn protect_request_string(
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
            privacy::evaluate_text(text, boundary, middleware, Some(&self.redactor));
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
            privacy::evaluate_json(value, boundary, middleware, Some(&self.redactor));
        Self::check_privacy_decision(decision)?;
        Ok(protected)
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

#[cfg(test)]
mod tests;
