//! Policy gate and parse-error retry for [`LoopAgent`].
//!
//! Effect-based denials are non-terminal: the denial string goes back
//! to the model as a `ToolResult` and the loop continues.

mod arguments;
mod network;

use serde_json::Value;

use crate::agent::AgentPublications;
use crate::error::{AgentError, RecoverableKind, ToolError};
use crate::events::{Event, ToolDenialCode, redactor::Keep};
use crate::llm::{ImagePart, OrnoChatToolCall};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{check_json_cap, check_rendered_json};
use crate::pipeline::{AgentPolicy, DenialRecovery};
use crate::tool::{ToolEffects, ToolHandler, ToolInvocation, ToolOutput};

use super::LoopAgent;
pub(super) use arguments::ArgumentValidators;

const TOOL_ERROR_PREFIX: &str = "error: ";

// Per-call MiB bounds after Anthropic's 5 MB of base64 per image on Bedrock (10 MB on the Claude
// API), stricter above 20 images per request; history re-sends images, so requests can exceed them.
/// Largest base64 payload, in bytes, one tool-returned image may carry.
pub(super) const MAX_TOOL_IMAGE_BYTES: usize = 5 * 1024 * 1024;
/// Most images one tool call may return.
pub(super) const MAX_TOOL_IMAGES: usize = 20;
/// Largest sum of base64 bytes over all images one tool call may return.
pub(super) const MAX_TOOL_IMAGES_TOTAL_BYTES: usize = 20 * 1024 * 1024;

/// One model-issued tool call with everything the policy gate needs.
pub(super) struct ToolCall<'a> {
    pub(super) handler: &'a dyn ToolHandler,
    pub(super) tool_call: &'a OrnoChatToolCall,
    pub(super) policy: &'a AgentPolicy,
    pub(super) middleware: &'a ResolvedMiddleware,
    pub(super) model_cap: usize,
    pub(super) validators: &'a ArgumentValidators,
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

/// Why the policy flags forbid `effect`, or `None` when it may run.
fn effect_denial(effect: ToolEffects, policy: &AgentPolicy) -> Option<&'static str> {
    [
        (
            effect.mutations && !policy.allow_mutations,
            "allow_mutations=false",
        ),
        (
            effect.network && !policy.allow_network,
            "allow_network=false",
        ),
        (
            effect.context_self && !policy.allow_context_writes,
            "allow_context_writes=false",
        ),
    ]
    .into_iter()
    .find_map(|(denied, reason)| denied.then_some(reason))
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
            && call.handler.structured_output()
            && let ToolError::Recoverable {
                kind: RecoverableKind::ToolReported,
                message,
                ..
            } = err
        {
            // The error prefix can introduce a match that was absent
            // when the MCP handler checked its structured reply.
            let original = feedback.clone();
            self.guard.protect_text(call.middleware, &mut feedback)?;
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
                    let bounded = self.guard.bound_structured_feedback(
                        call.middleware,
                        &feedback,
                        call.model_cap,
                    )?;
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

    /// The tool's output, or the denial text with its code when the policy gate refused the call.
    async fn check_policy_and_invoke(
        &self,
        call: &ToolCall<'_>,
        mut inv: ToolInvocation<'_>,
        args: &mut Value,
    ) -> Result<(ToolOutput, Option<ToolDenialCode>), AgentError> {
        let name = call.handler.name();
        if let Some(reason) = effect_denial(call.handler.effects(), call.policy) {
            self.guard.protect_denied_arguments(call.middleware, args);
            let code = ToolDenialCode::EffectDisallowed;
            let denied = self.deny(&inv, name, code, reason).await;
            return Ok((denied.into(), Some(code)));
        }
        call.handler
            .check_argument_target(&inv, args)
            .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
        self.prepare_arguments(call, args)?;

        let denial = match self.gate_network_urls(call, &mut inv, args).await {
            Ok(denial) => denial,
            Err(error) => {
                let feedback = self.recoverable_feedback(call, &error)?;
                return Ok((feedback.into(), None));
            },
        };
        if let Some((code, reason)) = denial {
            let safe = self.guard.safe_diagnostic(call.middleware, &reason);
            let reason = if safe.is_empty() {
                "network policy"
            } else {
                &safe
            };
            return Ok((self.deny(&inv, name, code, reason).await.into(), Some(code)));
        }

        if AgentPublications::cancel_requested(inv.cancel.as_ref()) {
            return Err(AgentError::Cancelled);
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
        let reason = self.guard.safe_diagnostic(call.middleware, reason);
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
                let safe = self.guard.safe_diagnostic(call.middleware, &message);
                let error = if safe.is_empty() {
                    "invalid arguments".to_owned()
                } else {
                    safe
                };
                if *parse_retries_used >= call.policy.max_parse_retries {
                    return Err(AgentError::ParseFailed { tool: name, error });
                }
                *parse_retries_used += 1;
                self.guard.protect_denied_arguments(call.middleware, args);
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
mod tests;
