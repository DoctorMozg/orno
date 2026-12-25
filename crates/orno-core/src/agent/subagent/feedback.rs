//! Parent-facing feedback, failure diagnostics, and lifecycle event recording for subagents.

#[cfg(feature = "script")]
use std::sync::Arc;

use crate::error::{AgentError, ToolError};
use crate::events::redactor::Keep;
use crate::events::{Event, truncate_excerpt};
use crate::llm::output_schema::OutputSchema;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};
use crate::tool::callback::CutOffCause;
use crate::tool::{CallbackFailure, ToolInvocation, ToolOutput};
use crate::util::render_error_chain;

use super::super::{AgentOutput, AgentPublications, CancelSignal};
use super::{SUBAGENT_DIAGNOSTIC_BYTES, SubagentHandler};

impl SubagentHandler {
    async fn record_failure(
        &self,
        error: &mut AgentError,
        failure: Event,
        cancel: Option<&CancelSignal>,
    ) {
        #[cfg(not(feature = "script"))]
        let _ = error;
        #[cfg(feature = "script")]
        if let AgentError::Tool {
            source: ToolError::Invocation { source, .. },
            ..
        } = error
            && let Some(cutoff) = CutOffCause::of_mut(source.as_mut())
        {
            cutoff.push_subagent_failure(Arc::clone(&self.sink), failure);
            return;
        }
        AgentPublications::record(&self.sink, failure, cancel).await;
    }

    pub(super) fn parent_feedback(
        &self,
        inv: &ToolInvocation<'_>,
        output: AgentOutput,
        model_cap: usize,
    ) -> Result<String, ToolError> {
        let (Some(middleware), Some(mut value)) = (inv.pii_policy(), output.json) else {
            return Ok(output.content);
        };
        let mut decision = privacy::apply(
            Payload::Json(&mut value),
            Boundary::Content,
            middleware,
            inv.redactor,
        );
        if decision.disposition == Disposition::Redacted {
            let valid = self
                .child_config
                .output_schema
                .as_ref()
                .and_then(|schema| OutputSchema::compile(schema).ok())
                .is_some_and(|schema| schema.is_valid(&value));
            if !valid {
                decision.disposition = Disposition::Blocked(BlockReason::Schema);
            }
        }
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(ToolError::PrivacyBlocked { decision });
        }

        let mut content = value.to_string();
        // A recognizer can also match the serialized form. A text rewrite
        // at this point could change the shape or invalidate the schema.
        let decision = privacy::apply(
            Payload::Text(&mut content),
            Boundary::Identity,
            middleware,
            inv.redactor,
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(ToolError::PrivacyBlocked { decision });
        }
        if content.len() > model_cap {
            return Err(ToolError::PrivacyBlocked {
                decision: Decision {
                    disposition: Disposition::Blocked(BlockReason::Limit),
                    rules: Vec::new(),
                },
            });
        }
        Ok(content)
    }

    pub(super) async fn record_completion(&self, inv: &ToolInvocation<'_>, output: &AgentOutput) {
        AgentPublications::record(
            &self.sink,
            Event::SubagentCompleted {
                run_id: inv.run_id.to_string(),
                parent_node_id: inv.node_id.to_string(),
                child_agent: self.child_agent_name.clone(),
                depth: inv.depth + 1,
                iterations: output.iterations,
                // The child's budget spend, cache reads weighted at its cache price.
                total_tokens: output.budget_tokens,
            },
            inv.cancel.as_ref(),
        )
        .await;
    }

    fn child_diagnostic(inv: &ToolInvocation<'_>, err: &AgentError) -> String {
        let has_field_rules = inv
            .middleware
            .and_then(|policy| policy.pii.as_ref())
            .is_some_and(|settings| !settings.fields.is_empty());
        let mut rendered = match err {
            AgentError::OutputSchemaViolation { errors } if has_field_rules => {
                format!(
                    "agent output did not match output_schema ({} reported violations)",
                    errors.len()
                )
            },
            AgentError::Tool {
                source: ToolError::Invocation { source, .. },
                ..
            } if CutOffCause::of(source.as_ref()).is_some() => err.to_string(),
            _ => render_error_chain(err),
        };
        // This event belongs to the caller, including when the child opts out.
        if let Some(middleware) = inv.middleware {
            let decision = privacy::apply(
                Payload::Text(&mut rendered),
                Boundary::Content,
                middleware,
                inv.redactor,
            );
            if matches!(decision.disposition, Disposition::Blocked(_)) {
                tracing::event!(
                    target: "orno_core::agent::subagent",
                    tracing::Level::WARN,
                    privacy.reason = ?decision.disposition,
                    privacy.rule_count = decision.rules.len(),
                    "child diagnostic blocked by parent privacy policy"
                );
                rendered.clear();
            }
        }
        if let Some(redactor) = inv.redactor {
            redactor.redact_bounded(&rendered, SUBAGENT_DIAGNOSTIC_BYTES, Keep::Head)
        } else {
            truncate_excerpt(&rendered, SUBAGENT_DIAGNOSTIC_BYTES)
        }
    }

    pub(super) async fn failure_feedback(
        &self,
        inv: &ToolInvocation<'_>,
        mut err: AgentError,
    ) -> Result<ToolOutput, ToolError> {
        let rendered = Self::child_diagnostic(inv, &err);
        self.record_failure(
            &mut err,
            Event::SubagentFailed {
                run_id: inv.run_id.to_string(),
                parent_node_id: inv.node_id.to_string(),
                child_agent: self.child_agent_name.clone(),
                depth: inv.depth + 1,
                error: rendered.clone(),
            },
            inv.cancel.as_ref(),
        )
        .await;
        // The root owns cancellation and publication of cutoff failures.
        // Ordinary errors stay model feedback.
        match err {
            AgentError::HookAborted { hook, reason } => {
                Err(ToolError::HookAborted { hook, reason })
            },
            AgentError::Cancelled => Err(self.cancelled()),
            AgentError::Tool {
                source: ToolError::Invocation { source, .. },
                ..
            } if matches!(
                source.downcast_ref::<CallbackFailure>(),
                Some(CallbackFailure::Retired)
            ) || CutOffCause::of(source.as_ref()).is_some() =>
            {
                Err(ToolError::Invocation {
                    name: self.tool_name.clone(),
                    source,
                })
            },
            _ => Ok(ToolOutput::from(format!(
                "error: subagent `{}` failed: {rendered}",
                self.child_agent_name,
            ))),
        }
    }
}
