//! Response protection, denied arguments, structured tool feedback, and reasoning filtering.

use serde_json::Value;

use crate::error::AgentError;
use crate::events::redactor::Keep;
use crate::llm::{LlmResponse, ReasoningPart};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{
    BlockReason, Boundary, Decision, Disposition, Payload, check_json_cap, check_rendered_json,
};

use super::super::turns;
use super::PrivacyGuard;

impl PrivacyGuard {
    pub(in crate::agent::loop_agent) fn protect_llm_response(
        &self,
        middleware: &ResolvedMiddleware,
        response: &mut LlmResponse,
    ) -> Result<(), AgentError> {
        if middleware.pii.is_none() {
            return Ok(());
        }
        self.protect_text(middleware, &mut response.content)?;
        if let Some(reason) = &mut response.finish_reason {
            self.protect_text(middleware, reason)?;
        }
        for call in &mut response.tool_calls {
            self.apply_privacy(
                middleware,
                Payload::Text(&mut call.fn_name),
                Boundary::Identity,
            )?;
            self.apply_privacy(
                middleware,
                Payload::Text(&mut call.call_id),
                Boundary::Identity,
            )?;
        }
        // Raw blocks reach history and the transcript verbatim, so they are protected here once.
        self.protect_raw_blocks(middleware, &mut response.raw_blocks)
    }

    pub(in crate::agent::loop_agent) fn protect_denied_arguments(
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
        self.redactor.redact_json(args);
    }

    pub(in crate::agent::loop_agent) fn bound_structured_feedback(
        &self,
        middleware: &ResolvedMiddleware,
        rendered: &str,
        cap: usize,
    ) -> Result<String, AgentError> {
        let mut content = self.redactor.redact_bounded(rendered, cap, Keep::Head);
        if content != rendered {
            // Check the exact history entry before it or the generic tool
            // event can be published. A head cap can split a JSON document
            // or introduce a new text match via its omission marker.
            check_json_cap(rendered, &content)
                .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
            self.protect_text(middleware, &mut content)?;
            if content.len() > cap {
                return Err(AgentError::PrivacyBlocked {
                    decision: Decision {
                        disposition: Disposition::Blocked(BlockReason::Limit),
                        rules: Vec::new(),
                    },
                });
            }
            check_rendered_json(rendered, &content, middleware, &self.redactor)
                .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
        }
        Ok(content)
    }

    /// Reasoning for the transcript: text parts and text-bearing blocks the privacy policy would
    /// change are dropped, and a dropped text part takes the message's text-bearing blocks with it.
    pub(in crate::agent::loop_agent) fn transcript_reasoning(
        &self,
        middleware: &ResolvedMiddleware,
        node_id: &str,
        reasoning: &[ReasoningPart],
    ) -> Vec<ReasoningPart> {
        if middleware.pii.is_none() {
            return reasoning.to_vec();
        }
        let mut unchanged = Vec::with_capacity(reasoning.len());
        let mut text_dropped = false;
        for part in reasoning {
            let part_unchanged = match part {
                ReasoningPart::Text { text } => {
                    let text_unchanged =
                        self.unchanged_by_privacy(middleware, Payload::Text(&mut text.clone()));
                    text_dropped |= !text_unchanged;
                    text_unchanged
                },
                // Opaque keys are skipped: encrypted data and signatures would trip false
                // positives and the scanner's size caps.
                ReasoningPart::Block { data } => match turns::block_text(data) {
                    Some(mut projection) => {
                        self.unchanged_by_privacy(middleware, Payload::Json(&mut projection))
                    },
                    None => true,
                },
                ReasoningPart::Signature { .. } => true,
            };
            unchanged.push(part_unchanged);
        }
        // A text-bearing block can repeat a text part's thinking in another shape, so a
        // changed text part takes those blocks along even when they pass on their own.
        let kept: Vec<ReasoningPart> = reasoning
            .iter()
            .zip(unchanged)
            .filter(|(part, unchanged)| *unchanged && !(text_dropped && turns::is_text_block(part)))
            .map(|(part, _)| part.clone())
            .collect();
        let dropped_parts = reasoning.len() - kept.len();
        if dropped_parts > 0 {
            tracing::event!(
                target: "orno_core::agent::loop_agent::turns",
                tracing::Level::INFO,
                node.id = %node_id,
                dropped_parts,
                "reasoning changed by the privacy policy left out of the transcript",
            );
        }
        kept
    }

    /// Whether the privacy policy leaves `payload` as it is; a block counts as a change.
    fn unchanged_by_privacy(&self, middleware: &ResolvedMiddleware, payload: Payload<'_>) -> bool {
        matches!(
            self.apply_privacy(middleware, payload, Boundary::Content),
            Ok(decision) if decision.disposition == Disposition::Unchanged
        )
    }
}
