//! Tool feedback bounding, structured-output privacy checks, and call event recording.

use crate::agent::AgentPublications;
use crate::error::AgentError;
use crate::events::redactor::Keep;
use crate::events::{Event, ToolDenialCode};
use crate::llm::{OrnoChatMessage, OrnoChatToolCall};

use super::super::LoopAgent;
use super::super::policy::ToolFeedback;
use super::state::RunCtx;

macro_rules! run_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::DEBUG, $($tt)*)
    };
}

impl LoopAgent {
    pub(super) async fn record_tool_feedback(
        &self,
        ctx: &RunCtx<'_>,
        feedback: ToolFeedback,
    ) -> Result<(OrnoChatToolCall, OrnoChatMessage), AgentError> {
        let cap = ctx.model_output_cap();
        let tool_name = ctx
            .wire_to_declared
            .get(&feedback.call.fn_name)
            .copied()
            .unwrap_or(feedback.call.fn_name.as_str());
        let middleware = &ctx.req.middleware;
        let structured = self
            .find_handler(tool_name)
            .is_some_and(|handler| handler.structured_output());
        let content = if middleware.pii.is_some() && structured {
            self.guard
                .bound_structured_feedback(middleware, &feedback.content, cap)?
        } else {
            self.config
                .redactor
                .redact_bounded(&feedback.content, cap, Keep::Head)
        };
        self.record_tool_call(ctx, &feedback.call, &feedback.content, feedback.denial)
            .await;
        if !feedback.images.is_empty() {
            run_debug!(tool.name = %tool_name, tool.images = feedback.images.len(), "tool result carries images");
        }
        // The cap and redaction bound the text only: an image cut short is no image.
        let result = OrnoChatMessage::ToolResult {
            call_id: feedback.call.call_id.clone(),
            content,
            images: feedback.images,
        };
        Ok((feedback.call, result))
    }

    pub(super) async fn record_tool_call(
        &self,
        ctx: &RunCtx<'_>,
        tool_call: &OrnoChatToolCall,
        result_content: &str,
        reason_code: Option<ToolDenialCode>,
    ) {
        AgentPublications::record(
            &self.config.sink,
            Event::ToolCallRecorded {
                run_id: ctx.run_id.to_string(),
                node_id: ctx.node_id.to_string(),
                tool_name: tool_call.fn_name.clone(),
                call_id: tool_call.call_id.clone(),
                input_excerpt: self.excerpt_for_wire(
                    &serde_json::to_string(&tool_call.fn_arguments).unwrap_or_default(),
                ),
                output_excerpt: self.excerpt_for_wire(result_content),
                reason_code,
            },
            ctx.req.cancel.as_ref(),
        )
        .await;
    }
}
