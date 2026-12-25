//! LLM request assembly and context-window fitting.

use std::sync::Arc;

use crate::agent::AgentRequest;
use crate::error::AgentError;
use crate::llm::LlmRequest;
use crate::middleware::budget::{self, ContextBudgetError};
use crate::middleware::compress;

use super::super::{LoopAgent, wire_name};
use super::state::{RequestKind, RunCtx, RunState};

impl LoopAgent {
    pub(super) fn build_llm_request(st: &RunState<'_>) -> Result<LlmRequest, AgentError> {
        let max_tokens = st.turn_budget().turn_max_tokens()?;
        let req = st.ctx.req;
        Ok(LlmRequest {
            provider: Arc::clone(&req.provider),
            model: Arc::clone(&req.model),
            effort: req.effort,
            // A seeded run carries its prompt as the last history message.
            prompt: if req.history.is_empty() {
                Arc::clone(&req.initial_prompt)
            } else {
                Arc::from("")
            },
            system: req.system.clone(),
            temperature: None,
            max_tokens,
            messages: st.conversation.history.snapshot(),
            tools: Arc::clone(&st.ctx.declared_tools),
            prompt_cache: req.middleware.prompt_cache,
            endpoint: req.endpoint.clone(),
            retry: req.retry,
            deadline: req.deadline,
            cache_telemetry: req.middleware.cache_telemetry.is_some(),
        })
    }

    /// Returns the provider copy and, under `context_budget`, its uncalibrated estimate.
    pub(super) async fn prepare_llm_request(
        &self,
        st: &RunState<'_>,
        mut llm_req: LlmRequest,
        kind: RequestKind,
    ) -> Result<(LlmRequest, Option<u32>), AgentError> {
        let req = st.ctx.req;
        let require_respond = kind.require_respond();
        let middleware = &req.middleware;
        if let Some(settings) = &middleware.context_budget {
            llm_req.tools =
                budget::select_tools(&llm_req, settings, &req.allowed_tools, require_respond)
                    .map_err(AgentError::ContextOverflow)?;
        }
        if middleware.compression.is_some() {
            compress::apply_to_history(
                &mut llm_req,
                0,
                st.conversation.seeded_prefix_len,
                |name, seeded| self.verbatim_tool_output(&st.ctx, name, seeded),
            );
        }
        self.guard
            .protect_provider_request(middleware, &mut llm_req)?;
        let history_len = llm_req.messages.len();
        self.stage_request(st, kind, &mut llm_req).await?;

        let Some(settings) = &middleware.context_budget else {
            return Ok((llm_req, None));
        };
        let allowed = &req.allowed_tools;
        let transport = &self.config.transport;
        let input_bytes = |request: &LlmRequest| transport.estimate_input_bytes(request);
        llm_req = match kind {
            RequestKind::Turn { .. } => st.conversation.context.fit_turn(
                &llm_req,
                settings,
                allowed,
                require_respond,
                (history_len, st.conversation.history.pinned()),
                &input_bytes,
            ),
            RequestKind::Summary => st
                .conversation
                .context
                .fit_once(&llm_req, settings, allowed, require_respond, &input_bytes)
                .map_err(AgentError::ContextOverflow),
        }?;
        // Fitting only drops whole messages and schemas from the protected copy, so it stays protected.
        let estimated_input_tokens = st.conversation.context.estimate(&llm_req, &input_bytes);
        let available_input_tokens = settings.window_tokens - settings.completion_reserve;
        if estimated_input_tokens > available_input_tokens {
            return Err(AgentError::ContextOverflow(
                ContextBudgetError::ProtectedInputOverflow {
                    estimated_input_tokens,
                    available_input_tokens,
                },
            ));
        }
        let uncalibrated = budget::estimate_input_tokens(&llm_req, &input_bytes);
        Ok((llm_req, Some(uncalibrated)))
    }

    pub(in crate::agent::loop_agent) fn verbatim_tool_output(
        &self,
        ctx: &RunCtx<'_>,
        name: &str,
        seeded: bool,
    ) -> bool {
        if !seeded {
            let declared = ctx.wire_to_declared.get(name).copied().unwrap_or(name);
            return self
                .find_handler(declared)
                .is_some_and(|handler| handler.skip_output_compression());
        }
        if name == "Read" {
            // Read results can predate the receiving registry and its current root policy.
            return true;
        }
        self.config.tools.iter().any(|handler| {
            handler.skip_output_compression()
                && (handler.name() == name || wire_name(handler.name()) == name)
        })
    }

    /// A seeded run sends its prompt inside `messages`; the excerpt still
    /// names the new turn, protected like the provider copy.
    pub(super) fn prompt_excerpt(
        &self,
        req: &AgentRequest,
        llm_req: &LlmRequest,
    ) -> Result<String, AgentError> {
        if !llm_req.prompt.is_empty() || req.history.is_empty() {
            return Ok(self.excerpt_for_wire(&llm_req.prompt));
        }
        let mut prompt = req.initial_prompt.to_string();
        self.guard.protect_text(&req.middleware, &mut prompt)?;
        Ok(self.excerpt_for_wire(&prompt))
    }
}
