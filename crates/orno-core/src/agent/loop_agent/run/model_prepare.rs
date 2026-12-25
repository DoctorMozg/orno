//! LLM request assembly, context-window fitting, and response protection.

use std::sync::Arc;

use crate::agent::AgentRequest;
use crate::error::AgentError;
use crate::events::BudgetKind;
use crate::llm::{LlmRequest, LlmResponse};
use crate::middleware::budget::{self, ContextBudgetError};
use crate::middleware::privacy::{Boundary, Payload};
use crate::middleware::{ResolvedMiddleware, compress};

use super::super::{LoopAgent, wire_name};
use super::state::{RequestKind, RunState};

/// Largest remaining token budget sent as `max_tokens`; providers reject caps
/// above a model's output limit, which multi-million run budgets exceed.
const MAX_BUDGET_DERIVED_CAP: u32 = 16_384;

impl LoopAgent {
    /// Completion cap for the next call: what is left on the tightest limit
    /// up the chain, lowered to `ceiling` when one is given. A spent budget
    /// fails here, before an uncapped, billable call.
    pub(in crate::agent::loop_agent) fn completion_cap(
        st: &RunState<'_>,
        ceiling: Option<u32>,
    ) -> Result<Option<u32>, AgentError> {
        let remaining = match st.budget.tokens_remaining() {
            None => None,
            Some(0) => {
                return Err(AgentError::BudgetExceeded {
                    kind: BudgetKind::Tokens,
                });
            },
            Some(remaining) => Some(u32::try_from(remaining).unwrap_or(u32::MAX)),
        };
        if st.budget.cost_exhausted() {
            return Err(AgentError::BudgetExceeded {
                kind: BudgetKind::Cost,
            });
        }
        Ok(match (remaining, ceiling) {
            (Some(r), Some(c)) => Some(r.min(c)),
            (r, c) => r.or(c),
        })
    }

    pub(super) fn build_llm_request(st: &RunState<'_>) -> Result<LlmRequest, AgentError> {
        let max_output_tokens = st.req.policy.max_output_tokens;
        let cap = Self::completion_cap(st, max_output_tokens)?;
        // Without an explicit cap a large budget is left to the provider's default
        // output limit; `charge_usage` still enforces it after the response.
        let max_tokens = if max_output_tokens.is_some() {
            cap
        } else {
            cap.filter(|cap| *cap <= MAX_BUDGET_DERIVED_CAP)
        };
        Ok(LlmRequest {
            provider: Arc::clone(&st.req.provider),
            model: Arc::clone(&st.req.model),
            effort: st.req.effort,
            // A seeded run carries its prompt as the last history message.
            prompt: if st.req.history.is_empty() {
                Arc::clone(&st.req.initial_prompt)
            } else {
                Arc::from("")
            },
            system: st.req.system.clone(),
            temperature: None,
            max_tokens,
            messages: st.history.snapshot(),
            tools: Arc::clone(&st.declared_tools),
            prompt_cache: st.req.middleware.prompt_cache,
            endpoint: st.req.endpoint.clone(),
            retry: st.req.retry,
            deadline: st.req.deadline,
            cache_telemetry: st.req.middleware.cache_telemetry.is_some(),
        })
    }

    /// Returns the provider copy and, under `context_budget`, its uncalibrated estimate.
    pub(super) async fn prepare_llm_request(
        &self,
        st: &RunState<'_>,
        mut llm_req: LlmRequest,
        kind: RequestKind,
    ) -> Result<(LlmRequest, Option<u32>), AgentError> {
        let req = st.req;
        let require_respond = kind.require_respond();
        let middleware = &req.middleware;
        if let Some(settings) = &middleware.context_budget {
            llm_req.tools =
                budget::select_tools(&llm_req, settings, &req.allowed_tools, require_respond)
                    .map_err(AgentError::ContextOverflow)?;
        }
        if middleware.compression.is_some() {
            compress::apply_to_history(&mut llm_req, 0, st.seeded_prefix_len, |name, seeded| {
                self.verbatim_tool_output(st, name, seeded)
            });
        }
        self.protect_provider_request(middleware, &mut llm_req)?;
        let history_len = llm_req.messages.len();
        self.stage_request(st, kind, &mut llm_req).await?;

        let Some(settings) = &middleware.context_budget else {
            return Ok((llm_req, None));
        };
        let allowed = &req.allowed_tools;
        let transport = &self.config.transport;
        let input_bytes = |request: &LlmRequest| transport.estimate_input_bytes(request);
        llm_req = match kind {
            RequestKind::Turn { .. } => st.context.fit_turn(
                &llm_req,
                settings,
                allowed,
                require_respond,
                (history_len, st.history.pinned()),
                &input_bytes,
            ),
            RequestKind::Summary => st
                .context
                .fit_once(&llm_req, settings, allowed, require_respond, &input_bytes)
                .map_err(AgentError::ContextOverflow),
        }?;
        // Fitting only drops whole messages and schemas from the protected copy, so it stays protected.
        let estimated_input_tokens = st.context.estimate(&llm_req, &input_bytes);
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
        st: &RunState<'_>,
        name: &str,
        seeded: bool,
    ) -> bool {
        if !seeded {
            let declared = st.wire_to_declared.get(name).copied().unwrap_or(name);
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

    pub(super) fn protect_llm_response(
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
        self.protect_text(&req.middleware, &mut prompt)?;
        Ok(self.excerpt_for_wire(&prompt))
    }
}
