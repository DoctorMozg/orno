//! [`Agent`] implementation for [`LoopAgent`]: the iteration loop,
//! tool dispatch and final-answer assembly.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Map, Value};
use tracing::{debug, info, instrument, warn};

use crate::agent::output_schema::{
    OutputContract, OutputSchema, RESPOND_TOOL, Verdict, final_turn_notice, invalid_args_feedback,
    missing_respond_feedback, reserved_turn_feedback,
};
use crate::agent::{Agent, AgentOutput, AgentRequest, BudgetScope};
use crate::error::{AgentError, LlmError};
use crate::events::failure::NOT_LISTED_REASON;
use crate::events::redactor::Keep;
use crate::events::{BudgetKind, Event, LlmFailure, ToolDenialCode};
use crate::llm::{LlmRequest, LlmResponse, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall};
use crate::middleware::budget::{self, ContextBudgetError, ContextFit};
use crate::middleware::privacy::{BlockReason, Boundary, Decision, Disposition, Payload};
use crate::middleware::{ResolvedMiddleware, compress};
use crate::pipeline::{DEFAULT_OUTPUT_CORRECTIONS, DenialRecovery, OnIterationLimit};
use crate::tool::mcp_handler::{check_json_cap, check_rendered_json};
use crate::tool::net_guard::DomainRules;
use crate::tool::{StateHandle, ToolEffect, ToolInvocation};
use crate::util::spill::{Fit, head_tail_of};

use super::history::History;
use super::policy::{Denial, ToolCall, ToolFeedback};
use super::spill::{NodeSpill, Readers};
use super::{LoopAgent, SUBAGENT_PREFIX, wire_name};

/// Appended to the last tool result before the final turn under `wrap_up`.
const WRAP_UP_NOTICE: &str = "This is your last turn: calling a tool on it fails the task. \
     Answer now in plain text with what you have and say what is left unfinished.";

/// Per-call cap on tool output appended to the history when the policy
/// sets none.
const DEFAULT_MAX_TOOL_OUTPUT_BYTES: usize = 256 * 1024;

/// Largest remaining token budget sent as `max_tokens`; providers reject caps
/// above a model's output limit, which multi-million run budgets exceed.
const MAX_BUDGET_DERIVED_CAP: u32 = 16_384;

/// `None` for an empty buffer so pipelines that never call `SetState`
/// keep the same result shape; a poisoned lock also reads as
/// `None` because a partial buffer would be worse than none.
fn final_state(buf: &Mutex<Value>) -> Option<Value> {
    let guard = buf.lock().ok()?;
    match &*guard {
        Value::Object(m) if m.is_empty() => None,
        other => Some(other.clone()),
    }
}

/// What dispatching one tool call decided.
enum Dispatched {
    Continue(ToolFeedback),
    /// A valid `Respond` call; the carried value is the final answer.
    Responded(Value),
}

/// With an output contract, the loop corrects an empty reply like any reply
/// that skipped `Respond`; without one there is nothing to use.
fn reject_empty_reply(kind: RequestKind, response: &LlmResponse) -> Result<(), AgentError> {
    if kind.require_respond() || !response.content.is_empty() || !response.tool_calls.is_empty() {
        return Ok(());
    }
    let finish_reason = response.finish_reason.as_deref().unwrap_or("unknown");
    warn!(finish_reason, "provider returned an empty reply");
    Err(AgentError::Llm(LlmError::ParseError(format!(
        "provider returned no text content (finish_reason: {finish_reason})"
    ))))
}

/// What a model request is for. Only conversation turns move the context cut.
#[derive(Debug, Clone, Copy)]
pub(super) enum RequestKind {
    Turn { require_respond: bool },
    Summary,
}

impl RequestKind {
    fn require_respond(self) -> bool {
        matches!(
            self,
            Self::Turn {
                require_respond: true
            }
        )
    }
}

/// Inputs fixed for the whole `run` plus the history that grows with it.
pub(super) struct RunState<'a> {
    pub(super) run_id: &'a str,
    pub(super) node_id: &'a str,
    pub(super) req: &'a AgentRequest,
    state_buffer: &'a Mutex<Value>,
    declared_tools: Arc<Vec<OrnoChatTool>>,
    wire_to_declared: HashMap<String, String>,
    pub(super) history: History,
    /// Calibration and eviction cut for `context_budget`, kept across turns.
    pub(super) context: ContextFit,
    budget: Arc<BudgetScope>,
    /// Spent `max_parse_retries` allowance: counted per run, not per turn.
    parse_retries_used: u8,
    /// `Some` when the request carries an `output_schema`.
    output: Option<OutputContract>,
    /// Zero-based index of the iteration in progress.
    iteration: u32,
    /// Where oversized tool output goes, when spilling is on for this node.
    spill: Option<NodeSpill>,
}

impl RunState<'_> {
    fn model_output_cap(&self) -> usize {
        self.req
            .policy
            .max_tool_output_bytes
            .unwrap_or(DEFAULT_MAX_TOOL_OUTPUT_BYTES)
    }

    /// Under `output_schema` the last iteration and the last tool call are
    /// kept for `Respond`, so a run that explored too long still answers.
    fn respond_only_at(&self, iteration: u32) -> bool {
        self.output.is_some()
            && (iteration.saturating_add(1) >= self.req.policy.max_iterations
                || self.budget.tool_calls_free(false) == Some(0))
    }

    /// Whether `iteration` is the last one and `on_iteration_limit` asks the
    /// model to answer on it instead of calling more tools.
    fn wraps_up_at(&self, iteration: u32) -> bool {
        self.req.policy.on_iteration_limit == OnIterationLimit::WrapUp
            && iteration.saturating_add(1) == self.req.policy.max_iterations
    }

    /// Whether a call that would itself hold back `held` calls must not run,
    /// so every loop on the chain keeps a call for its answer. A call the
    /// plain budget cannot fit still fails with `BudgetExceeded`.
    fn kept_for_answers(&self, held: u32) -> bool {
        if self.respond_only_at(self.iteration) {
            return true;
        }
        let fits = self
            .budget
            .tool_calls_remaining()
            .is_none_or(|left| left > 0);
        fits && self
            .budget
            .tool_calls_free(false)
            .is_some_and(|free| free <= held)
    }
}

#[async_trait]
impl Agent for LoopAgent {
    #[instrument(
        skip(self, req),
        fields(
            node.id = %node_id,
            pipeline.run_id = %run_id,
            llm.provider = %self.safe_diagnostic(&req.middleware, &req.provider),
            llm.model = %self.safe_diagnostic(&req.middleware, &req.model),
            agent.depth = req.depth,
        ),
    )]
    async fn run(
        &self,
        run_id: &str,
        node_id: &str,
        req: AgentRequest,
    ) -> Result<AgentOutput, AgentError> {
        self.validate_request(&req)?;

        // One buffer per `run`: a subagent's `run` gets its own, so child
        // state never leaks into the parent.
        let state_buffer = Mutex::new(Value::Object(Map::new()));
        let mut st = self.new_run_state(run_id, node_id, &req, &state_buffer)?;
        st.spill = self.open_spill(run_id, node_id, &req).await;
        if st.output.is_some() {
            st.budget.reserve_tool_call();
        }

        for iteration in 0..req.policy.max_iterations {
            if let Some(output) = self.iterate(&mut st, iteration).await? {
                return Ok(output);
            }
        }
        Err(AgentError::IterationLimitExceeded {
            max: req.policy.max_iterations,
        })
    }
}

impl LoopAgent {
    fn validate_request(&self, req: &AgentRequest) -> Result<(), AgentError> {
        if req.policy.max_iterations == 0 {
            return Err(AgentError::InvalidPolicy(
                "max_iterations must be >= 1".to_string(),
            ));
        }

        // Without a root the path-jail is a no-op, so any handler that
        // declares `requires_jail` forces `policy.roots` to be set.
        let uses_jail_tool = req
            .allowed_tools
            .iter()
            .any(|t| self.find_handler(t).is_some_and(|h| h.requires_jail()));
        if uses_jail_tool && req.policy.roots.is_empty() {
            return Err(AgentError::InvalidPolicy(
                "policy.roots must be non-empty when allowed_tools contains \
                 a handler that requires a root jail (Read, Write, Edit, or \
                 any handler overriding requires_jail())"
                    .to_string(),
            ));
        }

        // Fail up-front so the model never sees a schema it cannot call.
        for name in &req.allowed_tools {
            if self.find_handler(name).is_none() {
                return Err(AgentError::UnregisteredTool { name: name.clone() });
            }
        }

        // The model calls tools by wire name, so two declared names sharing one
        // would make the dispatch target ambiguous.
        let mut by_wire: HashMap<String, &str> = HashMap::new();
        for name in &req.allowed_tools {
            let wire = wire_name(name);
            match by_wire.get(&wire) {
                Some(&first) if first != name => {
                    return Err(AgentError::InvalidPolicy(format!(
                        "allowed_tools `{first}` and `{name}` both map to wire name `{wire}`"
                    )));
                },
                Some(_) => {},
                None => {
                    by_wire.insert(wire, name);
                },
            }
        }

        if req.output_schema.is_some() && req.policy.max_tool_calls == 0 {
            return Err(AgentError::InvalidPolicy(
                "max_tool_calls must be >= 1 when output_schema is set: `Respond` counts as a tool call"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// The node's spill dir, only when the agent can read it back: a path it
    /// cannot open is worse than an excerpt.
    async fn open_spill(
        &self,
        run_id: &str,
        node_id: &str,
        req: &AgentRequest,
    ) -> Option<NodeSpill> {
        let base = self.config.spill.as_deref()?;
        let readers = Readers::from_allowed(&req.allowed_tools)?;
        NodeSpill::open(base, run_id, node_id, readers).await
    }

    fn new_run_state<'a>(
        &self,
        run_id: &'a str,
        node_id: &'a str,
        req: &'a AgentRequest,
        state_buffer: &'a Mutex<Value>,
    ) -> Result<RunState<'a>, AgentError> {
        let allowed = || {
            self.config
                .tools
                .iter()
                .filter(|h| req.allowed_tools.iter().any(|n| n == h.name()))
        };
        let output = req
            .output_schema
            .as_ref()
            .map(|schema| {
                let corrections = req
                    .policy
                    .max_output_corrections
                    .unwrap_or(DEFAULT_OUTPUT_CORRECTIONS);
                OutputSchema::compile(schema)
                    .map(|schema| OutputContract::new(schema, corrections))
                    .map_err(|e| {
                        AgentError::InvalidPolicy(format!("agent `{}`: {e}", req.agent_name))
                    })
            })
            .transpose()?;
        let mut declared_tools: Vec<OrnoChatTool> = allowed()
            .map(|h| OrnoChatTool {
                name: wire_name(h.name()),
                description: h.description().to_string(),
                schema: h.schema(),
            })
            .collect();
        declared_tools.extend(output.as_ref().map(OutputContract::tool));
        // The model answers with wire names; handlers are registered under
        // their declared names.
        let wire_to_declared = allowed()
            .map(|h| (wire_name(h.name()), h.name().to_string()))
            .collect();

        Ok(RunState {
            run_id,
            node_id,
            req,
            state_buffer,
            declared_tools: Arc::new(declared_tools),
            wire_to_declared,
            history: History::new(),
            context: ContextFit::default(),
            // Linked to the parent scope so child spend counts against
            // every ancestor's limits.
            budget: BudgetScope::new(
                req.policy.max_total_tokens,
                req.policy.max_cost_usd,
                req.policy.max_tool_calls,
                req.parent_budget.clone(),
            ),
            parse_retries_used: 0,
            output,
            iteration: 0,
            spill: None,
        })
    }

    /// A reply without tool calls ends the run, unless `output_schema` still
    /// waits for `Respond`; then the model is reminded and the loop goes on.
    async fn finish_without_calls(
        &self,
        st: &mut RunState<'_>,
        response: LlmResponse,
        iteration: u32,
    ) -> Result<Option<AgentOutput>, AgentError> {
        let Some(contract) = st.output.as_mut() else {
            return Ok(Some(Self::finish(st, response, iteration, None)));
        };
        match contract.missing_respond() {
            Verdict::Retry(_) => {
                warn!(
                    finish_reason = response.finish_reason.as_deref().unwrap_or("unknown"),
                    empty = response.content.is_empty(),
                    "agent finished without calling `Respond`, which output_schema requires",
                );
                if !response.content.is_empty() {
                    st.history.push(OrnoChatMessage::Assistant {
                        content: response.content,
                    });
                }
                let mut content = missing_respond_feedback();
                self.protect_text(&st.req.middleware, &mut content)?;
                st.history.push(OrnoChatMessage::User { content });
                self.compact_history(st).await?;
                Ok(None)
            },
            Verdict::Exhausted(errors) => Err(self.schema_violation(&st.req.middleware, errors)),
            Verdict::Accepted => unreachable!("a missing Respond is never accepted"),
        }
    }

    async fn iterate(
        &self,
        st: &mut RunState<'_>,
        iteration: u32,
    ) -> Result<Option<AgentOutput>, AgentError> {
        st.iteration = iteration;
        self.config
            .sink
            .record(Event::AgentIterationStarted {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                // Only agent calls drive a `LoopAgent`.
                node_kind: "agent".to_string(),
                iteration,
            })
            .await;

        let response = self.request_llm(st).await?;

        if response.tool_calls.is_empty() {
            return self.finish_without_calls(st, response, iteration).await;
        }

        let mut calls = Vec::with_capacity(response.tool_calls.len());
        let mut results = Vec::with_capacity(response.tool_calls.len());
        for tool_call in &response.tool_calls {
            match self.dispatch_tool(st, tool_call).await? {
                Dispatched::Responded(value) => {
                    return Ok(Some(Self::finish(st, response, iteration, Some(value))));
                },
                Dispatched::Continue(feedback) => {
                    results.push(self.record_tool_feedback(st, &feedback).await?);
                    calls.push(feedback.call);
                },
            }
        }
        let next = iteration.saturating_add(1);
        let notice = if st.respond_only_at(next) {
            Some(final_turn_notice())
        } else if st.wraps_up_at(next) {
            Some(WRAP_UP_NOTICE.to_owned())
        } else {
            None
        };
        if let Some(notice) = notice
            && let Some(OrnoChatMessage::ToolResult { content, .. }) = results.last_mut()
        {
            content.push_str("\n\n");
            content.push_str(&notice);
        }
        // Add the full paired turn before history compaction can inspect it.
        st.history.push(OrnoChatMessage::ToolCalls {
            calls,
            reasoning: response.reasoning,
        });
        for result in results {
            st.history.push(result);
        }
        self.compact_history(st).await?;
        Ok(None)
    }

    /// Completion cap for the next call: what is left on the tightest limit
    /// up the chain, lowered to `ceiling` when one is given. A spent budget
    /// fails here, before an uncapped, billable call.
    pub(super) fn completion_cap(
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

    fn build_llm_request(st: &RunState<'_>) -> Result<LlmRequest, AgentError> {
        // A large budget is left to the provider's default output cap; it is
        // still enforced after the response by `charge_usage`.
        let max_tokens =
            Self::completion_cap(st, None)?.filter(|cap| *cap <= MAX_BUDGET_DERIVED_CAP);
        Ok(LlmRequest {
            provider: Arc::clone(&st.req.provider),
            model: Arc::clone(&st.req.model),
            effort: st.req.effort,
            prompt: Arc::clone(&st.req.initial_prompt),
            system: st.req.system.clone(),
            temperature: None,
            max_tokens,
            messages: st.history.snapshot(),
            tools: Arc::clone(&st.declared_tools),
            prompt_cache: st.req.middleware.prompt_cache,
            endpoint: st.req.endpoint.clone(),
        })
    }

    async fn request_llm(&self, st: &RunState<'_>) -> Result<LlmResponse, AgentError> {
        let llm_req = Self::build_llm_request(st)?;
        let kind = RequestKind::Turn {
            require_respond: st.output.is_some(),
        };
        self.send_llm(st, llm_req, kind).await
    }

    /// Returns the provider copy and, under `context_budget`, its uncalibrated estimate.
    fn prepare_llm_request(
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
        if let Some(settings) = middleware.compression {
            compress::apply(&mut llm_req, settings, 0);
        }
        self.protect_provider_request(middleware, &mut llm_req)?;

        let Some(settings) = &middleware.context_budget else {
            return Ok((llm_req, None));
        };
        let allowed = &req.allowed_tools;
        llm_req = match kind {
            RequestKind::Turn { .. } => {
                st.context
                    .fit_turn(&llm_req, settings, allowed, require_respond)
            },
            RequestKind::Summary => {
                st.context
                    .fit_once(&llm_req, settings, allowed, require_respond)
            },
        }
        .map_err(AgentError::ContextOverflow)?;
        self.protect_provider_request(middleware, &mut llm_req)?;

        let estimated_input_tokens = st.context.estimate(&llm_req);
        let available_input_tokens = settings.window_tokens - settings.completion_reserve;
        if estimated_input_tokens > available_input_tokens {
            return Err(AgentError::ContextOverflow(
                ContextBudgetError::ProtectedInputOverflow {
                    estimated_input_tokens,
                    available_input_tokens,
                },
            ));
        }
        llm_req.max_tokens = llm_req
            .max_tokens
            .map(|cap| cap.min(settings.window_tokens - estimated_input_tokens));
        let uncalibrated = budget::estimate_input_tokens(&llm_req);
        Ok((llm_req, Some(uncalibrated)))
    }

    fn protect_llm_response(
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
        Ok(())
    }

    /// Prepares the provider copy, pairs started requests with a terminal event,
    /// and accounts for every paid response.
    pub(super) async fn send_llm(
        &self,
        st: &RunState<'_>,
        llm_req: LlmRequest,
        kind: RequestKind,
    ) -> Result<LlmResponse, AgentError> {
        let req = st.req;
        let (llm_req, estimated_input_tokens) = self.prepare_llm_request(st, llm_req, kind)?;
        let prompt_excerpt = self.excerpt_for_wire(&llm_req.prompt);
        let system_excerpt = llm_req.system.as_deref().map(|s| self.excerpt_for_wire(s));
        let transport = &self.config.transport;
        let completion = if req.middleware.pii.is_some() {
            transport
                .prepare_protected(llm_req, &req.middleware)
                .await?
        } else {
            transport.complete(llm_req)
        };
        self.config
            .sink
            .record(Event::LlmRequestStarted {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                provider: req.provider.to_string(),
                model: req.model.to_string(),
                prompt_excerpt,
                system_excerpt,
            })
            .await;

        let mut response = match completion.await {
            Ok(resp) => resp,
            Err(err) => return Err(self.report_llm_error(st, err).await),
        };

        if let (Some(estimated), Some(usage)) = (estimated_input_tokens, &response.usage) {
            st.context.observe(estimated, usage.prompt_tokens);
        }
        // A received reply can be billable even when privacy blocks its payload.
        let charged = Self::charge_usage(st, &response);
        let protection = self.protect_llm_response(&req.middleware, &mut response);
        let (finish_reason, content_excerpt) = if protection.is_ok() {
            (
                response.finish_reason.clone(),
                self.excerpt_for_wire(&response.content),
            )
        } else {
            (None, String::new())
        };
        self.config
            .sink
            .record(Event::LlmResponseReceived {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                finish_reason,
                usage: response.usage.clone(),
                reported_usage: req.middleware.cache_telemetry.and(response.reported_usage),
                cost_usd: Self::response_cost(st, &response),
                content_excerpt,
            })
            .await;
        protection?;
        charged?;
        reject_empty_reply(kind, &response)?;
        Ok(response)
    }

    async fn report_llm_error(&self, st: &RunState<'_>, error: LlmError) -> AgentError {
        let req = st.req;
        let error = self.protect_llm_error(&req.middleware, error);
        let failure = LlmFailure::from_llm_error(
            &error,
            &self.config.redactor,
            self.config.body_excerpt_max_bytes,
        );
        self.config
            .sink
            .record(Event::LlmRequestFailed {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                provider: req.provider.to_string(),
                model: req.model.to_string(),
                failure,
            })
            .await;
        // The body becomes the node failure message, and providers can echo
        // request headers back in it.
        let error = match error {
            LlmError::ApiError {
                provider,
                status,
                body,
            } => LlmError::ApiError {
                provider,
                status,
                body: self.config.redactor.redact(&body).into_owned(),
            },
            other => other,
        };
        AgentError::from(error)
    }

    /// `None` without a price or without reported usage.
    fn response_cost(st: &RunState<'_>, response: &LlmResponse) -> Option<f64> {
        let (price, usage) = st.req.price.zip(response.usage.as_ref())?;
        Some(price.cost_usd(usage))
    }

    fn charge_usage(st: &RunState<'_>, response: &LlmResponse) -> Result<(), AgentError> {
        if let Some(usage) = &response.usage {
            st.budget.record_split(
                u64::from(usage.prompt_tokens),
                u64::from(usage.completion_tokens),
            );
            let charged = st.req.price.map_or(u64::from(usage.total_tokens), |price| {
                price.budget_tokens(usage)
            });
            let token_charge = st.budget.charge_tokens(charged);
            let cost_charge =
                Self::response_cost(st, response).map(|cost| st.budget.charge_cost(cost));
            if cost_charge.is_none()
                && let Some(remaining) = st.budget.cost_remaining_usd()
            {
                warn!(
                    budget.cost_remaining_usd = remaining,
                    llm.provider = %st.req.provider,
                    llm.model = %st.req.model,
                    "agent has no price; cost budget enforcement is degraded for this response",
                );
            }
            token_charge
                .and(cost_charge.unwrap_or(Ok(())))
                .map_err(|kind| AgentError::BudgetExceeded { kind })?;
        } else if st.budget.tokens_remaining().is_some() || st.budget.cost_remaining_usd().is_some()
        {
            // Checks the whole chain: an uncapped child still spends its
            // parent's budget, which this response cannot be charged against.
            warn!(
                budget.tokens_remaining = st.budget.tokens_remaining(),
                budget.cost_remaining_usd = st.budget.cost_remaining_usd(),
                llm.provider = %st.req.provider,
                llm.model = %st.req.model,
                "provider returned no usage; token and cost budget enforcement is degraded for this response",
            );
        }
        Ok(())
    }

    fn schema_violation(&self, middleware: &ResolvedMiddleware, errors: Vec<String>) -> AgentError {
        warn!(
            output.errors = errors.len(),
            "output_schema correction budget spent; failing the run"
        );
        AgentError::OutputSchemaViolation {
            errors: errors
                .into_iter()
                .map(|error| self.safe_diagnostic(middleware, &error))
                .collect(),
        }
    }

    /// `json` is the validated `Respond` value; the call's text output is
    /// then its compact serialization, so callers that read `output`
    /// still see the answer.
    fn finish(
        st: &RunState<'_>,
        response: LlmResponse,
        iteration: u32,
        json: Option<Value>,
    ) -> AgentOutput {
        AgentOutput {
            content: json.as_ref().map_or(response.content, Value::to_string),
            finish_reason: response.finish_reason,
            usage: response.usage,
            iterations: iteration,
            total_tokens: st.budget.tokens_used(),
            input_tokens: st.budget.input_tokens_used(),
            output_tokens: st.budget.output_tokens_used(),
            total_cost_usd: st.req.price.map(|_| st.budget.cost_used_usd()),
            state: final_state(st.state_buffer),
            json,
        }
    }

    /// Records the `not_listed` denial for a tool outside `allowed_tools`. It
    /// ends the call unless `on_unknown_tool` is `feedback`.
    async fn refuse_unlisted(
        &self,
        st: &RunState<'_>,
        tool_call: &OrnoChatToolCall,
        tool_name: &str,
    ) -> Result<ToolFeedback, AgentError> {
        // The model chose this name, so it can carry private data.
        self.apply_privacy(
            &st.req.middleware,
            Payload::Text(&mut tool_name.to_owned()),
            Boundary::Identity,
        )?;
        let terminal = st.req.policy.on_unknown_tool == DenialRecovery::Fail;
        self.record_denial(Denial {
            run_id: st.run_id,
            node_id: st.node_id,
            declared: &self.config.redactor.redact(tool_name),
            reason: NOT_LISTED_REASON,
            code: ToolDenialCode::NotListed,
            terminal,
        })
        .await;
        if terminal {
            return Err(AgentError::UnknownToolCalled {
                name: tool_name.to_owned(),
            });
        }
        let mut call = tool_call.clone();
        self.protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
        Ok(ToolFeedback {
            call,
            content: format!("denied: {NOT_LISTED_REASON}; call one of the tools you were given"),
        })
    }

    /// Runs one authorized call and prepares its paired history messages.
    async fn dispatch_tool(
        &self,
        st: &mut RunState<'_>,
        tool_call: &OrnoChatToolCall,
    ) -> Result<Dispatched, AgentError> {
        let tool_name = st
            .wire_to_declared
            .get(&tool_call.fn_name)
            .map_or(tool_call.fn_name.as_str(), String::as_str);
        let allowed = st.req.allowed_tools.iter().any(|n| n == tool_name);
        let held = self
            .find_handler(tool_name)
            .map_or(0, |h| h.reserved_tool_calls());
        // Not charged, so the calls it would have taken stay free for answers.
        if allowed && st.kept_for_answers(held) {
            info!(tool.name = %tool_name, "tool call not run: the calls left are kept for answers");
            let mut call = tool_call.clone();
            self.protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
            return Ok(Dispatched::Continue(ToolFeedback {
                call,
                content: reserved_turn_feedback(st.output.is_some()),
            }));
        }
        // A retried `Respond` may spend this loop's hold but never an ancestor's.
        if st.output.is_some()
            && tool_call.fn_name == RESPOND_TOOL
            && st.budget.tool_calls_free(true) == Some(0)
        {
            return Err(AgentError::BudgetExceeded {
                kind: BudgetKind::ToolCalls,
            });
        }

        st.budget
            .charge_tool_call()
            .map_err(|kind| AgentError::BudgetExceeded { kind })?;

        // `Respond` is not in `allowed_tools`, so it is intercepted before
        // the allowlist check below.
        if st.output.is_some() && tool_call.fn_name == RESPOND_TOOL {
            return self.dispatch_respond(st, tool_call).await;
        }

        // The fallback above lets an unallowed wire name through, and
        // `find_handler` searches every registered handler, so the
        // allowlist is enforced here.
        if !allowed {
            let mut feedback = self.refuse_unlisted(st, tool_call, tool_name).await?;
            self.protect_text(&st.req.middleware, &mut feedback.content)?;
            return Ok(Dispatched::Continue(feedback));
        }

        let mut feedback = if let Some(content) = self.subagent_depth_denial(st, tool_name).await {
            let mut call = tool_call.clone();
            self.protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
            ToolFeedback { call, content }
        } else {
            // Copied out because `invoke_tool` already borrows `st`.
            let mut parse_retries_used = st.parse_retries_used;
            let content = self
                .invoke_tool(st, tool_name, tool_call, &mut parse_retries_used)
                .await;
            st.parse_retries_used = parse_retries_used;
            content?
        };

        self.protect_text(&st.req.middleware, &mut feedback.content)?;
        Ok(Dispatched::Continue(feedback))
    }

    /// Validates a `Respond` call against the output schema. A valid call
    /// ends the run; an invalid one is fed back until the correction budget
    /// is spent.
    async fn dispatch_respond(
        &self,
        st: &mut RunState<'_>,
        tool_call: &OrnoChatToolCall,
    ) -> Result<Dispatched, AgentError> {
        let Some(contract) = st.output.as_mut() else {
            return Err(AgentError::UnknownToolCalled {
                name: tool_call.fn_name.clone(),
            });
        };
        let middleware = &st.req.middleware;
        let mut call = tool_call.clone();
        let verdict = if let Some(settings) = &middleware.pii {
            let mut decision = self.apply_privacy(
                middleware,
                Payload::Json(&mut call.fn_arguments),
                Boundary::Content,
            )?;
            let original_valid = contract.is_valid(&tool_call.fn_arguments);
            if original_valid {
                if decision.disposition == Disposition::Redacted
                    && !contract.is_valid(&call.fn_arguments)
                {
                    decision.disposition = Disposition::Blocked(BlockReason::Schema);
                    return Err(AgentError::PrivacyBlocked { decision });
                }
                Verdict::Accepted
            } else if !settings.fields.is_empty() || decision.disposition == Disposition::Redacted {
                // A rewrite can change which constraints fail. Diagnose the original
                // submission using the schema's paths without formatting its values.
                contract.reject_protected(&tool_call.fn_arguments)
            } else {
                contract.judge(&call.fn_arguments)
            }
        } else {
            contract.judge(&call.fn_arguments)
        };
        match verdict {
            Verdict::Accepted => {
                self.record_tool_call(st, &call, &call.fn_arguments.to_string())
                    .await;
                Ok(Dispatched::Responded(call.fn_arguments))
            },
            Verdict::Retry(errors) => {
                warn!(
                    output.errors = errors.len(),
                    "Respond arguments rejected by output_schema; feeding the errors back"
                );
                let mut feedback = invalid_args_feedback(&errors);
                self.protect_text(middleware, &mut feedback)?;
                self.config.redactor.redact_json(&mut call.fn_arguments);
                Ok(Dispatched::Continue(ToolFeedback {
                    call,
                    content: feedback,
                }))
            },
            Verdict::Exhausted(errors) => Err(self.schema_violation(middleware, errors)),
        }
    }

    async fn record_tool_feedback(
        &self,
        st: &RunState<'_>,
        feedback: &ToolFeedback,
    ) -> Result<OrnoChatMessage, AgentError> {
        let cap = st.model_output_cap();
        let tool_name = st
            .wire_to_declared
            .get(&feedback.call.fn_name)
            .map_or(feedback.call.fn_name.as_str(), String::as_str);
        let middleware = &st.req.middleware;
        let content = if middleware.pii.is_some() && tool_name.starts_with("mcp.") {
            // Structured replies are checked against their capped form, so
            // they keep the plain head cut and are never spilled.
            self.bound_mcp_feedback(middleware, &feedback.content, cap)?
        } else {
            self.fit_tool_output(st, feedback, cap).await
        };
        self.record_tool_call(st, &feedback.call, &feedback.content)
            .await;
        Ok(OrnoChatMessage::ToolResult {
            call_id: feedback.call.call_id.clone(),
            content,
        })
    }

    /// Fit a tool result into `cap`. The text is redacted whole first, so a
    /// secret cut by the excerpt or written to a spill file cannot survive.
    /// Output over the cap is saved in full when the node can spill.
    async fn fit_tool_output(
        &self,
        st: &RunState<'_>,
        feedback: &ToolFeedback,
        cap: usize,
    ) -> String {
        let redacted = self.config.redactor.redact(&feedback.content);
        if redacted.len() <= cap {
            return redacted.into_owned();
        }
        if let Some(spill) = st.spill.as_ref().filter(|spill| spill.fits(cap)) {
            match spill.save(&feedback.call.call_id, &redacted).await {
                Ok(path) => {
                    debug!(
                        tool.call_id = %feedback.call.call_id,
                        spill.path = %path.display(),
                        output.bytes = redacted.len(),
                        output.cap = cap,
                        "tool output spilled to a file",
                    );
                    return spill.feedback(&redacted, cap, &path);
                },
                Err(e) => warn!(
                    tool.call_id = %feedback.call.call_id,
                    error = %e,
                    "could not spill tool output; sending an excerpt",
                ),
            }
        }
        debug!(
            tool.call_id = %feedback.call.call_id,
            output.bytes = redacted.len(),
            output.cap = cap,
            "tool output cut to a head and tail excerpt",
        );
        head_tail_of(
            &redacted,
            Fit {
                budget: cap,
                head_pct: 50,
                counted: false,
            },
        )
    }

    pub(super) fn bound_mcp_feedback(
        &self,
        middleware: &ResolvedMiddleware,
        rendered: &str,
        cap: usize,
    ) -> Result<String, AgentError> {
        let mut content = self
            .config
            .redactor
            .redact_bounded(rendered, cap, Keep::Head);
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
            check_rendered_json(rendered, &content, middleware, &self.config.redactor)
                .map_err(|decision| AgentError::PrivacyBlocked { decision })?;
        }
        Ok(content)
    }

    async fn record_tool_call(
        &self,
        st: &RunState<'_>,
        tool_call: &OrnoChatToolCall,
        result_content: &str,
    ) {
        self.config
            .sink
            .record(Event::ToolCallRecorded {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                tool_name: tool_call.fn_name.clone(),
                call_id: tool_call.call_id.clone(),
                input_excerpt: self.excerpt_for_wire(
                    &serde_json::to_string(&tool_call.fn_arguments).unwrap_or_default(),
                ),
                output_excerpt: self.excerpt_for_wire(result_content),
            })
            .await;
    }

    /// The denial string fed back to the model when a subagent call would
    /// exceed `max_subagent_depth`; the child loop is never entered then.
    async fn subagent_depth_denial(&self, st: &RunState<'_>, tool_name: &str) -> Option<String> {
        let child_agent = tool_name.strip_prefix(SUBAGENT_PREFIX)?;
        let child_depth = st.req.depth.saturating_add(1);
        // `max_subagent_depth` counts the levels of delegation still allowed
        // below this agent, so it is compared with 1, not with the absolute depth.
        let max_depth = st.req.policy.max_subagent_depth;
        if max_depth >= 1 {
            return None;
        }
        self.config
            .sink
            .record(Event::SubagentDepthExceeded {
                run_id: st.run_id.to_string(),
                parent_node_id: st.node_id.to_string(),
                attempted_child_agent: child_agent.to_string(),
                depth_attempted: child_depth,
                max_depth,
            })
            .await;
        Some(format!(
            "denied: subagent `{child_agent}` would run at depth {child_depth}, \
             exceeding max_subagent_depth={max_depth}",
        ))
    }

    async fn invoke_tool(
        &self,
        st: &RunState<'_>,
        tool_name: &str,
        tool_call: &OrnoChatToolCall,
        parse_retries_used: &mut u8,
    ) -> Result<ToolFeedback, AgentError> {
        let handler = self
            .find_handler(tool_name)
            .ok_or_else(|| AgentError::UnregisteredTool {
                name: tool_name.to_owned(),
            })?;
        // The read-only file tools may also open the node's spill dir; every
        // other handler, `Write` and `Edit` included, keeps the agent's own roots.
        let spill_roots;
        let roots = match &st.spill {
            Some(spill) if handler.effect() == ToolEffect::ReadOnly && handler.requires_jail() => {
                spill_roots = spill.read_roots(&st.req.policy.roots);
                spill_roots.as_slice()
            },
            _ => st.req.policy.roots.as_slice(),
        };
        let inv = ToolInvocation {
            run_id: st.run_id,
            node_id: st.node_id,
            call_id: &tool_call.call_id,
            depth: st.req.depth,
            state_handle: Some(StateHandle::new(st.state_buffer)),
            budget: Some(Arc::clone(&st.budget)),
            roots,
            domains: DomainRules {
                allowed: &st.req.policy.allowed_domains,
                blocked: &st.req.policy.blocked_domains,
            },
            sandbox: st.req.policy.sandbox.as_ref(),
            middleware: Some(&st.req.middleware),
            redactor: Some(&self.config.redactor),
            output_cap: Some(st.model_output_cap()),
            spill_dir: st.spill.as_ref().map(NodeSpill::dir),
        };
        let call = ToolCall {
            handler: handler.as_ref(),
            tool_call,
            policy: &st.req.policy,
            middleware: &st.req.middleware,
            model_cap: st.model_output_cap(),
        };
        self.invoke_with_parse_retry(&call, inv, parse_retries_used)
            .await
    }
}
