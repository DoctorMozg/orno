//! [`Agent`] implementation for [`LoopAgent`]: the iteration loop,
//! tool dispatch and final-answer assembly.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use serde_json::{Map, Value};
use tracing::{debug, info, instrument, warn};

use crate::agent::cancel::{answer_unless_cancelled, unless_cancelled};
use crate::agent::output_schema::{
    OutputContract, OutputSchema, RESPOND_TOOL, Verdict, final_turn_notice, invalid_args_feedback,
    missing_respond_feedback, reserved_turn_feedback,
};
use crate::agent::{
    Agent, AgentOutput, AgentPublications, AgentRequest, AgentRun, BudgetScope, CancelSignal,
    RESPOND_ACCEPTED_RESULT, finish_delegation,
};
use crate::error::{AgentError, LlmError, ToolError};
use crate::events::failure::NOT_LISTED_REASON;
use crate::events::redactor::Keep;
use crate::events::{BudgetKind, Event, LlmFailure, ToolDenialCode};
use crate::llm::{
    DestinationPolicy, EffortResolution, LlmRequest, LlmResponse, OrnoChatMessage, OrnoChatTool,
    OrnoChatToolCall, PreparedCompletion, StreamDelta, StreamObserver, Usage,
};
use crate::middleware::budget::{self, ContextBudgetError, ContextFit};
use crate::middleware::cache::CacheTtl;
use crate::middleware::pipeline::{StageAbort, check_response};
use crate::middleware::privacy::{BlockReason, Boundary, Decision, Disposition, Payload};
use crate::middleware::{ResolvedMiddleware, compress};
use crate::pipeline::{DEFAULT_OUTPUT_CORRECTIONS, DenialRecovery, OnIterationLimit};
use crate::tool::{
    CallbackFailure, DomainRules, StateHandle, ToolInvocation, check_json_cap, check_rendered_json,
};

use super::history::History;
use super::hooks::{AssistantTurn, HookAbort, HookContext, LlmCallKind};
use super::policy::{ArgumentValidators, Denial, ToolCall, ToolFeedback};
use super::turns::{OpenBatch, check_seeded_history, opening_turns};
use super::{LoopAgent, check_tool_alias, wire_name};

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

/// Forwards a streamed turn's text deltas and keeps each attempt's last usage
/// snapshot, so spend the reply never reports (failed attempts, a cut stream) is charged.
struct UsageMeter {
    forward: Arc<dyn StreamObserver>,
    attempts: Mutex<Vec<Option<Usage>>>,
}

impl UsageMeter {
    /// A meter for a request that has an observer to stream to.
    fn for_stream(forward: Option<&Arc<dyn StreamObserver>>) -> Option<Self> {
        forward.map(|forward| Self {
            forward: Arc::clone(forward),
            attempts: Mutex::new(Vec::new()),
        })
    }

    /// Last usage of every finished attempt, and the latest attempt's last snapshot.
    fn spent(&self) -> (Vec<Usage>, Option<Usage>) {
        let attempts = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        let Some((latest, finished)) = attempts.split_last() else {
            return (Vec::new(), None);
        };
        (finished.iter().flatten().cloned().collect(), latest.clone())
    }
}

impl StreamObserver for UsageMeter {
    fn on_delta(&self, delta: &StreamDelta) {
        self.forward.on_delta(delta);
    }

    fn on_attempt(&self) {
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(None);
    }

    fn on_usage(&self, usage: &Usage) {
        let mut attempts = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        if attempts.is_empty() {
            attempts.push(None);
        }
        if let Some(last) = attempts.last_mut() {
            *last = Some(usage.clone());
        }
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

    fn call_kind(self) -> LlmCallKind {
        match self {
            Self::Turn { .. } => LlmCallKind::Turn,
            Self::Summary => LlmCallKind::Summary,
        }
    }
}

/// Tells the model its next turn is the last, so it answers instead of calling tools.
fn append_last_turn_notice(result: &mut OrnoChatMessage, notice: &str) {
    if let OrnoChatMessage::ToolResult { content, .. } = result {
        content.push_str("\n\n");
        content.push_str(notice);
    }
}

/// Turns a hook's refusal into the run's terminal error.
fn hook_outcome(
    st: &RunState<'_>,
    hook: &'static str,
    outcome: Result<(), HookAbort>,
) -> Result<(), AgentError> {
    outcome.map_err(|abort| {
        warn!(
            node.id = %st.node_id,
            agent.depth = st.req.depth,
            hook.name = hook,
            // Host-supplied text, unredacted: only its size reaches the logs.
            hook.reason_len = abort.reason.len(),
            "embedder hook aborted the agent run",
        );
        AgentError::HookAborted {
            hook: hook.to_owned(),
            reason: abort.reason,
        }
    })
}

/// Turns a middleware stage's refusal into the run's terminal error.
fn stage_outcome<T>(st: &RunState<'_>, outcome: Result<T, StageAbort>) -> Result<T, AgentError> {
    outcome.map_err(|abort| {
        warn!(
            node.id = %st.node_id,
            agent.depth = st.req.depth,
            middleware.stage = %abort.stage,
            // Stage-supplied text, unredacted: only its size reaches the logs.
            stage.reason_len = abort.reason.len(),
            "middleware stage aborted the model call",
        );
        AgentError::HookAborted {
            hook: abort.stage,
            reason: abort.reason,
        }
    })
}

/// Awaits a hook answer; a cancel already set or arriving while it is pending ends the call.
async fn await_hook(
    st: &RunState<'_>,
    hook: &'static str,
    answer: impl Future<Output = Result<(), HookAbort>>,
) -> Result<(), AgentError> {
    let outcome = if st.req.depth == 0 {
        answer_unless_cancelled(st.req.cancel.as_ref(), answer).await
    } else {
        unless_cancelled(st.req.cancel.as_ref(), answer).await
    };
    let Some(outcome) = outcome else {
        return Err(st.cancelled());
    };
    hook_outcome(st, hook, outcome)
}

/// Inputs fixed for the whole `run` plus the history that grows with it.
pub(super) struct RunState<'a> {
    pub(super) run_id: &'a str,
    pub(super) node_id: &'a str,
    pub(super) req: &'a AgentRequest,
    state_buffer: &'a Mutex<Value>,
    declared_tools: Arc<Vec<OrnoChatTool>>,
    wire_to_declared: HashMap<String, &'a str>,
    pub(super) history: History,
    /// Seeded messages precede new calls, whose tool names come from this run's schemas.
    pub(super) seeded_prefix_len: usize,
    /// Messages this call added to the conversation; compaction never touches it.
    pub(super) transcript: Vec<OrnoChatMessage>,
    /// Calibration and eviction cut for `context_budget`, kept across turns.
    pub(super) context: ContextFit,
    budget: Arc<BudgetScope>,
    /// Spent `max_parse_retries` allowance: counted per run, not per turn.
    parse_retries_used: u8,
    /// `Some` when the request carries an `output_schema`.
    output: Option<OutputContract>,
    /// Zero-based index of the iteration in progress.
    iteration: u32,
    /// The effort the last conversation turn resolved to; `send_llm` only borrows the state.
    last_effort: Mutex<Option<EffortResolution>>,
    validators: ArgumentValidators,
}

impl RunState<'_> {
    fn hook_context(&self) -> HookContext<'_> {
        HookContext {
            run_id: self.run_id,
            node_id: self.node_id,
            agent_name: &self.req.agent_name,
            depth: self.req.depth,
            iteration: self.iteration,
        }
    }

    /// Every checkpoint returns this error at once, so the cancel is logged once per call.
    fn cancelled(&self) -> AgentError {
        info!(
            node.id = %self.node_id,
            agent.iteration = self.iteration,
            "agent call cancelled by the embedder",
        );
        AgentError::Cancelled
    }

    fn check_cancel(&self) -> Result<(), AgentError> {
        if self
            .req
            .cancel
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
        {
            return Err(self.cancelled());
        }
        Ok(())
    }

    fn tool_failure(&self, error: AgentError) -> AgentError {
        match error {
            AgentError::Tool {
                source: ToolError::HookAborted { hook, reason },
                ..
            } => self
                .check_cancel()
                .err()
                .unwrap_or(AgentError::HookAborted { hook, reason }),
            AgentError::Tool {
                source: ToolError::Invocation { ref source, .. },
                ..
            } if matches!(
                source.downcast_ref::<AgentError>(),
                Some(AgentError::Cancelled)
            ) =>
            {
                self.cancelled()
            },
            // The hub can retire a callback, directly or below a subagent, after the select
            // polled the signal.
            AgentError::Tool {
                source: ToolError::Invocation { ref source, .. },
                ..
            } if matches!(
                source.downcast_ref::<CallbackFailure>(),
                Some(CallbackFailure::Retired)
            ) =>
            {
                self.check_cancel().err().unwrap_or(error)
            },
            other => other,
        }
    }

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

    /// The notice for the turn before `next` when `next` is the last one.
    fn last_turn_notice(&self, next: u32) -> Option<String> {
        if self.respond_only_at(next) {
            Some(final_turn_notice())
        } else if self.wraps_up_at(next) {
            Some(WRAP_UP_NOTICE.to_owned())
        } else {
            None
        }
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
    async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
        // One buffer per `run`: a subagent's `run` gets its own, so child
        // state never leaks into the parent.
        let state_buffer = Mutex::new(Value::Object(Map::new()));
        let started = self
            .validate_request(&req)
            .and_then(|names| self.new_run_state(run_id, node_id, &req, (&state_buffer, names)));
        let mut st = match started {
            Ok(st) => st,
            Err(err) => {
                return AgentRun {
                    transcript: opening_turns(&req),
                    result: Err(err),
                };
            },
        };
        let result = AgentPublications::run(self.drive(&mut st)).await;
        AgentRun {
            transcript: st.transcript,
            result,
        }
    }
}

impl LoopAgent {
    async fn drive(&self, st: &mut RunState<'_>) -> Result<AgentOutput, AgentError> {
        // Before seeded-history compaction, which could otherwise reach the model.
        st.check_cancel()?;
        if st.output.is_some() {
            st.budget.reserve_tool_call();
        }
        // A seeded history may already be over the cap before the first request.
        if !st.req.history.is_empty() {
            self.compact_history(st).await?;
        }
        let max_iterations = st.req.policy.max_iterations;
        for iteration in 0..max_iterations {
            if let Some(output) = self.iterate(st, iteration).await? {
                return Ok(output);
            }
        }
        Err(AgentError::IterationLimitExceeded {
            max: max_iterations,
        })
    }

    fn validate_request<'a>(
        &self,
        req: &'a AgentRequest,
    ) -> Result<HashMap<String, &'a str>, AgentError> {
        if req.policy.max_iterations == 0 {
            return Err(AgentError::InvalidPolicy(
                "max_iterations must be >= 1".to_string(),
            ));
        }
        if req.initial_prompt.is_empty() && req.history.is_empty() {
            return Err(AgentError::InvalidPolicy(
                "initial_prompt must be non-empty when history is empty".to_string(),
            ));
        }
        check_seeded_history(&req.history).map_err(AgentError::InvalidPolicy)?;

        let mut registered = HashSet::new();
        for handler in &self.config.tools {
            if !registered.insert(handler.name()) {
                return Err(AgentError::InvalidPolicy(format!(
                    "duplicate registered tool `{}`",
                    handler.name()
                )));
            }
        }

        let mut by_wire = HashMap::new();
        for name in &req.allowed_tools {
            if let Some(reason) =
                check_tool_alias(&mut by_wire, name, req.output_schema.is_some()).next()
            {
                return Err(AgentError::InvalidPolicy(reason));
            }
        }

        // Fail up-front so the model never sees a schema it cannot call.
        for name in &req.allowed_tools {
            let handler = self
                .find_handler(name)
                .ok_or_else(|| AgentError::UnregisteredTool { name: name.clone() })?;
            if handler.requires_jail() && req.policy.roots.is_empty() {
                return Err(AgentError::InvalidPolicy(format!(
                    "policy.roots must be non-empty for tool `{name}`, which requires a root jail"
                )));
            }
        }

        if req.output_schema.is_some() && req.policy.max_tool_calls == 0 {
            return Err(AgentError::InvalidPolicy(
                "max_tool_calls must be >= 1 when output_schema is set: `Respond` counts as a tool call"
                    .to_string(),
            ));
        }
        Ok(by_wire)
    }

    fn new_run_state<'a>(
        &self,
        run_id: &'a str,
        node_id: &'a str,
        req: &'a AgentRequest,
        (state_buffer, wire_to_declared): (&'a Mutex<Value>, HashMap<String, &'a str>),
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
        let mut st = RunState {
            run_id,
            node_id,
            req,
            state_buffer,
            declared_tools: Arc::new(declared_tools),
            wire_to_declared,
            history: History::new(),
            seeded_prefix_len: 0,
            transcript: Vec::new(),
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
            last_effort: Mutex::new(None),
            validators: ArgumentValidators::default(),
        };
        st.open_conversation();
        st.seeded_prefix_len = st.history.snapshot().len();
        Ok(st)
    }

    /// A reply without tool calls ends the run, unless `output_schema` still
    /// waits for `Respond`; then the model is reminded and the loop goes on.
    async fn finish_without_calls(
        &self,
        st: &mut RunState<'_>,
        mut response: LlmResponse,
        iteration: u32,
    ) -> Result<Option<AgentOutput>, AgentError> {
        let raw = std::mem::take(&mut response.raw_blocks);
        let reasoning = std::mem::take(&mut response.reasoning);
        let transcript_reasoning =
            self.transcript_reasoning(&st.req.middleware, st.node_id, &reasoning)?;
        let Some(contract) = st.output.as_mut() else {
            st.transcript.push(OrnoChatMessage::Assistant {
                content: response.content.clone(),
                reasoning: transcript_reasoning,
                raw,
            });
            return Ok(Some(Self::finish(st, response, iteration, None)));
        };
        match contract.missing_respond() {
            Verdict::Retry(_) => {
                warn!(
                    finish_reason = response.finish_reason.as_deref().unwrap_or("unknown"),
                    empty = response.content.is_empty(),
                    "agent finished without calling `Respond`, which output_schema requires",
                );
                // Reasoning or raw blocks alone still make a turn: the provider expects them back.
                if !response.content.is_empty() || !reasoning.is_empty() || !raw.is_empty() {
                    st.push_reply(response.content, reasoning, transcript_reasoning, raw);
                }
                let mut content = missing_respond_feedback();
                self.protect_text(&st.req.middleware, &mut content)?;
                st.push_turn(OrnoChatMessage::user(content));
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
        st.check_cancel()?;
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

        let mut response = self.request_llm(st).await?;

        if response.tool_calls.is_empty() {
            return self.finish_without_calls(st, response, iteration).await;
        }

        let reasoning = std::mem::take(&mut response.reasoning);
        let raw = std::mem::take(&mut response.raw_blocks);
        let transcript_reasoning =
            self.transcript_reasoning(&st.req.middleware, st.node_id, &reasoning)?;
        let turn = AssistantTurn {
            content: &response.content,
            calls: &response.tool_calls,
            reasoning: &reasoning,
            raw: &raw,
        };
        let hooked = self.hook_before_dispatch(st, &turn).await;
        let mut batch = OpenBatch::new(
            response.content.clone(),
            reasoning,
            transcript_reasoning,
            raw,
            response.tool_calls.len(),
        );
        let outcome = match hooked {
            Ok(()) => self.run_batch(st, &response.tool_calls, &mut batch).await,
            Err(err) => Err(err),
        };
        match outcome {
            Err(err) => {
                self.close_interrupted(st, batch, &response.tool_calls);
                return Err(err);
            },
            Ok(Some(answer)) => {
                st.transcript.extend(batch.into_transcript());
                return Ok(Some(Self::finish(st, response, iteration, Some(answer))));
            },
            Ok(None) => {},
        }
        // Add the full paired turn before history compaction can inspect it.
        st.push_batch(batch);
        self.compact_history(st).await?;
        Ok(None)
    }

    /// Runs the turn's calls in order. `Some` is an accepted `Respond`
    /// answer, which ends the turn: later calls in the batch never run.
    async fn run_batch(
        &self,
        st: &mut RunState<'_>,
        tool_calls: &[OrnoChatToolCall],
        batch: &mut OpenBatch,
    ) -> Result<Option<Value>, AgentError> {
        let last = tool_calls.len().saturating_sub(1);
        for (index, tool_call) in tool_calls.iter().enumerate() {
            st.check_cancel()?;
            let (call, result, answer) = match self.dispatch_tool(st, tool_call).await? {
                Dispatched::Responded(answer) => {
                    let mut call = tool_call.clone();
                    call.fn_arguments = answer.clone();
                    let accepted =
                        OrnoChatMessage::tool_result(call.call_id.clone(), RESPOND_ACCEPTED_RESULT);
                    (call, accepted, Some(answer))
                },
                Dispatched::Continue(feedback) => {
                    let (call, mut result) = self.record_tool_feedback(st, feedback).await?;
                    // Applied here so `after_result` sees the message history receives.
                    if index == last
                        && let Some(notice) = st.last_turn_notice(st.iteration.saturating_add(1))
                    {
                        append_last_turn_notice(&mut result, &notice);
                    }
                    (call, result, None)
                },
            };
            let hooked = self
                .hook_after_result(st, &call, &result, answer.is_some())
                .await;
            // Kept on abort too: the call already ran, so its result is not interrupted.
            batch.push(call, result);
            hooked?;
            if answer.is_some() {
                return Ok(answer);
            }
        }
        Ok(None)
    }

    async fn hook_before_llm_call(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
    ) -> Result<(), AgentError> {
        let ctx = st.hook_context();
        let answer = self.hooks.before_llm_call(&ctx, kind.call_kind());
        await_hook(st, "before_llm_call", answer).await?;
        st.check_cancel()
    }

    async fn hook_before_dispatch(
        &self,
        st: &RunState<'_>,
        turn: &AssistantTurn<'_>,
    ) -> Result<(), AgentError> {
        let ctx = st.hook_context();
        let answer = self.hooks.before_dispatch(&ctx, turn);
        await_hook(st, "before_dispatch", answer).await?;
        st.check_cancel()
    }

    /// `responded` marks the result of an accepted `Respond`: its answer already
    /// exists, so a cancel set once the hook allowed no longer fails the call.
    async fn hook_after_result(
        &self,
        st: &RunState<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
        responded: bool,
    ) -> Result<(), AgentError> {
        let ctx = st.hook_context();
        let answer = self.hooks.after_result(&ctx, call, result);
        await_hook(st, "after_result", answer).await?;
        if responded {
            return Ok(());
        }
        st.check_cancel()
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

    async fn request_llm(&self, st: &RunState<'_>) -> Result<LlmResponse, AgentError> {
        let llm_req = Self::build_llm_request(st)?;
        let kind = RequestKind::Turn {
            require_respond: st.output.is_some(),
        };
        self.send_llm(st, llm_req, kind).await
    }

    /// Returns the provider copy and, under `context_budget`, its uncalibrated estimate.
    async fn prepare_llm_request(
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

    pub(super) fn verbatim_tool_output(&self, st: &RunState<'_>, name: &str, seeded: bool) -> bool {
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
        if let Some(handler) = self.find_handler(name) {
            return handler.skip_output_compression();
        }
        let mut aliases = self
            .config
            .tools
            .iter()
            .filter(|handler| wire_name(handler.name()) == name);
        aliases.next().is_some_and(|handler| {
            // A historical alias can predate the current allowlist. Keep ambiguous evidence intact.
            handler.skip_output_compression() || aliases.next().is_some()
        })
    }

    async fn hook_before_llm_request(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        request: &LlmRequest,
    ) -> Result<(), AgentError> {
        let mut observed = LlmRequest {
            endpoint: None,
            ..request.clone()
        };
        let middleware = &st.req.middleware;
        if middleware.pii.is_some() {
            for (index, message) in request.messages.iter().enumerate() {
                let (OrnoChatMessage::Assistant { reasoning, .. }
                | OrnoChatMessage::ToolCalls { reasoning, .. }) = message
                else {
                    continue;
                };
                let protected = self.transcript_reasoning(middleware, st.node_id, reasoning)?;
                if protected != *reasoning {
                    let (OrnoChatMessage::Assistant { reasoning, .. }
                    | OrnoChatMessage::ToolCalls { reasoning, .. }) =
                        &mut Arc::make_mut(&mut observed.messages)[index]
                    else {
                        unreachable!("the request copy preserves message variants");
                    };
                    *reasoning = protected;
                }
            }
        }
        let ctx = st.hook_context();
        let answer = self
            .hooks
            .before_llm_request(&ctx, kind.call_kind(), &observed);
        await_hook(st, "before_llm_request", answer).await?;
        st.check_cancel()
    }

    async fn hook_after_llm_call(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        response: &LlmResponse,
    ) -> Result<(), AgentError> {
        let mut observed = response.clone();
        let middleware = &st.req.middleware;
        for call in &mut observed.tool_calls {
            self.protect_denied_arguments(middleware, &mut call.fn_arguments);
        }
        observed.reasoning =
            self.transcript_reasoning(middleware, st.node_id, &response.reasoning)?;
        observed.usage = Self::event_usage(st.req, response);
        let ctx = st.hook_context();
        let answer = self.hooks.after_llm_call(&ctx, kind.call_kind(), &observed);
        await_hook(st, "after_llm_call", answer).await?;
        st.check_cancel()
    }

    /// Validate the request chain and protect its new text before fitting or dispatch.
    async fn stage_request(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        request: &mut LlmRequest,
    ) -> Result<(), AgentError> {
        if self.stages.is_empty() {
            return Ok(());
        }
        let before = request.clone();
        let staged = self.stages.on_request(kind.call_kind(), request);
        let Some(outcome) = unless_cancelled(st.req.cancel.as_ref(), staged).await else {
            return Err(st.cancelled());
        };
        stage_outcome(st, outcome)?;
        stage_outcome(
            st,
            self.stages.check_request(
                kind.call_kind(),
                !st.req.history.is_empty(),
                &before,
                request,
            ),
        )?;
        let middleware = &st.req.middleware;
        if middleware.pii.is_some() {
            if request.prompt != before.prompt {
                self.protect_request_string(middleware, &mut request.prompt, Boundary::Content)?;
            }
            if request.system != before.system
                && let Some(system) = &mut request.system
            {
                self.protect_request_string(middleware, system, Boundary::Content)?;
            }
            let history_len = before.messages.len();
            drop(before);
            self.protect_messages(middleware, &mut request.messages, history_len)?;
        }
        Ok(())
    }

    /// Runs registered stages on a protected reply, then final egress on what they hand back.
    async fn stage_response(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        response: &mut LlmResponse,
    ) -> Result<(), AgentError> {
        if self.stages.is_empty() {
            return Ok(());
        }
        let before = response.clone();
        let staged = self.stages.on_response(kind.call_kind(), response);
        let Some(outcome) = unless_cancelled(st.req.cancel.as_ref(), staged).await else {
            return Err(st.cancelled());
        };
        stage_outcome(st, outcome)?;
        stage_outcome(st, check_response(&before, response))?;
        let middleware = &st.req.middleware;
        if middleware.pii.is_some() {
            self.protect_text(middleware, &mut response.content)?;
        }
        Ok(())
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
        // Raw blocks reach history and the transcript verbatim, so they are protected here once.
        self.protect_raw_blocks(middleware, &mut response.raw_blocks)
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
        let (llm_req, estimated_input_tokens) = self.prepare_llm_request(st, llm_req, kind).await?;
        self.hook_before_llm_call(st, kind).await?;
        self.hook_before_llm_request(st, kind, &llm_req).await?;
        let prompt_excerpt = self.prompt_excerpt(req, &llm_req)?;
        let system_excerpt = llm_req.system.as_deref().map(|s| self.excerpt_for_wire(s));
        let effort_req = llm_req.effort.is_some().then(|| llm_req.clone());
        let owned_meter = UsageMeter::for_stream(req.stream.as_ref());
        let meter = owned_meter.as_ref();
        let completion = self.prepare_completion(st, llm_req, kind, meter).await?;
        let effort = self.resolve_effort(st, effort_req.as_ref(), kind).await?;
        AgentPublications::record(
            &self.config.sink,
            Event::LlmRequestStarted {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                provider: req.provider.to_string(),
                model: req.model.to_string(),
                prompt_excerpt,
                system_excerpt,
                effort,
            },
            st.req.cancel.as_ref(),
        )
        .await;

        let mut response = self.await_completion(st, completion, meter).await?;

        if let (Some(estimated), Some(usage)) = (estimated_input_tokens, &response.usage) {
            st.context.observe(estimated, usage.input_tokens);
        }
        // A received reply can be billable even when privacy blocks its payload.
        let charged = Self::charge_reply(st, meter, &response);
        let protection = self.protect_llm_response(&req.middleware, &mut response);
        self.record_llm_response(st, &response, protection.is_ok())
            .await;
        protection?;
        charged?;
        self.stage_response(st, kind, &mut response).await?;
        self.hook_after_llm_call(st, kind, &response).await?;
        reject_empty_reply(kind, &response)?;
        Ok(response)
    }

    async fn record_llm_response(
        &self,
        st: &RunState<'_>,
        response: &LlmResponse,
        protected: bool,
    ) {
        let req = st.req;
        let (finish_reason, content_excerpt) = if protected {
            (
                response.finish_reason.clone(),
                self.excerpt_for_wire(&response.content),
            )
        } else {
            (None, String::new())
        };
        AgentPublications::record(
            &self.config.sink,
            Event::LlmResponseReceived {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                finish_reason,
                usage: Self::event_usage(req, response),
                reported_usage: req.middleware.cache_telemetry.and(response.reported_usage),
                cost_usd: Self::response_cost(st, response),
                content_excerpt,
            },
            st.req.cancel.as_ref(),
        )
        .await;
    }

    /// Called after `prepare_completion`, so a protected call resolves through its
    /// checked discovery. A turn's resolution becomes `AgentOutput.effort`.
    async fn resolve_effort(
        &self,
        st: &RunState<'_>,
        llm_req: Option<&LlmRequest>,
        kind: RequestKind,
    ) -> Result<Option<EffortResolution>, AgentError> {
        let Some(llm_req) = llm_req else {
            return Ok(None);
        };
        let policy = DestinationPolicy::from_middleware(Arc::clone(&st.req.middleware));
        let discovery = self.config.transport.resolve_effort(llm_req, &policy);
        // No request has started yet, so a cancel here has no `LlmRequestFailed` to pair.
        let Some(effort) = unless_cancelled(st.req.cancel.as_ref(), discovery).await else {
            return Err(st.cancelled());
        };
        if matches!(kind, RequestKind::Turn { .. })
            && let Ok(mut last) = st.last_effort.lock()
        {
            last.clone_from(&effort);
        }
        Ok(effort)
    }

    /// Starts the model call; a turn streams through `meter` to the request's
    /// observer unless `pii` is set.
    async fn prepare_completion<'a>(
        &'a self,
        st: &'a RunState<'_>,
        llm_req: LlmRequest,
        kind: RequestKind,
        meter: Option<&'a UsageMeter>,
    ) -> Result<PreparedCompletion<'a>, AgentError> {
        let req = st.req;
        let transport = &self.config.transport;
        if req.middleware.pii.is_some() {
            if req.stream.is_some() && matches!(kind, RequestKind::Turn { .. }) {
                // Redaction works on whole replies, so it cannot span stream chunks.
                debug!(node.id = %st.node_id, "pii middleware set, not streaming the turn");
            }
            // Preparation can probe the endpoint; no request has started, so a
            // cancel here has no `LlmRequestFailed` to pair.
            let policy = DestinationPolicy::from_middleware(Arc::clone(&req.middleware));
            let preparation = transport.prepare_protected(llm_req, &policy);
            return unless_cancelled(req.cancel.as_ref(), preparation)
                .await
                .unwrap_or_else(|| Err(st.cancelled()));
        }
        Ok(match (meter, kind) {
            (Some(meter), RequestKind::Turn { .. }) => transport.stream(llm_req, meter),
            _ => transport.complete(llm_req),
        })
    }

    /// A seeded run sends its prompt inside `messages`; the excerpt still
    /// names the new turn, protected like the provider copy.
    fn prompt_excerpt(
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

    /// Every exit but a reply pairs the started request with `LlmRequestFailed`
    /// and charges what the stream reported. A breach there shows through
    /// `over_limit`; the call keeps its transport or cancel error.
    async fn await_completion(
        &self,
        st: &RunState<'_>,
        completion: impl Future<Output = Result<LlmResponse, LlmError>> + Send,
        meter: Option<&UsageMeter>,
    ) -> Result<LlmResponse, AgentError> {
        let outcome = unless_cancelled(st.req.cancel.as_ref(), completion).await;
        if let Some(Ok(response)) = outcome {
            return Ok(response);
        }
        if let Some((mut spent, latest)) = meter.map(UsageMeter::spent) {
            spent.extend(latest);
            if let Err(breach) = Self::charge_spent(st, &spent) {
                debug!(node.id = %st.node_id, error = %breach, "an unfinished stream's usage breached the budget");
            }
        }
        match outcome {
            Some(Err(err)) => Err(self.report_llm_error(st, err).await),
            _ => Err(self.report_llm_cancel(st).await),
        }
    }

    /// Pairs the started request with a failure, since its completion was dropped.
    async fn report_llm_cancel(&self, st: &RunState<'_>) -> AgentError {
        AgentPublications::record(
            &self.config.sink,
            Event::LlmRequestFailed {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                provider: st.req.provider.to_string(),
                model: st.req.model.to_string(),
                failure: LlmFailure::Other {
                    message: "cancelled".to_owned(),
                },
            },
            st.req.cancel.as_ref(),
        )
        .await;
        st.cancelled()
    }

    async fn report_llm_error(&self, st: &RunState<'_>, error: LlmError) -> AgentError {
        let req = st.req;
        let error = self.protect_llm_error(&req.middleware, error);
        let failure = LlmFailure::from_llm_error(
            &error,
            &self.config.redactor,
            self.config.body_excerpt_max_bytes,
        );
        AgentPublications::record(
            &self.config.sink,
            Event::LlmRequestFailed {
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
                provider: req.provider.to_string(),
                model: req.model.to_string(),
                failure,
            },
            st.req.cancel.as_ref(),
        )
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

    /// `None` without a price. Writes reported without a TTL split are priced
    /// at the agent's `prompt_cache` TTL.
    fn usage_cost(st: &RunState<'_>, usage: &Usage) -> Option<f64> {
        let price = st.req.price?;
        let ttl = st
            .req
            .middleware
            .prompt_cache
            .and_then(|cache| cache.ttl)
            .unwrap_or(CacheTtl::FiveMinutes);
        Some(price.cost_usd_with_write_ttl(usage, ttl))
    }

    /// The reply's usage as events carry it: without cache counts under `pii`.
    fn event_usage(req: &AgentRequest, response: &LlmResponse) -> Option<Usage> {
        let mut usage = response.usage.clone();
        if req.middleware.pii.is_some()
            && let Some(usage) = &mut usage
        {
            // Cache counts reveal whether a prompt shares a prefix with earlier ones.
            usage.cache_read_tokens = None;
            usage.cache_write_tokens = None;
            usage.cache_write_1h_tokens = None;
        }
        usage
    }

    fn response_cost(st: &RunState<'_>, response: &LlmResponse) -> Option<f64> {
        Self::usage_cost(st, response.usage.as_ref()?)
    }

    /// Charges the attempts a retry replaced, then the reply's usage, which stands for the
    /// winning attempt's snapshots; a reply without usage is charged that attempt's last one.
    fn charge_reply(
        st: &RunState<'_>,
        meter: Option<&UsageMeter>,
        response: &LlmResponse,
    ) -> Result<(), AgentError> {
        let (mut spent, winner) = meter.map(UsageMeter::spent).unwrap_or_default();
        if response.usage.is_none()
            && let Some(winner) = winner
        {
            spent.push(winner);
            return Self::charge_spent(st, &spent);
        }
        Self::charge_spent(st, &spent).and(Self::charge_usage(st, response))
    }

    /// Charges each usage in turn, every one of them even after a breach.
    fn charge_spent(st: &RunState<'_>, spent: &[Usage]) -> Result<(), AgentError> {
        let mut charged = Ok(());
        for usage in spent {
            charged = charged.and(Self::charge_spend(st, usage));
        }
        charged
    }

    fn charge_spend(st: &RunState<'_>, usage: &Usage) -> Result<(), AgentError> {
        st.budget.record_split(
            u64::from(usage.input_tokens),
            u64::from(usage.output_tokens),
        );
        // Cache counts reveal shared prompt prefixes; skipping them here keeps a
        // pii call's counts out of every scope up the chain, not just its own.
        if st.req.middleware.pii.is_none() {
            st.budget.record_cache(
                u64::from(usage.cache_read_tokens.unwrap_or(0)),
                u64::from(usage.cache_write_tokens.unwrap_or(0)),
            );
        }
        st.budget.record_raw_tokens(usage.raw_total_tokens());
        let charged = st
            .req
            .price
            .map_or(usage.raw_total_tokens(), |price| price.budget_tokens(usage));
        let token_charge = st.budget.charge_tokens(charged);
        let cost_charge = Self::usage_cost(st, usage).map(|cost| st.budget.charge_cost(cost));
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
            .map_err(|kind| AgentError::BudgetExceeded { kind })
    }

    fn charge_usage(st: &RunState<'_>, response: &LlmResponse) -> Result<(), AgentError> {
        if let Some(usage) = &response.usage {
            Self::charge_spend(st, usage)?;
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
    /// still see the answer. Under `pii` the output carries no cache counts,
    /// including those a plain subagent added to this call's scope.
    fn finish(
        st: &RunState<'_>,
        response: LlmResponse,
        iteration: u32,
        json: Option<Value>,
    ) -> AgentOutput {
        let pii = st.req.middleware.pii.is_some();
        let mut usage = response.usage;
        if pii && let Some(usage) = &mut usage {
            usage.cache_read_tokens = None;
            usage.cache_write_tokens = None;
            usage.cache_write_1h_tokens = None;
        }
        let cache = |count: u64| if pii { 0 } else { count };
        AgentOutput {
            content: json.as_ref().map_or(response.content, Value::to_string),
            finish_reason: response.finish_reason,
            usage,
            iterations: iteration,
            total_tokens: st.budget.raw_tokens_used(),
            budget_tokens: st.budget.tokens_used(),
            input_tokens: st.budget.input_tokens_used(),
            output_tokens: st.budget.output_tokens_used(),
            cache_read_tokens: cache(st.budget.cache_read_tokens_used()),
            cache_write_tokens: cache(st.budget.cache_write_tokens_used()),
            total_cost_usd: st.req.price.map(|_| st.budget.cost_used_usd()),
            effort: st.last_effort.lock().ok().and_then(|last| last.clone()),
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
            images: Vec::new(),
            denial: Some(ToolDenialCode::NotListed),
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
            .copied()
            .unwrap_or(tool_call.fn_name.as_str());
        let allowed = st.req.allowed_tools.iter().any(|n| n == tool_name);
        let held = self
            .find_handler(tool_name)
            .map_or(0, |h| h.reserved_tool_calls());
        // Not charged, so the calls it would have taken stay free for answers.
        if allowed && st.kept_for_answers(held) {
            info!(tool.name = %tool_name, "tool call not run: the calls left are kept for answers");
            let mut call = tool_call.clone();
            self.protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
            return Ok(Dispatched::Continue(ToolFeedback::from_loop(
                call,
                reserved_turn_feedback(st.output.is_some()),
            )));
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

        let mut parse_retries_used = st.parse_retries_used;
        let feedback = self
            .dispatch_listed_tool(st, tool_name, tool_call, &mut parse_retries_used)
            .await;
        st.parse_retries_used = parse_retries_used;
        let mut feedback = feedback?;
        self.protect_text(&st.req.middleware, &mut feedback.content)?;
        Ok(Dispatched::Continue(feedback))
    }

    async fn dispatch_listed_tool(
        &self,
        st: &RunState<'_>,
        tool_name: &str,
        tool_call: &OrnoChatToolCall,
        parse_retries_used: &mut u8,
    ) -> Result<ToolFeedback, AgentError> {
        let child = self
            .find_handler(tool_name)
            .and_then(|handler| handler.delegated_agent());
        let depth_denial = if let Some(child) = child {
            unless_cancelled(
                st.req.cancel.as_ref(),
                self.subagent_depth_denial(st, child),
            )
            .await
            .ok_or_else(|| st.cancelled())?
        } else {
            None
        };
        if let Some(content) = depth_denial {
            let mut call = tool_call.clone();
            self.protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
            return Ok(ToolFeedback::from_loop(call, content));
        }

        let invocation = self.invoke_tool(st, tool_name, tool_call, parse_retries_used);
        let content = if child.is_some() {
            finish_delegation(st.req.cancel.as_ref(), invocation).await
        } else {
            unless_cancelled(st.req.cancel.as_ref(), invocation).await
        };
        match content {
            Some(Ok(feedback)) => Ok(feedback),
            Some(Err(error)) => Err(st.tool_failure(error)),
            None => Err(st.cancelled()),
        }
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
                self.record_tool_call(st, &call, &call.fn_arguments.to_string(), None)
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
                Ok(Dispatched::Continue(ToolFeedback::from_loop(
                    call, feedback,
                )))
            },
            Verdict::Exhausted(errors) => Err(self.schema_violation(middleware, errors)),
        }
    }

    async fn record_tool_feedback(
        &self,
        st: &RunState<'_>,
        feedback: ToolFeedback,
    ) -> Result<(OrnoChatToolCall, OrnoChatMessage), AgentError> {
        let cap = st.model_output_cap();
        let tool_name = st
            .wire_to_declared
            .get(&feedback.call.fn_name)
            .copied()
            .unwrap_or(feedback.call.fn_name.as_str());
        let middleware = &st.req.middleware;
        let structured = self
            .find_handler(tool_name)
            .is_some_and(|handler| handler.structured_output());
        let content = if middleware.pii.is_some() && structured {
            self.bound_structured_feedback(middleware, &feedback.content, cap)?
        } else {
            self.config
                .redactor
                .redact_bounded(&feedback.content, cap, Keep::Head)
        };
        self.record_tool_call(st, &feedback.call, &feedback.content, feedback.denial)
            .await;
        if !feedback.images.is_empty() {
            debug!(tool.name = %tool_name, tool.images = feedback.images.len(), "tool result carries images");
        }
        // The cap and redaction bound the text only: an image cut short is no image.
        let result = OrnoChatMessage::ToolResult {
            call_id: feedback.call.call_id.clone(),
            content,
            images: feedback.images,
        };
        Ok((feedback.call, result))
    }

    pub(super) fn bound_structured_feedback(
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
        reason_code: Option<ToolDenialCode>,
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
                reason_code,
            })
            .await;
    }

    /// The denial string fed back to the model when a subagent call would
    /// exceed `max_subagent_depth`; the child loop is never entered then.
    async fn subagent_depth_denial(&self, st: &RunState<'_>, child_agent: &str) -> Option<String> {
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
        let inv = ToolInvocation {
            run_id: st.run_id,
            node_id: st.node_id,
            call_id: &tool_call.call_id,
            depth: st.req.depth,
            state_handle: Some(StateHandle::new(st.state_buffer)),
            budget: Some(Arc::clone(&st.budget)),
            roots: &st.req.policy.roots,
            ancestor_roots: &st.req.ancestor_roots,
            search: st.req.policy.search,
            bash_env: &st.req.policy.bash_env,
            domains: DomainRules {
                allowed: &st.req.policy.allowed_domains,
                blocked: &st.req.policy.blocked_domains,
            },
            sandbox: st.req.policy.sandbox.as_ref(),
            middleware: Some(&st.req.middleware),
            redactor: Some(&self.config.redactor),
            deadline: st.req.deadline,
            cancel: st.req.cancel.clone(),
            workspace: st.req.workspace.as_deref(),
            output_cap: Some(st.model_output_cap()),
        };
        let call = ToolCall {
            handler: handler.as_ref(),
            tool_call,
            policy: &st.req.policy,
            middleware: &st.req.middleware,
            model_cap: st.model_output_cap(),
            validators: &st.validators,
        };
        self.invoke_with_parse_retry(&call, inv, parse_retries_used)
            .await
    }
}
