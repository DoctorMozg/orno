//! [`Agent`] implementation for [`LoopAgent`]: the iteration loop,
//! tool dispatch and final-answer assembly.

mod hooks;
mod model_call;
mod model_prepare;
mod setup;
mod state;
mod tool_dispatch;
mod tool_feedback;
mod usage;

use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::{Map, Value};
use tracing::{instrument, warn};

use crate::agent::{
    Agent, AgentOutput, AgentPublications, AgentRequest, AgentRun, RESPOND_ACCEPTED_RESULT,
};
use crate::error::AgentError;
use crate::events::Event;
use crate::llm::output_schema::{Verdict, missing_respond_feedback};
use crate::llm::{LlmResponse, OrnoChatMessage, OrnoChatToolCall};
use crate::middleware::ResolvedMiddleware;

use super::LoopAgent;
use super::hooks::AssistantTurn;
use super::turns::{OpenBatch, opening_turns};
pub(super) use state::{Conversation, RequestKind, RunCtx, RunState};
use tool_dispatch::Dispatched;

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

/// Tells the model its next turn is the last, so it answers instead of calling tools.
fn append_last_turn_notice(result: &mut OrnoChatMessage, notice: &str) {
    if let OrnoChatMessage::ToolResult { content, .. } = result {
        content.push_str("\n\n");
        content.push_str(notice);
    }
}

#[async_trait]
impl Agent for LoopAgent {
    #[instrument(
        skip(self, req),
        fields(
            node.id = %node_id,
            pipeline.run_id = %run_id,
            llm.provider = %self.guard.safe_diagnostic(&req.middleware, &req.provider),
            llm.model = %self.guard.safe_diagnostic(&req.middleware, &req.model),
            agent.depth = req.depth,
        ),
    )]
    async fn run(&self, run_id: &str, node_id: &str, mut req: AgentRequest) -> AgentRun {
        AgentPublications::with_runner_cancel(req.cancel.take(), |cancel| async move {
            req.cancel = cancel;
            // A subagent owns its own state buffer so it cannot change its parent's state.
            let state_buffer = Mutex::new(Value::Object(Map::new()));
            let started = self.validate_request(&req).and_then(|names| {
                self.new_run_state(run_id, node_id, &req, (&state_buffer, names))
            });
            let mut st = match started {
                Ok(st) => st,
                Err(err) => {
                    return AgentRun {
                        transcript: opening_turns(&req),
                        result: Err(err),
                    };
                },
            };
            let result = Box::pin(AgentPublications::run(self.drive(&mut st))).await;
            AgentRun {
                transcript: st.conversation.transcript,
                result,
            }
        })
        .await
    }
}

impl LoopAgent {
    async fn drive(&self, st: &mut RunState<'_>) -> Result<AgentOutput, AgentError> {
        // Before seeded-history compaction, which could otherwise reach the model.
        st.check_cancel()?;
        if st.progress.output.is_some() {
            st.ctx.budget.reserve_tool_call();
        }
        // A seeded history may already be over the cap before the first request.
        if !st.ctx.req.history.is_empty() {
            self.compact_history(st).await?;
        }
        let max_iterations = st.ctx.req.policy.max_iterations;
        for iteration in 0..max_iterations {
            if let Some(output) = self.iterate(st, iteration).await? {
                return Ok(output);
            }
        }
        Err(AgentError::IterationLimitExceeded {
            max: max_iterations,
        })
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
            self.guard
                .transcript_reasoning(&st.ctx.req.middleware, st.ctx.node_id, &reasoning);
        let Some(contract) = st.progress.output.as_mut() else {
            st.conversation.transcript.push(OrnoChatMessage::Assistant {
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
                    st.conversation.push_reply(
                        response.content,
                        reasoning,
                        transcript_reasoning,
                        raw,
                    );
                }
                let mut content = missing_respond_feedback();
                self.guard
                    .protect_text(&st.ctx.req.middleware, &mut content)?;
                st.conversation.push_turn(OrnoChatMessage::user(content));
                self.compact_history(st).await?;
                Ok(None)
            },
            Verdict::Exhausted(errors) => {
                Err(self.schema_violation(&st.ctx.req.middleware, errors))
            },
            Verdict::Accepted => unreachable!("a missing Respond is never accepted"),
        }
    }

    async fn iterate(
        &self,
        st: &mut RunState<'_>,
        iteration: u32,
    ) -> Result<Option<AgentOutput>, AgentError> {
        st.progress.iteration = iteration;
        st.check_cancel()?;
        self.config
            .sink
            .record(Event::AgentIterationStarted {
                run_id: st.ctx.run_id.to_string(),
                node_id: st.ctx.node_id.to_string(),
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
            self.guard
                .transcript_reasoning(&st.ctx.req.middleware, st.ctx.node_id, &reasoning);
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
                self.close_interrupted(&st.ctx, &mut st.conversation, batch, &response.tool_calls);
                return Err(err);
            },
            Ok(Some(answer)) => {
                st.conversation.transcript.extend(batch.into_transcript());
                return Ok(Some(Self::finish(st, response, iteration, Some(answer))));
            },
            Ok(None) => {},
        }
        // Add the full paired turn before history compaction can inspect it.
        st.conversation.push_batch(batch);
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
                    let (call, mut result) = self.record_tool_feedback(&st.ctx, feedback).await?;
                    // Applied here so `after_result` sees the message history receives.
                    if index == last
                        && let Some(notice) = st
                            .turn_budget()
                            .last_turn_notice(st.progress.iteration.saturating_add(1))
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

    fn schema_violation(&self, middleware: &ResolvedMiddleware, errors: Vec<String>) -> AgentError {
        warn!(
            output.errors = errors.len(),
            "output_schema correction budget spent; failing the run"
        );
        AgentError::OutputSchemaViolation {
            errors: errors
                .into_iter()
                .map(|error| self.guard.safe_diagnostic(middleware, &error))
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
        let pii = st.ctx.req.middleware.pii.is_some();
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
            total_tokens: st.ctx.budget.raw_tokens_used(),
            budget_tokens: st.ctx.budget.tokens_used(),
            input_tokens: st.ctx.budget.input_tokens_used(),
            output_tokens: st.ctx.budget.output_tokens_used(),
            cache_read_tokens: cache(st.ctx.budget.cache_read_tokens_used()),
            cache_write_tokens: cache(st.ctx.budget.cache_write_tokens_used()),
            total_cost_usd: st.ctx.req.price.map(|_| st.ctx.budget.cost_used_usd()),
            effort: st.progress.last_effort.clone(),
            state: final_state(st.ctx.state_buffer),
            json,
        }
    }
}
