//! Tool call routing, `Respond` output validation, and subagent depth gating.

use std::sync::Arc;

use serde_json::Value;

use crate::agent::finish_delegation;
use crate::control::unless_cancelled;
use crate::error::AgentError;
use crate::events::failure::NOT_LISTED_REASON;
use crate::events::{BudgetKind, Event, ToolDenialCode};
use crate::llm::OrnoChatToolCall;
use crate::llm::output_schema::{
    RESPOND_TOOL, Verdict, invalid_args_feedback, reserved_turn_feedback,
};
use crate::middleware::privacy::{BlockReason, Boundary, Disposition, Payload};
use crate::pipeline::DenialRecovery;
use crate::tool::{DomainRules, StateHandle, ToolInvocation};

use super::super::LoopAgent;
use super::super::policy::{Denial, ToolCall, ToolFeedback};
use super::state::RunState;

macro_rules! run_info {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::INFO, $($tt)*)
    };
}

macro_rules! run_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::WARN, $($tt)*)
    };
}

/// What dispatching one tool call decided.
pub(super) enum Dispatched {
    Continue(ToolFeedback),
    /// A valid `Respond` call; the carried value is the final answer.
    Responded(Value),
}

impl LoopAgent {
    /// Records the `not_listed` denial for a tool outside `allowed_tools`. It
    /// ends the call unless `on_unknown_tool` is `feedback`.
    async fn refuse_unlisted(
        &self,
        st: &RunState<'_>,
        tool_call: &OrnoChatToolCall,
        tool_name: &str,
    ) -> Result<ToolFeedback, AgentError> {
        // The model chose this name, so it can carry private data.
        self.guard.apply_privacy(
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
        self.guard
            .protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
        Ok(ToolFeedback {
            call,
            content: format!("denied: {NOT_LISTED_REASON}; call one of the tools you were given"),
            images: Vec::new(),
            denial: Some(ToolDenialCode::NotListed),
        })
    }

    /// Runs one authorized call and prepares its paired history messages.
    pub(super) async fn dispatch_tool(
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
        if allowed && st.turn_budget().kept_for_answers(st.iteration, held) {
            run_info!(tool.name = %tool_name, "tool call not run: the calls left are kept for answers");
            let mut call = tool_call.clone();
            self.guard
                .protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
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
            self.guard
                .protect_text(&st.req.middleware, &mut feedback.content)?;
            return Ok(Dispatched::Continue(feedback));
        }

        let mut parse_retries_used = st.parse_retries_used;
        let feedback = self
            .dispatch_listed_tool(st, tool_name, tool_call, &mut parse_retries_used)
            .await;
        st.parse_retries_used = parse_retries_used;
        let mut feedback = feedback?;
        self.guard
            .protect_text(&st.req.middleware, &mut feedback.content)?;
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
            self.guard
                .protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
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
            let mut decision = self.guard.apply_privacy(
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
                run_warn!(
                    output.errors = errors.len(),
                    "Respond arguments rejected by output_schema; feeding the errors back"
                );
                let mut feedback = invalid_args_feedback(&errors);
                self.guard.protect_text(middleware, &mut feedback)?;
                self.config.redactor.redact_json(&mut call.fn_arguments);
                Ok(Dispatched::Continue(ToolFeedback::from_loop(
                    call, feedback,
                )))
            },
            Verdict::Exhausted(errors) => Err(self.schema_violation(middleware, errors)),
        }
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
