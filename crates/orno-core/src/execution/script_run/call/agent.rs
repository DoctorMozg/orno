//! Agent host-call input admission, execution, timeout handling, and result shaping.

use std::pin::pin;
use std::sync::Arc;
use std::time::Instant;

use serde_json::{Map, Value, json};

use crate::agent::AgentPublications;
use crate::error::{AgentError, NodeError, ToolError};
use crate::events::NodeFailure;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::node::{AgentNodeRequest, NodeExecutor, NodeRequest, NodeResponse};
use crate::script::HostCall;
use crate::tool::CutOffCause;

use super::super::tape::CallUsage;
use super::cancel::AgentCancellation;
use super::messages::{
    MessageGuard, check_history_shape, check_transcript, parse_history, take_array,
};
use super::{AdmittedInput, AgentDispatch, CallEnv, CallOutput, unknown};

macro_rules! call_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::script_run::call", tracing::Level::DEBUG, $($tt)*)
    };
}

impl CallEnv {
    pub(super) async fn run_agent(
        &self,
        call: &HostCall,
        exec: &Arc<dyn NodeExecutor>,
        AgentDispatch {
            input,
            budget,
            cancellation,
        }: AgentDispatch<'_, AdmittedInput>,
    ) -> CallOutput {
        let cancellation = cancellation.expect("live agent call owns cancellation");
        let Some(cfg) = self.spec.agents.get(&call.name) else {
            return CallOutput::rejected(unknown("agent", &call.name));
        };
        let history = match parse_history(&input.history) {
            Ok(history) => history,
            Err(error) => {
                call_debug!(node.id = %call.node_id(), "agent call has a malformed history");
                return CallOutput::rejected(NodeFailure::ExecutorError { error });
            },
        };
        let mut request = match AgentNodeRequest::for_call(&call.name, input.prompt, cfg, budget) {
            Ok(request) => request.with_history(history),
            Err(err) => {
                return CallOutput::rejected(NodeFailure::ExecutorError {
                    error: err.to_string(),
                });
            },
        };
        request.controls = call.controls.clone();
        let request = match self.bind_agent_workspace(call, request).await {
            Ok(request) => request,
            Err(failure) => return CallOutput::rejected(failure),
        };
        if AgentPublications::cancel_requested(Some(&cancellation.signal)) {
            return CallOutput::rejected(NodeFailure::Cancelled {
                reason: "cancelled by the embedder".to_string(),
            });
        }
        let request = NodeRequest::Agent(Box::new(request));

        self.execute_agent(call, exec, request, cancellation).await
    }

    async fn bind_agent_workspace(
        &self,
        call: &HostCall,
        mut request: AgentNodeRequest,
    ) -> Result<AgentNodeRequest, NodeFailure> {
        let Some(dir) = self.workspace_of(call).await? else {
            return Ok(request);
        };
        tokio::task::spawn_blocking(move || {
            request.bind_workspace(&dir);
            request
        })
        .await
        .map_err(|error| NodeFailure::ExecutorError {
            error: format!("agent workspace binding failed: {error}"),
        })
    }

    /// Admit active, structured input before a tape hit can settle the call.
    pub(in crate::execution::script_run) fn prepare_agent_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Option<Result<AdmittedInput, NodeFailure>> {
        let input = call.agent_input.as_ref()?;
        policy.pii.as_ref()?;
        let prepared = (|| {
            check_history_shape(call)?;
            if !input.inspectable {
                return Err(NodeFailure::PrivacyBlocked);
            }
            let original: Value =
                serde_json::from_str(&input.json).map_err(|_| NodeFailure::PrivacyBlocked)?;
            let mut payload = call.payload.clone();
            payload["prompt"] = json!(input.prompt);
            payload["input"] = original.clone();
            self.admit_agent_payload(call, &mut payload, policy)?;
            let identity = (
                payload["prompt"].as_str().unwrap_or_default().to_string(),
                payload["input"].clone(),
            );

            // Keep the JS serializer's exact JSON bytes whenever policy left them alone.
            let mut allowed = std::borrow::Cow::Borrowed(input.json.as_str());
            if payload["input"] != original {
                allowed = std::borrow::Cow::Owned(payload["input"].to_string());
            }
            let prompt = input.fence(payload["prompt"].as_str().unwrap_or_default(), &allowed);
            // A rule on the legacy /prompt field still covers the whole rendered prompt.
            let mut rendered = json!({ "prompt": &prompt });
            self.admit_agent_payload(call, &mut rendered, policy)?;
            let effective = rendered["prompt"].as_str().unwrap_or_default().to_string();
            Ok(AdmittedInput {
                render_redacted: effective != prompt,
                prompt: effective,
                history: payload["history"].take(),
                identity: Some(identity),
            })
        })();
        self.observer.input_prepared();
        Some(prepared)
    }

    pub(in crate::execution::script_run) fn prepare_strict_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Option<Result<AdmittedInput, NodeFailure>> {
        // Speculative history checks can trace the raw call identity.
        tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
            self.prepare_agent_input(call, policy)
        })
    }

    pub(super) fn admit_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Result<AdmittedInput, NodeFailure> {
        check_history_shape(call)?;
        let mut payload = call.payload.clone();
        self.admit_agent_payload(call, &mut payload, policy)?;
        Ok(AdmittedInput {
            prompt: payload["prompt"].as_str().unwrap_or_default().to_string(),
            history: payload["history"].take(),
            identity: None,
            render_redacted: false,
        })
    }

    /// Callers run `check_history_shape` first, so a malformed history never
    /// reaches the privacy steps here.
    fn admit_agent_payload(
        &self,
        call: &HostCall,
        payload: &mut Value,
        policy: &ResolvedMiddleware,
    ) -> Result<(), NodeFailure> {
        // History is protected per message below, so the size cap applies to each message.
        let history = take_array(payload, "history");
        let boundary = Boundary::Structured {
            protected: &["/workspace", "/timeout_secs"],
            is_valid: &|value| value["prompt"].is_string(),
        };
        if !self.redactor.protect_json(payload, policy, boundary) {
            return Err(NodeFailure::PrivacyBlocked);
        }
        if let Some(messages) = history {
            let guard = MessageGuard {
                redactor: &self.redactor,
                policy,
                call,
            };
            let messages = guard
                .protect("history", messages)
                .ok_or(NodeFailure::PrivacyBlocked)?;
            payload["history"] = Value::Array(messages);
        }
        Ok(())
    }

    /// Run the agent under the call's own `timeout_secs`.
    async fn execute_agent(
        &self,
        call: &HostCall,
        exec: &Arc<dyn NodeExecutor>,
        mut request: NodeRequest,
        cancellation: &AgentCancellation,
    ) -> CallOutput {
        let node_id = call.node_id();
        let limit = match Self::timeout_of(&call.payload) {
            Ok(limit) => limit,
            Err(failure) => return CallOutput::rejected(failure),
        };
        let started = Instant::now();
        if let NodeRequest::Agent(agent) = &mut request
            && let Some(limit) = limit
        {
            agent.deadline = started.checked_add(limit);
        }
        let mut execution = pin!(exec.execute(&self.run_id, &node_id, request));
        let result = if let Some(limit) = limit {
            // Start the timer before polling `execution` so synchronous setup counts toward `limit`.
            let deadline = tokio::time::sleep(limit);
            tokio::select! {
                biased;
                result = &mut execution => result,
                () = cancellation.wait_deadline(deadline) => {
                    let elapsed = started.elapsed();
                    let failure = NodeFailure::TimedOut {
                        limit_secs: limit.as_secs(),
                        stderr_tail: None,
                    };
                    cancellation.preserve_teardown_failure(failure.clone());
                    let stopped = cancellation.stop(execution).await;
                    self.record_timeout(&node_id, limit, elapsed).await;
                    return match stopped {
                        Some(Err(err)) => Self::reject_agent_error(err, failure).await,
                        _ => CallOutput::rejected(failure),
                    };
                },
            }
        } else {
            execution.await
        };
        match result.map(Self::agent_result) {
            Ok(Ok(js)) => CallOutput {
                failure: None,
                js: Ok(js),
                usage: CallUsage::default(),
                cutoff_publication: None,
            },
            Ok(Err(failure)) => {
                call_debug!(node.id = %node_id, "agent executor returned a malformed transcript");
                CallOutput::rejected(failure)
            },
            Err(err) => {
                let failure = Self::executor_failure(&err);
                Self::reject_agent_error(err, failure).await
            },
        }
    }

    /// Shape the executor's payload as the script's `AgentResult`.
    fn agent_result(resp: NodeResponse) -> Result<Value, NodeFailure> {
        let output = resp.output;
        let total = &output["total_usage"];
        let mut usage = Map::new();
        usage.insert("input_tokens".to_string(), total["input_tokens"].clone());
        usage.insert("output_tokens".to_string(), total["output_tokens"].clone());
        if let Some(tokens) = total.get("total_tokens") {
            usage.insert("total_tokens".to_string(), tokens.clone());
        }
        // Absent under `pii`; a zero count says nothing, so it stays off too.
        for field in ["cache_read_tokens", "cache_write_tokens"] {
            if let Some(count) = total.get(field).filter(|count| count.as_u64() != Some(0)) {
                usage.insert(field.to_string(), count.clone());
            }
        }
        if let Some(cost) = output.get("cost_usd") {
            usage.insert("cost_usd".to_string(), cost.clone());
        }
        let mut result = Map::new();
        result.insert("text".to_string(), output["output"].clone());
        if let Some(parsed) = output.get("json") {
            result.insert("json".to_string(), parsed.clone());
        }
        result.insert(
            "state".to_string(),
            output.get("state").cloned().unwrap_or_else(|| json!({})),
        );
        result.insert("usage".to_string(), Value::Object(usage));
        if let Some(effort) = output.get("effort") {
            result.insert("effort".to_string(), effort.clone());
        }
        result.insert("finish_reason".to_string(), output["finish_reason"].clone());
        if let Some(transcript) = output.get("transcript") {
            check_transcript(transcript)?;
            result.insert("transcript".to_string(), transcript.clone());
        }
        Ok(Value::Object(result))
    }

    async fn reject_agent_error(mut err: NodeError, failure: NodeFailure) -> CallOutput {
        let mut output = CallOutput::rejected(failure);
        if let Some(cutoff) = callback_cutoff(&mut err) {
            let Some(publication) = cutoff.take_publication() else {
                // A refusal after the SDK has sealed admission belongs to run teardown.
                for (sink, event) in cutoff.take_subagent_failures() {
                    AgentPublications::defer(sink, event);
                }
                return std::future::pending().await;
            };
            output.cutoff_publication = Some(publication);
        }
        output
    }
}

fn callback_cutoff(err: &mut NodeError) -> Option<&mut CutOffCause> {
    let NodeError::Execution { source, .. } = err;
    let AgentError::Tool {
        source: ToolError::Invocation { source, .. },
        ..
    } = source.downcast_mut::<AgentError>()?
    else {
        return None;
    };
    CutOffCause::of_mut(source.as_mut())
}
