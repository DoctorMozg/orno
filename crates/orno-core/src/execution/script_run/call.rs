//! One host call: build the node request, run it under its limits, and turn
//! the outcome into what the script and the event stream each see.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn};
use std::io::{self, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::watch;
use tracing::instrument::WithSubscriber;

use crate::agent::{AgentPublications, BudgetScope, CancelHandle, CancelSignal, cancel_pair};
use crate::error::{AgentError, NodeError, ToolError};
use crate::events::redactor::RedactionSnapshot;
use crate::events::{
    CallMetadata, Event, EventSink, NodeFailure, Redactor, truncate_excerpt, truncate_tail,
};
use crate::llm::OrnoChatMessage;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, FieldRule, Payload};
use crate::node::worktree::{CreateError, with_worktree_privacy};
use crate::node::{
    AgentNodeRequest, CustomNodeRequest, MergeBranch, MergeNodeRequest, NodeExecutor, NodeRegistry,
    NodeRequest, NodeResponse, ShellNodeRequest, ShellOutput, WorktreeNodeRequest,
};
use crate::pipeline::checks::mcp_tool_parts;
use crate::pipeline::{CommandSpec, PipelineSpec};
use crate::script::{HostCall, HostKind};
use crate::tool::{CutOffCause, CutoffPublication};
use crate::util::canonical_json;

use super::tape::{CallEntry, CallResult, CallUsage, FinishedCall, TapeRecorder};
use super::{DriverObserver, Running, TerminalOutcome};

use super::super::{render_error_chain, typed_agent_failure};

/// What the script and the stream each get from one finished call.
pub(super) struct CallOutput {
    /// Why the node failed; `None` when it succeeded. A command that exits
    /// non-zero is a failed node but still resolves in the script.
    pub(super) failure: Option<NodeFailure>,
    /// The script's side: a value to resolve with, or an `OrnoError` detail.
    pub(super) js: Result<Value, Value>,
    /// What the call charged to the run budget.
    pub(super) usage: CallUsage,
    /// Keeps terminal settlement open until the runner publishes this result.
    pub(super) cutoff_publication: Option<CutoffPublication>,
}

impl CallOutput {
    pub(super) fn rejected(failure: NodeFailure) -> Self {
        let mut detail = serde_json::to_value(&failure).unwrap_or_else(|_| json!({}));
        if let Some(map) = detail.as_object_mut() {
            map.insert("message".to_string(), Value::String(failure.message()));
        }
        Self {
            js: Err(detail),
            failure: Some(failure),
            usage: CallUsage::default(),
            cutoff_publication: None,
        }
    }

    /// The answer a recording holds for a call.
    pub(super) fn from_entry(entry: &CallEntry) -> Option<Self> {
        Some(Self {
            failure: entry.failure.clone(),
            js: match &entry.result {
                CallResult::Resolved(value) => Ok(value.clone()),
                CallResult::Rejected(detail) => Err(detail.clone()),
                CallResult::Unsettled
                | CallResult::BudgetExceeded { .. }
                | CallResult::ProtocolFailure { .. } => return None,
            },
            usage: entry.usage,
            cutoff_publication: None,
        })
    }

    fn privacy_blocked(self) -> Self {
        Self {
            usage: self.usage,
            cutoff_publication: self.cutoff_publication,
            ..Self::rejected(NodeFailure::PrivacyBlocked)
        }
    }
}

/// Policy and publication identity selected before a call starts.
pub(super) struct CallAdmission {
    pub(super) policy: ResolvedMiddleware,
    pub(super) node_id: String,
    pub(super) identity_blocked: bool,
}

/// An agent call's input once privacy admitted it.
pub(super) struct AdmittedInput {
    /// The prompt the agent receives.
    pub(super) prompt: String,
    /// The `history` option, not yet parsed; `null` when the call gave none.
    pub(super) history: Value,
    /// Unfenced prompt and structured input after the first privacy pass, for the request hash.
    pub(super) identity: Option<(String, Value)>,
    /// Whether the second privacy pass changed the rendered prompt, so the hash must see it.
    pub(super) render_redacted: bool,
}

/// Agent-specific inputs prepared by the driver.
pub(super) struct AgentDispatch<'a, Input> {
    pub(super) input: Input,
    pub(super) budget: Option<Arc<BudgetScope>>,
    pub(super) cancellation: Option<&'a AgentCancellation>,
}

pub(super) struct AgentCancellation {
    handle: CancelHandle,
    signal: CancelSignal,
}

impl AgentCancellation {
    pub(super) fn new() -> Self {
        let (handle, signal) = cancel_pair();
        Self { handle, signal }
    }

    pub(super) async fn run(
        &self,
        work: impl Future<Output = CallOutput>,
        external: Option<&CancelSignal>,
        mut cutoff: watch::Receiver<Option<String>>,
    ) -> (CallOutput, AgentPublications) {
        let mut cutoff = pin!(async {
            let reason = cutoff
                .wait_for(Option::is_some)
                .await
                .expect("driver owns cutoff");
            reason.clone().expect("cutoff reason")
        });
        let mut external_wait = pin!(async {
            match external {
                Some(cancel) => cancel.cancelled().await,
                None => std::future::pending().await,
            }
        });
        let (mut output, mut publications) =
            AgentPublications::scope(Some(self.signal.clone()), external.cloned(), async {
                let mut work = pin!(work);
                let mut polled = false;
                loop {
                    tokio::select! {
                        biased;
                        reason = &mut cutoff => {
                            if polled
                                && let Some(output) = self.stop(work.as_mut()).await
                                && output.cutoff_publication.is_some()
                            {
                                return output;
                            }
                            return CallOutput::rejected(NodeFailure::Cancelled { reason });
                        },
                        () = &mut external_wait, if !self.signal.is_cancelled() => self.handle.cancel(),
                        output = poll_fn(|cx| {
                            polled = true;
                            work.as_mut().poll(cx)
                        }) => return output,
                    }
                }
            })
            .await;
        if let Some(cutoff_publication) = &mut output.cutoff_publication {
            // The executor has stopped. Only the accepted refusal's ordered writes can wait.
            let mut settle = pin!(async {
                std::mem::take(&mut publications).settle().await;
                cutoff_publication.publish_failures().await;
            });
            loop {
                tokio::select! {
                    biased;
                    _ = &mut cutoff, if !self.signal.is_cancelled() => self.handle.cancel(),
                    () = &mut external_wait, if !self.signal.is_cancelled() => self.handle.cancel(),
                    () = &mut settle => break,
                }
            }
        }
        (output, publications)
    }

    async fn stop<F: Future>(&self, mut work: Pin<&mut F>) -> Option<F::Output> {
        self.handle.cancel();
        // Cooperative loops close their events on this poll. Other executors still stop at cutoff.
        tokio::task::unconstrained(poll_fn(|cx| match work.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(Some(output)),
            Poll::Pending => Poll::Ready(None),
        }))
        .await
    }
}

/// Everything a call needs that outlives it.
pub(super) struct CallEnv {
    pub(super) run_id: String,
    pub(super) spec: Arc<PipelineSpec>,
    pub(super) registry: Arc<NodeRegistry>,
    pub(super) sink: Arc<dyn EventSink>,
    pub(super) redactor: Arc<Redactor>,
    pub(super) budget: Arc<BudgetScope>,
    pub(super) max_output_bytes: usize,
    pub(super) max_node_output_bytes: usize,
    /// Unresolved declarations. Request hashes include the call's reachable specs.
    pub(super) plan_value: Value,
    pub(super) recorder: Option<Arc<TapeRecorder>>,
    pub(super) observer: Arc<dyn DriverObserver>,
}

impl CallEnv {
    pub(super) fn admission(
        &self,
        call: &HostCall,
        requested: &str,
        recorded_refusal: bool,
        secrets: Option<&RedactionSnapshot<'_>>,
    ) -> CallAdmission {
        let policy = self.policy(call);
        let identity_blocked =
            recorded_refusal || Self::identity_blocked_in_view(call, requested, &policy, secrets);
        let node_id = if identity_blocked {
            call.identity_refusal_id()
        } else {
            requested.to_owned()
        };
        CallAdmission {
            policy,
            node_id,
            identity_blocked,
        }
    }

    pub(super) fn identity_blocked(
        &self,
        call: &HostCall,
        requested: &str,
        policy: &ResolvedMiddleware,
    ) -> bool {
        if self.redactor.is_noop() {
            return Self::identity_blocked_in_view(call, requested, policy, None);
        }
        self.redactor.with_snapshot(|secrets| {
            Self::identity_blocked_in_view(call, requested, policy, Some(secrets))
        })
    }

    pub(super) fn identity_blocked_in_view(
        call: &HostCall,
        requested: &str,
        policy: &ResolvedMiddleware,
        secrets: Option<&RedactionSnapshot<'_>>,
    ) -> bool {
        let blocked = |value: &str| {
            if secrets.is_some_and(|secrets| {
                !secrets.protect_json(&mut Value::String(value.to_owned()), Boundary::Identity)
            }) {
                return true;
            }
            if policy.pii.is_none() {
                return false;
            }
            let decision = privacy::apply(
                Payload::Text(&mut value.to_owned()),
                Boundary::Identity,
                policy,
                None,
            );
            matches!(decision.disposition, Disposition::Blocked(_))
        };
        [call.name.as_str(), requested].into_iter().any(blocked)
            || (call.kind == HostKind::Custom && blocked(&call.node_kind(false)))
    }

    pub(super) fn policy(&self, call: &HostCall) -> ResolvedMiddleware {
        if call.kind == HostKind::Agent
            && let Some(policy) = self.spec.resolved_middleware(&call.name)
        {
            return policy;
        }
        self.spec.default_middleware()
    }

    pub(super) fn scrub_metadata(
        &self,
        metadata: &CallMetadata,
        policy: &ResolvedMiddleware,
    ) -> CallMetadata {
        if policy.pii.is_none() {
            let redact = |text: &str| self.redactor.redact_capped(text, self.max_output_bytes);
            return CallMetadata {
                phase: metadata.phase.as_deref().map(redact),
                label: metadata.label.as_deref().map(redact),
            };
        }
        let mut value = json!(metadata);
        if !self
            .redactor
            .protect_json(&mut value, policy, Boundary::Content)
        {
            return CallMetadata::default();
        }
        let bounded = |key: &str| {
            value[key]
                .as_str()
                .map(|value| value[..value.floor_char_boundary(self.max_output_bytes)].to_string())
        };
        CallMetadata {
            phase: bounded("phase"),
            label: bounded("label"),
        }
    }

    /// Hash of what the script asked for and of the declared config it asks
    /// under. With the node id it identifies a call across runs.
    pub(super) fn request_hash(
        &self,
        call: &HostCall,
        prepared_input: Option<&Result<AdmittedInput, NodeFailure>>,
    ) -> String {
        if call.kind == HostKind::Custom {
            // The custom domain and kind name keep embedder payloads out of built-in normalization.
            let mut payload = call.payload.clone();
            payload.sort_all_objects();
            let mut hasher = blake3::Hasher::new_derive_key("orno Rust custom request v1");
            serde_json::to_writer(&mut hasher, &(&call.name, payload, call.custom_timeout()))
                .expect("JSON request serialization is infallible");
            return hasher.finalize().to_hex().to_string();
        }
        // A worktree call is bound to the repository, not to a budget the
        // user may raise to resume a run that ran out of worktrees.
        let config = match call.kind {
            HostKind::Agent => self.agent_request_config(&call.name),
            HostKind::Cmd => self.plan_value["commands"][&call.name].clone(),
            HostKind::Worktree => self.plan_value["git"]["repo"].clone(),
            // What may move, where, and under which check.
            HostKind::Merge => json!([
                self.plan_value["git"]["repo"],
                self.plan_value["git"]["merge_into"],
                call.payload["verify"]
                    .as_str()
                    .map(|name| &self.plan_value["commands"][name]),
            ]),
            HostKind::Custom => unreachable!("custom requests have their own tape key"),
        };
        let mut payload = portable_payload(&call.payload);
        agent_payload_identity(&mut payload, call, prepared_input);
        let request = json!([call.kind.as_str(), call.name, payload, config]);
        blake3::hash(canonical_json(&request).as_bytes())
            .to_hex()
            .to_string()
    }

    pub(super) fn identity_refusal_hash(&self, call: &HostCall) -> String {
        // A refusal must never match an older recording of a live dispatch.
        blake3::Hasher::new_derive_key("orno host identity refusal v1")
            .update(self.request_hash(call, None).as_bytes())
            .finalize()
            .to_hex()
            .to_string()
    }

    fn agent_request_config(&self, root: &str) -> Value {
        let plan = &self.plan_value;
        let root_config = &plan["agents"][root];
        let mut dependencies = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut pending = vec![root];
        while let Some(name) = pending.pop() {
            if !seen.insert(name) {
                continue;
            }
            let Some(config) = plan["agents"].get(name) else {
                continue;
            };
            if name != root {
                dependencies.insert(format!("subagent.{name}"), config);
            }
            if config["retry"].is_null() && !plan["retry"].is_null() {
                dependencies.insert("retry".to_owned(), &plan["retry"]);
            }
            let tools = config["allowed_tools"].as_array().into_iter().flatten();
            for tool in tools.filter_map(Value::as_str) {
                if let Some(child) = tool.strip_prefix("subagent.") {
                    pending.push(child);
                } else if let Some(command) = tool.strip_prefix("cmd.") {
                    dependencies.insert(tool.to_owned(), &plan["commands"][command]);
                } else if let Some(callback) = tool.strip_prefix("callback.") {
                    dependencies.insert(tool.to_owned(), &plan["callback_tools"][callback]);
                } else if let Some((server, _)) = mcp_tool_parts(tool) {
                    let mcp = &plan["mcp_servers"][server];
                    dependencies.insert(format!("mcp.{server}"), mcp);
                    if mcp["call_timeout_secs"].is_null() && !plan["mcp_defaults"].is_null() {
                        dependencies.insert("mcp_defaults".to_owned(), &plan["mcp_defaults"]);
                    }
                }
            }
        }
        // Calls without external declarations retain their existing tape keys.
        if dependencies.is_empty() {
            root_config.clone()
        } else {
            json!([root_config, dependencies])
        }
    }

    /// Re-emit what a recorded call emitted and spend what it spent.
    pub(super) async fn replay(&self, entry: &CallEntry) {
        for event in &entry.events {
            self.sink.record(event.clone()).await;
        }
        self.replay_charge(entry.usage);
    }

    pub(super) fn replay_charge(&self, usage: CallUsage) {
        self.budget
            .record_split(usage.input_tokens, usage.output_tokens);
        self.budget
            .record_cache(usage.cache_read_tokens, usage.cache_write_tokens);
        self.budget.record_raw_tokens(
            usage
                .raw_total_tokens
                .unwrap_or_else(|| usage.implied_raw_total()),
        );
        // A breach shows through `over_limit` once the call settles.
        let _ = self.budget.charge_tokens(usage.total_tokens);
        if let Some(cost) = usage.cost_usd {
            let _ = self.budget.charge_cost(cost);
        }
    }

    pub(super) fn check_custom_replay_size(
        &self,
        call: &HostCall,
        entry: &CallEntry,
    ) -> Result<(), NodeFailure> {
        // A recorded rejection can already be the refusal for an oversized input.
        if let CallResult::Resolved(value) = &entry.result {
            self.check_custom_size("input", &call.payload)?;
            self.check_custom_size("result", value)?;
        }
        Ok(())
    }

    pub(super) fn resume_custom(
        &self,
        call: &HostCall,
        entry: &CallEntry,
        policy: &ResolvedMiddleware,
    ) -> Option<(CallOutput, bool)> {
        let output = CallOutput::from_entry(entry)?;
        if let Ok(value) = &output.js
            && let Err(failure) = self.check_custom_size("result", value)
        {
            let output = self.protect_settlement(call, CallOutput::rejected(failure), policy);
            return Some((output, false));
        }

        let output = self.protect_settlement(call, output, policy);
        let unchanged = match (&entry.result, &output.js) {
            (CallResult::Resolved(saved), Ok(value))
            | (CallResult::Rejected(saved), Err(value)) => saved == value,
            _ => false,
        };
        Some((output, unchanged))
    }

    pub(super) fn record_result(
        &self,
        running: &Running,
        outcome: TerminalOutcome<'_>,
        result: CallResult,
        usage: CallUsage,
    ) {
        let Some(recorder) = &self.recorder else {
            return;
        };
        recorder.complete(FinishedCall {
            node_id: running.node_id.clone(),
            metadata: running.metadata.clone(),
            request_hash: running.request_hash.clone(),
            failure: outcome.failure.cloned(),
            result,
            usage,
            terminal_succeeded: outcome.succeeded_before_refusal,
        });
    }

    pub(super) async fn execute(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
        AgentDispatch {
            input,
            budget,
            cancellation,
        }: AgentDispatch<'_, Option<Result<AdmittedInput, NodeFailure>>>,
        custom_input_hash: &mut Option<blake3::Hash>,
    ) -> CallOutput {
        let node_id = call.node_id();
        let kind = call.node_kind(false);
        let Some(exec) = self.executor(call) else {
            tracing::warn!(node.id = %node_id, node.kind = kind, "no executor registered");
            let failure = NodeFailure::NoExecutorRegistered { node_kind: kind };
            return CallOutput::rejected(failure);
        };
        let git = matches!(call.kind, HostKind::Worktree | HostKind::Merge);
        if git
            && !self
                .redactor
                .protect_json(&mut call.payload.clone(), policy, Boundary::Identity)
        {
            return CallOutput::rejected(NodeFailure::PrivacyBlocked);
        }
        let dispatch = async {
            match call.kind {
                HostKind::Agent => match input.unwrap_or_else(|| self.admit_input(call, policy)) {
                    Ok(input) => {
                        let agent = AgentDispatch {
                            input,
                            budget: budget.clone(),
                            cancellation,
                        };
                        let mut output = self.run_agent(call, &exec, agent).await;
                        output.usage = usage_of(budget.as_deref(), policy.pii.is_some());
                        output
                    },
                    Err(failure) => CallOutput::rejected(failure),
                },
                HostKind::Cmd => self.run_cmd(call, &node_id, &exec).await,
                HostKind::Worktree => {
                    with_worktree_privacy(
                        &self.redactor,
                        policy,
                        Default::default(),
                        self.run_worktree(call, &node_id, &exec),
                    )
                    .await
                },
                HostKind::Merge => self.run_merge(call, &node_id, &exec).await,
                HostKind::Custom => {
                    self.run_custom(call, &exec, policy, custom_input_hash)
                        .await
                },
            }
        };
        let raw = if git && (policy.pii.is_some() || !self.redactor.is_noop()) {
            // Git's internal diagnostics can contain paths and excerpts.
            // The host logs the outcome when the complete payload is available.
            dispatch.with_subscriber(tracing::Dispatch::none()).await
        } else {
            dispatch.await
        };
        let output = self.protect_settlement(call, raw, policy);
        if let Err(detail) = &output.js {
            tracing::warn!(node.id = %node_id, node.kind = kind, failure = %detail["kind"], "call rejected");
        }
        output
    }

    fn executor(&self, call: &HostCall) -> Option<Arc<dyn NodeExecutor>> {
        match call.kind {
            HostKind::Agent => self.registry.get("agent"),
            HostKind::Cmd => self.registry.get("shell"),
            HostKind::Worktree => self.registry.get("worktree"),
            HostKind::Merge => self.registry.get("merge"),
            HostKind::Custom => self.registry.get_custom(&call.name),
        }
    }

    pub(super) fn protect_settlement(
        &self,
        call: &HostCall,
        mut output: CallOutput,
        policy: &ResolvedMiddleware,
    ) -> CallOutput {
        if let Ok(value) = &mut output.js {
            if !self.protect_result(call, value, policy) {
                return output.privacy_blocked();
            }
            if call.kind == HostKind::Custom
                && let Err(failure) = self.check_custom_size("result", value)
            {
                output = CallOutput::rejected(failure);
            }
        }
        let Ok(value) = &output.js else {
            return self.protect_rejection(output, policy);
        };
        if let Some(
            NodeFailure::NodePayloadFailure { stderr_tail, .. }
            | NodeFailure::TimedOut { stderr_tail, .. },
        ) = &mut output.failure
        {
            *stderr_tail = value["stderr"]
                .as_str()
                .map(|stderr| truncate_tail(stderr, self.max_output_bytes));
        }
        output
    }

    fn protect_rejection(&self, mut output: CallOutput, policy: &ResolvedMiddleware) -> CallOutput {
        let Err(detail) = &mut output.js else {
            unreachable!("rejection protection requires a rejected call");
        };
        let boundary = Boundary::Structured {
            protected: &["/kind"],
            is_valid: &|value| value["message"].is_string(),
        };
        let Some(mut failure) = output
            .failure
            .take()
            .or_else(|| serde_json::from_value(detail.clone()).ok())
        else {
            return output.privacy_blocked();
        };
        let protected = if policy.pii.is_none() && self.redactor.is_noop() {
            true
        } else if policy.pii.is_none() {
            self.redactor.with_snapshot(|snapshot| {
                if rejection_shape_is_clear(detail, snapshot) {
                    redact_failure_text(&mut failure, snapshot);
                    snapshot.protect_json(&mut detail["message"], Boundary::Content);
                    true
                } else {
                    snapshot.protect_json(detail, boundary)
                        && update_protected_failure(detail, &mut failure)
                }
            })
        } else {
            // Keep one aggregate privacy evaluation for recognizers and pointer rules.
            self.redactor.protect_json(detail, policy, boundary)
                && update_protected_failure(detail, &mut failure)
        };
        if !protected {
            return output.privacy_blocked();
        }
        let message = (detail["message"] != failure.message()).then(|| {
            truncate_excerpt(
                detail["message"].as_str().unwrap_or_default(),
                self.max_output_bytes,
            )
        });
        self.bound_failure(&mut failure);
        let mut safe = CallOutput::rejected(failure);
        if let (Some(message), Err(detail)) = (message, &mut safe.js) {
            detail["message"] = Value::String(message);
        }
        safe.usage = output.usage;
        safe.cutoff_publication = output.cutoff_publication;
        safe
    }

    pub(super) fn custom_panic_output(&self, failure: NodeFailure) -> CallOutput {
        let policy = self.spec.default_middleware();
        self.protect_rejection(CallOutput::rejected(failure), &policy)
    }

    pub(super) fn recheck_custom_output(
        &self,
        mut output: CallOutput,
        snapshot: &RedactionSnapshot<'_>,
    ) -> CallOutput {
        let policy = self.spec.default_middleware();
        match &mut output.js {
            Ok(value) => {
                if protect_custom_publication(value, Boundary::Content, &policy, snapshot)
                    && self.check_custom_size("result", value).is_ok()
                {
                    return output;
                }
            },
            Err(detail) => {
                let boundary = Boundary::Structured {
                    protected: &["/kind"],
                    is_valid: &|value| value["message"].is_string(),
                };
                if protect_custom_publication(detail, boundary, &policy, snapshot)
                    && let Ok(failure) = serde_json::from_value::<NodeFailure>(detail.clone())
                {
                    output.failure = Some(failure);
                    return output;
                }
            },
        }

        let mut refused = output.privacy_blocked();
        if let Err(detail) = &mut refused.js {
            snapshot.protect_json(&mut detail["message"], Boundary::Content);
        }
        refused
    }

    fn protect_result(
        &self,
        call: &HostCall,
        value: &mut Value,
        policy: &ResolvedMiddleware,
    ) -> bool {
        let boundary = match call.kind {
            HostKind::Agent => return self.protect_agent_result(call, value, policy),
            HostKind::Cmd => Boundary::Structured {
                protected: &["/ok", "/exit_code", "/signal", "/timed_out"],
                is_valid: &|value| value["stdout"].is_string() && value["stderr"].is_string(),
            },
            HostKind::Worktree => Boundary::Identity,
            HostKind::Custom => Boundary::Content,
            HostKind::Merge => {
                if policy.pii.is_some()
                    && let Some(steps) = value["results"].as_array_mut()
                {
                    for step in steps {
                        if let Some(tail) = step.get_mut("stderr_tail") {
                            *tail = json!("[output omitted: incomplete git diagnostic]");
                        }
                    }
                }
                Boundary::Content
            },
        };
        self.redactor.protect_json(value, policy, boundary)
    }

    /// The transcript is protected per message, so the size cap applies to
    /// each message rather than to the whole conversation.
    fn protect_agent_result(
        &self,
        call: &HostCall,
        value: &mut Value,
        policy: &ResolvedMiddleware,
    ) -> bool {
        // Custom executors may return no transcript.
        let transcript = take_array(value, "transcript");
        let boundary = Boundary::Structured {
            protected: &["/usage", "/finish_reason"],
            is_valid: &|value| self.valid_agent_result(&call.name, value),
        };
        if !self.redactor.protect_json(value, policy, boundary) {
            return false;
        }
        let Some(messages) = transcript else {
            return true;
        };
        let guard = MessageGuard {
            redactor: &self.redactor,
            policy,
            call,
        };
        let Some(messages) = guard.protect("transcript", messages) else {
            return false;
        };
        value["transcript"] = Value::Array(messages);
        true
    }

    fn valid_agent_result(&self, name: &str, value: &Value) -> bool {
        value.get("text").is_some()
            && value.get("state").is_some()
            && self.spec.agents[name]
                .output_schema
                .as_ref()
                .is_none_or(|schema| {
                    value.get("json").is_some_and(|output| {
                        jsonschema::validator_for(schema)
                            .is_ok_and(|validator| validator.is_valid(output))
                    })
                })
    }

    fn bound_failure(&self, failure: &mut NodeFailure) {
        let max = self.max_output_bytes;
        match failure {
            NodeFailure::ExecutorError { error } => *error = truncate_tail(error, max),
            NodeFailure::ToolDenied {
                tool_name, reason, ..
            } => {
                *tool_name = truncate_excerpt(tool_name, max);
                *reason = truncate_excerpt(reason, max);
            },
            NodeFailure::ContextOverflow { reason } => *reason = truncate_excerpt(reason, max),
            NodeFailure::OutputSchemaViolation { errors } => {
                for error in errors {
                    *error = truncate_excerpt(error, max);
                }
            },
            _ => {},
        }
    }

    async fn run_custom(
        &self,
        call: &HostCall,
        exec: &Arc<dyn NodeExecutor>,
        policy: &ResolvedMiddleware,
        input_hash: &mut Option<blake3::Hash>,
    ) -> CallOutput {
        let payload = match self.admit_custom_input(call, policy) {
            Ok(payload) => payload,
            Err(failure) => return CallOutput::rejected(failure),
        };
        *input_hash = self
            .recorder
            .as_ref()
            .map(|_| custom_input_hash_of(&payload));
        let result = async {
            let request = NodeRequest::Custom(CustomNodeRequest {
                name: call.name.clone(),
                payload,
            });
            let response = match exec.execute(&self.run_id, &call.node_id(), request).await {
                Ok(response) => response,
                Err(error) => {
                    // Rendering can panic too, so release the source after the unwind is caught.
                    let diagnostic = catch_custom_unwind(|| render_error_chain(&error));
                    drop(error);
                    return Err(NodeFailure::ExecutorError { error: diagnostic? });
                },
            };
            self.check_custom_size("result", &response.output)?;
            Ok(response.output)
        }
        .await;
        match result {
            Ok(value) => CallOutput {
                failure: None,
                js: Ok(value),
                usage: CallUsage::default(),
                cutoff_publication: None,
            },
            Err(failure) => CallOutput::rejected(failure),
        }
    }

    pub(super) fn admit_custom_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Result<Value, NodeFailure> {
        self.check_custom_size("input", &call.payload)?;
        let mut payload = call.payload.clone();
        if !self
            .redactor
            .protect_json(&mut payload, policy, Boundary::Content)
        {
            return Err(NodeFailure::PrivacyBlocked);
        }
        self.check_custom_size("input", &payload)?;
        Ok(payload)
    }

    fn check_custom_size(&self, side: &str, value: &Value) -> Result<(), NodeFailure> {
        struct ByteLimit(usize);

        impl Write for ByteLimit {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0 = self
                    .0
                    .checked_sub(bytes.len())
                    .ok_or(io::ErrorKind::FileTooLarge)?;
                Ok(bytes.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        serde_json::to_writer(ByteLimit(self.max_node_output_bytes), value).map_err(|_| {
            NodeFailure::ExecutorError {
                error: format!("custom {side} exceeds {} bytes", self.max_node_output_bytes),
            }
        })
    }

    async fn run_merge(
        &self,
        call: &HostCall,
        node_id: &str,
        exec: &Arc<dyn NodeExecutor>,
    ) -> CallOutput {
        let request = match self.merge_request(call).await {
            Ok(request) => request,
            Err(failure) => return CallOutput::rejected(failure),
        };
        match exec
            .execute(&self.run_id, node_id, NodeRequest::Merge(Box::new(request)))
            .await
        {
            Ok(resp) => CallOutput {
                failure: None,
                js: Ok(resp.output),
                usage: CallUsage::default(),
                cutoff_publication: None,
            },
            Err(err) => CallOutput::rejected(Self::executor_failure(&err)),
        }
    }

    /// The merge request, with the verify command resolved and every branch
    /// checked against the worktrees this run created.
    async fn merge_request(&self, call: &HostCall) -> Result<MergeNodeRequest, NodeFailure> {
        let verify = match call.payload["verify"].as_str() {
            Some(name) => Some(self.shell_request(name, &json!({}), None).await?.0),
            None => None,
        };
        let mut branches = Vec::new();
        for entry in call.payload["branches"].as_array().into_iter().flatten() {
            let name = entry["name"].as_str().unwrap_or_default();
            let path = entry["path"].as_str().unwrap_or_default();
            branches.push(MergeBranch {
                name: name.to_string(),
                dir: self.locate_workspace(call, name, path).await?,
                base_sha: entry["base_sha"].as_str().unwrap_or_default().to_string(),
            });
        }
        Ok(MergeNodeRequest {
            into: call.payload["into"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            branches,
            verify,
            message: call.payload["message"].as_str().map(str::to_string),
        })
    }

    async fn run_worktree(
        &self,
        call: &HostCall,
        node_id: &str,
        exec: &Arc<dyn NodeExecutor>,
    ) -> CallOutput {
        let request = NodeRequest::Worktree(WorktreeNodeRequest {
            name: call.payload["name"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            base: call.payload["base"].as_str().unwrap_or("HEAD").to_string(),
        });
        match exec.execute(&self.run_id, node_id, request).await {
            Ok(resp) => CallOutput {
                failure: None,
                js: Ok(resp.output),
                usage: CallUsage::default(),
                cutoff_publication: None,
            },
            Err(NodeError::Execution { source, .. })
                if matches!(
                    source.downcast_ref::<CreateError>(),
                    Some(CreateError::PrivacyBlocked)
                ) =>
            {
                CallOutput::rejected(NodeFailure::PrivacyBlocked)
            },
            Err(err) => CallOutput::rejected(Self::executor_failure(&err)),
        }
    }

    async fn run_agent(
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
                tracing::debug!(node.id = %call.node_id(), "agent call has a malformed history");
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
    pub(super) fn prepare_agent_input(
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

    pub(super) fn prepare_strict_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Option<Result<AdmittedInput, NodeFailure>> {
        // Speculative history checks can trace the raw call identity.
        tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
            self.prepare_agent_input(call, policy)
        })
    }

    fn admit_input(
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
            tokio::select! {
                biased;
                result = &mut execution => result,
                () = tokio::time::sleep(limit) => {
                    let elapsed = started.elapsed();
                    let stopped = cancellation.stop(execution).await;
                    self.record_timeout(&node_id, limit, elapsed).await;
                    let failure = NodeFailure::TimedOut {
                        limit_secs: limit.as_secs(),
                        stderr_tail: None,
                    };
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
                tracing::debug!(node.id = %node_id, "agent executor returned a malformed transcript");
                CallOutput::rejected(failure)
            },
            Err(err) => {
                let failure = Self::executor_failure(&err);
                Self::reject_agent_error(err, failure).await
            },
        }
    }

    fn invalid_option(field: &str, expected: &str) -> NodeFailure {
        NodeFailure::ExecutorError {
            error: format!("{field} must be {expected}"),
        }
    }

    fn timeout_of(payload: &Value) -> Result<Option<Duration>, NodeFailure> {
        let Some(value) = payload.get("timeout_secs") else {
            return Ok(None);
        };
        let limit = value
            .as_u64()
            .filter(|&seconds| seconds > 0)
            .map(Duration::from_secs)
            .filter(|&limit| Instant::now().checked_add(limit).is_some())
            .ok_or_else(|| {
                Self::invalid_option(
                    "timeout_secs",
                    "a positive integer within the supported duration range",
                )
            })?;
        Ok(Some(limit))
    }

    /// The shell request for declared command `name` called with `payload`,
    /// and the limit it runs under.
    async fn shell_request(
        &self,
        name: &str,
        payload: &Value,
        cwd: Option<PathBuf>,
    ) -> Result<(ShellNodeRequest, Option<Duration>), NodeFailure> {
        let spec = self
            .spec
            .commands
            .get(name)
            .ok_or_else(|| unknown("command", name))?;
        if !payload.is_object() {
            return Err(Self::invalid_option("command payload", "an object"));
        }
        let limit = Self::timeout_of(payload)?.or(spec.timeout_secs.map(Duration::from_secs));
        let mut argv = spec.argv.clone();
        if !payload["args"].is_null() {
            let invalid_args = || Self::invalid_option("args", "an array of strings");
            for arg in payload["args"].as_array().ok_or_else(invalid_args)? {
                argv.push(arg.as_str().ok_or_else(invalid_args)?.to_owned());
            }
        }
        let stdin = match &payload["stdin"] {
            Value::Null => None,
            Value::String(text) => Some(text.clone()),
            _ => return Err(Self::invalid_option("stdin", "a string")),
        };
        let program = argv.remove(0);

        let env = Self::shell_env(spec, &payload["env"])?;
        let sandbox = match (&spec.sandbox, &cwd) {
            (Some(sandbox), Some(dir)) => {
                let (mut sandbox, dir) = (sandbox.clone(), dir.clone());
                let rebased = tokio::task::spawn_blocking(move || {
                    crate::node::move_sandbox_from_current_dir(&mut sandbox, &dir);
                    sandbox
                })
                .await
                .map_err(|error| NodeFailure::ExecutorError {
                    error: format!("command workspace binding failed: {error}"),
                })?;
                Some(rebased)
            },
            (sandbox, _) => sandbox.clone(),
        };
        let request = ShellNodeRequest {
            sandbox,
            cwd,
            command: program,
            args: argv,
            stdin,
            env,
            timeout: limit,
        };
        self.check_shell_effects(name, payload, &request)?;
        Ok((request, limit))
    }

    fn shell_env(
        spec: &CommandSpec,
        overrides: &Value,
    ) -> Result<BTreeMap<String, String>, NodeFailure> {
        let mut env = BTreeMap::new();
        for (key, value) in &spec.env {
            let text = value.expose().map_err(|err| NodeFailure::ExecutorError {
                error: err.to_string(),
            })?;
            env.insert(key.clone(), text.to_string());
        }
        if !overrides.is_null() {
            let invalid_env = || Self::invalid_option("env", "an object of strings");
            for (key, value) in overrides.as_object().ok_or_else(invalid_env)? {
                if key.is_empty() || key.contains(['=', '\0']) {
                    return Err(Self::invalid_option(
                        "env key",
                        "a non-empty name without '=' or NUL",
                    ));
                }
                env.insert(
                    key.clone(),
                    value.as_str().ok_or_else(invalid_env)?.to_owned(),
                );
            }
        }
        Ok(env)
    }

    fn check_shell_effects(
        &self,
        name: &str,
        payload: &Value,
        request: &ShellNodeRequest,
    ) -> Result<(), NodeFailure> {
        let policy = self.spec.default_middleware();
        if policy.pii.is_none() && self.redactor.is_noop() {
            return Ok(());
        }
        // Explicit secret handles are the command's credential channel.
        let env = request
            .env
            .iter()
            .filter(|(key, _)| {
                payload["env"].get(key.as_str()).is_some()
                    || self.plan_value["commands"][name]["env"][key.as_str()]
                        .get("$secret")
                        .is_none()
            })
            .collect::<BTreeMap<_, _>>();
        let mut effects = payload
            .as_object()
            .cloned()
            .map_or_else(|| json!({}), Value::Object);
        effects["argv"] = json!(self.spec.commands[name].argv);
        effects["env"] = json!(env);
        effects["cwd"] = json!(request.cwd.clone().or_else(|| std::env::current_dir().ok()));
        self.redactor
            .protect_json(&mut effects, &policy, Boundary::Identity)
            .then_some(())
            .ok_or(NodeFailure::PrivacyBlocked)
    }

    async fn run_cmd(
        &self,
        call: &HostCall,
        node_id: &str,
        exec: &Arc<dyn NodeExecutor>,
    ) -> CallOutput {
        let cwd = match self.workspace_of(call).await {
            Ok(dir) => dir,
            Err(failure) => return CallOutput::rejected(failure),
        };
        let (request, limit) = match self.shell_request(&call.name, &call.payload, cwd).await {
            Ok(prepared) => prepared,
            Err(failure) => return CallOutput::rejected(failure),
        };

        let started = Instant::now();
        let ShellOutput {
            stdout,
            stderr,
            exit_code,
            signal,
            timed_out,
        } = match exec.run_shell(&self.run_id, node_id, request).await {
            Ok(output) => output,
            Err(err) => {
                return CallOutput::rejected(Self::executor_failure(&err));
            },
        };
        let failure = if timed_out {
            let limit = limit.unwrap_or_default();
            self.record_timeout(node_id, limit, started.elapsed()).await;
            Some(NodeFailure::TimedOut {
                limit_secs: limit.as_secs(),
                stderr_tail: None,
            })
        } else if exit_code == Some(0) {
            None
        } else {
            Some(NodeFailure::NodePayloadFailure {
                exit_code,
                signal,
                stderr_tail: None,
            })
        };
        let result = json!({
            "ok": failure.is_none(),
            "exit_code": exit_code,
            "signal": signal,
            "timed_out": timed_out,
            "stdout": stdout,
            "stderr": stderr,
        });
        CallOutput {
            failure,
            js: Ok(result),
            usage: CallUsage::default(),
            cutoff_publication: None,
        }
    }

    /// The worktree directory a call is bound to, checked against what this
    /// run created. Replay never gets here: a recorded answer needs no disk.
    async fn workspace_of(&self, call: &HostCall) -> Result<Option<PathBuf>, NodeFailure> {
        let workspace = &call.payload["workspace"];
        if workspace.is_null() {
            return Ok(None);
        }
        let name = workspace["name"].as_str().unwrap_or_default();
        let path = workspace["path"].as_str().unwrap_or_default();
        self.locate_workspace(call, name, path).await.map(Some)
    }

    #[tracing::instrument(level = "debug", skip_all, fields(pipeline.run_id = %self.run_id))]
    async fn locate_workspace(
        &self,
        call: &HostCall,
        name: &str,
        path: &str,
    ) -> Result<PathBuf, NodeFailure> {
        let Some(provider) = self.registry.workspace_provider() else {
            let error = if self.spec.git.is_some() {
                "`workspace` needs a registered workspace provider"
            } else {
                "`workspace` needs a `git` block in the spec and a registered workspace provider"
            };
            return Err(NodeFailure::ExecutorError {
                error: error.to_string(),
            });
        };
        let lookup = provider.locate(&self.run_id, name, path);
        let result = if self.policy(call).pii.is_some() || !self.redactor.is_noop() {
            lookup.with_subscriber(tracing::Dispatch::none()).await
        } else {
            lookup.await
        };
        result.map_err(|err| Self::executor_failure(&err))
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

    fn executor_failure(err: &NodeError) -> NodeFailure {
        typed_agent_failure(err, &Redactor::default(), usize::MAX).unwrap_or_else(|| {
            NodeFailure::ExecutorError {
                error: render_error_chain(err),
            }
        })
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

    pub(super) async fn record_timeout(&self, node_id: &str, limit: Duration, elapsed: Duration) {
        let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        AgentPublications::record(
            &self.sink,
            Event::NodeTimedOut {
                run_id: self.run_id.clone(),
                node_id: node_id.to_string(),
                limit_secs: limit.as_secs(),
                elapsed_ms,
            },
            AgentPublications::runner_cancel().as_ref(),
        )
        .await;
        tracing::warn!(node.id = %node_id, limit_secs = limit.as_secs(), elapsed_ms, "call timed out");
    }
}

pub(super) fn catch_custom_unwind<T>(execute: impl FnOnce() -> T) -> Result<T, NodeFailure> {
    catch_unwind(AssertUnwindSafe(execute)).map_err(|_| custom_panic_failure())
}

pub(super) fn custom_panic_failure() -> NodeFailure {
    NodeFailure::ExecutorError {
        error: "custom executor panicked".into(),
    }
}

pub(super) fn custom_input_hash_of(payload: &Value) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new_derive_key("orno Rust custom admitted input v1");
    serde_json::to_writer(&mut hasher, payload).expect("JSON payload serialization is infallible");
    hasher.finalize()
}

fn callback_cutoff(err: &mut NodeError) -> Option<&mut CutOffCause> {
    let NodeError::Execution { source, .. } = err else {
        return None;
    };
    let AgentError::Tool {
        source: ToolError::Invocation { source, .. },
        ..
    } = source.downcast_mut::<AgentError>()?
    else {
        return None;
    };
    CutOffCause::of_mut(source.as_mut())
}

/// The call's spend for its recording. A call under `pii` records no cache
/// counts, though its scope can still hold those of a plain subagent.
pub(super) fn usage_of(scope: Option<&BudgetScope>, pii: bool) -> CallUsage {
    let Some(scope) = scope else {
        return CallUsage::default();
    };
    let cache = |count: u64| if pii { 0 } else { count };
    let cost = scope.cost_used_usd();
    let mut usage = CallUsage {
        total_tokens: scope.tokens_used(),
        input_tokens: scope.input_tokens_used(),
        output_tokens: scope.output_tokens_used(),
        cache_read_tokens: cache(scope.cache_read_tokens_used()),
        cache_write_tokens: cache(scope.cache_write_tokens_used()),
        cost_usd: (cost > 0.0).then_some(cost),
        raw_total_tokens: None,
    };
    // A scope charged without a raw record (a custom executor) has nothing to add.
    let raw = scope.raw_tokens_used();
    usage.raw_total_tokens = (raw > usage.implied_raw_total()).then_some(raw);
    usage
}

fn rejection_shape_is_clear(detail: &Value, snapshot: &RedactionSnapshot<'_>) -> bool {
    detail.as_object().is_some_and(|fields| {
        fields.iter().all(|(key, value)| {
            snapshot.protect_json(&mut json!(key), Boundary::Identity)
                && (!matches!(key.as_str(), "kind" | "reason_code" | "budget_kind")
                    || snapshot.protect_json(&mut value.clone(), Boundary::Identity))
        })
    })
}

/// Redact one string as content under the run's secret snapshot.
pub(super) fn protect_text(snapshot: &RedactionSnapshot<'_>, text: String) -> String {
    let mut value = Value::String(text);
    snapshot.protect_json(&mut value, Boundary::Content);
    let Value::String(clean) = value else {
        unreachable!("redacting text preserves its JSON type");
    };
    clean
}

fn redact_failure_text(failure: &mut NodeFailure, snapshot: &RedactionSnapshot<'_>) {
    let redact = |text: &mut String| *text = protect_text(snapshot, std::mem::take(text));
    match failure {
        NodeFailure::NoExecutorRegistered { node_kind } => redact(node_kind),
        NodeFailure::ExecutorError { error } => redact(error),
        NodeFailure::ToolDenied {
            tool_name, reason, ..
        } => {
            redact(tool_name);
            redact(reason);
        },
        NodeFailure::ContextOverflow { reason } | NodeFailure::Cancelled { reason } => {
            redact(reason);
        },
        NodeFailure::OutputSchemaViolation { errors } => errors.iter_mut().for_each(redact),
        NodeFailure::NodePayloadFailure { stderr_tail, .. }
        | NodeFailure::TimedOut { stderr_tail, .. } => {
            if let Some(tail) = stderr_tail {
                redact(tail);
            }
        },
        NodeFailure::IterationLimitExceeded { .. }
        | NodeFailure::BudgetExceeded { .. }
        | NodeFailure::PrivacyBlocked => {},
    }
}

fn update_protected_failure(detail: &Value, failure: &mut NodeFailure) -> bool {
    if let Ok(protected) = serde_json::from_value::<NodeFailure>(detail.clone()) {
        *failure = protected;
        true
    } else {
        false
    }
}

fn protect_custom_publication(
    value: &mut Value,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    snapshot: &RedactionSnapshot<'_>,
) -> bool {
    if policy.pii.is_none() {
        return snapshot.protect_json(value, boundary);
    }

    // Active PII policy treats a change to any JSON key as a refusal.
    if !custom_keys_are_safe(value, snapshot) || !snapshot.protect_json(value, boundary) {
        return false;
    }
    match privacy::apply(Payload::Json(value), boundary, policy, None).disposition {
        Disposition::Unchanged => true,
        // A middleware replacement must also be safe under the current matcher.
        Disposition::Redacted => snapshot.protect_json(value, Boundary::Identity),
        Disposition::Blocked(_) => false,
    }
}

fn custom_keys_are_safe(value: &Value, snapshot: &RedactionSnapshot<'_>) -> bool {
    match value {
        Value::Object(entries) => entries.iter().all(|(key, item)| {
            snapshot.protect_json(&mut Value::String(key.clone()), Boundary::Identity)
                && custom_keys_are_safe(item, snapshot)
        }),
        Value::Array(items) => items
            .iter()
            .all(|item| custom_keys_are_safe(item, snapshot)),
        _ => true,
    }
}

fn unknown(what: &str, name: &str) -> NodeFailure {
    NodeFailure::ExecutorError {
        error: format!("the spec declares no {what} named `{name}`"),
    }
}

/// The payload with its workspace and merge branches reduced to names: the
/// path differs between machines, and a recording must match across them.
fn portable_payload(payload: &Value) -> Value {
    let mut payload = payload.clone();
    if let Some(workspace) = payload.get_mut("workspace")
        && let Some(name) = workspace.get("name").cloned()
    {
        *workspace = name;
    }
    if let Some(branches) = payload.get_mut("branches").and_then(Value::as_array_mut) {
        for branch in branches {
            if let Some(name) = branch.get("name").cloned() {
                *branch = name;
            }
        }
    }
    payload
}

/// Structured input hashes by value, so the random fence tag never enters identity.
fn agent_payload_identity(
    payload: &mut Value,
    call: &HostCall,
    prepared_input: Option<&Result<AdmittedInput, NodeFailure>>,
) {
    match (call.agent_input.as_deref(), prepared_input) {
        (
            _,
            Some(Ok(AdmittedInput {
                identity: Some((prompt, input)),
                prompt: effective,
                render_redacted,
                ..
            })),
        ) => {
            let mut input = input.clone();
            normalize_numbers(&mut input);
            payload["prompt"] = json!(prompt);
            payload["input"] = input;
            // Only a changed render enters identity, normalizing intact fence delimiters.
            if *render_redacted {
                let normalized = call.agent_input.as_deref().map_or_else(
                    || effective.clone(),
                    |input| normalize_fence_tag(effective, input.tag()),
                );
                payload["rendered_prompt"] = json!(normalized);
            }
        },
        (_, Some(Ok(input))) => payload["prompt"] = json!(input.prompt),
        // A refusal cannot reuse a recording made before structured admission.
        (Some(input), Some(Err(_))) => {
            payload["prompt"] = json!(input.prompt);
            payload["input_refused"] = json!(true);
        },
        (None, Some(Err(_))) => payload["input_refused"] = json!(true),
        (Some(input), None) if input.inspectable => {
            payload["prompt"] = json!(input.prompt);
            match serde_json::from_str::<Value>(&input.json) {
                Ok(mut value) => {
                    normalize_numbers(&mut value);
                    payload["input"] = value;
                },
                Err(_) => payload["input_text"] = json!(input.json),
            }
        },
        // No structured input, or opaque input without privacy, keeps the rendered prompt.
        (_, None) => {},
    }
}

/// Replaces intact `<tag>` / `</tag>` fence delimiters with fixed markers so
/// non-tag rendered-pass redactions stay independent of random fence nonces.
fn normalize_fence_tag(effective: &str, tag: &str) -> String {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    effective
        .replace(&open, "<untrusted-fence>")
        .replace(&close, "</untrusted-fence>")
}

/// Whole floats up to 2^53 become integers, so `1.0` from one host matches `1` from another.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the value is whole and within 2^53, so the cast is exact"
)]
fn normalize_numbers(value: &mut Value) {
    const EXACT_LIMIT: f64 = 9_007_199_254_740_992.0;
    match value {
        Value::Number(number) if number.is_f64() => {
            if let Some(float) = number.as_f64()
                && float.fract() == 0.0
                && float.abs() <= EXACT_LIMIT
            {
                *value = Value::from(float as i64);
            }
        },
        Value::Array(items) => items.iter_mut().for_each(normalize_numbers),
        Value::Object(map) => map.values_mut().for_each(normalize_numbers),
        _ => {},
    }
}

/// The `history` option as chat messages; `null` is an empty history. The
/// error names the first bad message, never its content.
fn parse_history(value: &Value) -> Result<Vec<OrnoChatMessage>, String> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    let Some(items) = value.as_array() else {
        return Err("`history` must be an array of chat messages".to_string());
    };
    chat_messages(items)
        .collect::<Result<_, _>>()
        .map_err(|index| format!("`history[{index}]` is not a chat message"))
}

/// Each item parsed lazily as a chat message; `Err` is the item's index alone,
/// since serde's text quotes the offending content.
fn chat_messages(items: &[Value]) -> impl Iterator<Item = Result<OrnoChatMessage, usize>> {
    items
        .iter()
        .enumerate()
        .map(|(index, item)| OrnoChatMessage::deserialize(item).map_err(|_| index))
}

/// Runs before any privacy step, so neither a rewrite nor a refused input can
/// mask a malformed `history` as `privacy_blocked`.
fn check_history_shape(call: &HostCall) -> Result<(), NodeFailure> {
    let Some(history) = call.payload.get("history") else {
        return Ok(());
    };
    parse_history(history).map(drop).map_err(|error| {
        tracing::debug!(node.id = %call.node_id(), "agent call has a malformed history");
        NodeFailure::ExecutorError { error }
    })
}

/// Rejects a `transcript` that is not a list of chat messages. The error never echoes
/// serde's text, which quotes the offending content.
fn check_transcript(value: &Value) -> Result<(), NodeFailure> {
    let Some(items) = value.as_array() else {
        return Err(NodeFailure::ExecutorError {
            error:
                "the agent executor returned a `transcript` that is not an array of chat messages"
                    .to_string(),
        });
    };
    chat_messages(items)
        .try_for_each(|message| message.map(drop))
        .map_err(|index| NodeFailure::ExecutorError {
            error: format!("`transcript[{index}]` from the agent executor is not a chat message"),
        })
}

/// Remove `key` from an object when it holds an array; any other value stays put.
fn take_array(value: &mut Value, key: &str) -> Option<Vec<Value>> {
    let map = value.as_object_mut()?;
    if !map.get(key).is_some_and(Value::is_array) {
        return None;
    }
    match map.remove(key) {
        Some(Value::Array(items)) => Some(items),
        _ => None,
    }
}

/// `{field: [item]}`, so a field rule's list path reaches `item` at index 0.
/// An array, not an index-keyed object: privacy scans object keys as text.
fn in_slot(field: &str, item: Value) -> Value {
    Value::Object(Map::from_iter([(
        field.to_string(),
        Value::Array(vec![item]),
    )]))
}

/// The pointers a policy must not rewrite in the message at `at`.
fn identity_pointers(at: &str, message: &Value) -> Vec<String> {
    let calls = message
        .get("calls")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let mut pointers = vec![format!("{at}/call_id")];
    for k in 0..calls {
        pointers.push(format!("{at}/calls/{k}/call_id"));
        pointers.push(format!("{at}/calls/{k}/fn_name"));
    }
    pointers
}

/// The array index `serde_json` resolves `token` to; `-`, `01` and `+1` resolve to none.
fn array_index(token: &str) -> Option<usize> {
    let canonical = token.bytes().all(|byte| byte.is_ascii_digit())
        && (token == "0" || !token.starts_with('0'));
    canonical.then(|| token.parse().ok()).flatten()
}

/// The policy each message gets at slot 0: a rule on `/<field>/<i>/…` is
/// rewritten to `/<field>/0/…` and applies to message `i` alone.
struct SlotPolicies<'a> {
    base: std::borrow::Cow<'a, ResolvedMiddleware>,
    by_index: BTreeMap<usize, ResolvedMiddleware>,
}

impl<'a> SlotPolicies<'a> {
    fn new(policy: &'a ResolvedMiddleware, field: &str) -> Self {
        let prefix = format!("/{field}/");
        let (listed, kept): (Vec<&FieldRule>, Vec<&FieldRule>) = policy
            .pii
            .iter()
            .flat_map(|pii| &pii.fields)
            .partition(|rule| rule.pointer.starts_with(&prefix));
        if listed.is_empty() {
            return Self {
                base: std::borrow::Cow::Borrowed(policy),
                by_index: BTreeMap::new(),
            };
        }
        let mut rewritten = BTreeMap::<usize, Vec<FieldRule>>::new();
        for rule in listed {
            let rest = &rule.pointer[prefix.len()..];
            let (token, tail) = rest.find('/').map_or((rest, ""), |at| rest.split_at(at));
            // A token no array index resolves to matched nothing on the whole list either.
            let Some(index) = array_index(token) else {
                continue;
            };
            let mut rule = rule.clone();
            rule.pointer = format!("{prefix}0{tail}");
            rewritten.entry(index).or_default().push(rule);
        }
        let with_fields = |fields: Vec<FieldRule>| {
            let mut scoped = policy.clone();
            if let Some(pii) = scoped.pii.as_mut() {
                pii.fields = fields;
            }
            scoped
        };
        let by_index = rewritten
            .into_iter()
            .map(|(index, rules)| {
                (
                    index,
                    with_fields(kept.iter().copied().cloned().chain(rules).collect()),
                )
            })
            .collect();
        Self {
            base: std::borrow::Cow::Owned(with_fields(kept.into_iter().cloned().collect())),
            by_index,
        }
    }

    fn at(&self, index: usize) -> &ResolvedMiddleware {
        self.by_index.get(&index).unwrap_or(&self.base)
    }
}

/// Protects chat messages one at a time, so the privacy size cap applies per message.
struct MessageGuard<'a> {
    redactor: &'a Redactor,
    policy: &'a ResolvedMiddleware,
    call: &'a HostCall,
}

impl MessageGuard<'_> {
    /// The protected messages under `field`, or `None` when the policy blocks one of them.
    fn protect(&self, field: &str, messages: Vec<Value>) -> Option<Vec<Value>> {
        if self.policy.pii.is_none() && self.redactor.is_noop() {
            return Some(messages);
        }
        let policies = SlotPolicies::new(self.policy, field);
        let mut dropped = 0;
        let mut staged = Vec::with_capacity(messages.len());
        for (index, message) in messages.into_iter().enumerate() {
            let (message, lost) = self.protect_one(field, index, message, policies.at(index))?;
            dropped += lost;
            staged.push(message);
        }
        if dropped > 0 {
            tracing::info!(
                node.id = %self.call.node_id(),
                field,
                dropped_parts = dropped,
                "dropped reasoning the privacy policy would change"
            );
        }
        Some(staged)
    }

    /// Message `index` under `policy`, with how many reasoning parts it lost.
    fn protect_one(
        &self,
        field: &str,
        index: usize,
        mut message: Value,
        policy: &ResolvedMiddleware,
    ) -> Option<(Value, usize)> {
        let mut dropped = 0;
        let reasoning = take_array(&mut message, "reasoning").map(|parts| {
            let total = parts.len();
            let kept = self.kept_reasoning(field, parts, policy);
            dropped = total - kept.len();
            kept
        });
        let at = format!("/{field}/0");
        let pointers = identity_pointers(&at, &message);
        let protected = pointers.iter().map(String::as_str).collect::<Vec<_>>();
        let boundary = Boundary::Structured {
            protected: &protected,
            is_valid: &|wrapper| {
                wrapper
                    .pointer(&at)
                    .is_some_and(|message| OrnoChatMessage::deserialize(message).is_ok())
            },
        };
        let mut wrapper = in_slot(field, message);
        if !self.redactor.protect_json(&mut wrapper, policy, boundary) {
            tracing::debug!(node.id = %self.call.node_id(), field, index, "privacy blocked a chat message");
            return None;
        }
        let mut message = wrapper.pointer_mut(&at).map(Value::take)?;
        if let (Some(kept), Some(map)) = (reasoning, message.as_object_mut())
            && !kept.is_empty()
        {
            map.insert("reasoning".to_string(), Value::Array(kept));
        }
        Some((message, dropped))
    }

    /// PII rules see only readable reasoning; secrets are checked everywhere.
    /// A changed text or signature drops all.
    fn kept_reasoning(
        &self,
        field: &str,
        parts: Vec<Value>,
        policy: &ResolvedMiddleware,
    ) -> Vec<Value> {
        let mut kept = Vec::with_capacity(parts.len());
        for (k, part) in parts.into_iter().enumerate() {
            let mut redacted = part.clone();
            self.redactor.redact_json(&mut redacted);
            let unchanged = redacted == part
                && (policy.pii.is_none()
                    || readable_reasoning(&part)
                        .is_none_or(|readable| self.unchanged_at(field, k, &readable, policy)));
            if unchanged {
                kept.push(part);
            } else if matches!(part["type"].as_str(), Some("text" | "signature")) {
                // A signature over altered thinking is invalid, and providers refuse unsigned thinking.
                return Vec::new();
            }
        }
        kept
    }

    /// Whether `policy` leaves `part` as is at `/<field>/0/reasoning/<k>`.
    fn unchanged_at(
        &self,
        field: &str,
        k: usize,
        part: &Value,
        policy: &ResolvedMiddleware,
    ) -> bool {
        let mut holder = vec![Value::Null; k];
        holder.push(part.clone());
        let mut wrapper = in_slot(field, json!({ "reasoning": holder }));
        self.redactor
            .protect_json(&mut wrapper, policy, Boundary::Content)
            && wrapper.pointer(&format!("/{field}/0/reasoning/{k}")) == Some(part)
    }
}

// Same denylist as `BLOCK_OPAQUE_KEYS` in `agent/loop_agent/turns.rs`.
const REASONING_OPAQUE_KEYS: [&str; 7] = [
    "type",
    "id",
    "index",
    "format",
    "signature",
    "data",
    "encrypted_content",
];

/// The part PII rules may scan: none for a signature or an opaque block, a block's
/// readable entries in its own shape, any other part as is.
fn readable_reasoning(part: &Value) -> Option<Value> {
    match part["type"].as_str() {
        Some("signature") => None,
        Some("block") => {
            let projection: Map<String, Value> = part["data"]
                .as_object()?
                .iter()
                .filter(|(key, value)| {
                    !REASONING_OPAQUE_KEYS.contains(&key.as_str())
                        && !value.is_null()
                        && value.as_str() != Some("")
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            (!projection.is_empty()).then(|| json!({ "type": "block", "data": projection }))
        },
        _ => Some(part.clone()),
    }
}

#[cfg(test)]
mod tests;
