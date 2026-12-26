//! One host call: build the node request, run it under its limits, and turn
//! the outcome into what the script and the event stream each see.

mod admission;
mod agent;
mod cancel;
mod custom;
mod git;
mod identity;
mod messages;
mod protect;
mod recorder;
mod shell;

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tracing::instrument::WithSubscriber;

pub(super) use self::cancel::AgentCancellation;
pub(super) use self::custom::{catch_custom_unwind, custom_input_hash_of, custom_panic_failure};
pub(super) use self::identity::RequestIdentity;
pub(super) use self::protect::{ResultGuard, protect_text};
pub(super) use self::recorder::CallRecorder;
use crate::agent::BudgetScope;
use crate::error::NodeError;
use crate::events::{EventSink, NodeFailure, Redactor};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::node::worktree::with_worktree_privacy;
use crate::node::{NodeExecutor, NodeRegistry};
use crate::pipeline::PipelineSpec;
use crate::script::{HostCall, HostKind};
use crate::tool::CutoffPublication;
use crate::util::render_error_chain;

use super::super::typed_agent_failure;
use super::tape::{CallEntry, CallResult, CallUsage, TapeRecorder};
use super::{DriverObserver, RunnerConfig};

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

/// Inputs used to construct one run's [`CallEnv`].
pub(super) struct CallEnvParts {
    pub(super) run_id: String,
    pub(super) spec: Arc<PipelineSpec>,
    pub(super) registry: Arc<NodeRegistry>,
    pub(super) sink: Arc<dyn EventSink>,
    pub(super) redactor: Arc<Redactor>,
    pub(super) budget: Arc<BudgetScope>,
    pub(super) config: RunnerConfig,
    pub(super) plan_value: Value,
    pub(super) recorder: Option<Arc<TapeRecorder>>,
    pub(super) observer: Arc<dyn DriverObserver>,
}

/// Per-run host-call dispatcher composing identity hashing, privacy guarding, and recording.
pub(super) struct CallEnv {
    run_id: String,
    registry: Arc<NodeRegistry>,
    pub(super) observer: Arc<dyn DriverObserver>,
    pub(super) identity: RequestIdentity,
    pub(super) guard: ResultGuard,
    pub(super) recorder: CallRecorder,
}

impl CallEnv {
    pub(super) fn new(parts: CallEnvParts) -> Self {
        let CallEnvParts {
            run_id,
            spec,
            registry,
            sink,
            redactor,
            budget,
            config,
            plan_value,
            recorder,
            observer,
        } = parts;
        Self {
            identity: RequestIdentity::new(plan_value),
            guard: ResultGuard::new(
                redactor,
                spec,
                config.max_output_bytes,
                config.max_node_output_bytes,
            ),
            recorder: CallRecorder::new(run_id.clone(), sink, budget, recorder),
            run_id,
            registry,
            observer,
        }
    }

    pub(in crate::execution::script_run) fn prepare_agent_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Option<Result<AdmittedInput, NodeFailure>> {
        self.guard
            .prepare_agent_input(call, policy, &*self.observer)
    }

    pub(in crate::execution::script_run) fn prepare_strict_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Option<Result<AdmittedInput, NodeFailure>> {
        self.guard
            .prepare_strict_input(call, policy, &*self.observer)
    }

    pub(super) async fn execute(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
        agent: AgentDispatch<'_, Option<Result<AdmittedInput, NodeFailure>>>,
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
            && !self.guard.redactor().protect_json(
                &mut call.payload.clone(),
                policy,
                Boundary::Identity,
            )
        {
            return CallOutput::rejected(NodeFailure::PrivacyBlocked);
        }
        let dispatch = async {
            match call.kind {
                HostKind::Agent => self.dispatch_agent(call, &exec, policy, agent).await,
                HostKind::Cmd => self.run_cmd(call, &node_id, &exec).await,
                HostKind::Worktree => {
                    with_worktree_privacy(
                        self.guard.redactor(),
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
        let raw = if git && (policy.pii.is_some() || !self.guard.redactor().is_noop()) {
            // Git's internal diagnostics can contain paths and excerpts.
            // The host logs the outcome when the complete payload is available.
            dispatch.with_subscriber(tracing::Dispatch::none()).await
        } else {
            dispatch.await
        };
        let output = self.guard.protect_settlement(call, raw, policy);
        if let Err(detail) = &output.js {
            tracing::warn!(node.id = %node_id, node.kind = kind, failure = %detail["kind"], "call rejected");
        }
        output
    }

    async fn dispatch_agent(
        &self,
        call: &HostCall,
        exec: &Arc<dyn NodeExecutor>,
        policy: &ResolvedMiddleware,
        AgentDispatch {
            input,
            budget,
            cancellation,
        }: AgentDispatch<'_, Option<Result<AdmittedInput, NodeFailure>>>,
    ) -> CallOutput {
        match input.unwrap_or_else(|| self.guard.admit_input(call, policy)) {
            Ok(input) => {
                let agent = AgentDispatch {
                    input,
                    budget: budget.clone(),
                    cancellation,
                };
                let mut output = self.run_agent(call, exec, agent).await;
                output.usage = usage_of(budget.as_deref(), policy.pii.is_some());
                output
            },
            Err(failure) => CallOutput::rejected(failure),
        }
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

    fn executor_failure(err: &NodeError) -> NodeFailure {
        typed_agent_failure(err, &Redactor::default(), usize::MAX).unwrap_or_else(|| {
            NodeFailure::ExecutorError {
                error: render_error_chain(err),
            }
        })
    }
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

fn unknown(what: &str, name: &str) -> NodeFailure {
    NodeFailure::ExecutorError {
        error: format!("the spec declares no {what} named `{name}`"),
    }
}

#[cfg(test)]
mod tests;
