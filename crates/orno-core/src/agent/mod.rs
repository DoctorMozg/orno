//! Agent-loop seam. Every agent call routes through an
//! [`Agent`] implementation. The one impl is
//! [`LoopAgent`], which drives the bounded iteration loop with tool
//! dispatch and full five-dimension enforcement of the strictness
//! contract.
//!
//! The seam lives in its own module so `NodeExecutor` stays focused on
//! kind dispatch. [`crate::node::AgentExecutor`] is the adapter
//! that converts `NodeRequest::Agent` into [`AgentRequest`] and an
//! [`AgentOutput`] back into `NodeResponse` JSON.

pub mod budget;
mod cancel;
pub mod loop_agent;
pub(crate) mod output_schema;

use std::cell::RefCell;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::AgentError;
use crate::events::{Event, EventSink};
use crate::llm::{
    Effort, EffortResolution, EndpointOverride, OrnoChatMessage, StreamObserver, Usage,
};
use crate::middleware::ResolvedMiddleware;
use crate::pipeline::schema::{AgentPolicy, Price, RetryPolicy, Root};

pub use budget::BudgetScope;
pub use cancel::{CancelHandle, CancelSignal, cancel_pair};
pub use loop_agent::{
    AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopAgent, LoopAgentConfig, LoopHooks,
    NoopHooks,
};

type PendingEvent = Pin<Box<dyn Future<Output = ()> + Send>>;

tokio::task_local! {
    static AGENT_PUBLICATIONS: RefCell<AgentPublications>;
    static LOOP_CANCELLATION: Arc<LoopCancellation>;
}

struct LoopCancellation {
    caller: CancelSignal,
    runner: CancelSignal,
    handle: CancelHandle,
    signal: CancelSignal,
    parent: Option<Arc<Self>>,
}

impl LoopCancellation {
    fn relay(&self) -> bool {
        if self.signal.is_cancelled() {
            return true;
        }
        // A nested checkpoint can run before its parent's relay is polled again.
        if self.caller.is_cancelled()
            || self.runner.is_cancelled()
            || self.parent.as_deref().is_some_and(Self::relay)
        {
            self.handle.cancel();
            return true;
        }
        false
    }
}

/// Keeps outstanding lifecycle writes in call order during cancellation.
#[derive(Default)]
pub(crate) struct AgentPublications {
    pending: Vec<PendingEvent>,
    runner_cancel: Option<CancelSignal>,
    external_cancel: Option<CancelSignal>,
}

impl AgentPublications {
    pub(crate) async fn scope<F: Future>(
        runner_cancel: Option<CancelSignal>,
        external_cancel: Option<CancelSignal>,
        run: F,
    ) -> (F::Output, Self) {
        let scope = Self {
            runner_cancel,
            external_cancel,
            ..Self::default()
        };
        let scoped = AGENT_PUBLICATIONS.scope(RefCell::new(scope), run);
        tokio::pin!(scoped);
        let result = scoped.as_mut().await;
        let pending = scoped
            .take_value()
            .expect("agent publication scope")
            .into_inner();
        (result, pending)
    }

    pub(crate) fn runner_cancel() -> Option<CancelSignal> {
        AGENT_PUBLICATIONS
            .try_with(|scope| scope.borrow().runner_cancel.clone())
            .ok()
            .flatten()
    }

    pub(crate) async fn with_runner_cancel<F: Future>(
        caller: Option<CancelSignal>,
        run: impl FnOnce(Option<CancelSignal>) -> F,
    ) -> F::Output {
        let parent = LOOP_CANCELLATION.try_with(Arc::clone).ok();
        let Some(runner) = parent
            .as_ref()
            .map(|parent| parent.signal.clone())
            .or_else(Self::runner_cancel)
        else {
            return run(caller).await;
        };
        let Some(caller) = caller else {
            return run(Some(runner)).await;
        };
        let (handle, merged) = cancel_pair();
        let scope = Arc::new(LoopCancellation {
            caller: caller.clone(),
            runner: runner.clone(),
            handle,
            signal: merged.clone(),
            parent,
        });
        LOOP_CANCELLATION
            .scope(scope, async move {
                let work = run(Some(merged));
                tokio::pin!(work);
                tokio::select! {
                    biased;
                    () = caller.cancelled() => {},
                    () = runner.cancelled() => {},
                    output = &mut work => return output,
                }
                LOOP_CANCELLATION.with(|scope| scope.relay());
                work.await
            })
            .await
    }

    pub(crate) fn cancel_requested(cancel: Option<&CancelSignal>) -> bool {
        // A policy or hook can signal cancellation before its current executor poll returns.
        cancel.is_some_and(CancelSignal::is_cancelled)
            || LOOP_CANCELLATION
                .try_with(|scope| scope.relay())
                .unwrap_or(false)
            || AGENT_PUBLICATIONS
                .try_with(|scope| {
                    scope
                        .borrow()
                        .external_cancel
                        .as_ref()
                        .is_some_and(CancelSignal::is_cancelled)
                })
                .unwrap_or(false)
    }

    pub(crate) async fn run<F: Future>(run: F) -> F::Output {
        if AGENT_PUBLICATIONS.try_with(|_| ()).is_ok() {
            return run.await;
        }
        let (result, pending) = Self::scope(None, None, run).await;
        // Direct embedding can return on cancellation while the embedder's sink is paused.
        if !pending.is_empty() {
            tokio::spawn(pending.settle());
        }
        result
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub(crate) async fn settle(self) {
        for publication in self.pending {
            publication.await;
        }
    }

    #[cfg(feature = "script")]
    pub(crate) fn defer(sink: Arc<dyn EventSink>, event: Event) {
        Self::enqueue(Box::pin(async move { sink.record(event).await }));
    }

    pub(crate) async fn record(
        sink: &Arc<dyn EventSink>,
        event: Event,
        cancel: Option<&CancelSignal>,
    ) {
        let (Some(cancel), Ok(empty)) = (
            cancel,
            AGENT_PUBLICATIONS.try_with(|queue| queue.borrow().is_empty()),
        ) else {
            sink.record(event).await;
            return;
        };
        let sink = Arc::clone(sink);
        let mut publication: PendingEvent = Box::pin(async move { sink.record(event).await });
        if empty {
            tokio::select! {
                biased;
                () = &mut publication => return,
                () = cancel.cancelled() => {},
            }
        }
        // Keep the already-polled write. Retrying it can duplicate an observed event.
        Self::enqueue(publication);
    }

    fn enqueue(publication: PendingEvent) {
        AGENT_PUBLICATIONS.with(|queue| queue.borrow_mut().pending.push(publication));
    }
}

/// Poll an already-running delegate first so cooperative descendants can close their events.
pub(crate) async fn finish_delegation<F: Future>(
    cancel: Option<&CancelSignal>,
    work: F,
) -> Option<F::Output> {
    if let Some(cancel) = cancel {
        tokio::select! {
            biased;
            output = work => Some(output),
            () = cancel.cancelled() => None,
        }
    } else {
        Some(work.await)
    }
}

/// Result of a tool call that was open when its run ended: seeded calls a
/// previous run never answered, and calls a failed run never finished. Also stands
/// in for a call that ran but whose result was withheld (privacy block, terminal
/// tool error); callers must not assume it had no side effect.
pub const INTERRUPTED_TOOL_RESULT: &str = "interrupted: the tool call did not complete";

/// Result recorded in the transcript for the `Respond` call that ended a run.
pub const RESPOND_ACCEPTED_RESULT: &str = "accepted";

/// Input to an [`Agent`] call. Close to `crate::node::AgentNodeRequest`
/// but independent of `NodeRequest` so the seam is not coupled to node
/// dispatch — a future embedder can drive `Agent` directly without
/// constructing a `NodeRequest`.
///
/// Immutable string fields (`provider`, `model`, `system`,
/// `initial_prompt`) are `Arc<str>` / `Option<Arc<str>>` so cloning the
/// struct per-iteration inside `LoopAgent::run` is a pointer bump rather
/// than a heap allocation.
#[derive(Clone, Serialize, Deserialize)]
pub struct AgentRequest {
    /// Named reference from the pipeline's `agents:` map. Kept for
    /// diagnostics and subagent-event correlation.
    pub agent_name: String,
    /// New user message, already rendered. May be empty only when
    /// `history` is not, to continue a conversation without a new turn.
    pub initial_prompt: Arc<str>,
    /// Prior conversation the call continues, oldest first. Each `ToolCalls` message is followed
    /// directly by one result per call; only the last turn may stay open, and its missing results
    /// are closed with [`INTERRUPTED_TOOL_RESULT`]. Any other shape fails with `InvalidPolicy`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<OrnoChatMessage>,
    /// System prompt, already rendered. `None` when the agent config
    /// omits `system:`.
    pub system: Option<Arc<str>>,
    /// `LlmTransport` provider key.
    pub provider: Arc<str>,
    /// Provider-side model identifier.
    pub model: Arc<str>,
    /// Reasoning effort from the agent configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<Effort>,
    /// Strictness knobs. Enforced inside the agent impl.
    pub policy: AgentPolicy,
    /// Effective middleware for this agent, resolved by the caller before the run.
    #[serde(skip)]
    pub middleware: Arc<ResolvedMiddleware>,
    /// Tool allowlist. Each name must match a `ToolHandler` registered
    /// on the driving [`LoopAgent`]; an unknown name terminates with
    /// [`AgentError::UnknownToolCalled`].
    pub allowed_tools: Vec<String>,
    /// Subagent recursion depth this request executes at. The root
    /// agent calls runs at `0`; a subagent tool call entered
    /// from a depth `N` agent dispatches the child at `N + 1`. Delegation
    /// is gated by `policy.max_subagent_depth`, the remaining levels of
    /// delegation. Serialized with a default so old
    /// in-memory construction sites stay source-compatible.
    #[serde(default)]
    pub depth: u32,
    /// Budget scope of the calling loop, set by `SubagentHandler` for a
    /// child. The child's token and tool-call spend is charged up this
    /// chain so every ancestor's limits hold. `None` on a root request.
    /// A runtime handle, so it is never serialized.
    #[serde(skip)]
    pub parent_budget: Option<Arc<BudgetScope>>,
    /// Roots of every ancestor that declared any, set by `SubagentHandler` for a
    /// child. Each delegation is checked against every set, not only the
    /// caller's. Empty on a root request; runtime state, so never serialized.
    #[serde(skip)]
    pub ancestor_roots: Vec<Arc<[Root]>>,
    /// Schema the final answer must satisfy. When set, the agent exposes
    /// the synthetic `Respond` tool and finishes through it.
    #[serde(default)]
    pub output_schema: Option<serde_json::Value>,
    /// Rendered endpoint override for this agent's LLM calls. Carries
    /// credentials, so it is never serialized.
    #[serde(skip)]
    pub endpoint: Option<Arc<EndpointOverride>>,
    /// Effective retry policy of this agent's LLM calls, resolved by the caller.
    /// Runtime configuration, so never serialized: request hashes stay stable.
    #[serde(skip)]
    pub retry: RetryPolicy,
    /// When the call's or run's wall clock ends; copied onto every LLM request so a retry
    /// wait reaching it is not taken. Runtime-only, so request hashes and tapes do not change.
    #[serde(skip)]
    pub deadline: Option<Instant>,
    /// Model price; `None` leaves this agent's calls without a cost.
    #[serde(default)]
    pub price: Option<Price>,
    /// Embedder cancellation; a cancelled call closes its open calls as interrupted and fails
    /// with [`AgentError::Cancelled`]. A runtime handle, so it is never serialized.
    #[serde(skip)]
    pub cancel: Option<CancelSignal>,
    /// Receives the raw model text deltas of conversation turns, as trusted as
    /// [`AgentOutput::content`] and not redacted. Summaries and calls under `pii` never stream.
    #[serde(skip)]
    pub stream: Option<Arc<dyn StreamObserver>>,
    /// Worktree a workspace-bound call works in; `cmd.*` tools start there. `None` for an
    /// unbound call. Runtime-only, so request hashes and tapes do not change.
    #[serde(skip)]
    pub workspace: Option<PathBuf>,
}

// Manual so the observer trait needs no `Debug`; it prints as present or absent.
impl std::fmt::Debug for AgentRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentRequest")
            .field("agent_name", &self.agent_name)
            .field("initial_prompt", &self.initial_prompt)
            .field("history", &self.history)
            .field("system", &self.system)
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("effort", &self.effort)
            .field("policy", &self.policy)
            .field("middleware", &self.middleware)
            .field("allowed_tools", &self.allowed_tools)
            .field("depth", &self.depth)
            .field("parent_budget", &self.parent_budget)
            .field("ancestor_roots", &self.ancestor_roots)
            .field("output_schema", &self.output_schema)
            .field("endpoint", &self.endpoint)
            .field("retry", &self.retry)
            .field("deadline", &self.deadline)
            .field("price", &self.price)
            .field("cancel", &self.cancel)
            .field("stream", &self.stream.is_some())
            .field("workspace", &self.workspace)
            .finish()
    }
}

/// Successful agent-loop output. Returns the LLM's terminal text
/// answer, finish reason, and token usage from the final iteration.
/// Intermediate tool-call turns are recorded as events; this struct
/// carries only the final observable answer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentOutput {
    pub content: String,
    pub finish_reason: Option<String>,
    pub usage: Option<Usage>,
    /// Number of agent loop iterations that ran before returning. Starts
    /// at `0` for a single-shot call that returned a text answer on the
    /// first LLM turn. Used by `SubagentCompleted` events so a parent
    /// agent can surface the child's loop cost without reparsing the
    /// event stream.
    #[serde(default)]
    pub iterations: u32,
    /// Cumulative raw provider token totals across every LLM turn in this
    /// run and its subagents. Zero when the transport did not report usage.
    #[serde(default)]
    pub total_tokens: u64,
    /// Tokens charged against `max_total_tokens` across this run and its
    /// subagents: `total_tokens` with cache reads at the agent's cache price.
    #[serde(default)]
    pub budget_tokens: u64,
    /// Prompt tokens across this run and its subagents; part of `total_tokens`.
    #[serde(default)]
    pub input_tokens: u64,
    /// Completion tokens across this run and its subagents; part of `total_tokens`.
    #[serde(default)]
    pub output_tokens: u64,
    /// Prompt tokens served from a provider cache across this run and its subagents;
    /// `pii` calls add none, and a `pii` agent reports zero.
    #[serde(default, skip_serializing_if = "crate::util::is_zero_u64")]
    pub cache_read_tokens: u64,
    /// Prompt tokens written to a provider cache across this run and its subagents;
    /// `pii` calls add none, and a `pii` agent reports zero.
    #[serde(default, skip_serializing_if = "crate::util::is_zero_u64")]
    pub cache_write_tokens: u64,
    /// Spend in USD across this run and its subagents. `None` when the
    /// agent has no `price`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_cost_usd: Option<f64>,
    /// The effort the last conversation turn asked for and resolved to;
    /// `None` when the agent requested no effort.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<EffortResolution>,
    /// State object produced by `SetState` calls during the loop. `None`
    /// when the agent made no `SetState` calls or the policy denied them;
    /// `AgentExecutor` then leaves `state` out of the result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<serde_json::Value>,
    /// Validated `Respond` arguments when the request carried an
    /// `output_schema`; `content` is then this value serialized compactly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json: Option<serde_json::Value>,
}

/// What an [`Agent`] call returns, on success and on failure. A call that
/// fails before any model reply still records its prompt and resume results.
#[derive(Debug)]
#[must_use = "the transcript and result of an agent call"]
pub struct AgentRun {
    /// Messages the call added, so `history` followed by `transcript` is a valid next `history`.
    /// Same copies the model saw, minus reasoning privacy would change (altered signed blocks fail
    /// replay): text parts, text-bearing `Block`s, and all such blocks once a text part is dropped.
    pub transcript: Vec<OrnoChatMessage>,
    /// The final answer, or why the call failed.
    pub result: Result<AgentOutput, AgentError>,
}

/// Agent-loop contract. Every agent call executes through an
/// implementation of this trait. The `run_id` / `node_id` pair scopes
/// events the impl emits into the shared `EventSink`.
#[async_trait]
pub trait Agent: Send + Sync {
    async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun;
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::AgentOutput;

    fn output(cache_read_tokens: u64, cache_write_tokens: u64) -> AgentOutput {
        AgentOutput {
            content: "done".into(),
            finish_reason: None,
            usage: None,
            iterations: 0,
            total_tokens: 15,
            budget_tokens: 15,
            input_tokens: 10,
            output_tokens: 5,
            cache_read_tokens,
            cache_write_tokens,
            total_cost_usd: None,
            effort: None,
            state: None,
            json: None,
        }
    }

    #[test]
    fn agent_request_retry_policy_leaves_the_wire_unchanged() {
        let mut req = crate::agent::loop_agent::tests::helpers::request();
        let before = serde_json::to_value(&req).expect("serializes");

        req.retry = crate::pipeline::RetryPolicy {
            max_attempts: 7,
            base_delay_ms: 11,
            max_delay_ms: 1_300,
        };
        let after = serde_json::to_value(&req).expect("serializes");

        assert_eq!(after, before);
        assert!(after.get("retry").is_none(), "{after}");
    }

    #[test]
    fn agent_output_omits_zero_cache_counts() {
        let wire = serde_json::to_value(output(0, 0)).expect("serializes");

        assert!(wire.get("cache_read_tokens").is_none(), "{wire}");
        assert!(wire.get("cache_write_tokens").is_none(), "{wire}");
    }

    #[test]
    fn agent_output_keeps_nonzero_cache_counts() {
        let wire = serde_json::to_value(output(4, 2)).expect("serializes");

        assert_eq!(
            (&wire["cache_read_tokens"], &wire["cache_write_tokens"]),
            (&json!(4), &json!(2)),
            "{wire}"
        );
        let back: AgentOutput = serde_json::from_value(wire).expect("round-trips");
        assert_eq!((back.cache_read_tokens, back.cache_write_tokens), (4, 2));
    }

    #[test]
    fn legacy_agent_output_without_budget_tokens_reads_as_zero() {
        let legacy = json!({
            "content": "done", "finish_reason": null, "usage": null,
            "iterations": 0, "total_tokens": 15, "input_tokens": 10, "output_tokens": 5,
        });

        let back: AgentOutput = serde_json::from_value(legacy).expect("a legacy output reads");

        assert_eq!((back.total_tokens, back.budget_tokens), (15, 0));
    }
}
