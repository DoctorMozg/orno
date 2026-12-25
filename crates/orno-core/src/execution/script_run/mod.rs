//! Drives a JS pipeline's `run()`: every `ctx.agent.*` / `ctx.cmd.*` call
//! becomes a node on the event stream, runs through the registered
//! executors, and is checked against the run-level `budget`.
//!
//! The VM thread only ever sees answers; this module owns concurrency,
//! limits and events. A call's node id is `<name>#<n>`, counted per name in
//! JS call order, so it is the same on every run of the same script and
//! inputs. Together with the request hash of the call it is the key a
//! recording indexes by; see the `tape` module for how calls are recorded
//! and replayed.

mod call;
mod custom_timing;
mod driver;
mod observer;
mod outcomes;
mod replay_entry;
mod runner;
mod tape;
mod terminator;

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::RunnerConfig;
use crate::agent::{BudgetScope, CancelSignal};
use crate::error::{CallAdmissionError, ScriptError};
use crate::events::{
    BudgetKind, CallMetadata, Event, EventSink, NodeFailure, Redactor, RunFailure, RunUsage,
};
use crate::node::NodeRegistry;
use crate::pipeline::PipelineSpec;
use crate::script::{HostCall, RunParams, Thrown};
use custom_timing::CustomTiming;
use observer::DriverObserver;
pub use tape::{
    CallEntry, CallResult, CallUsage, InterruptStage, OnMiss, RecordedCall, ReplayTape, ScriptRef,
    ScriptTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapePhase, TapeRecorder, digest_of,
    masked_secrets,
};
pub(super) use tape::{QueuedCall, TerminalRecord};
pub(in crate::execution) use terminator::{ManagedCommit, ManagedTerminal, RunTerminator};

/// What a run needs besides the VM. The spec's secret references must
/// already be resolved: `run()` is told nothing about them.
#[derive(Debug, Clone)]
pub struct ScriptRunInputs {
    pub run_id: String,
    pub spec: Arc<PipelineSpec>,
    /// Exactly the names the script declares in `export const env`.
    pub env: BTreeMap<String, String>,
    /// What `Date` reads for the whole run, in ms since the epoch.
    pub clock_ms: f64,
    /// The spec as `plan()` returned it, secrets still handles. Part of
    /// every call's request hash.
    pub plan_value: Value,
    /// Recording and replay of the run's calls.
    pub tape: ScriptTape,
    /// When the run's `timeout_secs` clock started; work before the script,
    /// such as MCP startup, counts against it.
    pub started_at: Instant,
}

/// How a run ended; mirrors the `RunFinished` envelope.
#[derive(Debug, Clone)]
pub struct ScriptRunOutcome {
    /// `false` when `run()` threw, returned something unusable, or the run
    /// broke a budget. Failed calls the script caught do not count.
    pub ok: bool,
    /// Calls that finished with `ok: false`, in the order they finished.
    pub failed_nodes: Vec<String>,
    pub output: Option<Value>,
    pub error: Option<RunFailure>,
    /// Worktrees the run left on disk; see `Event::RunFinished`.
    pub kept_worktrees: Vec<String>,
}

impl ScriptRunOutcome {
    pub(in crate::execution) fn failed(error: Option<RunFailure>) -> Self {
        Self::failed_with_nodes(Vec::new(), error)
    }

    pub(super) fn failed_with_nodes(failed_nodes: Vec<String>, error: Option<RunFailure>) -> Self {
        Self {
            ok: false,
            failed_nodes,
            output: None,
            error,
            kept_worktrees: Vec::new(),
        }
    }

    pub(super) fn fail_internal(&mut self, message: String) {
        self.ok = false;
        self.output = None;
        self.error = Some(RunFailure::Internal { message });
    }

    pub(super) fn interrupt(&mut self) {
        self.ok = false;
        self.output = None;
        self.error = None;
        self.failed_nodes.retain(|id| id != "<interrupted>");
        self.failed_nodes.push("<interrupted>".to_owned());
    }
}

pub(super) struct DeferredRun {
    pub outcome: ScriptRunOutcome,
    pub usage: RunUsage,
    pub stage: Option<InterruptStage>,
    boundary: InterruptStage,
    pub started: bool,
    pub(super) queued: Vec<QueuedCall>,
    pub(super) budget_breach: Option<BudgetKind>,
    refused_worktrees: HashSet<String>,
    /// Strict replay published every recorded call publication itself, so the
    /// recording's trailing shutdown events may follow.
    pub(super) reached_recorded_end: bool,
}

impl DeferredRun {
    pub(super) fn before_script(started: bool) -> Self {
        let mut outcome = ScriptRunOutcome::failed(None);
        outcome.interrupt();
        Self {
            outcome,
            usage: RunUsage::default(),
            stage: Some(InterruptStage::BeforeScript),
            boundary: InterruptStage::BeforeScript,
            started,
            queued: Vec::new(),
            budget_breach: None,
            refused_worktrees: HashSet::new(),
            reached_recorded_end: false,
        }
    }

    pub(super) fn startup_failure(error: RunFailure) -> Self {
        Self {
            outcome: ScriptRunOutcome::failed(Some(error)),
            usage: RunUsage::default(),
            stage: None,
            boundary: InterruptStage::BeforeScript,
            started: true,
            queued: Vec::new(),
            budget_breach: None,
            refused_worktrees: HashSet::new(),
            reached_recorded_end: false,
        }
    }

    pub(super) fn interrupt(&mut self) {
        self.stage.get_or_insert(self.boundary);
        self.outcome.interrupt();
    }

    pub(super) fn terminal_event(&self, run_id: &str) -> Event {
        Event::RunFinished {
            run_id: run_id.to_owned(),
            ok: self.outcome.ok,
            failed_nodes: self.outcome.failed_nodes.clone(),
            output: self.outcome.output.clone(),
            error: self.outcome.error.clone(),
            kept_worktrees: self.outcome.kept_worktrees.clone(),
            usage: self.usage.clone(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplaySource {
    ManagedVm,
    Callback,
}

struct ReplayOptions<'a> {
    cancel: Option<&'a CancelSignal>,
    source: ReplaySource,
}

/// Lifecycle hooks for [`ScriptRunner::run_replay_with`].
pub struct ReplayHooks<B, S, T> {
    pub before_run_started: B,
    pub start: S,
    pub before_terminal: T,
}

struct ScriptEntry<F> {
    start: F,
    source: ReplaySource,
    /// The caller publishes the recording's run events around the run.
    phased: bool,
}

/// Runs the `run()` of a loaded script against a set of executors.
pub struct ScriptRunner {
    sink: Arc<dyn EventSink>,
    registry: Arc<NodeRegistry>,
    redactor: Arc<Redactor>,
    config: RunnerConfig,
    observer: Arc<dyn DriverObserver>,
}

struct ReplayMiss {
    node_id: String,
    reason: String,
}

/// How the driving loop ended.
enum End {
    Script(Result<Option<Value>, ScriptError>, Option<Thrown>),
    Breach(BudgetKind),
    Internal(String),
    ProtocolFailure(String),
    DispatchFailed(String),
    StartupDeadline,
    ReplayMiss(ReplayMiss),
    Interrupted(InterruptStage),
}

impl End {
    /// Why calls still in flight were cut off.
    fn reason(&self) -> String {
        match self {
            Self::Script(Ok(_), _) => "run() returned while the call was in flight".to_string(),
            Self::Script(Err(_), _) => "run() ended with an error".to_string(),
            Self::Breach(kind) => format!("the run's {kind} budget was exceeded"),
            Self::StartupDeadline => {
                "the run's wall-clock budget expired before dispatch".to_owned()
            },
            Self::Internal(_) | Self::ProtocolFailure(_) | Self::DispatchFailed(_) => {
                "the run failed internally".to_string()
            },
            Self::ReplayMiss(_) => "the recording could not answer a call".to_string(),
            Self::Interrupted(_) => "the run was interrupted".to_string(),
        }
    }
}

/// The run's totals from its root budget scope. Cache counts reveal shared
/// prompt prefixes, so any `pii` in the run keeps them off, as on `llm_response_received`.
fn run_usage(budget: &BudgetScope, hide_cache: bool) -> RunUsage {
    let cache = |count: u64| (!hide_cache && count > 0).then_some(count);
    let cost = budget.cost_used_usd();
    RunUsage {
        input_tokens: budget.input_tokens_used(),
        output_tokens: budget.output_tokens_used(),
        total_tokens: budget.tokens_used(),
        cache_read_tokens: cache(budget.cache_read_tokens_used()),
        cache_write_tokens: cache(budget.cache_write_tokens_used()),
        cost_usd: (cost > 0.0).then_some(cost),
    }
}

/// A call whose task is running.
#[derive(Clone)]
struct Running {
    node_id: String,
    node_kind: String,
    metadata: CallMetadata,
    request_hash: String,
    /// Keep the agent's ledger alive even if joining its task returns no output.
    call_budget: Option<Arc<BudgetScope>>,
    /// The call's policy has `pii`, so its recording keeps no cache counts.
    pii: bool,
    custom_timing: Option<CustomTiming>,
    abort_on_cutoff: Option<AbortHandle>,
}

#[derive(Clone, Copy)]
struct TerminalOutcome<'a> {
    failure: Option<&'a NodeFailure>,
    succeeded_before_refusal: bool,
}

impl<'a> TerminalOutcome<'a> {
    fn event_failure(self) -> Option<&'a NodeFailure> {
        if self.succeeded_before_refusal {
            None
        } else {
            self.failure
        }
    }
}

/// Why a replay can no longer show that it reached the recording's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Divergence {
    /// A publication did not come from the recording, or one was dropped.
    Synthesized,
    /// The run stopped on the host's cancel signal or clock.
    StoppedLocally,
}

fn custom_tape_key(raw_hash: &str, input_hash: blake3::Hash) -> String {
    format!("{raw_hash}:{}", input_hash.to_hex())
}

fn run_params(inputs: &ScriptRunInputs, deadline_at: Instant) -> RunParams {
    let timeout = deadline_at.saturating_duration_since(Instant::now());
    RunParams {
        env: inputs.env.clone(),
        run_id: inputs.run_id.clone(),
        clock_ms: inputs.clock_ms,
        timeout,
        agents: inputs.spec.agents.keys().cloned().collect(),
        commands: inputs.spec.commands.keys().cloned().collect(),
        worktrees: inputs.spec.git.is_some(),
    }
}

fn reject_duplicate_call(call: HostCall, error: &CallAdmissionError) {
    let mut detail = json!(error);
    detail["message"] = Value::String(error.to_string());
    tracing::debug!(
        node.kind = call.kind.as_str(),
        "duplicate host call rejected"
    );
    call.reject(&detail);
}

fn attach_node_id(detail: &mut Value, node_id: &str) {
    if let Some(map) = detail.as_object_mut() {
        map.insert("node_id".into(), Value::String(node_id.to_string()));
    }
}

#[cfg(test)]
mod hash_tests;
#[cfg(test)]
mod merge_tests;
#[cfg(test)]
#[cfg(target_os = "linux")]
mod sandbox_tests;
#[cfg(test)]
mod tape_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod workspace_tests;
#[cfg(test)]
mod worktree_tests;
