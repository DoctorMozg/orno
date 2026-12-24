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
mod tape;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::task::{AbortHandle, Id, JoinError, JoinSet};
use tokio::time::Instant;
use tracing::instrument;
use tracing::instrument::WithSubscriber;

use super::RunnerConfig;
use crate::agent::{AgentPublications, BudgetScope, CancelSignal};
use crate::error::{CallAdmissionError, ScriptError};
use crate::events::redactor::RedactionSnapshot;
use crate::events::{
    BudgetKind, CallMetadata, Event, EventSink, NodeFailure, ORNO_VERSION, Redactor, RunFailure,
    RunUsage, truncate_excerpt, truncate_tail,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::node::NodeRegistry;
use crate::node::worktree::with_worktree_privacy;
use crate::pipeline::PipelineSpec;
use crate::script::{
    ExternalReply, ExternalSettlement, HostCall, HostKind, RunParams, ScriptEvent, ScriptRun,
    ScriptVm, SettlementDisposition, SettlementGate, SettlementMeta, SettlementNotice, Thrown,
};
use crate::tool::CutoffPublication;
use call::{
    AdmittedInput, AgentCancellation, AgentDispatch, CallAdmission, CallEnv, CallOutput,
    catch_custom_unwind, custom_panic_failure, protect_text,
};
pub use tape::{
    CallEntry, CallResult, CallUsage, InterruptStage, OnMiss, RecordedCall, ReplayTape, ScriptRef,
    ScriptTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapePhase, TapeRecorder, digest_of,
    masked_secrets,
};
use tape::{CallLine, Decision, OrderedCall, Publication};
pub(super) use tape::{QueuedCall, TerminalRecord};

/// Lines of the JS stack kept on `RunFinished.error`.
const STACK_TAIL_LINES: usize = 8;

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
        let mut outcome = ScriptRunOutcome {
            ok: false,
            failed_nodes: Vec::new(),
            output: None,
            error: None,
            kept_worktrees: Vec::new(),
        };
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
}

impl ScriptRunner {
    /// `registry` needs an `agent` and a `shell` executor; commands run
    /// through the latter. A spec with a `git` block also needs a `worktree`
    /// executor for creation and a workspace provider for binding and finalization.
    #[must_use]
    pub fn new(
        sink: Arc<dyn EventSink>,
        registry: Arc<NodeRegistry>,
        redactor: Arc<Redactor>,
        config: RunnerConfig,
    ) -> Self {
        Self {
            sink,
            registry,
            redactor,
            config,
        }
    }

    /// Run `run()` to its end, emitting `RunStarted` … `RunFinished`.
    ///
    /// Always returns an outcome: a failure of the script, a budget breach
    /// or a VM fault is a failed run, not an `Err`. Dropping the future
    /// aborts the script and every call in flight.
    #[instrument(skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run(&self, vm: &ScriptVm, inputs: ScriptRunInputs) -> ScriptRunOutcome {
        vm.admit_console_async(&inputs.spec, &self.redactor).await;
        self.run_with(inputs, |params| vm.run(params)).await
    }

    /// Run a VM with cooperative cancellation and immediate terminal publication.
    #[instrument(skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_cancelable(
        &self,
        vm: &ScriptVm,
        inputs: ScriptRunInputs,
        cancel: &CancelSignal,
    ) -> ScriptRunOutcome {
        vm.admit_console_async(&inputs.spec, &self.redactor).await;
        self.run_standalone(inputs, |params| vm.run(params), Some(cancel))
            .await
    }

    /// Drive an external callback with the same execution and privacy policies as the VM.
    #[instrument(skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_with(
        &self,
        inputs: ScriptRunInputs,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
    ) -> ScriptRunOutcome {
        self.run_standalone(inputs, start, None).await
    }

    /// Replay an admitted VM, holding publication through the tape's drain events.
    /// The second return value reports live cancellation before terminal commitment.
    #[instrument(skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_replay(
        &self,
        vm: &ScriptVm,
        inputs: ScriptRunInputs,
        cancel: &CancelSignal,
    ) -> (ScriptRunOutcome, bool) {
        self.replay_with(
            inputs,
            ReplayHooks {
                before_run_started: || Ok(()),
                start: |params| vm.run(params),
                before_terminal: || std::future::ready(()),
            },
            ReplayOptions {
                cancel: Some(cancel),
                source: ReplaySource::ManagedVm,
            },
        )
        .await
    }

    /// Replay an external callback or VM with hooks around `RunStarted` and terminal drain.
    #[instrument(skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_replay_with<B, S, T, F>(
        &self,
        inputs: ScriptRunInputs,
        cancel: &CancelSignal,
        hooks: ReplayHooks<B, S, T>,
    ) -> (ScriptRunOutcome, bool)
    where
        B: FnOnce() -> Result<(), ScriptError>,
        S: FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        T: FnOnce() -> F,
        F: Future<Output = ()>,
    {
        self.replay_with(
            inputs,
            hooks,
            ReplayOptions {
                cancel: Some(cancel),
                source: ReplaySource::Callback,
            },
        )
        .await
    }

    async fn replay_with<B, S, T, F>(
        &self,
        inputs: ScriptRunInputs,
        hooks: ReplayHooks<B, S, T>,
        options: ReplayOptions<'_>,
    ) -> (ScriptRunOutcome, bool)
    where
        B: FnOnce() -> Result<(), ScriptError>,
        S: FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        T: FnOnce() -> F,
        F: Future<Output = ()>,
    {
        let ReplayOptions { cancel, source } = options;
        let tape = inputs.tape.replay.as_ref().filter(|tape| tape.is_offline());
        if let Some(tape) = tape {
            self.publish_phase(tape, TapePhase::Before).await;
        }
        if let Some(tape) =
            tape.filter(|tape| tape.interrupt_stage() == Some(InterruptStage::BeforeScript))
        {
            let started = tape.interrupted_run_started() == Some(true);
            if started {
                self.record_run_started(&inputs.run_id).await;
            }
            let mut run = DeferredRun::before_script(started);
            // Recorded calls the script never ran leave its shutdown events unproven.
            run.reached_recorded_end =
                started && tape.unused() == 0 && !cancel.is_some_and(CancelSignal::is_cancelled);
            return self
                .finish_replay_run(&inputs, Some(tape), run, cancel)
                .await;
        }
        if let Some(failure) = tape.and_then(ReplayTape::startup_failure) {
            return self.replay_startup_failure(&inputs, failure, cancel).await;
        }
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            return (DeferredRun::before_script(false).outcome, true);
        }
        if let Err(err) = (hooks.before_run_started)() {
            let defaults = inputs.spec.default_middleware();
            let metadata_only = inputs.spec.has_any_pii() && defaults.pii.is_none();
            let outcome = ScriptRunOutcome {
                ok: false,
                failed_nodes: Vec::new(),
                output: None,
                error: Some(self.script_failure(err, None, &defaults, metadata_only)),
                kept_worktrees: Vec::new(),
            };
            return (outcome, false);
        }
        let run = self
            .run_deferred_with_source(
                &inputs,
                ScriptEntry {
                    start: hooks.start,
                    source,
                    phased: true,
                },
                cancel,
                None::<fn()>,
            )
            .await;
        (hooks.before_terminal)().await;
        self.finish_replay_run(&inputs, tape, run, cancel).await
    }

    async fn replay_startup_failure(
        &self,
        inputs: &ScriptRunInputs,
        failure: &RunFailure,
        cancel: Option<&CancelSignal>,
    ) -> (ScriptRunOutcome, bool) {
        self.record_run_started(&inputs.run_id).await;
        let outcome = ScriptRunOutcome {
            ok: false,
            failed_nodes: Vec::new(),
            output: None,
            error: Some(failure.clone()),
            kept_worktrees: Vec::new(),
        };
        self.sink
            .record(Event::RunFinished {
                run_id: inputs.run_id.clone(),
                ok: false,
                failed_nodes: Vec::new(),
                output: None,
                error: Some(failure.clone()),
                kept_worktrees: Vec::new(),
                usage: RunUsage::default(),
            })
            .await;
        (outcome, cancel.is_some_and(CancelSignal::is_cancelled))
    }

    async fn finish_replay_run(
        &self,
        inputs: &ScriptRunInputs,
        tape: Option<&ReplayTape>,
        mut run: DeferredRun,
        cancel: Option<&CancelSignal>,
    ) -> (ScriptRunOutcome, bool) {
        if !run.started {
            return (run.outcome, cancel.is_some_and(CancelSignal::is_cancelled));
        }
        if let Some(tape) = tape
            && run.reached_recorded_end
            && !cancel.is_some_and(CancelSignal::is_cancelled)
        {
            self.publish_phase(tape, TapePhase::Drain).await;
        }
        let cancelled = cancel.is_some_and(CancelSignal::is_cancelled);
        if cancelled
            || (tape.and_then(ReplayTape::interrupt_stage) == Some(InterruptStage::AfterScript)
                && run.boundary == InterruptStage::AfterScript)
        {
            run.interrupt();
        }
        self.sink.record(run.terminal_event(&inputs.run_id)).await;
        if let Some(tape) = tape {
            self.publish_phase(tape, TapePhase::After).await;
        }
        (run.outcome, cancelled)
    }

    async fn publish_phase(&self, tape: &ReplayTape, phase: TapePhase) {
        for event in tape.run_events(phase) {
            self.sink.record(event.clone()).await;
        }
    }

    async fn run_standalone(
        &self,
        inputs: ScriptRunInputs,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        cancel: Option<&CancelSignal>,
    ) -> ScriptRunOutcome {
        if inputs.tape.replay.as_ref().is_some_and(|tape| {
            tape.is_offline()
                && (tape.interrupt_stage().is_some()
                    || tape.startup_failure().is_some()
                    || tape.budget_breach().is_some())
        }) {
            return Box::pin(self.replay_with(
                inputs,
                ReplayHooks {
                    before_run_started: || Ok(()),
                    start,
                    before_terminal: || std::future::ready(()),
                },
                ReplayOptions {
                    cancel,
                    source: ReplaySource::Callback,
                },
            ))
            .await
            .0;
        }
        let mut run = self
            .run_deferred(&inputs, start, cancel, None::<fn()>)
            .await;
        self.clean_worktrees(&inputs, &mut run).await;
        self.sink.record(run.terminal_event(&inputs.run_id)).await;
        run.outcome
    }

    async fn record_run_started(&self, run_id: &str) {
        self.sink
            .record(Event::RunStarted {
                run_id: run_id.to_string(),
                orno_version: ORNO_VERSION.to_string(),
            })
            .await;
    }

    pub(super) async fn run_deferred(
        &self,
        inputs: &ScriptRunInputs,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        cancel: Option<&CancelSignal>,
        stop: Option<impl FnOnce()>,
    ) -> DeferredRun {
        Box::pin(self.run_deferred_with_source(
            inputs,
            ScriptEntry {
                start,
                source: ReplaySource::Callback,
                phased: false,
            },
            cancel,
            stop,
        ))
        .await
    }

    async fn run_deferred_with_source(
        &self,
        inputs: &ScriptRunInputs,
        entry: ScriptEntry<impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>>,
        cancel: Option<&CancelSignal>,
        stop: Option<impl FnOnce()>,
    ) -> DeferredRun {
        let capture_queue = stop.is_some() && inputs.tape.recorder.is_some();
        self.record_run_started(&inputs.run_id).await;
        let mut driver = Driver::new(self, inputs);
        driver.managed_vm_replay = entry.source == ReplaySource::ManagedVm
            && driver.replay.as_ref().is_some_and(ReplayTape::is_offline);
        driver.publishes_run_events = entry.phased;
        let end = if !driver.replay.as_ref().is_some_and(ReplayTape::is_offline)
            && !cancel.is_some_and(CancelSignal::is_cancelled)
            && Instant::now() >= driver.deadline_at
        {
            End::StartupDeadline
        } else {
            Box::pin(driver.drive(entry.start, inputs, cancel)).await
        };
        if cancel.is_some_and(CancelSignal::is_cancelled)
            && let Some(stop) = stop
        {
            stop();
        }
        driver.cancel_in_flight(&end).await;
        let reached_recorded_end = driver.reached_recorded_end(&end);
        let queued = if capture_queue && matches!(&end, End::Script(..)) {
            driver.queued_evidence()
        } else {
            Vec::new()
        };
        if let Some(unused) = driver.replay.as_ref().map(ReplayTape::unused)
            && unused > 0
        {
            tracing::info!(unused, "the recording holds calls this run did not make");
        }
        self.build_deferred_run(inputs, driver, end, (queued, reached_recorded_end))
    }

    fn build_deferred_run(
        &self,
        inputs: &ScriptRunInputs,
        driver: Driver<'_>,
        end: End,
        (queued, reached_recorded_end): (Vec<QueuedCall>, bool),
    ) -> DeferredRun {
        let defaults = inputs.spec.default_middleware();
        let has_pii = inputs.spec.has_any_pii();
        let usage = run_usage(&driver.budget, has_pii);
        let (stage, boundary) = match end {
            End::Interrupted(stage) => (Some(stage), stage),
            End::DispatchFailed(_) | End::StartupDeadline => (None, InterruptStage::BeforeScript),
            End::Script(..) => (None, InterruptStage::AfterScript),
            _ => (None, InterruptStage::DuringScript),
        };
        let budget_breach = matches!(
            end,
            End::Breach(BudgetKind::WallClock) | End::StartupDeadline
        )
        .then_some(BudgetKind::WallClock);
        let outcome = self.outcome_of(
            end,
            driver.failed,
            &defaults,
            has_pii && defaults.pii.is_none(),
        );
        DeferredRun {
            outcome,
            usage,
            stage,
            boundary,
            started: true,
            queued,
            budget_breach,
            refused_worktrees: driver.refused_worktrees,
            reached_recorded_end,
        }
    }

    pub(super) async fn clean_worktrees(&self, inputs: &ScriptRunInputs, run: &mut DeferredRun) {
        if !inputs
            .tape
            .replay
            .as_ref()
            .is_some_and(ReplayTape::is_offline)
        {
            run.outcome.kept_worktrees = self
                .finish_worktrees(
                    &inputs.run_id,
                    run.outcome.ok,
                    &inputs.spec.default_middleware(),
                    std::mem::take(&mut run.refused_worktrees),
                )
                .await;
        }
        tracing::info!(
            ok = run.outcome.ok,
            failed_nodes = run.outcome.failed_nodes.len(),
            kept_worktrees = run.outcome.kept_worktrees.len(),
            "run finished"
        );
    }

    #[instrument(level = "debug", skip_all, fields(pipeline.run_id = %run_id, run.ok = run_ok))]
    async fn finish_worktrees(
        &self,
        run_id: &str,
        run_ok: bool,
        policy: &ResolvedMiddleware,
        refused: HashSet<String>,
    ) -> Vec<String> {
        let Some(provider) = self.registry.workspace_provider() else {
            return Vec::new();
        };
        let cleanup = with_worktree_privacy(
            &self.redactor,
            policy,
            refused,
            provider.finish_run(run_id, run_ok),
        );
        let paths = if policy.pii.is_some() || !self.redactor.is_noop() {
            cleanup.with_subscriber(tracing::Dispatch::none()).await
        } else {
            cleanup.await
        };
        if policy.pii.is_none() {
            if self.redactor.is_noop() {
                return paths;
            }
            return self.redactor.with_snapshot(|snapshot| {
                if !snapshot.protect_json(&mut json!("kept_worktrees"), Boundary::Identity) {
                    return Vec::new();
                }
                paths
                    .into_iter()
                    .map(|path| protect_text(snapshot, path))
                    .collect()
            });
        }
        let mut details = json!({ "kept_worktrees": paths });
        if !self
            .redactor
            .protect_json(&mut details, policy, Boundary::Content)
        {
            return Vec::new();
        }
        serde_json::from_value(details["kept_worktrees"].take()).unwrap_or_default()
    }

    fn outcome_of(
        &self,
        end: End,
        failed_nodes: Vec<String>,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> ScriptRunOutcome {
        let failure = |error| ScriptRunOutcome {
            ok: false,
            failed_nodes: failed_nodes.clone(),
            output: None,
            error: Some(error),
            kept_worktrees: Vec::new(),
        };
        match end {
            End::Script(Ok(mut output), _) => {
                if let Some(value) = output.as_mut()
                    && !self
                        .redactor
                        .protect_json(value, defaults, Boundary::Content)
                {
                    return failure(RunFailure::InvalidOutput {
                        reason: "run output blocked by privacy policy".to_string(),
                    });
                }
                ScriptRunOutcome {
                    ok: true,
                    failed_nodes,
                    output,
                    error: None,
                    kept_worktrees: Vec::new(),
                }
            },
            End::Script(Err(error), thrown) => {
                failure(self.script_failure(error, thrown, defaults, metadata_only))
            },
            End::Interrupted(_) => {
                let mut outcome = ScriptRunOutcome {
                    ok: false,
                    failed_nodes,
                    output: None,
                    error: None,
                    kept_worktrees: Vec::new(),
                };
                outcome.interrupt();
                outcome
            },
            End::StartupDeadline => failure(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock,
            }),
            End::Breach(budget_kind) => failure(RunFailure::BudgetExceeded { budget_kind }),
            End::Internal(message) | End::DispatchFailed(message) => {
                failure(RunFailure::Internal {
                    message: self.protect_diagnostic(&message, defaults, metadata_only),
                })
            },
            End::ProtocolFailure(message) => failure(RunFailure::Internal { message }),
            End::ReplayMiss(ReplayMiss { node_id, reason }) => {
                failure(RunFailure::ReplayMiss { node_id, reason })
            },
        }
    }

    fn script_failure(
        &self,
        error: ScriptError,
        thrown: Option<Thrown>,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> RunFailure {
        match error {
            ScriptError::Exception { message, stack } => self.exception(
                ScriptException {
                    message,
                    stack,
                    thrown,
                },
                defaults,
                metadata_only,
            ),
            ScriptError::Timeout { .. } => RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock,
            },
            ScriptError::MemoryLimit { limit_bytes } => RunFailure::MemoryLimit {
                limit_bytes: limit_bytes as u64,
            },
            ScriptError::RunResult { reason } => RunFailure::InvalidOutput {
                reason: self.protect_diagnostic(&reason, defaults, metadata_only),
            },
            ScriptError::ProtocolFailure { message } => RunFailure::Internal { message },
            other => RunFailure::Internal {
                message: self.protect_diagnostic(&other.to_string(), defaults, metadata_only),
            },
        }
    }

    fn exception(
        &self,
        exception: ScriptException,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> RunFailure {
        let omitted = || RunFailure::Exception {
            message: "script exception details omitted by privacy policy".into(),
            stack_tail: String::new(),
        };
        if metadata_only {
            return omitted();
        }
        let ScriptException {
            mut message,
            stack,
            thrown,
        } = exception;
        if defaults.pii.is_some() {
            let (structured, prefix) = match thrown {
                Some(Thrown::Opaque) => return omitted(),
                Some(Thrown::Json(value)) => (Some(value), "thrown non-error value: "),
                None => (
                    serde_json::from_str::<Value>(&message)
                        .ok()
                        .filter(|value| value.is_array() || value.is_object()),
                    "",
                ),
            };
            if let Some(mut value) = structured {
                if !self
                    .redactor
                    .protect_json(&mut value, defaults, Boundary::Content)
                {
                    return omitted();
                }
                message = format!("{prefix}{value}");
            }
        }
        let mut detail = json!({ "message": message, "stack": stack });
        if !self
            .redactor
            .protect_json(&mut detail, defaults, Boundary::Content)
        {
            return omitted();
        }
        let cap = self.config.max_output_bytes;
        RunFailure::Exception {
            message: truncate_excerpt(detail["message"].as_str().unwrap_or_default(), cap),
            stack_tail: truncate_tail(
                &stack_tail(detail["stack"].as_str().unwrap_or_default()),
                cap,
            ),
        }
    }

    fn protect_diagnostic(
        &self,
        message: &str,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> String {
        self.redactor.with_snapshot(|snapshot| {
            crate::events::protect_diagnostic_with_snapshot(
                message,
                snapshot,
                defaults,
                metadata_only,
                self.config.max_output_bytes,
            )
        })
    }
}

struct ScriptException {
    message: String,
    stack: String,
    thrown: Option<Thrown>,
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

fn stack_tail(stack: &str) -> String {
    let lines: Vec<&str> = stack.lines().collect();
    let from = lines.len().saturating_sub(STACK_TAIL_LINES);
    lines[from..].join("\n")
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

#[derive(Clone, Copy)]
struct CustomTiming {
    started_at: Instant,
    limit: Duration,
    deadline_at: Instant,
    per_call: bool,
}

impl CustomTiming {
    fn start(timeout: Option<Duration>, run_deadline: Instant) -> Self {
        let started_at = Instant::now();
        let remaining = run_deadline.saturating_duration_since(started_at);
        let per_call_limit = timeout.filter(|timeout| *timeout < remaining);
        let limit = per_call_limit.unwrap_or(remaining);
        Self {
            started_at,
            limit,
            deadline_at: started_at + limit,
            per_call: per_call_limit.is_some(),
        }
    }

    async fn execute<T>(
        self,
        execute: impl Future<Output = T>,
    ) -> Result<Result<T, Duration>, NodeFailure> {
        let mut execute = Box::pin(execute);
        let expired = || {
            let now = Instant::now();
            (now >= self.deadline_at).then_some(now - self.started_at)
        };
        let completion = poll_fn(|cx| {
            if let Some(elapsed) = expired() {
                return Poll::Ready(Ok(Err(elapsed)));
            }
            let response = match catch_custom_unwind(|| execute.as_mut().poll(cx)) {
                Ok(response) => response,
                Err(failure) => return Poll::Ready(Err(failure)),
            };
            // An executor can cross the deadline within a single poll.
            if let Some(elapsed) = expired() {
                return Poll::Ready(Ok(Err(elapsed)));
            }
            response.map(|value| Ok(Ok(value)))
        });

        // The driver aborts still-pending work when the run deadline wins.
        let result = if self.per_call {
            let expiry = async {
                tokio::time::sleep_until(self.deadline_at).await;
                self.started_at.elapsed()
            };
            tokio::select! {
                biased;
                elapsed = expiry => Ok(Err(elapsed)),
                completion = completion => completion,
            }
        } else {
            completion.await
        };
        // A poll panic or timer win can leave executor-owned state to drop here.
        catch_custom_unwind(|| drop(execute))?;
        result
    }

    fn failure(self) -> NodeFailure {
        NodeFailure::TimedOut {
            limit_secs: self.limit.as_secs(),
            stderr_tail: None,
        }
    }
}

struct CompletedCall {
    call: HostCall,
    output: CallOutput,
    custom: Option<CustomCompletion>,
    publications: AgentPublications,
}

struct CustomCompletion {
    timeout_elapsed: Option<Duration>,
    input_hash: Option<blake3::Hash>,
}

struct CallStart {
    running: Running,
    decision: Decision,
    policy: ResolvedMiddleware,
    prepared_input: Option<Result<AdmittedInput, NodeFailure>>,
    identity_blocked: bool,
    legacy_line_order: Option<usize>,
}

struct StrictRequest<'a> {
    call: &'a HostCall,
    policy: &'a ResolvedMiddleware,
    ordinary_hash: String,
    refusal_hash: String,
}

impl<'a> StrictRequest<'a> {
    fn prepare(env: &CallEnv, call: &'a HostCall, policy: &'a ResolvedMiddleware) -> Self {
        let prepared_input = env.prepare_strict_input(call, policy);
        Self {
            call,
            policy,
            ordinary_hash: env.request_hash(call, prepared_input.as_ref()),
            refusal_hash: env.identity_refusal_hash(call),
        }
    }

    fn identity_blocked(&self, secrets: &RedactionSnapshot<'_>) -> bool {
        CallEnv::identity_blocked_in_view(
            self.call,
            &self.call.node_id(),
            self.policy,
            Some(secrets),
        )
    }
}

struct StrictSlot<'a> {
    node_id: String,
    hash: &'a str,
    refused: bool,
}

struct PendingSettlement {
    key: u64,
    running: Running,
    failure: Option<NodeFailure>,
    usage: CallUsage,
    worktree: Option<String>,
    _cutoff_publication: Option<CutoffPublication>,
}

struct PublishedAbandoned {
    key: u64,
    running: Running,
    failure: Option<NodeFailure>,
    usage: CallUsage,
}

type SettlementPublication = Pin<Box<dyn Future<Output = PublishedAbandoned> + Send>>;

struct Settlements {
    gate: Arc<SettlementGate>,
    notices: tokio::sync::mpsc::UnboundedReceiver<SettlementNotice>,
    pending: BTreeMap<u64, PendingSettlement>,
    abandoned: VecDeque<PendingSettlement>,
    publishing: Option<SettlementPublication>,
    budget_trigger_key: Option<u64>,
    next_key: u64,
}

impl Settlements {
    fn new(budget: Arc<BudgetScope>, deadline: Instant) -> Self {
        let (notices, receiver) = tokio::sync::mpsc::unbounded_channel();
        Self {
            gate: SettlementGate::new(notices, budget, deadline),
            notices: receiver,
            pending: BTreeMap::new(),
            abandoned: VecDeque::new(),
            publishing: None,
            budget_trigger_key: None,
            next_key: 0,
        }
    }
}

impl Drop for Settlements {
    fn drop(&mut self) {
        self.gate.close();
    }
}

struct PendingCall {
    call: HostCall,
    admission: CallAdmission,
    cancel_watch: Option<AbortHandle>,
}

impl PendingCall {
    fn reject(self, error: &CallAdmissionError) {
        if let Some(watch) = self.cancel_watch {
            watch.abort();
        }
        reject_duplicate_call(self.call, error);
    }
}

type StrictAdmission = (Vec<(PendingCall, CallAdmissionError)>, IncomingAdmission);

enum IncomingAdmission {
    Accepted(CallAdmission),
    OverBudget(CallAdmission, BudgetKind),
    Duplicate(CallAdmissionError),
    End(End),
}

#[derive(Default)]
struct PendingCalls {
    by_id: BTreeMap<u64, PendingCall>,
}

impl PendingCalls {
    fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    fn pop_front(&mut self) -> Option<PendingCall> {
        // Ordered replay reads the FIFO head and never registers a watch.
        let (_, pending) = self.by_id.pop_first()?;
        debug_assert!(pending.cancel_watch.is_none());
        Some(pending)
    }
}

#[derive(Default)]
struct CallAdmissions {
    /// A true entry marks a requested identity hidden by a refusal.
    claimed: HashMap<String, bool>,
}

impl CallAdmissions {
    fn collides(&self, requested: &str, published: &str) -> bool {
        self.claimed.contains_key(requested) || self.claimed.contains_key(published)
    }

    fn claim(&mut self, requested: &str, published: &str) -> Result<(), CallAdmissionError> {
        if self.collides(requested, published) {
            return Err(CallAdmissionError::DuplicateNodeId {
                node_id: published.to_owned(),
            });
        }
        let identity_blocked = requested != published;
        if identity_blocked {
            self.claimed.insert(published.to_owned(), false);
        }
        self.claimed.insert(requested.to_owned(), identity_blocked);
        Ok(())
    }

    fn refresh_identity(
        &mut self,
        call: &HostCall,
        admission: &mut CallAdmission,
        identity_blocked: impl FnOnce(&str, &ResolvedMiddleware) -> bool,
    ) -> Result<(), CallAdmissionError> {
        // The shared redactor can gain secrets while a call waits for a slot.
        if !admission.identity_blocked && identity_blocked(&admission.node_id, &admission.policy) {
            self.claim_refusal(admission, call.identity_refusal_id())?;
        }
        Ok(())
    }

    fn claim_refusal(
        &mut self,
        admission: &mut CallAdmission,
        published: String,
    ) -> Result<(), CallAdmissionError> {
        if self.claimed.contains_key(&published) {
            return Err(CallAdmissionError::DuplicateNodeId { node_id: published });
        }
        self.claimed.insert(published.clone(), false);
        *self
            .claimed
            .get_mut(&admission.node_id)
            .expect("claimed on admission") = true;
        admission.node_id = published;
        admission.identity_blocked = true;
        Ok(())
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

/// The mutable state of one run: queue, running tasks, counters.
struct Driver<'a> {
    runner: &'a ScriptRunner,
    env: Arc<CallEnv>,
    budget: Arc<BudgetScope>,
    deadline_at: Instant,
    wall_clock_at: Option<Instant>,
    cancel: Option<CancelSignal>,
    run_id: String,
    max_agent_calls: u32,
    max_cmd_calls: Option<u32>,
    /// Zero without a `git` block, where no worktree call can be made.
    max_worktrees: u32,
    max_parallel: usize,
    agent_calls: u32,
    cmd_calls: u32,
    worktree_calls: u32,
    /// Admission order also lets a cancel notification remove its own call.
    pending: PendingCalls,
    admissions: CallAdmissions,
    next_call_id: u64,
    queued_cancels: JoinSet<u64>,
    tasks: JoinSet<CompletedCall>,
    agent_cutoff: watch::Sender<Option<String>>,
    pending_publications: JoinSet<CompletedCall>,
    running: HashMap<Id, Running>,
    undispatched: Option<Box<(Running, NodeFailure)>>,
    settlements: Settlements,
    recorded_budget_cause: bool,
    failed: Vec<String>,
    refused_worktrees: HashSet<String>,
    replay: Option<ReplayTape>,
    managed_vm_replay: bool,
    publications: VecDeque<Publication>,
    ordered_calls: HashMap<String, OrderedCall>,
    /// Recorded run events publish with the ordered schedule.
    publishes_run_events: bool,
    /// Set only through `diverge`; trailing shutdown events need it unset.
    diverged: Option<Divergence>,
    legacy_cutoffs: Vec<(usize, Running, Box<CallLine>)>,
    ordinary_call_names: HashMap<String, HostKind>,
    refused_call_names: HashSet<String>,
}

impl<'a> Driver<'a> {
    fn call_env(
        runner: &ScriptRunner,
        inputs: &ScriptRunInputs,
        budget: &Arc<BudgetScope>,
    ) -> Arc<CallEnv> {
        Arc::new(CallEnv {
            run_id: inputs.run_id.clone(),
            spec: Arc::clone(&inputs.spec),
            registry: Arc::clone(&runner.registry),
            sink: Arc::clone(&runner.sink),
            redactor: Arc::clone(&runner.redactor),
            budget: Arc::clone(budget),
            max_output_bytes: runner.config.max_output_bytes,
            max_node_output_bytes: runner.config.max_node_output_bytes,
            plan_value: inputs.plan_value.clone(),
            recorder: inputs.tape.recorder.clone(),
        })
    }

    fn new(runner: &'a ScriptRunner, inputs: &ScriptRunInputs) -> Self {
        let limits = &inputs.spec.budget;
        let budget = BudgetScope::new(
            limits.max_total_tokens.unwrap_or(0),
            limits.max_cost_usd,
            0,
            None,
        );
        let env = Self::call_env(runner, inputs, &budget);
        let mut replay = inputs.tape.replay.clone();
        let publications = replay
            .as_mut()
            .map_or_else(VecDeque::new, ReplayTape::take_publications);
        let deadline_at = inputs.started_at + Duration::from_secs(limits.timeout_secs);
        let settlements = Settlements::new(Arc::clone(&budget), deadline_at);
        Self {
            runner,
            env,
            budget,
            deadline_at,
            wall_clock_at: None,
            cancel: None,
            run_id: inputs.run_id.clone(),
            max_agent_calls: limits.max_agent_calls,
            max_cmd_calls: limits.max_cmd_calls,
            max_worktrees: inputs.spec.git.as_ref().map_or(0, |git| git.max_worktrees),
            max_parallel: runner.config.max_parallel_calls.max(1),
            agent_calls: 0,
            cmd_calls: 0,
            worktree_calls: 0,
            pending: PendingCalls::default(),
            admissions: CallAdmissions::default(),
            next_call_id: 0,
            queued_cancels: JoinSet::new(),
            tasks: JoinSet::new(),
            agent_cutoff: watch::channel(None).0,
            pending_publications: JoinSet::new(),
            running: HashMap::new(),
            undispatched: None,
            settlements,
            recorded_budget_cause: false,
            failed: Vec::new(),
            refused_worktrees: HashSet::new(),
            replay,
            managed_vm_replay: false,
            publications,
            ordered_calls: HashMap::new(),
            publishes_run_events: false,
            diverged: None,
            legacy_cutoffs: Vec::new(),
            ordinary_call_names: HashMap::new(),
            refused_call_names: HashSet::new(),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "single ordered select for all driver events"
    )]
    async fn drive(
        &mut self,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        inputs: &ScriptRunInputs,
        cancel: Option<&CancelSignal>,
    ) -> End {
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return End::Interrupted(InterruptStage::BeforeScript);
        }
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_insufficient_after_script_timeline)
        {
            return End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::INSUFFICIENT_TIMELINE.to_owned(),
            });
        }
        let cancellation = async {
            if let Some(cancel) = cancel {
                cancel.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let mut cancellation = pin!(cancellation);
        self.cancel = cancel.cloned();
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return End::Interrupted(InterruptStage::BeforeScript);
        }
        let mut script = match start(run_params(inputs, self.deadline_at)) {
            Ok(script) => script,
            Err(e) => return End::DispatchFailed(e.to_string()),
        };
        let mut deadline = pin!(tokio::time::sleep_until(self.deadline_at));
        #[cfg(test)]
        let poll_deadline = tape_tests::replay_driver_timer_enabled();
        #[cfg(not(test))]
        let poll_deadline = true;

        loop {
            if cancel.is_some_and(CancelSignal::is_cancelled) {
                self.diverge(Divergence::StoppedLocally);
                script.abort();
                return End::Interrupted(InterruptStage::DuringScript);
            }
            self.start_abandoned_publication();
            let publishing = self.settlements.publishing.is_some();
            if !publishing && let Some(end) = self.start_ready().await {
                script.abort();
                return end;
            }
            if self.interrupted_replay_exhausted() {
                script.abort();
                return End::Interrupted(InterruptStage::DuringScript);
            }
            if self.wall_clock_replay_exhausted() {
                script.abort();
                return End::Breach(BudgetKind::WallClock);
            }
            tokio::select! {
                biased;
                () = &mut cancellation => {
                    self.diverge(Divergence::StoppedLocally);
                    script.abort();
                    return End::Interrupted(InterruptStage::DuringScript);
                },
                () = &mut deadline, if poll_deadline => {
                    #[cfg(test)]
                    tape_tests::observe_deadline_candidate(tape_tests::DeadlineWinner::Driver);
                    let end = self.deadline_end(cancel);
                    #[cfg(test)]
                    tape_tests::observe_deadline_resolution(tape_tests::DeadlineWinner::Driver, &end);
                    script.abort();
                    return end;
                },
                Some(notice) = self.settlements.notices.recv() => {
                    self.account_settlement(&notice);
                    if let Some(kind) = self.budget.over_limit() {
                        script.abort();
                        return End::Breach(kind);
                    }
                },
                // Commits can publish while the runner's sink has no capacity.
                published = async { self.settlements.publishing.as_mut().expect("active publication").await }, if publishing => {
                    self.settlements.publishing = None;
                    self.finish_abandoned_publication(&published, None);
                },
                Some(joined) = self.tasks.join_next_with_id(), if !publishing => {
                    if let Some(end) = self.complete(joined).await {
                        script.abort();
                        return end;
                    }
                },
                Some(joined) = self.pending_publications.join_next_with_id(), if !publishing => {
                    if let Some(end) = self.complete(joined).await {
                        script.abort();
                        return end;
                    }
                },
                Some(cancelled) = self.queued_cancels.join_next(), if !publishing => {
                    if let Some(end) = self.settle_queued_cancel(cancelled).await {
                        script.abort();
                        return end;
                    }
                },
                event = async {
                    let event = script.next_with_throw().await;
                    #[cfg(test)]
                    if let Some(event) = &event {
                        tape_tests::before_accept_replay_event(&event.event).await;
                    }
                    event
                }, if !publishing => {
                    let Some(event) = event else {
                        if self.waiting_on_unresolved_replay_evidence() {
                            return End::ReplayMiss(ReplayMiss {
                                node_id: "<run>".to_owned(),
                                reason: ReplayTape::UNRESOLVED_FRONTIER.to_owned(),
                            });
                        }
                        return End::Internal("the script runtime stopped unexpectedly".to_string());
                    };
                    match event.event {
                        ScriptEvent::Call(call) => {
                            if let Some(end) = self.admit(call) {
                                script.abort();
                                return end;
                            }
                        }
                        ScriptEvent::Finished(result) => {
                            if !script.is_vm() && matches!(result, Err(ScriptError::Cancelled)) {
                                self.diverge(Divergence::StoppedLocally);
                                return End::Interrupted(InterruptStage::DuringScript);
                            }
                            if self.managed_vm_replay
                                && matches!(result, Err(ScriptError::Timeout { phase: "run()", .. }))
                            {
                                #[cfg(test)]
                                tape_tests::observe_deadline_candidate(tape_tests::DeadlineWinner::Watchdog);
                                let end = self.deadline_end(cancel);
                                #[cfg(test)]
                                tape_tests::observe_deadline_resolution(tape_tests::DeadlineWinner::Watchdog, &end);
                                return end;
                            }
                            if let Some(tape) = self.replay.as_ref()
                                && tape.is_offline()
                                && if tape.interrupt_stage().is_some()
                                    || tape.is_wall_clock_breach()
                                {
                                    tape.unused() > 0
                                        || tape.next_queued_call().is_some()
                                        || (!self.publications.is_empty() && !self.ordered_cutoff_pending())
                                } else {
                                    result.is_ok() && tape.unused() > 0
                                }
                            {
                                return End::ReplayMiss(ReplayMiss {
                                    node_id: "<run>".to_owned(),
                                    reason: "run() finished before consuming the recorded calls".to_owned(),
                                });
                            }
                            return End::Script(result, event.thrown);
                        },
                    }
                },
            }
        }
    }

    /// Record that the published run left the recording; the first reason is kept.
    fn diverge(&mut self, why: Divergence) {
        if self.diverged.is_none() {
            tracing::debug!(divergence = ?why, "replay left the recorded timeline");
            self.diverged = Some(why);
        }
    }

    fn deadline_end(&mut self, cancel: Option<&CancelSignal>) -> End {
        self.diverge(Divergence::StoppedLocally);
        if self.managed_vm_replay && cancel.is_some_and(CancelSignal::is_cancelled) {
            return End::Interrupted(InterruptStage::DuringScript);
        }
        self.wall_clock_at = Some(Instant::now());
        // An outstanding reply cannot establish that the VM is waiting for that reply.
        if !self.managed_vm_replay && self.waiting_on_unresolved_replay_evidence() {
            return End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::UNRESOLVED_FRONTIER.to_owned(),
            });
        }
        End::Breach(BudgetKind::WallClock)
    }

    fn is_offline_replay(&self) -> bool {
        self.replay.as_ref().is_some_and(ReplayTape::is_offline)
    }

    fn replays_during_script_interruption(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayTape::is_during_script_interruption)
    }

    fn waiting_on_unresolved_replay_evidence(&self) -> bool {
        self.replay.as_ref().is_some_and(|tape| {
            tape.has_after_script_queue()
                && (tape.unused() > 0
                    || tape.next_queued_call().is_some()
                    || (!self.publications.is_empty() && !self.ordered_cutoff_pending()))
        }) && self.tasks.is_empty()
            && self.pending_publications.is_empty()
            && self.settlements.pending.is_empty()
            && self.pending.is_empty()
    }

    fn replay_idle(&self) -> bool {
        self.replay.as_ref().is_some_and(|tape| tape.unused() == 0)
            && self.publications.is_empty()
            && self.ordered_calls.is_empty()
            && self.pending.is_empty()
            && self.running.is_empty()
            && self.tasks.is_empty()
            && self.pending_publications.is_empty()
            && self.settlements.pending.is_empty()
    }

    fn interrupted_replay_exhausted(&self) -> bool {
        self.replays_during_script_interruption() && self.replay_idle()
    }

    fn wall_clock_replay_exhausted(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayTape::is_wall_clock_breach)
            && self.replay_idle()
    }

    /// Count a new call against the run budget and queue it.
    fn admit(&mut self, call: HostCall) -> Option<End> {
        if let Err(error) = call.validate_ingress() {
            let mut output = CallOutput::rejected(NodeFailure::ExecutorError {
                error: error.to_string(),
            });
            let Err(detail) = &mut output.js else {
                unreachable!("invalid calls always reject");
            };
            attach_node_id(detail, &call.identity_refusal_id());
            call.reject(detail);
            return None;
        }
        let (rejected, incoming) = if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            let Some(admission) = self.admit_strict(&call) else {
                return Some(End::ReplayMiss(unstable_matcher()));
            };
            admission
        } else if self.env.redactor.is_noop() {
            // Secrets only accumulate, so this observation is a coherent empty view.
            (Vec::new(), self.admit_incoming(&call, None))
        } else {
            let redactor = Arc::clone(&self.env.redactor);
            redactor.with_snapshot(|secrets| {
                let rejected = self.reconcile_pending_admissions(secrets);
                let incoming = self.admit_incoming(&call, Some(secrets));
                (rejected, incoming)
            })
        };
        // Reply in queue order after releasing the matcher, including for tracing subscribers.
        for (pending, error) in rejected {
            pending.reject(&error);
        }
        let admission = match incoming {
            IncomingAdmission::Accepted(admission) => admission,
            IncomingAdmission::OverBudget(admission, kind) => {
                return Some(self.check_replay_at_call_limit(&call, &admission, kind));
            },
            IncomingAdmission::Duplicate(error) => {
                reject_duplicate_call(call, &error);
                return None;
            },
            IncomingAdmission::End(end) => return Some(end),
        };
        self.enqueue_admitted_call(call, admission);
        None
    }

    fn enqueue_admitted_call(&mut self, call: HostCall, admission: CallAdmission) {
        let id = self.next_call_id;
        self.next_call_id += 1;
        // SDK calls can settle without a slot. Keep recorded starts in the tape's order.
        let cancel_watch = if call.kind == HostKind::Agent
            && self.env.recorder.is_none()
            && self.replay.is_none()
            && let Some(signal) = call.controls.cancel.clone()
        {
            Some(self.queued_cancels.spawn(async move {
                signal.cancelled().await;
                id
            }))
        } else {
            None
        };
        self.pending.by_id.insert(
            id,
            PendingCall {
                call,
                admission,
                cancel_watch,
            },
        );
    }

    fn admit_strict(&mut self, call: &HostCall) -> Option<StrictAdmission> {
        let tape = self.replay.as_ref().expect("strict replay");
        let compare_ordinary = tape.is_legacy_single_reply_queue() && tape.unused() != 0;
        let env = Arc::clone(&self.env);
        let requested = call.node_id();
        env.redactor.with_stable_matcher(
            || {
                compare_ordinary.then(|| {
                    let input = env.prepare_strict_input(call, &env.policy(call));
                    env.request_hash(call, input.as_ref())
                })
            },
            |ordinary_hash, secrets| {
                let rejected = self.reconcile_pending_admissions(secrets);
                let claimed = self.admissions.claimed.get(&requested).copied();
                let incoming = self.admit_after_script_queue_incoming(
                    call,
                    &requested,
                    claimed,
                    (secrets, ordinary_hash.as_deref()),
                );
                (rejected, incoming)
            },
        )
    }

    fn admit_incoming(
        &mut self,
        call: &HostCall,
        secrets: Option<&RedactionSnapshot<'_>>,
    ) -> IncomingAdmission {
        let requested = call.node_id();
        let claimed = self.admissions.claimed.get(&requested).copied();
        let ordered_refusal_matches = self
            .publications
            .front()
            .and_then(Publication::start_node_id)
            .and_then(|id| self.replay.as_ref()?.identity_refusal_hash(id))
            .map(|hash| hash == self.env.identity_refusal_hash(call));
        // A scheduled refusal can identify this request only if its hash agrees.
        let recorded_refusal = claimed == Some(true)
            || ordered_refusal_matches.unwrap_or_else(|| {
                self.publications.is_empty()
                    && self
                        .replay
                        .as_ref()
                        .and_then(|tape| tape.identity_refusal_hash(&call.identity_refusal_id()))
                        .is_some()
            });
        let admission = self
            .env
            .admission(call, &requested, recorded_refusal, secrets);
        if call.kind == HostKind::Custom {
            let kind = call.node_kind(false);
            // A declared built-in owns every ordinal of this name, including on replay.
            if self.env.spec.agents.contains_key(&kind)
                || self.env.spec.commands.contains_key(&kind)
            {
                return IncomingAdmission::Duplicate(CallAdmissionError::DuplicateNodeId {
                    node_id: admission.node_id,
                });
            }
        }
        if ordered_refusal_matches == Some(false)
            && !self.admissions.collides(&requested, &admission.node_id)
        {
            return IncomingAdmission::End(End::ReplayMiss(ReplayMiss {
                node_id: call.identity_refusal_id(),
                reason: ReplayTape::REQUEST_DIFFERS.to_owned(),
            }));
        }
        if let Err(error) = self.admissions.claim(&requested, &admission.node_id) {
            return IncomingAdmission::Duplicate(error);
        }
        if self.replay.as_ref().is_some_and(|tape| {
            tape.reached_after_script_queue() && tape.next_queued_call().is_none()
        }) {
            return IncomingAdmission::End(End::ReplayMiss(ReplayMiss {
                node_id: admission.node_id,
                reason: ReplayTape::MISSING_CALL.to_owned(),
            }));
        }
        if let Some(kind) = self.charge_call(call.kind) {
            return IncomingAdmission::OverBudget(admission, kind);
        }
        IncomingAdmission::Accepted(admission)
    }

    fn admit_after_script_queue_incoming(
        &mut self,
        call: &HostCall,
        requested: &str,
        claimed: Option<bool>,
        (secrets, ordinary_hash): (&RedactionSnapshot<'_>, Option<&str>),
    ) -> IncomingAdmission {
        let (recorded_refusal, early_miss) = self.classify_after_script_admission(
            call,
            requested,
            claimed,
            (secrets, ordinary_hash),
        );
        let admission = self
            .env
            .admission(call, requested, recorded_refusal, Some(secrets));
        if call.kind == HostKind::Custom {
            let kind = call.node_kind(false);
            if self.env.spec.agents.contains_key(&kind)
                || self.env.spec.commands.contains_key(&kind)
            {
                return IncomingAdmission::Duplicate(CallAdmissionError::DuplicateNodeId {
                    node_id: admission.node_id,
                });
            }
        }
        if let Some(miss) = early_miss
            && !self.admissions.collides(requested, &admission.node_id)
        {
            return IncomingAdmission::End(End::ReplayMiss(miss));
        }
        if let Err(error) = self.admissions.claim(requested, &admission.node_id) {
            return IncomingAdmission::Duplicate(error);
        }
        let tape = self.replay.as_ref().expect("after_script queue tape");
        if self.at_replay_queue(tape) && tape.next_queued_call().is_none() {
            return IncomingAdmission::End(End::ReplayMiss(
                self.missing_queued_call(call, admission.identity_blocked),
            ));
        }
        if let Some(kind) = self.charge_call(call.kind) {
            return IncomingAdmission::OverBudget(admission, kind);
        }
        IncomingAdmission::Accepted(admission)
    }

    fn classify_after_script_admission(
        &self,
        call: &HostCall,
        requested: &str,
        claimed: Option<bool>,
        (secrets, ordinary_hash): (&RedactionSnapshot<'_>, Option<&str>),
    ) -> (bool, Option<ReplayMiss>) {
        let tape = self.replay.as_ref().expect("after_script queue tape");
        let refusal_id = call.identity_refusal_id();
        let policy = self.env.policy(call);
        let currently_blocked = claimed == Some(true)
            || CallEnv::identity_blocked_in_view(call, requested, &policy, Some(secrets));
        if !tape.is_legacy_single_reply_queue() {
            let ordered_node = self
                .publications
                .iter()
                .filter_map(Publication::start_node_id)
                .nth(self.pending.by_id.len());
            if let Some(recorded_id) = ordered_node
                && let Some(recorded_hash) = tape.identity_refusal_hash(recorded_id)
            {
                if refusal_id == recorded_id
                    && self.env.identity_refusal_hash(call) == recorded_hash
                {
                    return (true, None);
                }
                let (node_id, reason) = if refusal_id == recorded_id {
                    (refusal_id, ReplayTape::REQUEST_DIFFERS)
                } else {
                    ("<run>".to_owned(), ReplayTape::MISSING_CALL)
                };
                return (
                    false,
                    Some(ReplayMiss {
                        node_id,
                        reason: reason.to_owned(),
                    }),
                );
            }
            return (false, None);
        }
        if tape.unused() == 0 || currently_blocked {
            return (false, None);
        }
        let refusal_matches = tape
            .identity_refusal_hash(&refusal_id)
            .is_some_and(|hash| hash == self.env.identity_refusal_hash(call));
        let ordinary_matches = ordinary_hash.is_some_and(|hash| {
            tape.exact_ordinary_matches(requested, hash, call.kind == HostKind::Custom)
        });
        if refusal_matches && ordinary_matches {
            return (
                false,
                Some(ReplayMiss {
                    node_id: "<run>".to_owned(),
                    reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
                }),
            );
        }
        (refusal_matches, None)
    }

    fn missing_queued_call(&self, call: &HostCall, blocked: bool) -> ReplayMiss {
        let strict = self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue);
        let proved = self.ordinary_call_names.get(&call.name) == Some(&call.kind)
            && !self.refused_call_names.contains(&call.name);
        ReplayMiss {
            node_id: if !blocked && (!strict || proved) {
                call.node_id()
            } else {
                "<run>".to_owned()
            },
            reason: ReplayTape::MISSING_CALL.to_owned(),
        }
    }

    fn check_replay_at_call_limit(
        &self,
        call: &HostCall,
        admission: &CallAdmission,
        kind: BudgetKind,
    ) -> End {
        let Some(tape) = self
            .replay
            .as_ref()
            .filter(|tape| tape.is_offline() && tape.interrupt_stage().is_some())
        else {
            return End::Breach(kind);
        };
        if tape.has_after_script_queue() {
            return self.check_after_script_queue_at_call_limit(tape, call, admission, kind);
        }
        match self.match_replay_queue(call, admission) {
            Ok(Some(_)) => return End::Breach(kind),
            Err(miss) => return End::ReplayMiss(miss),
            Ok(None) => {},
        }
        let ordered_node = self
            .publications
            .iter()
            .filter_map(Publication::start_node_id)
            .nth(self.pending.by_id.len());
        let matched = if ordered_node.is_none() && !self.publications.is_empty() {
            Err(ReplayTape::MISSING_CALL.to_owned())
        } else {
            let hash = if admission.identity_blocked {
                self.env.identity_refusal_hash(call)
            } else {
                let input = self.env.prepare_agent_input(call, &admission.policy);
                self.env.request_hash(call, input.as_ref())
            };
            let custom = call.kind == HostKind::Custom;
            tape.matching_entry(&admission.node_id, &hash, ordered_node, custom)
                .map_err(str::to_owned)
                .and_then(|entry| {
                    if custom {
                        self.env
                            .check_custom_replay_size(call, entry)
                            .map_err(|failure| failure.message())
                    } else {
                        Ok(())
                    }
                })
        };
        match matched {
            Ok(()) => End::Breach(kind),
            Err(reason) => End::ReplayMiss(ReplayMiss {
                node_id: admission.node_id.clone(),
                reason,
            }),
        }
    }

    fn check_after_script_queue_at_call_limit(
        &self,
        tape: &ReplayTape,
        call: &HostCall,
        admission: &CallAdmission,
        kind: BudgetKind,
    ) -> End {
        let pending_len = self.pending.by_id.len();
        if !tape.is_legacy_single_reply_queue() {
            let remaining_starts = self
                .publications
                .iter()
                .filter_map(Publication::start_node_id)
                .count();
            if pending_len >= remaining_starts {
                let q_offset = pending_len - remaining_starts;
                return match self.check_queued_call(call, admission, tape.queued_at(q_offset)) {
                    Ok(_) => End::Breach(kind),
                    Err(miss) => End::ReplayMiss(miss),
                };
            }
            let ordered_node = self
                .publications
                .iter()
                .filter_map(Publication::start_node_id)
                .nth(pending_len);
            return self.check_started_slot_at_call_limit(call, admission, ordered_node, kind);
        }
        let remaining_started = tape.unused();
        if pending_len >= remaining_started {
            let q_offset = pending_len - remaining_started;
            return match self.check_queued_call(call, admission, tape.queued_at(q_offset)) {
                Ok(_) => End::Breach(kind),
                Err(miss) => End::ReplayMiss(miss),
            };
        }
        self.check_started_slot_at_call_limit(call, admission, None, kind)
    }

    fn check_started_slot_at_call_limit(
        &self,
        call: &HostCall,
        admission: &CallAdmission,
        ordered_node: Option<&str>,
        kind: BudgetKind,
    ) -> End {
        let tape = self.replay.as_ref().expect("after_script queue tape");
        let matched = self.env.redactor.with_stable_matcher(
            || StrictRequest::prepare(&self.env, call, &admission.policy),
            |request, secrets| {
                self.strict_started_slot(tape, &request, ordered_node, secrets)
                    .map(drop)
            },
        );
        match matched.unwrap_or_else(|| Err(unstable_matcher())) {
            Ok(()) => End::Breach(kind),
            Err(miss) => End::ReplayMiss(miss),
        }
    }

    fn strict_started_slot<'t>(
        &self,
        tape: &'t ReplayTape,
        request: &'t StrictRequest<'_>,
        ordered_node: Option<&str>,
        secrets: &RedactionSnapshot<'_>,
    ) -> Result<StrictSlot<'t>, ReplayMiss> {
        let call = request.call;
        let requested = call.node_id();
        let refusal_id = call.identity_refusal_id();
        let blocked = request.identity_blocked(secrets);
        let exact_refusal = ordered_node.is_none_or(|id| id == refusal_id)
            && tape.identity_refusal_hash(&refusal_id) == Some(request.refusal_hash.as_str());
        let custom = call.kind == HostKind::Custom;
        if !blocked
            && exact_refusal
            && ordered_node.is_none()
            && tape.exact_ordinary_matches(&requested, &request.ordinary_hash, custom)
        {
            return Err(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
            });
        }
        let refused = blocked || exact_refusal;
        let (node_id, hash) = if refused {
            (refusal_id, request.refusal_hash.as_str())
        } else {
            (requested, request.ordinary_hash.as_str())
        };
        let entry = tape
            .matching_entry(&node_id, hash, ordered_node, custom)
            .map_err(|reason| {
                mask_after_script_started_miss(tape, call, refused, ordered_node, reason.to_owned())
            })?;
        if custom {
            self.env
                .check_custom_replay_size(call, entry)
                .map_err(|failure| ReplayMiss {
                    node_id: node_id.clone(),
                    reason: failure.message(),
                })?;
        }
        Ok(StrictSlot {
            node_id,
            hash,
            refused,
        })
    }

    fn charge_call(&mut self, kind: HostKind) -> Option<BudgetKind> {
        let (count, limit, budget_kind) = match kind {
            HostKind::Agent => (
                &mut self.agent_calls,
                Some(self.max_agent_calls),
                BudgetKind::AgentCalls,
            ),
            HostKind::Cmd | HostKind::Custom => (
                &mut self.cmd_calls,
                self.max_cmd_calls,
                BudgetKind::CmdCalls,
            ),
            HostKind::Worktree => (
                &mut self.worktree_calls,
                Some(self.max_worktrees),
                BudgetKind::Worktrees,
            ),
            // Bounded by the spec's `merge_into` and the run's wall clock.
            HostKind::Merge => return None,
        };
        *count += 1;
        limit.is_some_and(|max| *count > max).then_some(budget_kind)
    }

    fn reconcile_pending_admissions(
        &mut self,
        secrets: &RedactionSnapshot<'_>,
    ) -> Vec<(PendingCall, CallAdmissionError)> {
        let rejected: Vec<_> = self
            .pending
            .by_id
            .iter_mut()
            .filter_map(|(&id, pending)| {
                self.admissions
                    .refresh_identity(&pending.call, &mut pending.admission, |id, policy| {
                        CallEnv::identity_blocked_in_view(&pending.call, id, policy, Some(secrets))
                    })
                    .err()
                    .map(|error| (id, error))
            })
            .collect();
        rejected
            .into_iter()
            .map(|(id, error)| {
                let pending = self
                    .pending
                    .by_id
                    .remove(&id)
                    .expect("queued until rejected");
                self.refund_pending_call(&pending);
                (pending, error)
            })
            .collect()
    }

    fn refund_pending_call(&mut self, pending: &PendingCall) {
        // A failed remap leaves the queued call holding only its original ID.
        self.admissions.claimed.remove(&pending.admission.node_id);
        match pending.call.kind {
            HostKind::Agent => self.agent_calls -= 1,
            HostKind::Cmd | HostKind::Custom => self.cmd_calls -= 1,
            HostKind::Worktree => self.worktree_calls -= 1,
            HostKind::Merge => {},
        }
    }

    async fn settle_queued_cancel(&mut self, cancelled: Result<u64, JoinError>) -> Option<End> {
        let id = match cancelled {
            Ok(id) => id,
            Err(error) if error.is_cancelled() => return None,
            Err(error) => {
                return Some(End::Internal(format!(
                    "queued cancel watch failed: {error}"
                )));
            },
        };
        // Taking the FIFO head may have already retired this watch.
        let call = self.pending.by_id.remove(&id)?;
        self.start_call(call).await
    }

    /// Start queued calls in JS call order. Legacy and resume hits settle as
    /// call blocks, while strict replay can use the recording's publications.
    async fn start_ready(&mut self) -> Option<End> {
        if let Some(end) = self.replay_ready().await {
            return Some(end);
        }
        while self.tasks.len() + self.settlements.pending.len() < self.max_parallel
            && let Some((_, call)) = self.pending.by_id.pop_first()
        {
            match self.commit_replay_queue(&call.call, &call.admission) {
                Ok(true) => continue,
                Err(miss) => return Some(End::ReplayMiss(miss)),
                Ok(false) => {},
            }
            if let Some(end) = self.start_call(call).await {
                return Some(end);
            }
        }
        None
    }

    fn queued_evidence(&self) -> Vec<QueuedCall> {
        self.pending
            .by_id
            .values()
            .map(|pending| {
                let requested = pending.call.node_id();
                let refusal_id = pending.call.identity_refusal_id();
                let (node_id, hash) = if pending.admission.identity_blocked
                    || self.env.identity_blocked(
                        &pending.call,
                        &requested,
                        &pending.admission.policy,
                    ) {
                    (refusal_id, self.env.identity_refusal_hash(&pending.call))
                } else {
                    let input = self
                        .env
                        .prepare_agent_input(&pending.call, &pending.admission.policy);
                    (
                        pending.admission.node_id.clone(),
                        self.env.request_hash(&pending.call, input.as_ref()),
                    )
                };
                QueuedCall::new(&node_id, hash)
            })
            .collect()
    }

    fn at_replay_queue(&self, tape: &ReplayTape) -> bool {
        tape.reached_after_script_queue()
            && (self.publications.is_empty() || self.ordered_cutoff_pending())
    }

    fn match_replay_queue(
        &self,
        call: &HostCall,
        admission: &CallAdmission,
    ) -> Result<Option<bool>, ReplayMiss> {
        let Some(tape) = self.replay.as_ref() else {
            return Ok(None);
        };
        if self.at_replay_queue(tape) {
            let matched_refusal =
                self.check_queued_call(call, admission, tape.next_queued_call())?;
            return Ok(Some(matched_refusal));
        }
        Ok(None)
    }

    fn commit_replay_queue(
        &mut self,
        call: &HostCall,
        admission: &CallAdmission,
    ) -> Result<bool, ReplayMiss> {
        if !self
            .replay
            .as_ref()
            .is_some_and(|tape| self.at_replay_queue(tape))
        {
            return Ok(false);
        }
        let env = Arc::clone(&self.env);
        let refused = env
            .redactor
            .with_stable_matcher(
                || StrictRequest::prepare(&env, call, &admission.policy),
                |request, secrets| {
                    let tape = self.replay.as_ref().expect("offline replay");
                    let refused =
                        self.match_queued_call(&request, tape.next_queued_call(), secrets)?;
                    self.replay
                        .as_mut()
                        .expect("offline replay")
                        .pop_queued_call();
                    Ok(refused)
                },
            )
            .unwrap_or_else(|| Err(unstable_matcher()))?;
        self.note_strict_identity(call, refused);
        Ok(true)
    }

    fn check_queued_call(
        &self,
        call: &HostCall,
        admission: &CallAdmission,
        recorded: Option<&QueuedCall>,
    ) -> Result<bool, ReplayMiss> {
        self.env
            .redactor
            .with_stable_matcher(
                || StrictRequest::prepare(&self.env, call, &admission.policy),
                |request, secrets| self.match_queued_call(&request, recorded, secrets),
            )
            .unwrap_or_else(|| Err(unstable_matcher()))
    }

    fn match_queued_call(
        &self,
        request: &StrictRequest<'_>,
        recorded: Option<&QueuedCall>,
        secrets: &RedactionSnapshot<'_>,
    ) -> Result<bool, ReplayMiss> {
        let call = request.call;
        let requested = call.node_id();
        let refusal_id = call.identity_refusal_id();
        let currently_blocked = request.identity_blocked(secrets);
        let Some(recorded) = recorded else {
            return Err(self.missing_queued_call(call, currently_blocked));
        };
        let refusal_exact =
            recorded.matches_node(&refusal_id) && recorded.request_hash() == request.refusal_hash;
        if currently_blocked {
            if refusal_exact {
                return Ok(true);
            }
            let (node_id, reason) = if recorded.matches_node(&refusal_id) {
                (refusal_id, ReplayTape::REQUEST_DIFFERS)
            } else {
                ("<run>".to_owned(), ReplayTape::MISSING_CALL)
            };
            return Err(ReplayMiss {
                node_id,
                reason: reason.to_owned(),
            });
        }
        let ordinary_exact =
            recorded.matches_node(&requested) && recorded.request_hash() == request.ordinary_hash;
        match (refusal_exact, ordinary_exact) {
            (true, false) => Ok(true),
            (false, true) => Ok(false),
            (true, true) => Err(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
            }),
            (false, false) => {
                let (node_id, reason) = if recorded.matches_node(&requested) {
                    (requested, ReplayTape::REQUEST_DIFFERS)
                } else if recorded.matches_node(&refusal_id) {
                    (refusal_id, ReplayTape::REQUEST_DIFFERS)
                } else {
                    ("<run>".to_owned(), ReplayTape::MISSING_CALL)
                };
                Err(ReplayMiss {
                    node_id,
                    reason: reason.to_owned(),
                })
            },
        }
    }

    fn refresh_pending_call(&mut self, mut pending: PendingCall) -> Option<PendingCall> {
        if let Err(error) =
            self.admissions
                .refresh_identity(&pending.call, &mut pending.admission, |id, policy| {
                    self.env.identity_blocked(&pending.call, id, policy)
                })
        {
            self.refund_pending_call(&pending);
            pending.reject(&error);
            return None;
        }
        Some(pending)
    }

    async fn start_call(&mut self, pending: PendingCall) -> Option<End> {
        let kind = pending.call.kind;
        let pending = if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            Some(pending)
        } else {
            self.refresh_pending_call(pending)
        };
        // A rejected custom call still stops the FIFO if the deadline is due.
        if let Some(end) = self.custom_wall_clock(kind) {
            return Some(end);
        }
        let PendingCall {
            call,
            admission,
            cancel_watch,
        } = pending?;
        if let Some(watch) = &cancel_watch {
            watch.abort();
        }
        let mut start = match self.prepare_admitted_call(&call, admission, None) {
            Ok(start) => start,
            Err(miss) => return Some(End::ReplayMiss(miss)),
        };
        if start.identity_blocked {
            // Cleanup must honor this refusal even if its task is cancelled before it runs.
            self.retain_refused_worktree(&call, Some(&NodeFailure::PrivacyBlocked));
        }
        self.start_node(&start.running).await;
        self.match_custom_resume(&call, &mut start);
        if let Some(end) = self.live_dispatch_cutoff() {
            self.stage_undispatched(start, &end);
            return Some(end);
        }
        if cancel_watch.is_some()
            && call
                .controls
                .cancel
                .as_ref()
                .is_some_and(CancelSignal::is_cancelled)
        {
            tracing::debug!(node.id = %start.running.node_id, "agent call cancelled before dispatch");
            let output = if start.identity_blocked {
                CallOutput::rejected(NodeFailure::PrivacyBlocked)
            } else {
                let rejected = CallOutput::rejected(NodeFailure::Cancelled {
                    reason: "cancelled by the embedder".to_string(),
                });
                self.env.protect_settlement(&call, rejected, &start.policy)
            };
            self.diverge(Divergence::Synthesized);
            return self.settle(&start.running, call, output, false).await;
        }
        if let Decision::Replay(line) = &start.decision {
            return self.replay_call_block(call, &start, line).await;
        }
        self.spawn_call(call, start);
        None
    }

    fn stage_undispatched(&mut self, start: CallStart, end: &End) {
        let failure = if start.identity_blocked {
            NodeFailure::PrivacyBlocked
        } else {
            NodeFailure::Cancelled {
                reason: end.reason(),
            }
        };
        self.undispatched = Some(Box::new((start.running, failure)));
    }

    fn live_dispatch_cutoff(&mut self) -> Option<End> {
        if self.cancel.as_ref().is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return Some(End::Interrupted(InterruptStage::DuringScript));
        }
        if !self.replay.as_ref().is_some_and(ReplayTape::is_offline)
            && Instant::now() >= self.deadline_at
        {
            return Some(self.deadline_end(None));
        }
        None
    }

    fn match_custom_resume(&mut self, call: &HostCall, start: &mut CallStart) {
        if call.kind != HostKind::Custom || start.identity_blocked {
            return;
        }
        let Some(tape) = self.replay.as_mut().filter(|tape| tape.resumes_calls()) else {
            return;
        };
        let running = &mut start.running;
        // Publishing the start can let other calls register secrets.
        let key = self
            .env
            .admit_custom_input(call, &start.policy)
            .ok()
            .map(|input| {
                custom_tape_key(&running.request_hash, call::custom_input_hash_of(&input))
            });
        start.decision = tape.decide_custom(
            &running.node_id,
            &running.request_hash,
            key.as_deref(),
            None,
        );
        if let Decision::Replay(line) = &start.decision {
            running.request_hash.clone_from(&line.entry.request_hash);
        }
        tracing::debug!(
            node.id = %running.node_id,
            replayed = matches!(start.decision, Decision::Replay(_)),
            "checked custom resume"
        );
    }

    async fn replay_call_block(
        &mut self,
        call: HostCall,
        start: &CallStart,
        line: &CallLine,
    ) -> Option<End> {
        let entry = &line.entry;
        if matches!(entry.result, CallResult::Unsettled)
            && self
                .replay
                .as_ref()
                .is_some_and(ReplayTape::is_legacy_single_reply_queue)
        {
            self.legacy_cutoffs.push((
                start.legacy_line_order.unwrap_or(usize::MAX),
                start.running.clone(),
                Box::new(line.clone()),
            ));
            return None;
        }
        if matches!(
            entry.result,
            CallResult::Unsettled
                | CallResult::BudgetExceeded { .. }
                | CallResult::ProtocolFailure { .. }
        ) {
            self.env.replay(entry).await;
            self.finish_unsettled(
                &start.running,
                TerminalOutcome {
                    failure: entry.failure.as_ref(),
                    succeeded_before_refusal: line.terminal_succeeded,
                },
                entry.result.clone(),
                entry.usage,
            )
            .await;
            return self.unsettled_replay_end(&entry.result);
        }
        let prepared = if call.kind == HostKind::Custom
            && !start.identity_blocked
            && self.replay.as_ref().is_some_and(|tape| !tape.is_offline())
        {
            self.env.resume_custom(&call, entry, &start.policy)
        } else {
            CallOutput::from_entry(entry).map(|output| (output, true))
        };
        let Some((output, replay_events)) = prepared else {
            return Some(End::Internal(
                "call-block replay has no recorded reply".into(),
            ));
        };
        if replay_events {
            self.env.replay(entry).await;
        } else {
            self.env.replay_charge(output.usage);
        }
        self.settle(&start.running, call, output, line.terminal_succeeded)
            .await
    }

    fn unsettled_replay_end(&self, result: &CallResult) -> Option<End> {
        if self.replays_during_script_interruption() {
            return None;
        }
        match result {
            CallResult::BudgetExceeded { budget_kind } => Some(End::Breach(*budget_kind)),
            CallResult::ProtocolFailure { message } => Some(End::ProtocolFailure(message.clone())),
            _ => None,
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "executor completion stays within one task"
    )]
    fn spawn_call(&mut self, call: HostCall, start: CallStart) {
        let mut running = start.running;
        let env = Arc::clone(&self.env);
        let custom = call.kind == HostKind::Custom;
        let timing = (custom && !start.identity_blocked)
            .then(|| CustomTiming::start(call.custom_timeout(), self.deadline_at));
        running.custom_timing = timing;
        let call_budget = running.call_budget.clone();
        let agent = call.kind == HostKind::Agent && !start.identity_blocked;
        let cutoff = self.agent_cutoff.subscribe();
        let dispatch = wait_for_dispatch(self.cancel.clone(), self.deadline_at);
        let handle = self.tasks.spawn(async move {
            let mut custom_input_hash = None;
            let cancellation = agent.then(AgentCancellation::new);
            let execute = async {
                dispatch.await;
                if start.identity_blocked {
                    CallOutput::rejected(NodeFailure::PrivacyBlocked)
                } else {
                    env.execute(
                        &call,
                        &start.policy,
                        AgentDispatch {
                            input: start.prepared_input,
                            budget: call_budget,
                            cancellation: cancellation.as_ref(),
                        },
                        &mut custom_input_hash,
                    )
                    .await
                }
            };
            let mut publications = AgentPublications::default();
            let (output, custom_timeout_elapsed) = if let Some(cancellation) = &cancellation {
                let (output, pending) =
                    Box::pin(cancellation.run(execute, call.controls.cancel.as_ref(), cutoff))
                        .await;
                publications = pending;
                (output, None)
            } else if let Some(timing) = timing {
                match timing.execute(execute).await {
                    Ok(Ok(output)) => (output, None),
                    Ok(Err(elapsed)) => {
                        custom_input_hash = None;
                        (CallOutput::rejected(timing.failure()), Some(elapsed))
                    },
                    Err(failure) => (env.custom_panic_output(failure), None),
                }
            } else {
                (execute.await, None)
            };
            CompletedCall {
                call,
                output,
                custom: custom.then_some(CustomCompletion {
                    timeout_elapsed: custom_timeout_elapsed,
                    input_hash: custom_input_hash,
                }),
                publications,
            }
        });
        running.abort_on_cutoff = (!agent).then(|| handle.clone());
        self.running.insert(handle.id(), running);
    }

    fn prepare_call(
        &mut self,
        call: &HostCall,
        mut admission: CallAdmission,
        ordered_node: &str,
    ) -> Result<CallStart, ReplayMiss> {
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            return self.prepare_strict_start(call, admission, Some(ordered_node));
        }
        self.admissions
            .refresh_identity(call, &mut admission, |id, policy| {
                self.env.identity_blocked(call, id, policy)
            })
            .map_err(|error| ReplayMiss {
                node_id: call.identity_refusal_id(),
                reason: error.to_string(),
            })?;
        self.prepare_admitted_call(call, admission, Some(ordered_node))
    }

    fn prepare_admitted_call(
        &mut self,
        call: &HostCall,
        admission: CallAdmission,
        ordered_node: Option<&str>,
    ) -> Result<CallStart, ReplayMiss> {
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            return self.prepare_strict_start(call, admission, ordered_node);
        }
        let prepared_input = (!admission.identity_blocked)
            .then(|| self.env.prepare_agent_input(call, &admission.policy))
            .flatten();
        let request_hash = if admission.identity_blocked {
            self.env.identity_refusal_hash(call)
        } else {
            self.env.request_hash(call, prepared_input.as_ref())
        };
        let defer_custom_resume = call.kind == HostKind::Custom
            && !admission.identity_blocked
            && self.replay.as_ref().is_some_and(ReplayTape::resumes_calls);
        let (offline, decision) = if defer_custom_resume {
            (false, Decision::Live)
        } else {
            self.decide_replay(call, &admission, &request_hash, ordered_node)?
        };
        let CallAdmission {
            policy,
            node_id,
            identity_blocked,
        } = admission;
        let running = self.build_running(
            call,
            &policy,
            (node_id, request_hash),
            (&decision, identity_blocked, offline, defer_custom_resume),
        );
        Ok(CallStart {
            running,
            decision,
            policy,
            prepared_input,
            identity_blocked,
            legacy_line_order: None,
        })
    }

    fn prepare_strict_start(
        &mut self,
        call: &HostCall,
        admission: CallAdmission,
        ordered_node: Option<&str>,
    ) -> Result<CallStart, ReplayMiss> {
        let env = Arc::clone(&self.env);
        let (node_id, request_hash, identity_blocked, legacy_line_order, decision) = env
            .redactor
            .with_stable_matcher(
                || StrictRequest::prepare(&env, call, &admission.policy),
                |request, secrets| {
                    let tape = self.replay.as_ref().expect("strict replay");
                    let slot = self.strict_started_slot(tape, &request, ordered_node, secrets)?;
                    let legacy_line_order = tape
                        .is_legacy_single_reply_queue()
                        .then(|| tape.line_order(&slot.node_id))
                        .flatten();
                    let node_id = slot.node_id;
                    let request_hash = slot.hash.to_owned();
                    let identity_blocked = slot.refused;
                    let tape = self.replay.as_mut().expect("strict replay");
                    let decision = if call.kind == HostKind::Custom {
                        tape.decide_custom(&node_id, &request_hash, None, ordered_node)
                    } else {
                        tape.decide(&node_id, &request_hash, ordered_node)
                    };
                    debug_assert!(matches!(decision, Decision::Replay(_)));
                    Ok((
                        node_id,
                        request_hash,
                        identity_blocked,
                        legacy_line_order,
                        decision,
                    ))
                },
            )
            .unwrap_or_else(|| Err(unstable_matcher()))?;
        self.note_strict_identity(call, identity_blocked);
        let policy = admission.policy;
        let running = self.build_running(
            call,
            &policy,
            (node_id, request_hash),
            (&decision, identity_blocked, true, false),
        );
        Ok(CallStart {
            running,
            decision,
            policy,
            prepared_input: None,
            identity_blocked,
            legacy_line_order,
        })
    }

    fn note_strict_identity(&mut self, call: &HostCall, refused: bool) {
        if refused {
            self.refused_call_names.insert(call.name.clone());
        } else {
            self.ordinary_call_names
                .insert(call.name.clone(), call.kind);
        }
    }

    fn build_running(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
        (node_id, request_hash): (String, String),
        flags: (&Decision, bool, bool, bool),
    ) -> Running {
        let (decision, identity_blocked, offline, defer_custom_resume) = flags;
        let node_kind = call.node_kind(identity_blocked);
        tracing::debug!(
            node.id = %node_id,
            node.kind = %node_kind,
            call.hash = %request_hash,
            replayed = (!defer_custom_resume).then_some(matches!(decision, Decision::Replay(_))),
            "host call starting"
        );
        let metadata = match decision {
            _ if identity_blocked => CallMetadata::default(),
            Decision::Replay(line) if offline => line.entry.metadata.clone(),
            _ => self.env.scrub_metadata(&call.metadata, policy),
        };
        let request_hash = match decision {
            Decision::Replay(line) if call.kind == HostKind::Custom => {
                line.entry.request_hash.clone()
            },
            _ => request_hash,
        };
        let call_budget = (!identity_blocked
            && call.kind == HostKind::Agent
            && matches!(decision, Decision::Live))
        .then(|| BudgetScope::for_node(node_id.clone(), Arc::clone(&self.budget)));
        Running {
            node_id,
            node_kind,
            metadata,
            request_hash,
            call_budget,
            pii: policy.pii.is_some(),
            custom_timing: None,
            abort_on_cutoff: None,
        }
    }

    fn decide_replay(
        &mut self,
        call: &HostCall,
        admission: &CallAdmission,
        request_hash: &str,
        ordered_node: Option<&str>,
    ) -> Result<(bool, Decision), ReplayMiss> {
        let Some(tape) = self.replay.as_mut() else {
            return Ok((false, Decision::Live));
        };
        let node_id = admission.node_id.as_str();
        let offline = tape.is_offline();
        let decision = if offline && call.kind == HostKind::Custom {
            tape.decide_custom(node_id, request_hash, None, ordered_node)
        } else {
            tape.decide(node_id, request_hash, ordered_node)
        };
        if let Decision::Miss(reason) = decision {
            return Err(ReplayMiss {
                node_id: node_id.to_owned(),
                reason,
            });
        }
        if offline
            && call.kind == HostKind::Custom
            && let Decision::Replay(line) = &decision
            && let Err(failure) = self.env.check_custom_replay_size(call, &line.entry)
        {
            return Err(ReplayMiss {
                node_id: node_id.to_owned(),
                reason: failure.message(),
            });
        }
        Ok((offline, decision))
    }

    fn start_node(&self, running: &Running) -> impl Future<Output = ()> + Send + use<'a> {
        self.runner.sink.record(Event::NodeStarted {
            run_id: self.run_id.clone(),
            node_id: running.node_id.clone(),
            node_kind: running.node_kind.clone(),
            metadata: running.metadata.clone(),
        })
    }

    /// Publish a finished call and answer the script if the run is within budget.
    async fn complete(&mut self, joined: Result<(Id, CompletedCall), JoinError>) -> Option<End> {
        let (id, mut completed) = match joined {
            Ok(done) => done,
            Err(error) => {
                if error.is_panic()
                    && self
                        .running
                        .get(&error.id())
                        .is_some_and(|running| running.custom_timing.is_some())
                {
                    let running = self.running.remove(&error.id()).expect("known custom call");
                    let failure = custom_panic_failure();
                    let message = failure.message();
                    let end = End::Internal(message);
                    let output = self.env.custom_panic_output(failure);
                    self.finish_custom_at_cutoff(&running, output, &end).await;
                    return Some(end);
                }
                if let Some(running) = self.running.remove(&error.id()) {
                    let failure = NodeFailure::ExecutorError {
                        error: format!("the call task failed: {error}"),
                    };
                    self.finish_unsettled(
                        &running,
                        TerminalOutcome {
                            failure: Some(&failure),
                            succeeded_before_refusal: false,
                        },
                        CallResult::Unsettled,
                        CallUsage::default(),
                    )
                    .await;
                }
                return Some(End::Internal(format!("a call task failed: {error}")));
            },
        };
        if let Some(end) = self.custom_wall_clock(completed.call.kind) {
            self.finish_task_at_cutoff(Ok((id, completed)), &end).await;
            return Some(end);
        }
        let mut running = self.running.remove(&id)?;
        if !completed.publications.is_empty() {
            // Cancellation frees the executor slot while the terminal writes keep their order.
            let publications = std::mem::take(&mut completed.publications);
            let publisher = self.pending_publications.spawn(async move {
                publications.settle().await;
                completed
            });
            self.running.insert(publisher.id(), running);
            return self.budget.over_limit().map(End::Breach);
        }
        Self::prepare_completed_custom(&self.env, &mut running, completed.custom).await;
        self.settle(&running, completed.call, completed.output, false)
            .await
    }

    async fn settle(
        &mut self,
        running: &Running,
        call: HostCall,
        output: CallOutput,
        recorded_terminal_success: bool,
    ) -> Option<End> {
        let Some(mut output) = self.offer_settlement(running, &call, output) else {
            return self.budget.over_limit().map(End::Breach);
        };
        let _cutoff_publication = output.cutoff_publication.take();
        self.retain_refused_worktree(&call, output.failure.as_ref());
        let cutoff = self.custom_wall_clock(call.kind);
        let recheck = self.rechecks_custom_output(&call);
        let terminal_failure = TerminalOutcome {
            failure: output.failure.as_ref(),
            succeeded_before_refusal: recorded_terminal_success,
        }
        .event_failure();
        let terminal_succeeded = terminal_failure.is_none();
        self.finish_node(running, terminal_failure, recheck).await;
        let env = Arc::clone(&self.env);
        let publish = |snapshot: Option<&RedactionSnapshot<'_>>| {
            let output = match snapshot {
                Some(snapshot) => env.recheck_custom_output(output, snapshot),
                None => output,
            };
            let (end, withheld) = self.immediate_settlement_limit(&running.node_id, &call, cutoff);
            if self.env.recorder.is_some() {
                self.record_immediate_settlement(running, &output, withheld, terminal_succeeded);
            }
            if end.is_none() {
                if terminal_succeeded && output.failure.is_some() {
                    self.failed.push(running.node_id.clone());
                }
                match output.js {
                    Ok(value) => {
                        #[cfg(test)]
                        tape_tests::deliver_replay_test_reply(call, value);
                        #[cfg(not(test))]
                        call.resolve(&value);
                    },
                    Err(mut detail) => {
                        let node_id = &running.node_id;
                        if snapshot.is_none_or(|snapshot| {
                            snapshot.protect_json(
                                &mut Value::String(node_id.clone()),
                                Boundary::Identity,
                            )
                        }) {
                            attach_node_id(&mut detail, node_id);
                        }
                        call.reject(&detail);
                    },
                }
            }
            end
        };
        // Tape and reply commit together, under the same current matcher.
        if recheck {
            env.redactor
                .with_snapshot(|snapshot| publish(Some(snapshot)))
        } else {
            publish(None)
        }
    }

    fn rechecks_custom_output(&self, call: &HostCall) -> bool {
        call.kind == HostKind::Custom && !self.replay.as_ref().is_some_and(ReplayTape::is_offline)
    }

    fn immediate_settlement_limit(
        &mut self,
        node_id: &str,
        call: &HostCall,
        cutoff: Option<End>,
    ) -> (Option<End>, Option<CallResult>) {
        if let Some(end) = cutoff.or_else(|| self.custom_wall_clock(call.kind)) {
            return (Some(end), Some(CallResult::Unsettled));
        }
        // Call-block replay can charge later completions first. The interruption
        // marker commits the recorded replies and the run's terminal outcome.
        if !self.replays_during_script_interruption()
            && let Some(budget_kind) = self.budget.over_limit()
        {
            let result = self.claim_budget_cause(budget_kind, node_id, None);
            return (Some(End::Breach(budget_kind)), Some(result));
        }
        (None, None)
    }

    fn record_immediate_settlement(
        &self,
        running: &Running,
        output: &CallOutput,
        withheld: Option<CallResult>,
        terminal_succeeded: bool,
    ) {
        let outcome = TerminalOutcome {
            failure: output.failure.as_ref(),
            succeeded_before_refusal: terminal_succeeded
                && matches!(output.failure, Some(NodeFailure::PrivacyBlocked)),
        };
        let result = withheld.unwrap_or_else(|| match &output.js {
            Ok(value) => CallResult::Resolved(value.clone()),
            Err(detail) => CallResult::Rejected(detail.clone()),
        });
        self.env
            .record_result(running, outcome, result, output.usage);
    }

    fn offer_settlement(
        &mut self,
        running: &Running,
        call: &HostCall,
        output: CallOutput,
    ) -> Option<CallOutput> {
        let Some((id, candidates)) = call.settlement().filter(|_| {
            !self.is_offline_replay() && self.env.recorder.as_ref().is_none_or(|r| !r.has_inner())
        }) else {
            return Some(output);
        };
        let worktree = (call.kind == HostKind::Worktree)
            .then(|| call.payload["name"].as_str().map(str::to_owned))
            .flatten();
        let event = self.node_finished(running, output.failure.as_ref());
        let reply = ExternalReply {
            id,
            ok: output.js.is_ok(),
            value: match output.js {
                Ok(value) => value,
                Err(mut detail) => {
                    attach_node_id(&mut detail, &running.node_id);
                    detail
                },
            },
        };
        let key = self.settlements.next_key;
        self.settlements.next_key += 1;
        if self.budget.over_limit().is_some() {
            self.settlements.budget_trigger_key.get_or_insert(key);
        }
        let usage = output.usage;
        self.settlements.pending.insert(
            key,
            PendingSettlement {
                key,
                running: running.clone(),
                failure: output.failure,
                usage,
                worktree,
                _cutoff_publication: output.cutoff_publication,
            },
        );
        let candidate = ExternalSettlement::new(
            reply,
            event,
            SettlementMeta {
                request_hash: running.request_hash.clone(),
                usage,
            },
            self.settlements.gate.clone(),
            key,
        );
        // A closed publisher drops the candidate into the no-reply path.
        drop(candidates.send(candidate));
        None
    }

    fn account_settlement(&mut self, notice: &SettlementNotice) {
        let Some(mut pending) = self.settlements.pending.remove(&notice.key) else {
            return;
        };
        if matches!(
            notice.disposition,
            Some(SettlementDisposition::PrivacyBlocked)
        ) {
            pending.failure = Some(NodeFailure::PrivacyBlocked);
        }
        if matches!(pending.failure, Some(NodeFailure::PrivacyBlocked))
            && let Some(worktree) = pending.worktree.take()
        {
            self.refused_worktrees.insert(worktree);
        }
        if notice.disposition.is_none() {
            self.settlements.abandoned.push_back(pending);
        } else if pending.failure.is_some() {
            self.failed.push(pending.running.node_id);
        }
    }

    fn start_abandoned_publication(&mut self) {
        if self.settlements.publishing.is_none()
            && let Some(mut pending) = self.settlements.abandoned.pop_front()
        {
            let mut event = self.node_finished(&pending.running, pending.failure.as_ref());
            self.env.redactor.with_snapshot(|snapshot| {
                ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
            });
            // Carry the pre-await scrubbed fields forward so eviction of an OAuth
            // pattern while `sink.record` awaits cannot restore redacted text.
            if let Event::NodeFinished {
                metadata, failure, ..
            } = &event
            {
                pending.running.metadata.clone_from(metadata);
                pending.failure.clone_from(failure);
            }
            let sink = Arc::clone(&self.runner.sink);
            self.settlements.publishing = Some(Box::pin(async move {
                sink.record(event).await;
                let PendingSettlement {
                    key,
                    running,
                    failure,
                    usage,
                    ..
                } = pending;
                PublishedAbandoned {
                    key,
                    running,
                    failure,
                    usage,
                }
            }));
        }
    }

    fn finish_abandoned_publication(&mut self, published: &PublishedAbandoned, end: Option<&End>) {
        if published.failure.is_some() {
            self.failed.push(published.running.node_id.clone());
        }
        let result = self.abandoned_call_result(published.key, &published.running.node_id, end);
        let (protected_running, protected_failure) =
            self.protect_terminal_record(&published.running, published.failure.as_ref());
        self.env.record_result(
            &protected_running,
            TerminalOutcome {
                failure: protected_failure.as_ref(),
                succeeded_before_refusal: false,
            },
            result,
            published.usage,
        );
    }

    fn cutoff_call_result(
        &mut self,
        end: &End,
        node_id: &str,
        fallback_key: Option<u64>,
    ) -> CallResult {
        if self.cancel.as_ref().is_some_and(CancelSignal::is_cancelled) {
            return CallResult::Unsettled;
        }
        match end {
            End::Breach(kind) if *kind != BudgetKind::WallClock => {
                self.claim_budget_cause(*kind, node_id, fallback_key)
            },
            _ => CallResult::Unsettled,
        }
    }

    fn abandoned_call_result(&mut self, key: u64, node_id: &str, end: Option<&End>) -> CallResult {
        if let Some(end) = end {
            return self.cutoff_call_result(end, node_id, Some(key));
        }
        if self.cancel.as_ref().is_some_and(CancelSignal::is_cancelled)
            || Instant::now() >= self.deadline_at
        {
            return CallResult::Unsettled;
        }
        match self.budget.over_limit() {
            Some(kind @ (BudgetKind::Tokens | BudgetKind::Cost)) => {
                self.claim_budget_cause(kind, node_id, Some(key))
            },
            _ => CallResult::Unsettled,
        }
    }

    fn claim_budget_cause(
        &mut self,
        budget_kind: BudgetKind,
        node_id: &str,
        fallback_key: Option<u64>,
    ) -> CallResult {
        if budget_kind == BudgetKind::WallClock
            || self.recorded_budget_cause
            || self.replays_during_script_interruption()
        {
            return CallResult::Unsettled;
        }
        let is_cause = match (budget_kind, self.budget.first_breach_node()) {
            (BudgetKind::Tokens | BudgetKind::Cost, Some(offender)) => offender == node_id,
            _ => fallback_key.is_none_or(|key| {
                self.settlements
                    .budget_trigger_key
                    .is_none_or(|trigger| trigger == key)
            }),
        };
        if is_cause {
            self.recorded_budget_cause = true;
            CallResult::BudgetExceeded { budget_kind }
        } else {
            CallResult::Unsettled
        }
    }

    fn protect_terminal_record(
        &self,
        running: &Running,
        failure: Option<&NodeFailure>,
    ) -> (Running, Option<NodeFailure>) {
        let mut event = self.node_finished(running, failure);
        self.env.redactor.with_snapshot(|snapshot| {
            ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
        });
        let Event::NodeFinished {
            metadata, failure, ..
        } = event
        else {
            unreachable!("node_finished always produces Event::NodeFinished");
        };
        let mut protected = running.clone();
        protected.metadata = metadata;
        (protected, failure)
    }

    fn retain_refused_worktree(&mut self, call: &HostCall, failure: Option<&NodeFailure>) {
        if call.kind == HostKind::Worktree
            && matches!(failure, Some(NodeFailure::PrivacyBlocked))
            && let Some(name) = call.payload["name"].as_str()
        {
            self.refused_worktrees.insert(name.to_string());
        }
    }

    async fn finish_node(
        &mut self,
        running: &Running,
        failure: Option<&NodeFailure>,
        protect_terminal_fields: bool,
    ) {
        let mut event = self.node_finished(running, failure);
        if protect_terminal_fields {
            self.env.redactor.with_snapshot(|snapshot| {
                ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
            });
        }
        self.runner.sink.record(event).await;
        if failure.is_some() {
            self.failed.push(running.node_id.clone());
        }
    }

    fn node_finished(&self, running: &Running, failure: Option<&NodeFailure>) -> Event {
        Event::NodeFinished {
            run_id: self.run_id.clone(),
            node_id: running.node_id.clone(),
            node_kind: running.node_kind.clone(),
            metadata: running.metadata.clone(),
            ok: failure.is_none(),
            failure: failure.cloned(),
        }
    }

    async fn finish_unsettled(
        &mut self,
        running: &Running,
        outcome: TerminalOutcome<'_>,
        result: CallResult,
        usage: CallUsage,
    ) {
        self.finish_node(running, outcome.event_failure(), true)
            .await;
        let (protected_running, protected_failure) =
            self.protect_terminal_record(running, outcome.failure);
        self.env.record_result(
            &protected_running,
            TerminalOutcome {
                failure: protected_failure.as_ref(),
                succeeded_before_refusal: outcome.succeeded_before_refusal,
            },
            result,
            usage,
        );
    }

    /// Abort whatever is still running, so every `node_started` gets its
    /// `node_finished`. A call that finished at the same moment keeps its
    /// own outcome.
    async fn cancel_in_flight(&mut self, end: &End) {
        if matches!(end, End::Breach(BudgetKind::WallClock)) {
            self.wall_clock_at.get_or_insert_with(Instant::now);
        }
        let reason = end.reason();
        let replay_unsettled = self.replay.as_ref().is_none_or(|tape| {
            !tape.has_after_script_queue()
                || (matches!(end, End::Script(..))
                    && tape.reached_after_script_queue()
                    && tape.next_queued_call().is_none())
        });
        self.settlements.gate.close();
        self.drain_settlements(end).await;
        if let Some(undispatched) = self.undispatched.take() {
            let (running, failure) = *undispatched;
            self.finish_unsettled(
                &running,
                TerminalOutcome {
                    failure: Some(&failure),
                    succeeded_before_refusal: false,
                },
                CallResult::Unsettled,
                CallUsage::default(),
            )
            .await;
        }
        // The interruption marker alone does not prove the recorded cutoff.
        let cutoff_proven = replay_unsettled
            && (matches!(end, End::ProtocolFailure(_) | End::Breach(_))
                || self
                    .replay
                    .as_ref()
                    .is_some_and(ReplayTape::has_after_script_queue));
        self.cancel_ordered(&reason, replay_unsettled, cutoff_proven)
            .await;
        self.cancel_legacy_cutoffs(&reason, replay_unsettled).await;
        self.agent_cutoff.send_replace(Some(reason.clone()));
        for task in self
            .running
            .values()
            .filter_map(|running| running.abort_on_cutoff.as_ref())
        {
            task.abort();
        }
        self.queued_cancels.shutdown().await;
        if !self.tasks.is_empty() || !self.pending_publications.is_empty() {
            self.diverge(Divergence::Synthesized);
        }
        while let Some(joined) = self.tasks.join_next_with_id().await {
            self.finish_task_at_cutoff(joined, end).await;
        }
        while let Some(joined) = self.pending_publications.join_next_with_id().await {
            self.finish_task_at_cutoff(joined, end).await;
        }
        if matches!(end, End::Interrupted(_))
            && self.replay.as_ref().is_none_or(|tape| !tape.is_offline())
        {
            self.finish_queued_at_cutoff(&reason).await;
        }
    }

    async fn cancel_legacy_cutoffs(&mut self, reason: &str, replay_unsettled: bool) {
        if self.legacy_cutoffs.is_empty() {
            return;
        }
        let failure = NodeFailure::Cancelled {
            reason: reason.to_string(),
        };
        let mut cutoffs = std::mem::take(&mut self.legacy_cutoffs);
        cutoffs.sort_by_key(|(order, _, _)| *order);
        for (_, running, line) in cutoffs {
            if replay_unsettled {
                let entry = &line.entry;
                self.env.replay(entry).await;
                self.finish_unsettled(
                    &running,
                    TerminalOutcome {
                        failure: entry.failure.as_ref(),
                        succeeded_before_refusal: line.terminal_succeeded,
                    },
                    entry.result.clone(),
                    entry.usage,
                )
                .await;
            } else {
                self.diverge(Divergence::Synthesized);
                self.finish_node(&running, Some(&failure), false).await;
            }
        }
    }

    /// The replay stopped where the recording ended, so nothing remains
    /// that the recorded trailing shutdown events could have preceded.
    fn reached_recorded_end(&self, end: &End) -> bool {
        self.replay.as_ref().is_some_and(|tape| {
            tape.is_offline() && tape.unused() == 0 && tape.next_queued_call().is_none()
        }) && self.diverged.is_none()
            && self.publications.is_empty()
            && self.ordered_calls.is_empty()
            && !matches!(
                end,
                End::ReplayMiss(_)
                    | End::Internal(_)
                    | End::DispatchFailed(_)
                    | End::StartupDeadline
            )
    }

    async fn finish_queued_at_cutoff(&mut self, reason: &str) {
        while let Some((_, pending)) = self.pending.by_id.pop_first() {
            let Some(pending) = self.refresh_pending_call(pending) else {
                continue;
            };
            let Ok(start) = self.prepare_admitted_call(&pending.call, pending.admission, None)
            else {
                continue;
            };
            if start.identity_blocked {
                self.retain_refused_worktree(&pending.call, Some(&NodeFailure::PrivacyBlocked));
            }
            self.start_node(&start.running).await;
            let failure = if start.identity_blocked {
                NodeFailure::PrivacyBlocked
            } else {
                NodeFailure::Cancelled {
                    reason: reason.to_owned(),
                }
            };
            self.finish_unsettled(
                &start.running,
                TerminalOutcome {
                    failure: Some(&failure),
                    succeeded_before_refusal: false,
                },
                CallResult::Unsettled,
                CallUsage::default(),
            )
            .await;
        }
    }

    fn custom_wall_clock(&mut self, kind: HostKind) -> Option<End> {
        if kind != HostKind::Custom {
            return None;
        }
        let observed_at = Instant::now();
        if observed_at < self.deadline_at {
            return None;
        }
        self.diverge(Divergence::StoppedLocally);
        self.wall_clock_at.get_or_insert(observed_at);
        Some(End::Breach(BudgetKind::WallClock))
    }

    async fn drain_settlements(&mut self, end: &End) {
        while let Ok(notice) = self.settlements.notices.try_recv() {
            self.account_settlement(&notice);
        }
        while let Some((&key, _)) = self.settlements.pending.first_key_value() {
            self.account_settlement(&SettlementNotice {
                key,
                disposition: None,
            });
        }
        self.start_abandoned_publication();
        while let Some(publication) = self.settlements.publishing.take() {
            let published = publication.await;
            self.finish_abandoned_publication(&published, Some(end));
            self.start_abandoned_publication();
        }
    }

    async fn finish_task_at_cutoff(
        &mut self,
        mut joined: Result<(Id, CompletedCall), JoinError>,
        end: &End,
    ) {
        let id = match &joined {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let Some(mut running) = self.running.remove(&id) else {
            return;
        };
        let aborted;
        let failure = match joined {
            Ok((_, completed)) if completed.call.kind == HostKind::Custom => {
                Self::prepare_completed_custom(&self.env, &mut running, completed.custom).await;
                self.finish_custom_at_cutoff(&running, completed.output, end)
                    .await;
                return;
            },
            Ok((_, ref mut completed)) => {
                std::mem::take(&mut completed.publications).settle().await;
                self.retain_refused_worktree(&completed.call, completed.output.failure.as_ref());
                completed.output.failure.as_ref()
            },
            Err(error) if running.custom_timing.is_some() && error.is_panic() => {
                let output = self.env.custom_panic_output(custom_panic_failure());
                self.finish_custom_at_cutoff(&running, output, end).await;
                return;
            },
            Err(error) => {
                aborted = if let (Some(timing), Some(at)) =
                    (running.custom_timing, self.wall_clock_at)
                    && error.is_cancelled()
                {
                    let elapsed = at.saturating_duration_since(timing.started_at);
                    Self::record_custom_timeout(&self.env, &running, Some(elapsed)).await;
                    timing.failure()
                } else {
                    NodeFailure::Cancelled {
                        reason: end.reason(),
                    }
                };
                Some(&aborted)
            },
        };
        let usage = call::usage_of(running.call_budget.as_deref(), running.pii);
        let result = self.cutoff_call_result(end, &running.node_id, None);
        let outcome = TerminalOutcome {
            failure,
            succeeded_before_refusal: false,
        };
        self.finish_unsettled(&running, outcome, result, usage)
            .await;
    }

    async fn finish_custom_at_cutoff(&mut self, running: &Running, output: CallOutput, end: &End) {
        let terminal_succeeded = output.failure.is_none();
        self.finish_node(running, output.failure.as_ref(), true)
            .await;
        if self.env.recorder.is_some() {
            let result = self.cutoff_call_result(end, &running.node_id, None);
            self.env.redactor.with_snapshot(|snapshot| {
                let output = self.env.recheck_custom_output(output, snapshot);
                self.record_immediate_settlement(
                    running,
                    &output,
                    Some(result),
                    terminal_succeeded,
                );
            });
        }
    }

    async fn prepare_completed_custom(
        env: &CallEnv,
        running: &mut Running,
        completed: Option<CustomCompletion>,
    ) {
        let Some(completed) = completed else {
            return;
        };
        if let Some(input_hash) = completed.input_hash {
            running.request_hash = custom_tape_key(&running.request_hash, input_hash);
        }
        Self::record_custom_timeout(env, running, completed.timeout_elapsed).await;
    }

    async fn record_custom_timeout(env: &CallEnv, running: &Running, elapsed: Option<Duration>) {
        if let (Some(timing), Some(elapsed)) = (running.custom_timing, elapsed) {
            env.record_timeout(&running.node_id, timing.limit, elapsed)
                .await;
        }
    }
}

async fn wait_for_dispatch(cancel: Option<CancelSignal>, deadline: Instant) {
    if cancel.as_ref().is_some_and(CancelSignal::is_cancelled) || Instant::now() >= deadline {
        // The driver stops the call and publishes its terminal event.
        std::future::pending::<()>().await;
    }
}

fn unstable_matcher() -> ReplayMiss {
    ReplayMiss {
        node_id: "<run>".to_owned(),
        reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
    }
}

fn mask_after_script_started_miss(
    tape: &ReplayTape,
    call: &HostCall,
    currently_blocked: bool,
    ordered_node: Option<&str>,
    reason: String,
) -> ReplayMiss {
    let requested = call.node_id();
    let refusal_id = call.identity_refusal_id();
    let is_known_refusal = ordered_node.is_none_or(|id| id == refusal_id)
        && tape.identity_refusal_hash(&refusal_id).is_some();
    if currently_blocked {
        return if is_known_refusal {
            ReplayMiss {
                node_id: refusal_id,
                reason,
            }
        } else {
            ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::MISSING_CALL.to_owned(),
            }
        };
    }
    let is_known_ordinary =
        ordered_node.is_none_or(|id| id == requested) && tape.has_ordinary_call(&requested);
    if is_known_ordinary {
        ReplayMiss {
            node_id: requested,
            reason,
        }
    } else if is_known_refusal {
        ReplayMiss {
            node_id: refusal_id,
            reason: ReplayTape::REQUEST_DIFFERS.to_owned(),
        }
    } else {
        ReplayMiss {
            node_id: "<run>".to_owned(),
            reason: ReplayTape::MISSING_CALL.to_owned(),
        }
    }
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
