//! Managed run lifecycle wiring signals, MCP startup, execution, and completion.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use orno_core::agent::loop_agent::LoopHooks;
use orno_core::events::{EventSink, Redactor};
use orno_core::execution::{
    PreparedRun, RunBindings, RunBuilder, RunCompletion, RunPreparation, RunPreparationError,
    ScriptRunOutcome, ScriptTape,
};
use orno_core::pipeline::PipelineSpec;
use orno_core::tool::CallbackHub;

use super::super::flags::{RunFlags, runner_config};
use super::super::mcp::{report_startup_failure, report_startup_interrupt};
use super::super::transport::try_test_transport;
use super::host::{ActiveHost, RunHost};
use super::tape::{PreflightMeta, RecorderRequest};
use crate::commands::{ShutdownRequest, ShutdownSignals};

pub(super) struct Prepared {
    pub(super) plan: PipelineSpec,
    pub(super) env: BTreeMap<String, String>,
    pub(super) secrets: BTreeMap<String, String>,
    pub(super) redactor: Arc<Redactor>,
    /// The SDK session's callback hub; `None` for `orno run`, which refuses callback tools.
    pub(super) callbacks: Option<Arc<CallbackHub>>,
    pub(super) hooks: Option<Arc<dyn LoopHooks>>,
    /// Overrides wall-clock timestamp for fresh runs when pinned by tests.
    pub(super) clock_ms: Option<f64>,
}

pub(super) async fn run_prepared(
    signals: ShutdownSignals,
    host: RunHost<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let shutdown = ShutdownRequest::new();
    let sdk_out = host.shutdown_out();
    signals
        .drive_with_hook(
            &shutdown,
            move || {
                if let Some(out) = sdk_out {
                    out.trigger_shutdown();
                }
            },
            Box::pin(run_managed(&shutdown, host, prepared, flags)),
        )
        .await
}

async fn race_shutdown<T>(
    shutdown: &ShutdownRequest,
    fut: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! {
        biased;
        () = shutdown.signal.cancelled() => Err(shutdown.interrupted().into()),
        res = fut => res,
    }
}

pub(super) async fn run_managed(
    shutdown: &ShutdownRequest,
    mut host: RunHost<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let Prepared {
        plan,
        env,
        secrets,
        redactor,
        callbacks,
        hooks,
        clock_ms,
    } = prepared;
    let admitted = race_shutdown(shutdown, host.admit_tape(&plan, &env, &redactor, &flags)).await?;
    let (run_id, clock_ms) = host.run_identity(admitted.resume.as_ref(), clock_ms);
    let active = host.activate(shutdown, &redactor, flags.progress)?;
    let sink = active.sink();
    let has_pii = plan.has_any_pii();
    let timeout_secs = plan.budget.timeout_secs;
    let preflight = PreflightRun {
        plan,
        env: &env,
        secrets: &secrets,
        redactor: &redactor,
        callbacks: callbacks.as_ref(),
        hooks,
        flags: &flags,
        run_id: &run_id,
        clock_ms,
        admitted: &admitted,
    };
    let (mut active, preparation) = preflight_with_host(active, preflight, shutdown).await?;
    let recorder_req = RecorderRequest {
        flags: &flags,
        run_id: &run_id,
        clock_ms,
        env: &env,
        policy_digest: admitted.policy_digest,
        workflow: admitted.workflow,
    };
    let recorder = race_shutdown(shutdown, active.open_recorder(recorder_req)).await?;
    if has_pii {
        crate::tracing_setup::suppress_mcp_dependency_tracing();
    }
    let started_at = tokio::time::Instant::now();
    active.arm_deadline(started_at + Duration::from_secs(timeout_secs));
    let bindings = RunBindings {
        run_id: run_id.clone(),
        env,
        clock_ms,
        started_at,
        tape: ScriptTape {
            recorder,
            replay: admitted.resume,
        },
    };
    let run = start_prepared(&mut active, preparation, bindings, shutdown).await?;
    let (completion, output) = active.execute(run, shutdown, redactor, callbacks).await;
    let outcome = commit_cli_completion(completion, shutdown, &sink, &run_id).await?;
    output.finish(outcome).await
}

struct PreflightRun<'a> {
    plan: PipelineSpec,
    env: &'a BTreeMap<String, String>,
    secrets: &'a BTreeMap<String, String>,
    redactor: &'a Arc<Redactor>,
    callbacks: Option<&'a Arc<CallbackHub>>,
    hooks: Option<Arc<dyn LoopHooks>>,
    flags: &'a RunFlags,
    run_id: &'a str,
    clock_ms: f64,
    admitted: &'a super::tape::AdmittedTape,
}

async fn preflight_with_host<'a>(
    active: ActiveHost<'a>,
    inputs: PreflightRun<'_>,
    shutdown: &ShutdownRequest,
) -> Result<(ActiveHost<'a>, RunPreparation)> {
    let default_middleware = inputs.plan.default_middleware();
    let has_pii = inputs.plan.has_any_pii();
    let mut builder = RunBuilder::new(inputs.plan, active.sink(), Arc::clone(inputs.redactor))
        .with_config(runner_config(inputs.flags))
        .with_callbacks(inputs.callbacks.cloned())
        .with_hooks(inputs.hooks);
    if let Some(transport) = try_test_transport()? {
        builder = builder.with_transport(transport);
    }
    match builder.preflight(inputs.secrets) {
        Ok(prep) => Ok((active, prep)),
        Err(err) => {
            let meta = PreflightMeta {
                redactor: inputs.redactor,
                default_middleware,
                has_pii,
                workflow: inputs.admitted.workflow.clone(),
                run_id: inputs.run_id.to_owned(),
                clock_ms: inputs.clock_ms,
                env: inputs.env.clone(),
                policy_digest: inputs.admitted.policy_digest.clone(),
            };
            Err(active.handle_preflight_error(err, meta, shutdown).await)
        },
    }
}

async fn start_prepared(
    active: &mut ActiveHost<'_>,
    preparation: RunPreparation,
    bindings: RunBindings,
    shutdown: &ShutdownRequest,
) -> Result<PreparedRun> {
    let run_id = bindings.run_id.clone();
    let abort = Cell::new(None);
    let cancelled = active.wait_startup_abort(shutdown, &abort);
    let run = match preparation.start(bindings, cancelled).await {
        Ok(run) => run,
        Err(RunPreparationError::Cancelled {
            recording_error, ..
        }) => {
            return Err(active
                .handle_startup_cancel(recording_error, abort.into_inner(), &run_id, shutdown)
                .await);
        },
        Err(error) => return Err(report_startup_failure(&active.sink(), &run_id, error).await),
    };
    active.check_startup_output(run).await
}

pub(super) async fn commit_cli_completion(
    completion: RunCompletion,
    shutdown: &ShutdownRequest,
    sink: &Arc<dyn EventSink>,
    run_id: &str,
) -> Result<ScriptRunOutcome> {
    if completion.interrupt_stage.is_some()
        && let Some(sig) = shutdown.signal()
    {
        if let Some(error) = completion.recording_error {
            tracing::error!(target: "orno::commands::run::js", %error, "recording finalization failed");
        }
        if !completion.started {
            return Err(report_startup_interrupt(sink, run_id, sig).await.into());
        }
        return Err(sig.into());
    }
    if let Some(error) = completion.recording_error {
        return Err(error.into());
    }
    Ok(completion.outcome)
}
