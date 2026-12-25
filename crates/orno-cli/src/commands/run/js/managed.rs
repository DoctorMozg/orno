//! Managed run lifecycle wiring signals, MCP startup, execution, and completion.

use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use orno_core::events::EventSink;
use orno_core::execution::{
    ManagedHooks, RunBindings, RunBuilder, RunCompletion, RunPreparationError, ScriptRunOutcome,
    ScriptTape, new_run_id,
};

use super::super::file_output::FileOutput;
use super::super::mcp::{check_startup_output, report_startup_failure, report_startup_interrupt};
use super::super::shared::STREAM_WRITE_FAILED;
use super::super::transport::try_test_transport;
use super::super::{RunFlags, runner_config, sdk};
use super::sdk_replay::{ManagedBridgeSlots, finish_sdk_outcome};
use super::tape::{
    AdmittedTape, ManagedRecorderInputs, SdkPreflightFailure, admit_managed_tape,
    handle_sdk_preflight_failure, open_managed_recorder,
};
use super::{Prepared, Runtime, StartupAbort, clock_now_ms, finish_script_run};
use crate::commands::{ShutdownRequest, ShutdownSignals, progress::with_progress};

pub(super) async fn run_prepared(
    signals: ShutdownSignals,
    runtime: Runtime<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let shutdown = ShutdownRequest::new();
    let sdk_out = match &runtime {
        Runtime::File { .. } => None,
        Runtime::Sdk(sdk) => Some(sdk.session.out.clone()),
    };
    signals
        .drive_with_hook(
            &shutdown,
            move || {
                if let Some(out) = sdk_out {
                    out.trigger_shutdown();
                }
            },
            Box::pin(run_managed(&shutdown, runtime, prepared, flags)),
        )
        .await
}

#[expect(
    clippy::too_many_lines,
    reason = "CLI session, recording and stdout handoffs"
)]
pub(super) async fn run_managed(
    shutdown: &ShutdownRequest,
    mut runtime: Runtime<'_>,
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
    } = prepared;
    let AdmittedTape {
        resume,
        policy_digest,
        workflow,
    } = tokio::select! {
        biased;
        () = shutdown.signal.cancelled() => return Err(shutdown.interrupted().into()),
        res = admit_managed_tape(&mut runtime, &plan, &env, &redactor, &flags) => res?,
    };
    let (run_id, clock_ms) = match (&runtime, &resume) {
        (_, Some(tape)) => (tape.header().run_id.clone(), tape.header().clock_ms),
        (Runtime::Sdk(sdk), None) => (sdk.session.run_id.clone(), clock_now_ms()),
        (Runtime::File { .. }, None) => (new_run_id(), clock_now_ms()),
    };
    let (file_out, sdk_out) = match &runtime {
        Runtime::File { .. } => (
            Some(Arc::new(
                FileOutput::stdout(shutdown.signal.clone())
                    .context("starting the file stdout writer")?,
            )),
            None,
        ),
        Runtime::Sdk(sdk) => (None, Some(sdk.session.out.clone())),
    };
    let sdk_sink = sdk_out
        .clone()
        .map(|out| sdk::SdkEventSink::new(out, Some(redactor.clone())));
    let sink: Arc<dyn EventSink> = match &file_out {
        Some(out) => out.clone(),
        None => sdk_sink.clone().expect("SDK runtime has an event sink"),
    };
    let sink = with_progress(sink, flags.progress);
    let default_middleware = plan.default_middleware();
    let has_pii = plan.has_any_pii();
    let timeout_secs = plan.budget.timeout_secs;
    let mut builder = RunBuilder::new(plan, sink.clone(), Arc::clone(&redactor))
        .with_config(runner_config(&flags))
        .with_callbacks(callbacks.clone())
        .with_hooks(hooks);
    if let Some(transport) = try_test_transport()? {
        builder = builder.with_transport(transport);
    }
    let preparation = match builder.preflight(&secrets) {
        Ok(prep) => prep,
        Err(RunPreparationError::Setup { message }) if matches!(runtime, Runtime::Sdk(_)) => {
            let Runtime::Sdk(sdk) = runtime else {
                unreachable!()
            };
            return Err(handle_sdk_preflight_failure(
                SdkPreflightFailure {
                    raw_message: message,
                    setup_redactor: sdk.preliminary.combined_with(&redactor),
                    default_middleware,
                    has_pii,
                    record: sdk.record,
                    host: sdk.host,
                    workflow,
                    run_id,
                    clock_ms,
                    env,
                    policy_digest,
                },
                shutdown,
            )
            .await);
        },
        Err(err) => return Err(err.into()),
    };
    let recorder = tokio::select! {
        biased;
        () = shutdown.signal.cancelled() => return Err(shutdown.interrupted().into()),
        res = open_managed_recorder(
            &runtime,
            ManagedRecorderInputs {
                flags: &flags,
                run_id: &run_id,
                clock_ms,
                env: &env,
                policy_digest,
                workflow,
                sink: &sink,
                sdk_sink: sdk_sink.as_ref(),
            },
        ) => res?,
    };

    if has_pii {
        crate::tracing_setup::suppress_mcp_dependency_tracing();
    }
    let started_at = tokio::time::Instant::now();
    if let Some(out) = &sdk_out {
        out.set_deadline(started_at + Duration::from_secs(timeout_secs));
    }
    let abort = Cell::new(None);
    let cancelled = async {
        let disconnected = async {
            match &mut runtime {
                Runtime::Sdk(sdk) => {
                    let _ = (&mut sdk.session.disconnected).await;
                },
                Runtime::File { .. } => std::future::pending().await,
            }
        };
        let broken = async {
            if let Some(out) = &sdk_out {
                out.broken().await;
            } else if let Some(out) = &file_out {
                while !out.streaming_sink().is_broken() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        abort.set(Some(tokio::select! {
            biased;
            () = shutdown.signal.cancelled() => StartupAbort::Signal,
            () = disconnected => StartupAbort::Disconnected,
            () = broken => StartupAbort::BrokenOutput,
        }));
    };
    let run = match preparation
        .start(
            RunBindings {
                run_id: run_id.clone(),
                env,
                clock_ms,
                started_at,
                tape: ScriptTape {
                    recorder,
                    replay: resume,
                },
            },
            cancelled,
        )
        .await
    {
        Ok(run) => run,
        Err(RunPreparationError::Cancelled {
            recording_error, ..
        }) => {
            if let Some(error) = recording_error {
                tracing::error!(target: "orno::commands::run::js", %error, "recording finalization failed");
            }
            match abort.into_inner().expect("startup cancellation source") {
                StartupAbort::Signal => {
                    if let Runtime::File { vm, .. } = runtime {
                        vm.cancel();
                    }
                    return Err(
                        report_startup_interrupt(&sink, &run_id, shutdown.interrupted())
                            .await
                            .into(),
                    );
                },
                StartupAbort::Disconnected => {
                    bail!("SDK client disconnected before the callback started")
                },
                StartupAbort::BrokenOutput => bail!(STREAM_WRITE_FAILED),
            }
        },
        Err(error) => return Err(report_startup_failure(&sink, &run_id, error).await),
    };
    let run =
        check_startup_output(run, file_out.as_deref().map(FileOutput::streaming_sink)).await?;
    let completion = match runtime {
        Runtime::File { vm, .. } => run.run(vm, &shutdown.signal).await,
        Runtime::Sdk(sdk) => {
            let sdk_sink = sdk_sink.clone().expect("SDK runtime has an event sink");
            let sdk_hooks = sdk.session.hooks.clone();
            let session = sdk.session;
            let slots = ManagedBridgeSlots::default();
            let (in_slots, start_slots, drain_slots) = (slots.clone(), slots.clone(), slots);
            let hooks = ManagedHooks {
                before_run_started: move || in_slots.start(session, redactor, sdk_sink),
                start: move |_| start_slots.take_script(),
                stop: || {
                    if let Some(callbacks) = &callbacks {
                        callbacks.close();
                    }
                    if let Some(hooks) = &sdk_hooks {
                        hooks.close();
                    }
                },
                before_terminal: move || async move { drain_slots.drain().await },
            };
            run.run_with_drain(&shutdown.signal, hooks).await
        },
    };
    let outcome = commit_cli_completion(completion, shutdown, &sink, &run_id).await?;
    if let Some(out) = file_out {
        if out.terminal_timed_out() {
            bail!(STREAM_WRITE_FAILED);
        }
        return finish_script_run(out.streaming_sink(), &outcome);
    }
    let sdk_sink = sdk_sink.expect("SDK runtime has an event sink");
    let out = sdk_out.expect("SDK runtime has stdout");
    finish_sdk_outcome(&out, &sdk_sink, outcome).await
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
