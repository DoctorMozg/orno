//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};

use orno_core::agent::loop_agent::LoopHooks;
use orno_core::events::{EventSink, Redactor, StreamingSink};
use orno_core::execution::{
    RunBindings, RunBuilder, RunCompletion, RunPreparationError, ScriptRunOutcome, ScriptTape,
    TapeHeader, TapeHost, new_run_id,
};
use orno_core::pipeline::{PipelineSpec, ValidationOptions};
use orno_core::script::ScriptVm;
use orno_core::tool::CallbackHub;
use tokio::task::JoinSet;

use super::js_tape::{HeaderInputs, admit_workflow, open_resume, start_recording};
use super::mcp::{
    FileOutput, check_startup_output, report_startup_failure, report_startup_interrupt,
};
use super::sdk;
use super::sdk_hooks::SdkHooks;
use super::sdk_out::{DrainGuard, SdkOut};
use super::transport::try_test_transport;
use super::{RunFlags, runner_config, secrets};
use crate::commands::{
    Interrupted, ShutdownRequest, ShutdownSignals, emit_interrupted, progress::with_progress,
    script::load_script_deferred,
};

/// The SDK and file runner both fail when their output stream loses frames.
pub(super) const STREAM_WRITE_FAILED: &str =
    "event stream write failed (downstream closed?); run output is incomplete";

fn clock_now_ms() -> f64 {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    // A millisecond count fits an f64 mantissa for any realistic date.
    #[expect(clippy::cast_precision_loss, reason = "ms since the epoch fits f64")]
    let ms = since_epoch.as_millis() as f64;
    ms
}

/// Callback tools are host functions, so only an SDK session can serve them.
pub(crate) fn refuse_callback_tools(spec: &PipelineSpec) -> Result<()> {
    ensure!(
        spec.callback_tools.is_empty(),
        "`callback_tools` are served by the orno SDK (Python `orno.run(..., tools=...)` / \
         npm `run(..., {{ tools }})`); `orno run` cannot call them"
    );
    Ok(())
}

pub async fn run_script(path: &Path, flags: RunFlags) -> Result<()> {
    let mut signals = ShutdownSignals::install();
    let loaded = tokio::select! {
        biased;
        sig = signals.recv() => {
            let sink = with_progress(Arc::new(StreamingSink::stdout()), flags.progress);
            emit_interrupted(&sink, &new_run_id(), false, Vec::new()).await;
            return Err(Interrupted(sig).into());
        }
        result = load_script_deferred(path, &flags) => result?,
    };
    refuse_callback_tools(&loaded.spec)?;
    let redactor = Arc::new(Redactor::for_pipeline(
        &loaded.spec,
        &loaded.secrets,
        secrets::host_env,
    ));
    let setup_redactor = loaded
        .spec
        .inspection_redactor(&BTreeMap::new(), &loaded.vm.declared().secrets);
    if flags.record.is_some() || flags.resume.is_some() {
        loaded.check_tape_env(&redactor)?;
    }
    let prepared = Prepared {
        plan: loaded.spec,
        env: loaded.env,
        secrets: loaded.secrets,
        redactor: Arc::clone(&redactor),
        callbacks: None,
        hooks: None,
    };
    Box::pin(run_prepared(
        signals,
        Runtime::File {
            path,
            vm: &loaded.vm,
            entry_blake3: &loaded.entry_blake3,
        },
        prepared,
        flags,
    ))
    .await
    .map_err(|error| secrets::redacted_error(&setup_redactor.combined_with(&redactor), error))
}

pub async fn run_sdk() -> Result<()> {
    let out = SdkOut::stdout().context("starting the SDK stdout writer")?;
    let drain = DrainGuard::new(out.clone());
    let result = run_sdk_session(out).await;
    drain.finish(result).await
}

async fn run_sdk_session(out: SdkOut) -> Result<()> {
    let mut signals = ShutdownSignals::install();
    let (callbacks, callback_calls) = CallbackHub::new();
    let (mut session, request) = tokio::select! {
        biased;
        sig = signals.recv() => return Err(Interrupted(sig).into()),
        result = sdk::Session::open(out, Arc::clone(&callbacks), callback_calls) => result?,
    };
    ensure!(
        request
            .secrets
            .keys()
            .all(|name| !request.env.contains_key(name)),
        "SDK pipeline secrets cannot also appear in env"
    );
    let declared: Vec<String> = request.secrets.keys().cloned().collect();
    let preliminary = secrets::preliminary_redactor(&request.plan, &request.secrets, &declared);
    let flags =
        sdk::run_flags(&request).map_err(|err| secrets::redacted_error(&preliminary, err))?;
    // The SDK sends values, so the worker never reads secrets from its environment.
    let secrets = request.secrets;
    let options = ValidationOptions::default()
        .with_git_only_workspaces()
        .with_masked_schema_errors();
    let plan = PipelineSpec::from_plan_value_with(request.plan, &declared, &options)
        .context("validating the SDK pipeline plan")
        .map_err(|err| secrets::redacted_error(&preliminary, err))?;
    let redactor = Arc::new(Redactor::for_pipeline(&plan, &secrets, secrets::host_env));
    session.set_structured_replies(&plan);
    session.hooks = (!request.hooks.is_empty())
        .then(|| Arc::new(SdkHooks::new(request.hooks, session.out.clone())));
    let hooks = session.hooks.clone().map(|hub| hub as Arc<dyn LoopHooks>);
    let prepared = Prepared {
        plan,
        env: request.env,
        secrets,
        redactor: Arc::clone(&redactor),
        callbacks: Some(callbacks),
        hooks,
    };
    Box::pin(run_prepared(
        signals,
        Runtime::Sdk(session),
        prepared,
        flags,
    ))
    .await
    .map_err(|err| {
        let combined = preliminary.combined_with(&redactor);
        secrets::redacted_error(&combined, err)
    })
}

struct Prepared {
    plan: PipelineSpec,
    env: BTreeMap<String, String>,
    secrets: BTreeMap<String, String>,
    redactor: Arc<Redactor>,
    /// The SDK session's callback hub; `None` for `orno run`, which refuses callback tools.
    callbacks: Option<Arc<CallbackHub>>,
    hooks: Option<Arc<dyn LoopHooks>>,
}

enum StartupAbort {
    Signal,
    Disconnected,
    BrokenOutput,
}

enum Runtime<'a> {
    File {
        path: &'a Path,
        vm: &'a ScriptVm,
        entry_blake3: &'a str,
    },
    Sdk(sdk::Session),
}

async fn run_prepared(
    signals: ShutdownSignals,
    runtime: Runtime<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let shutdown = ShutdownRequest::new();
    signals
        .drive(
            &shutdown,
            Box::pin(run_managed(&shutdown, runtime, prepared, flags)),
        )
        .await
}

#[expect(
    clippy::too_many_lines,
    reason = "CLI session, recording and stdout handoffs"
)]
async fn run_managed(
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
    let resume = open_resume(&flags).await?;
    let is_file = matches!(runtime, Runtime::File { .. });
    if is_file && let Some(tape) = &resume {
        tape.check_playback(TapeHost::Cli, plan.workflow.as_deref())?;
    }
    let policy_digest = if flags.record.is_some() || resume.is_some() {
        TapeHeader::policy_digest(&plan)
    } else {
        None
    };
    if let Some(tape) = &resume {
        ensure!(
            tape.header().policy_digest == policy_digest,
            "recording middleware policy does not match the pipeline"
        );
    }
    // Refused before preflight, so no effect has happened and no record file exists.
    let workflow = if is_file && flags.record.is_some() {
        admit_workflow(
            plan.workflow.as_deref(),
            &plan.default_middleware(),
            &redactor,
        )?
    } else {
        None
    };
    let (run_id, clock_ms) = match (&runtime, &resume) {
        (Runtime::Sdk(session), _) => (session.run_id.clone(), clock_now_ms()),
        (_, Some(tape)) => (tape.header().run_id.clone(), tape.header().clock_ms),
        (_, None) => (new_run_id(), clock_now_ms()),
    };
    let (file_out, sdk_out) = match &runtime {
        Runtime::File { .. } => (
            Some(Arc::new(
                FileOutput::stdout(shutdown.signal.clone())
                    .context("starting the file stdout writer")?,
            )),
            None,
        ),
        Runtime::Sdk(session) => (None, Some(session.out.clone())),
    };
    let sdk_sink = sdk_out
        .clone()
        .map(|out| sdk::SdkEventSink::new(out, Some(redactor.clone())));
    let sink: Arc<dyn EventSink> = match &file_out {
        Some(out) => out.clone(),
        None => sdk_sink.clone().expect("SDK runtime has an event sink"),
    };
    let sink = with_progress(sink, flags.progress);
    let has_pii = plan.has_any_pii();
    let timeout_secs = plan.budget.timeout_secs;
    let mut builder = RunBuilder::new(plan, sink.clone(), Arc::clone(&redactor))
        .with_config(runner_config(&flags))
        .with_callbacks(callbacks.clone())
        .with_hooks(hooks);
    if let Some(transport) = try_test_transport()? {
        builder = builder.with_transport(transport);
    }
    let preparation = builder.preflight(&secrets)?;
    let recorder = match &runtime {
        Runtime::File {
            path,
            entry_blake3,
            vm,
        } => {
            debug_assert_eq!(*entry_blake3, vm.entry_blake3());
            start_recording(
                &flags,
                &HeaderInputs {
                    script: path,
                    entry_blake3,
                    run_id: &run_id,
                    clock_ms,
                    env: &env,
                    policy_digest,
                    workflow: workflow.as_deref(),
                },
                sink.clone(),
            )
            .await?
        },
        Runtime::Sdk(_) => None,
    };

    if has_pii {
        crate::suppress_mcp_dependency_tracing();
    }
    let started_at = tokio::time::Instant::now();
    if let Some(out) = &sdk_out {
        out.set_deadline(started_at + Duration::from_secs(timeout_secs));
    }
    let abort = Cell::new(None);
    let cancelled = async {
        let disconnected = async {
            match &mut runtime {
                Runtime::Sdk(session) => {
                    let _ = (&mut session.disconnected).await;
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
                tracing::error!(%error, "recording finalization failed");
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
        Runtime::Sdk(session) => {
            let mut bridge = JoinSet::new();
            let sdk_sink = sdk_sink.as_ref().expect("SDK runtime has an event sink");
            let sdk_hooks = session.hooks.clone();
            if shutdown.signal.is_cancelled() {
                run.shutdown().await?;
                return Err(
                    report_startup_interrupt(&sink, &run_id, shutdown.interrupted())
                        .await
                        .into(),
                );
            }
            let script = match session.start_with_sink(&mut bridge, redactor, sdk_sink.clone()) {
                Ok(script) => script,
                Err(error) => {
                    run.shutdown().await?;
                    return Err(error);
                },
            };
            let completion = run
                .run_with(
                    |_| Ok(script),
                    &shutdown.signal,
                    || {
                        if let Some(callbacks) = &callbacks {
                            callbacks.close();
                        }
                        if let Some(hooks) = &sdk_hooks {
                            hooks.close();
                        }
                        bridge.abort_all();
                    },
                )
                .await;
            bridge.shutdown().await;
            completion
        },
    };
    let mut outcome = commit_cli_completion(completion, shutdown, &sink, &run_id).await?;
    if let Some(out) = file_out {
        if out.terminal_timed_out() {
            bail!(STREAM_WRITE_FAILED);
        }
        return finish_script_run(out.streaming_sink(), &outcome);
    }
    outcome.failed_nodes = sdk_sink
        .expect("SDK runtime has an event sink")
        .failed_nodes();
    let result = check_run_outcome(&outcome);
    let finished = sdk::send_finished(&sdk_out.expect("SDK runtime has stdout"), &outcome).await;
    result.and(finished)
}

async fn commit_cli_completion(
    completion: RunCompletion,
    shutdown: &ShutdownRequest,
    sink: &Arc<dyn EventSink>,
    run_id: &str,
) -> Result<ScriptRunOutcome> {
    if completion.interrupt_stage.is_some() {
        if let Some(error) = completion.recording_error {
            tracing::error!(%error, "recording finalization failed");
        }
        if !completion.started {
            return Err(
                report_startup_interrupt(sink, run_id, shutdown.interrupted())
                    .await
                    .into(),
            );
        }
        return Err(shutdown.interrupted().into());
    }
    if let Some(error) = completion.recording_error {
        return Err(error.into());
    }
    Ok(completion.outcome)
}

/// A failed run exits 1 with the reason `run_finished` carries; a broken
/// stdout is reported first because the stream is then incomplete.
pub(crate) fn finish_script_run(
    streaming_sink: &StreamingSink,
    outcome: &ScriptRunOutcome,
) -> Result<()> {
    if streaming_sink.is_broken() {
        bail!(STREAM_WRITE_FAILED);
    }
    check_run_outcome(outcome)
}

fn check_run_outcome(outcome: &ScriptRunOutcome) -> Result<()> {
    if outcome.ok {
        return Ok(());
    }
    match &outcome.error {
        Some(error) => bail!("run failed: {error}"),
        None => bail!("run failed"),
    }
}

// U11 B3 SDK worker loader tests begin
#[cfg(test)]
mod workspace_loader_tests {
    use serde_json::json;

    use super::{Result, run_sdk};
    use crate::commands::script::workspace_loader_tests::{
        in_loader_child, loader_child, overlap_plan,
    };

    #[tokio::test]
    async fn b3_workspace_loader_worker_rejects_fixed_overlap() -> Result<()> {
        check_worker_loader(false, false).await
    }

    #[tokio::test]
    async fn b3_workspace_loader_worker_rejects_an_ancestors_overlap() -> Result<()> {
        check_worker_loader(true, false).await
    }

    #[tokio::test]
    async fn b3_workspace_loader_worker_accepts_declared_relocation() -> Result<()> {
        check_worker_loader(false, true).await
    }

    async fn check_worker_loader(delegated: bool, git: bool) -> Result<()> {
        if in_loader_child() {
            return run_sdk().await;
        }

        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        let mut plan = overlap_plan(dir.path(), delegated);
        let mut child = loader_child(dir.path());
        if git {
            plan["git"] = json!({"repo": "absent-repo", "max_worktrees": 1});
            // Sandbox admission precedes Git admission. Use a PATH without a backend.
            child.env("PATH", dir.path());
        }
        let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
        let output = child
            .write_stdin(format!("{start}\n"))
            .output()
            .expect("run the SDK Worker fixture");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
        assert!(
            !stdout.contains(r#""type":"started""#),
            "{stdout}\n{stderr}"
        );
        if git {
            assert!(
                stderr.contains("the run needs a sandbox it cannot set up"),
                "{stderr}"
            );
            return Ok(());
        }
        for message in [
            "validating the SDK pipeline plan",
            "`cmd.local`",
            "overlaps the read-only root",
        ] {
            assert!(stderr.contains(message), "{stderr}");
        }
        let protected = dir.path().join("protected");
        assert!(
            stderr.contains(protected.to_str().expect("fixture path is UTF-8")),
            "{stderr}"
        );
        if delegated {
            assert!(
                stderr.contains("agent `leaf` delegates from rooted agent `parent`"),
                "{stderr}"
            );
        }
        Ok(())
    }
    // Begin SDK loader tests for managed Git roots

    #[tokio::test]
    async fn repair3_sdk_loader_rejects_direct_overlap_retained_by_managed_git() -> Result<()> {
        check_managed_overlap(false).await
    }

    #[tokio::test]
    async fn repair3_sdk_loader_rejects_delegated_overlap_retained_by_managed_git() -> Result<()> {
        check_managed_overlap(true).await
    }

    async fn check_managed_overlap(delegated: bool) -> Result<()> {
        use crate::commands::script::workspace_loader_tests::{
            managed_loader_child, managed_overlap_plan,
        };

        if in_loader_child() {
            return run_sdk().await;
        }

        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        let cwd = dir
            .path()
            .canonicalize()
            .expect("resolve the fixture checkout");
        let plan = managed_overlap_plan(&cwd, delegated);
        let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
        let output = managed_loader_child(&cwd)
            .write_stdin(format!("{start}\n"))
            .output()
            .expect("run the SDK Worker fixture");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
        assert!(
            !stdout.contains(r#""type":"started""#),
            "{stdout}\n{stderr}"
        );
        for message in [
            "validating the SDK pipeline plan",
            "`cmd.local`",
            "overlaps the read-only root",
            cwd.join(".git").to_str().expect("fixture path is UTF-8"),
        ] {
            assert!(stderr.contains(message), "missing {message:?} in {stderr}");
        }
        if delegated {
            assert!(
                stderr.contains("agent `leaf` delegates from rooted agent `parent`"),
                "{stderr}"
            );
        }
        Ok(())
    }
    // Begin U11 repair 4 SDK loader regression
    #[tokio::test]
    async fn repair4_sdk_loader_admits_relocation_with_invalid_inner_git_metadata() -> Result<()> {
        use crate::commands::script::workspace_loader_tests::{
            invalid_inner_git_plan, managed_loader_child,
        };

        if in_loader_child() {
            return run_sdk().await;
        }

        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        let cwd = dir
            .path()
            .canonicalize()
            .expect("resolve the fixture checkout");
        let plan = invalid_inner_git_plan(&cwd);
        let system_path = std::env::var_os("PATH").expect("PATH for the fixture Git binary");
        let git_name = format!("git{}", std::env::consts::EXE_SUFFIX);
        let git = std::env::split_paths(&system_path)
            .map(|path| path.join(&git_name))
            .find(|path| path.is_file())
            .expect("find the fixture Git binary");
        std::fs::copy(git, cwd.join(git_name))
            .expect("keep Git available without a sandbox backend");
        let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
        let output = managed_loader_child(&cwd)
            .env("PATH", &cwd)
            .write_stdin(format!("{start}\n"))
            .output()
            .expect("run the SDK worker fixture");

        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
        assert!(
            stderr.contains("the run needs a sandbox it cannot set up"),
            "the plan must pass SDK admission and reach sandbox setup: {stderr}"
        );
        Ok(())
    }
    // End U11 repair 4 SDK loader regression
    // End SDK loader tests for managed Git roots
}
// U11 B3 SDK worker loader tests end

#[cfg(all(test, unix))]
mod tests {
    use std::future::{Future, poll_fn};
    use std::io::{self, Write};
    use std::process::Command;
    use std::sync::mpsc;
    use std::task::Poll;

    use orno_core::agent::loop_agent::{HookContext, LlmCallKind};
    use orno_core::error::ToolError;
    use orno_core::execution::sdk_protocol::{HookKind, StartRequest};
    use orno_core::pipeline::BashEnv;
    use orno_core::tool::ToolHandler;
    use serde_json::{Value, json};
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::*;
    use crate::commands::Interrupted;
    use crate::commands::run::sdk::tests::{
        CapturedFrames, drain_captured_frames, invocation, lookup, signal_fixture_session,
    };
    use crate::commands::run::sdk_out::{Drain, STDOUT_DRAIN_GRACE};

    const STEP_BOUND: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn sigterm_retires_a_completed_sdk_call_while_the_candidate_is_held() {
        assert_sigterm_with_completed_call(InterruptFixture::CandidateHeld).await;
    }

    #[tokio::test]
    async fn sigterm_seals_hook_admission_before_publishing_the_terminal_event() {
        if !in_sigterm_child().await {
            return;
        }
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let drain = DrainGuard::new(out.clone());
        let (callbacks, calls) = CallbackHub::new();
        let (mut session, _connection, mut held) =
            signal_fixture_session(out.clone(), callbacks.clone(), calls, true);
        let hooks = Arc::new(SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone()));
        session.hooks = Some(hooks.clone());
        let (mut prepared, flags) = failed_command_fixture(callbacks);
        prepared.hooks = Some(hooks.clone());
        let mut run = Box::pin(run_prepared(
            ShutdownSignals::install(),
            Runtime::Sdk(session),
            prepared,
            flags,
        ));
        let _candidate = timeout(STEP_BOUND, async {
            tokio::select! {
                result = &mut run => panic!("run ended before the candidate arrived: {result:?}"),
                candidate = held.recv() => candidate.expect("completed candidate"),
            }
        })
        .await
        .expect("command finishes before SIGTERM");
        let context = HookContext {
            run_id: "run_test",
            node_id: "helper#1",
            agent_name: "helper",
            depth: 0,
            iteration: 0,
        };
        let mut late_hook = hooks.before_llm_call(&context, LlmCallKind::Turn);
        send_sigterm();
        let interrupted = timeout(STEP_BOUND, run)
            .await
            .expect("interrupt finishes with the candidate still held");
        // Poll before yielding to the bridge task's asynchronous teardown.
        let late_result = poll_fn(|cx| Poll::Ready(late_hook.as_mut().poll(cx))).await;
        finish_sigterm(drain, interrupted).await;
        assert!(
            matches!(late_result, Poll::Ready(Err(_))),
            "the interrupt must refuse late hook admission: {late_result:?}"
        );
        assert_interrupt_frames(&drain_captured_frames(&out, &captured), false);
        write_child_evidence();
    }

    #[tokio::test]
    async fn sigterm_cuts_off_queued_callbacks_and_preserves_the_admitted_reply() {
        assert_sigterm_with_completed_call(InterruptFixture::FlushHeld).await;
    }

    #[tokio::test]
    async fn sigterm_preserves_an_admitted_sdk_reply_while_flush_is_held() {
        assert_sigterm_with_completed_call(InterruptFixture::Admitted).await;
    }

    #[tokio::test]
    async fn sigterm_with_an_admitted_sdk_reply_blocked_bounds_stdout_drain() {
        assert_sigterm_with_completed_call(InterruptFixture::FlushStalled).await;
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum InterruptFixture {
        CandidateHeld,
        Admitted,
        FlushHeld,
        FlushStalled,
    }

    async fn assert_sigterm_with_completed_call(fixture: InterruptFixture) {
        if !in_sigterm_child().await {
            return;
        }
        let captured = CapturedFrames::default();
        let (at_reply, reply_held) = oneshot::channel();
        let (resume, held) = mpsc::channel();
        let gating_writer = HoldReplyFlush {
            captured: captured.clone(),
            gate: Some((at_reply, held)),
            wrote_reply: false,
        };
        let out = SdkOut::new(gating_writer, 4096).expect("start writer");
        let drain = DrainGuard::new(out.clone());
        let (hub, calls) = CallbackHub::new();
        let hold_candidate = fixture == InterruptFixture::CandidateHeld;
        let (session, _connection, mut held) =
            signal_fixture_session(out.clone(), hub.clone(), calls, hold_candidate);
        let (prepared, flags) = failed_command_fixture(hub.clone());
        let signals = ShutdownSignals::install();
        let run = Box::pin(run_prepared(
            signals,
            Runtime::Sdk(session),
            prepared,
            flags,
        ));
        if hold_candidate {
            assert_sigterm_retires_held_candidate(run, &mut held, drain, &out, &captured).await;
            write_child_evidence();
            return;
        }

        let writer = HeldReplyWriter {
            out,
            captured,
            drain,
            resume,
        };
        assert_sigterm_after_admission(fixture, run, writer, hub, reply_held).await;
        write_child_evidence();
    }

    const CHILD_EVIDENCE: &str = "completed SDK SIGTERM fixture";

    async fn in_sigterm_child() -> bool {
        const CHILD: &str = "ORNO_TEST_SIGTERM_RETIRES_HELD_CANDIDATE";
        if std::env::var_os(CHILD).is_some() {
            return true;
        }
        let thread = std::thread::current();
        let mut child =
            tokio::process::Command::new(std::env::current_exe().expect("current test binary"));
        child
            .args(["--exact", thread.name().expect("test name"), "--nocapture"])
            .env(CHILD, "1")
            .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
            .kill_on_drop(true);
        let result = timeout(
            Duration::from_secs(4 * STEP_BOUND.as_secs()),
            child.output(),
        )
        .await
        .expect("the isolated signal fixture exits within its test bound")
        .expect("run signal test in isolation");
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(
            result.status.success() && stderr.lines().any(|line| line == CHILD_EVIDENCE),
            "{stderr}\n{}",
            String::from_utf8_lossy(&result.stdout)
        );
        false
    }

    fn write_child_evidence() {
        writeln!(io::stderr().lock(), "{CHILD_EVIDENCE}").expect("write test evidence");
    }

    struct HeldReplyWriter {
        out: SdkOut,
        captured: CapturedFrames,
        drain: DrainGuard,
        resume: mpsc::Sender<()>,
    }

    async fn assert_sigterm_after_admission(
        fixture: InterruptFixture,
        mut run: std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
        writer: HeldReplyWriter,
        hub: Arc<CallbackHub>,
        reply_held: oneshot::Receiver<()>,
    ) {
        timeout(STEP_BOUND, async {
            tokio::select! {
                result = &mut run => panic!("run ended before the reply reached the writer: {result:?}"),
                held = reply_held => held.expect("admitted reply reached flush"),
            }
        })
        .await
        .expect("admit command before SIGTERM");
        let callback = lookup(&hub);
        let bash_env = BashEnv::default();
        let mut queued = callback.invoke(invocation(&bash_env), json!({"q": "ada"}));
        if fixture == InterruptFixture::FlushHeld {
            assert!(
                poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            assert!(hub.is_pending(1), "callback queued at the hub");
        }
        send_sigterm();
        let interrupted = timeout(STEP_BOUND, run)
            .await
            .expect("interrupt does not wait for the admitted receipt");
        let cutoff = if fixture == InterruptFixture::FlushHeld {
            Some(poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx))).await)
        } else {
            None
        };
        let pending = hub.is_pending(1);
        if fixture != InterruptFixture::FlushStalled {
            writer.resume.send(()).expect("resume admitted reply");
        }
        finish_sigterm(writer.drain, interrupted).await;
        if fixture == InterruptFixture::FlushStalled {
            assert_eq!(writer.out.shutdown(Duration::ZERO), Drain::TimedOut);
            writer.resume.send(()).expect("release stalled reply");
        } else {
            assert_interrupt_frames(&drain_captured_frames(&writer.out, &writer.captured), true);
        }
        if let Some(cutoff) = cutoff {
            assert_callback_cutoff(&cutoff, pending);
        }
    }

    fn assert_callback_cutoff(cutoff: &Poll<Result<String, ToolError>>, pending: bool) {
        assert!(
            matches!(cutoff, Poll::Ready(Err(ToolError::Invocation { source, .. }))
                if source.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::BrokenPipe))
                && !pending,
            "shutdown must retire the queued callback while the reply is held: {cutoff:?}"
        );
    }

    struct HoldReplyFlush {
        captured: CapturedFrames,
        gate: Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>,
        wrote_reply: bool,
    }

    impl Write for HoldReplyFlush {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.wrote_reply =
                serde_json::from_slice::<Value>(bytes).is_ok_and(|frame| frame["type"] == "reply");
            self.captured.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            if self.wrote_reply
                && let Some((entered, release)) = self.gate.take()
            {
                entered.send(()).expect("test is waiting for the reply");
                let _ = release.recv();
            }
            Ok(())
        }
    }

    async fn assert_sigterm_retires_held_candidate(
        mut run: std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
        held: &mut tokio::sync::mpsc::UnboundedReceiver<orno_core::script::ExternalSettlement>,
        drain: DrainGuard,
        out: &SdkOut,
        captured: &CapturedFrames,
    ) {
        let candidate = timeout(STEP_BOUND, async {
            tokio::select! {
                result = &mut run => panic!("run ended before the candidate arrived: {result:?}"),
                candidate = held.recv() => candidate.expect("completed candidate"),
            }
        })
        .await
        .expect("command finishes before SIGTERM");
        assert_eq!(candidate.node_id(), "failed#1");
        // U20-T01 held SIGTERM candidate ID assertion begin
        assert_eq!(candidate.reply().id, std::num::NonZeroU64::new(41).unwrap());
        // U20-T01 held SIGTERM candidate ID assertion end
        assert_eq!(candidate.reply().value["exit_code"], 3);
        send_sigterm();
        let interrupted = timeout(STEP_BOUND, run)
            .await
            .expect("interrupt finishes with the candidate still held");
        finish_sigterm(drain, interrupted).await;
        assert_interrupt_frames(&drain_captured_frames(out, captured), false);
        let committed = candidate
            .commit::<io::Error>(|_| panic!("candidate can still admit after the interrupt"))
            .expect("check retirement");
        assert!(!committed);
    }

    fn send_sigterm() {
        assert!(
            Command::new("kill")
                .args(["-TERM", &std::process::id().to_string()])
                .status()
                .expect("invoke kill")
                .success()
        );
    }

    async fn finish_sigterm(drain: DrainGuard, run: Result<()>) {
        let interrupted = timeout(STDOUT_DRAIN_GRACE + STEP_BOUND, drain.finish(run))
            .await
            .expect("interrupt drain observes the grace bound")
            .expect_err("SIGTERM interrupts the run");
        let signal = interrupted
            .downcast_ref::<Interrupted>()
            .expect("typed interrupt")
            .0;
        assert_eq!(signal.exit_code(), 143);
    }

    fn failed_command_fixture(hub: Arc<CallbackHub>) -> (Prepared, RunFlags) {
        let request: StartRequest = serde_json::from_value(json!({
            "plan": {
                "budget": {"max_agent_calls": 1, "timeout_secs": 30},
                "commands": {"failed": {"argv": ["sh", "-c", "printf 'sigterm fixture' >&2; exit 3"]}},
                "callback_tools": {"lookup": {
                    "description": "Look a user up by name.",
                    "input_schema": {"type": "object"},
                    "effect": "read_only"
                }}
            },
            "env": {},
            "secrets": {},
        }))
        .expect("SDK fixture start request");
        let flags = sdk::run_flags(&request).expect("SDK fixture run limits");
        let plan = PipelineSpec::from_plan_value(request.plan, &[]).expect("run plan");
        (
            Prepared {
                plan,
                env: request.env,
                secrets: request.secrets,
                redactor: Arc::new(Redactor::default()),
                callbacks: Some(hub),
                hooks: None,
            },
            flags,
        )
    }

    fn assert_interrupt_frames(frames: &[Value], admitted: bool) {
        assert!(frames.iter().all(|frame| frame["type"] != "tool_call"));
        let terminal: Vec<_> = frames
            .iter()
            .filter(|frame| {
                matches!(frame["type"].as_str(), Some("reply" | "finished"))
                    || matches!(
                        frame["event"]["event"]["type"].as_str(),
                        Some("node_finished" | "run_finished")
                    )
            })
            .collect();
        let (node, summary) = match terminal.as_slice() {
            [node, reply, summary] if admitted => {
                assert_eq!(reply["type"], "reply");
                assert_eq!(reply["id"], 41);
                assert_eq!(reply["ok"], true);
                assert_eq!(reply["value"]["ok"], false);
                assert_eq!(reply["value"]["exit_code"], 3);
                assert_eq!(reply["value"]["stderr"], "sigterm fixture");
                (node, summary)
            },
            [node, summary] if !admitted => (node, summary),
            _ => panic!("completed node must finish before the interrupt: {terminal:?}"),
        };
        let node = &node["event"]["event"];
        assert_eq!(node["type"], "node_finished");
        assert_eq!(node["node_id"], "failed#1");
        assert_eq!(node["ok"], false);
        assert_eq!(node["failure"]["kind"], "node_payload_failure");
        assert_eq!(node["failure"]["exit_code"], 3);
        assert_eq!(node["failure"]["stderr_tail"], "sigterm fixture");
        let summary = &summary["event"]["event"];
        assert_eq!(summary["type"], "run_finished");
        assert_eq!(summary["ok"], false);
        assert_eq!(
            summary["failed_nodes"],
            json!(["failed#1", "<interrupted>"])
        );
        assert_eq!(
            &frames.last().expect("wire terminal")["event"]["event"],
            summary
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cli_recording_finalization_waits_for_durable_sync_and_redacts_its_failure() {
        for (boundary, fail_sync) in [
            (SyncSignal::None, false),
            (SyncSignal::Before, false),
            (SyncSignal::Before, true),
            (SyncSignal::During, false),
            (SyncSignal::None, true),
        ] {
            Box::pin(assert_cli_recording_finalization(boundary, fail_sync)).await;
        }
    }

    use orno_core::execution::TapeRecorder;

    const SYNC_FIXTURE_CANARY: &str = "private-sync-fixture-value";

    async fn recorder_at_sync_gate(
        path: &Path,
        fail_sync: bool,
        sink: Arc<dyn EventSink>,
        entered: tokio::sync::mpsc::UnboundedSender<()>,
        blocked: mpsc::Receiver<()>,
    ) -> Arc<TapeRecorder> {
        use orno_core::execution::{ScriptRef, TAPE_FORMAT_VERSION, TapeIoHooks};

        let blocked = std::sync::Mutex::new(blocked);
        let recorder = TapeRecorder::create_with_hooks(
            path,
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                host: TapeHost::Cli,
                workflow: None,
                script: Some(ScriptRef {
                    path: "pipeline.js".to_string(),
                    blake3: "0".repeat(64),
                }),
                run_id: "run_fixture".to_string(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
            },
            sink,
            TapeIoHooks {
                before_sync: Some(Arc::new(move || {
                    entered.send(()).expect("report sync has started");
                    blocked
                        .lock()
                        .expect("sync gate")
                        .recv_timeout(STEP_BOUND)
                        .map_err(io::Error::other)?;
                    if fail_sync {
                        return Err(io::Error::other(format!(
                            "sync failed for {SYNC_FIXTURE_CANARY}"
                        )));
                    }
                    Ok(())
                })),
                ..TapeIoHooks::default()
            },
        )
        .await
        .expect("open recording");
        recorder
            .record(orno_core::events::Event::McpServerHandshaked {
                run_id: "run_fixture".to_string(),
                server: "fixture".to_string(),
                tool_count: 0,
            })
            .await;

        recorder
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SyncSignal {
        None,
        Before,
        During,
    }

    fn signal_recording(shutdown: &ShutdownRequest) {
        shutdown
            .first
            .set(Some(crate::commands::ShutdownSignal::Terminate));
        shutdown.handle.cancel();
    }

    async fn recording_fixture(
        sink: Arc<dyn EventSink>,
        recorder: Arc<TapeRecorder>,
    ) -> orno_core::execution::PreparedRun {
        use orno_core::events::Usage;
        use orno_core::llm::{LlmResponse, ScriptedTransport};

        let redactor = Arc::new(Redactor::default());
        redactor.register(SYNC_FIXTURE_CANARY);
        let spec = PipelineSpec::from_plan_value(
            json!({
                "budget": {"max_agent_calls": 1, "timeout_secs": 30},
                "agents": {"worker": {
                    "model": "m", "provider": "openai",
                    "policy": {"max_iterations": 1, "max_total_tokens": 100,
                               "max_tool_calls": 0, "max_subagent_depth": 0,
                               "allow_mutations": false, "allow_network": false}
                }},
            }),
            &[],
        )
        .unwrap();
        let mut reply = LlmResponse::text("complete");
        reply.usage = Some(Usage {
            input_tokens: 5,
            output_tokens: 2,
            total_tokens: 7,
            ..Usage::default()
        });
        RunBuilder::new(spec, sink, redactor)
            .with_transport(Arc::new(ScriptedTransport::new(vec![reply])))
            .preflight(&BTreeMap::new())
            .unwrap()
            .start(
                RunBindings {
                    run_id: "run_fixture".to_owned(),
                    env: BTreeMap::new(),
                    clock_ms: 0.0,
                    started_at: tokio::time::Instant::now(),
                    tape: ScriptTape {
                        recorder: Some(recorder),
                        replay: None,
                    },
                },
                std::future::pending(),
            )
            .await
            .unwrap()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "compare public outcomes and tape bytes across the durable write barrier"
    )]
    async fn assert_cli_recording_finalization(boundary: SyncSignal, fail_sync: bool) {
        use orno_core::events::{Event, InMemorySink};
        use orno_core::execution::{InterruptStage, OnMiss, ReplayTape};
        use orno_core::script::{CallRequest, HostCall, HostKind, ScriptEvent, ScriptRun};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("terminal.ndjson");
        let (entered, mut sync_started) = tokio::sync::mpsc::unbounded_channel();
        let (release, blocked) = mpsc::channel();
        let sink = Arc::new(InMemorySink::new());
        let recorder =
            recorder_at_sync_gate(&path, fail_sync, sink.clone(), entered, blocked).await;
        let public_sink: Arc<dyn EventSink> = sink.clone();
        let prepared = recording_fixture(public_sink.clone(), recorder).await;
        let (events, script) = tokio::sync::mpsc::unbounded_channel();
        let (replies, mut answered) = tokio::sync::mpsc::unbounded_channel();
        let call = HostCall::external(
            std::num::NonZeroU64::MIN,
            CallRequest {
                kind: HostKind::Agent,
                name: "worker".to_owned(),
                seq: 1,
                payload: json!({"prompt": "charge usage"}),
                metadata: Default::default(),
            },
            replies,
        )
        .expect("agent call");
        events.send(ScriptEvent::Call(call)).unwrap();
        let shutdown = ShutdownRequest::new();
        let mut finishing = Box::pin(prepared.run_with(
            |_| Ok(ScriptRun::external(script)),
            &shutdown.signal,
            || {},
        ));
        tokio::select! {
            result = &mut finishing => panic!("finished before the agent reply: {result:?}"),
            reply = timeout(STEP_BOUND, answered.recv()) => assert!(reply.unwrap().unwrap().ok),
        }
        let interrupted = boundary == SyncSignal::Before;
        if interrupted {
            signal_recording(&shutdown);
        } else {
            events
                .send(ScriptEvent::Finished(Ok(Some(json!("complete")))))
                .unwrap();
        }
        tokio::select! {
            result = &mut finishing => panic!("finished before the durable sync acknowledgment: {result:?}"),
            started = timeout(STEP_BOUND, sync_started.recv()) => {
                assert_eq!(started.expect("sync entered"), Some(()));
            },
        }
        if boundary == SyncSignal::During {
            signal_recording(&shutdown);
        }
        let readable = std::fs::read_to_string(&path).expect("lines are already in the page cache");
        let persisted =
            ReplayTape::load(&path, OnMiss::Fail).expect("complete tape in the page cache");
        assert_eq!(
            persisted.interrupt_stage(),
            interrupted.then_some(InterruptStage::DuringScript)
        );
        assert!(
            sink.snapshot()
                .iter()
                .all(|item| !matches!(item.event, Event::RunFinished { .. }))
        );
        assert!(
            poll_fn(|cx| Poll::Ready(finishing.as_mut().poll(cx)))
                .await
                .is_pending()
        );

        release.send(()).expect("release durable sync");
        let result = timeout(STEP_BOUND, finishing)
            .await
            .expect("adapter returns");
        assert_eq!(result.outcome.ok, !(fail_sync || interrupted));
        assert_eq!(result.outcome.output.is_none(), fail_sync || interrupted);
        assert_eq!(result.recording_error.is_some(), fail_sync);
        if let Some(error) = &result.recording_error {
            assert!(error.to_string().contains("sync failed for"));
            assert!(!error.to_string().contains(SYNC_FIXTURE_CANARY));
        }
        let events = sink.snapshot();
        assert_eq!(
            events
                .iter()
                .filter(|item| matches!(item.event, Event::RunFinished { .. }))
                .count(),
            1
        );
        assert!(matches!(&events.last().unwrap().event,
            Event::RunFinished { usage, error, .. } if usage.total_tokens == 7 && error.is_some() == (fail_sync && !interrupted)));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), readable);

        let cli_result =
            commit_cli_completion(result, &shutdown, &public_sink, "run_fixture").await;
        if interrupted {
            let error = cli_result.unwrap_err();
            assert_eq!(
                error.downcast_ref::<Interrupted>().unwrap().0.exit_code(),
                143
            );
        } else if fail_sync {
            let error = cli_result.unwrap_err();
            assert!(error.is::<orno_core::execution::RunRecordingError>());
        } else {
            check_run_outcome(&cli_result.unwrap()).unwrap();
        }
    }
}
