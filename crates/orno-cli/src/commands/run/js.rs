//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};

use orno_core::agent::loop_agent::LoopHooks;
use orno_core::events::{EventSink, GitEventSink, Redactor, StreamingSink};
use orno_core::execution::{
    RunnerConfig, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, ScriptTape, TapeHeader,
    TapeRecorder, new_run_id,
};
use orno_core::mcp::{McpSessionConfig, McpSessionPool, McpSessionStartError};
use orno_core::node::{MergeDeps, MergeExecutor, ShellExecutor, WorktreeExecutor};
use orno_core::pipeline::checks::check_endpoint;
use orno_core::pipeline::{GitSpec, PipelineSpec, ValidationOptions};
use orno_core::script::ScriptVm;
use orno_core::tool::CallbackHub;
use tokio::task::JoinSet;
use tracing::instrument::WithSubscriber;

use super::agent::{
    BuildLoopAgentArgs, GitExecutors, ToolAssembly, assemble_builtin_tools, build_agent_executor,
    build_registry, prepare_sandboxes,
};
use super::js_tape::{HeaderInputs, open_resume, start_recording};
use super::mcp::{
    McpStartupOutput, check_startup_output, report_startup_failure, report_startup_interrupt,
};
use super::sdk;
use super::sdk_hooks::SdkHooks;
use super::sdk_out::{DrainGuard, SdkOut};
use super::transport::build_transport;
use super::{RunFlags, runner_config, secrets};
use crate::commands::{
    Interrupted, ShutdownSignal, ShutdownSignals, emit_interrupted, progress::with_progress,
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
    let declared = &loaded.vm.declared().secrets;
    let known = secrets::redaction_values(&loaded.spec, &loaded.secrets);
    let preliminary = loaded.spec.inspection_redactor(&known, declared);
    let spec = loaded
        .spec
        .resolve_secrets(&loaded.secrets)
        .with_context(|| format!("resolving secrets of `{}`", path.display()))
        .map_err(|err| secrets::redacted_error(&preliminary, err))?;
    let known = secrets::redaction_values(&spec, &loaded.secrets);
    let redactor = Arc::new(Redactor::new(&known));
    let setup_redactor = preliminary.combined_with(&spec.inspection_redactor(&known, declared));
    if flags.record.is_some() || flags.resume.is_some() {
        loaded
            .check_tape_env(&redactor)
            .map_err(|err| secrets::redacted_error(&setup_redactor, err))?;
    }
    let prepared = Prepared {
        plan: loaded.spec,
        spec,
        env: loaded.env,
        secrets: loaded.secrets,
        redactor: Arc::clone(&redactor),
        callbacks: None,
        hooks: None,
    };
    let mut recorder = None;
    let result = Box::pin(run_prepared(
        signals,
        Runtime::File {
            path,
            vm: &loaded.vm,
            entry_blake3: &loaded.entry_blake3,
            recording: &mut recorder,
        },
        prepared,
        flags,
    ))
    .await;
    let combined = setup_redactor.combined_with(&redactor);
    let finished = finish_recording(recorder.as_deref(), &combined).await;
    if let (Err(_), Err(error)) = (&result, &finished) {
        tracing::error!(%error, "recording finalization failed");
    }
    result
        .and(finished)
        .map_err(|err| secrets::redacted_error(&combined, err))
}

async fn finish_recording(recorder: Option<&TapeRecorder>, redactor: &Redactor) -> Result<()> {
    if let Some(recorder) = recorder {
        recorder
            .finish()
            .await
            .context("finishing the recording")
            .map_err(|error| secrets::redacted_error(redactor, error))?;
    }
    Ok(())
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
    let flags = request
        .run_flags()
        .map_err(|err| secrets::redacted_error(&preliminary, err))?;
    // The SDK sends values, so the worker never reads secrets from its environment.
    let secrets = request.secrets;
    let options = ValidationOptions::default()
        .with_git_only_workspaces()
        .with_masked_schema_errors();
    let plan = PipelineSpec::from_plan_value_with(request.plan, &declared, &options)
        .context("validating the SDK pipeline plan")
        .map_err(|err| secrets::redacted_error(&preliminary, err))?;
    let spec = plan
        .resolve_secrets(&secrets)
        .context("resolving secrets of the SDK pipeline")
        .map_err(|err| secrets::redacted_error(&preliminary, err))?;
    let known = secrets::redaction_values(&spec, &secrets);
    let redactor = Arc::new(Redactor::new(&known));
    let setup_redactor = preliminary.combined_with(&spec.inspection_redactor(&known, &declared));
    session.hooks = (!request.hooks.is_empty())
        .then(|| Arc::new(SdkHooks::new(request.hooks, session.out.clone())));
    let hooks = session.hooks.clone().map(|hub| hub as Arc<dyn LoopHooks>);
    let prepared = Prepared {
        plan,
        spec,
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
        let combined = setup_redactor.combined_with(&redactor);
        secrets::redacted_error(&combined, err)
    })
}

struct Prepared {
    plan: PipelineSpec,
    spec: PipelineSpec,
    env: BTreeMap<String, String>,
    secrets: BTreeMap<String, String>,
    redactor: Arc<Redactor>,
    /// The SDK session's callback hub; `None` for `orno run`, which refuses callback tools.
    callbacks: Option<Arc<CallbackHub>>,
    hooks: Option<Arc<dyn LoopHooks>>,
}

enum StartupAbort {
    Signal(ShutdownSignal),
    Disconnected,
    BrokenOutput,
}

enum Runtime<'a> {
    File {
        path: &'a Path,
        vm: &'a ScriptVm,
        entry_blake3: &'a str,
        recording: &'a mut Option<Arc<TapeRecorder>>,
    },
    Sdk(sdk::Session),
}

#[expect(
    clippy::too_many_lines,
    reason = "linear setup, run, cleanup sequence; splitting would only thread the same state through helpers"
)]
async fn run_prepared(
    mut signals: ShutdownSignals,
    mut runtime: Runtime<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let Prepared {
        plan,
        mut spec,
        env,
        secrets,
        redactor,
        callbacks,
        hooks,
    } = prepared;
    let (path, vm) = match &runtime {
        Runtime::File {
            path,
            vm,
            entry_blake3,
            ..
        } => {
            debug_assert_eq!(*entry_blake3, vm.entry_blake3());
            (Some(*path), Some(*vm))
        },
        Runtime::Sdk(_) => (None, None),
    };
    let runner_config = runner_config(&flags);
    let body_excerpt_max_bytes = runner_config.max_output_bytes;
    let resume = open_resume(&flags).await?;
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
    for (name, cfg) in &spec.agents {
        check_endpoint(name, cfg.base_url.as_deref(), &cfg.headers)?;
    }

    // Before any recording, server or call: a run that needs a sandbox it
    // cannot get must not start.
    let sandbox_backend = prepare_sandboxes(&mut spec)?;
    let git_setup = spec
        .git
        .as_ref()
        .map(|git| {
            git.check_repo(Path::new("."))
                .map(|repo| (repo, git.clone()))
        })
        .transpose()
        .context("the run needs a git repository it cannot find")?;

    let plan_value = plan
        .to_plan_value()
        .context("serializing the spec for request hashes")?;
    // A resumed run keeps the recorded id and clock: they seed `Math.random`,
    // `Date` and the fence nonce, which the replayed prompts were hashed with.
    let (run_id, clock_ms) = match (&runtime, &resume) {
        (Runtime::Sdk(session), _) => (session.run_id.clone(), clock_now_ms()),
        (_, Some(tape)) => (tape.header().run_id.clone(), tape.header().clock_ms),
        (_, None) => (new_run_id(), clock_now_ms()),
    };
    let sdk_out = match &runtime {
        Runtime::Sdk(session) => Some(session.out.clone()),
        Runtime::File { .. } => None,
    };
    let streaming_sink = path.map(|_| Arc::new(StreamingSink::stdout()));
    let sdk_sink = sdk_out
        .clone()
        .map(|out| sdk::SdkEventSink::new(out, Some(redactor.clone())));
    let sink: Arc<dyn EventSink> = match &streaming_sink {
        Some(sink) if !spec.mcp_servers.is_empty() => Arc::new(
            McpStartupOutput::new(Arc::clone(sink)).context("starting the MCP stdout writer")?,
        ),
        Some(sink) => sink.clone(),
        None => sdk_sink.clone().expect("SDK runtime has an event sink"),
    };
    let event_sink = with_progress(sink, flags.progress);
    let recorder = if let Runtime::File {
        path,
        entry_blake3,
        recording,
        ..
    } = &mut runtime
    {
        let recorder = start_recording(
            &flags,
            &HeaderInputs {
                script: path,
                entry_blake3,
                run_id: &run_id,
                clock_ms,
                env: &env,
                policy_digest,
            },
            event_sink.clone(),
        )
        .await?;
        (**recording).clone_from(&recorder);
        recorder
    } else {
        None
    };
    let sink: Arc<dyn EventSink> = match &recorder {
        Some(recorder) => recorder.clone(),
        None => event_sink,
    };
    let (git, sink) = if let Some((repo, spec)) = git_setup {
        let defaults = plan.default_middleware();
        let private = defaults.pii.is_some() || !redactor.is_noop();
        let sink: Arc<dyn EventSink> = if private {
            Arc::new(GitEventSink::new(sink, defaults, Arc::clone(&redactor)))
        } else {
            sink
        };
        let git = GitRun {
            worktrees: Arc::new(WorktreeExecutor::new(repo, Arc::clone(&sink))),
            spec,
            private,
        };
        (Some(git), sink)
    } else {
        (None, sink)
    };
    if let Some(vm) = vm {
        tokio::select! {
            biased;
            sig = signals.recv() => {
                emit_interrupted(&sink, &run_id, false, Vec::new()).await;
                vm.cancel();
                return Err(Interrupted(sig).into());
            }
            () = vm.admit_console_async(&plan, &redactor) => {},
        }
    }

    let providers = spec.agents.values().map(|agent| agent.provider.as_str());
    let transport = build_transport(providers, &secrets)?;

    // MCP connections are shared across agents, and their background diagnostics
    // do not have a calling policy to attribute them to.
    let mcp_metadata_only = spec.has_any_pii();
    if mcp_metadata_only {
        crate::suppress_mcp_dependency_tracing();
    }
    // The run's wall clock starts before MCP startup, so a slow server
    // spends the run's `timeout_secs` rather than adding to it.
    let started_at = tokio::time::Instant::now();
    let run_deadline = started_at + Duration::from_secs(spec.budget.timeout_secs);
    if let Some(out) = &sdk_out {
        out.set_deadline(run_deadline);
    }
    let mut abort = None;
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
        } else if let Some(sink) = &streaming_sink {
            while !sink.is_broken() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        } else {
            std::future::pending::<()>().await;
        }
    };
    let cancelled = async {
        abort = Some(tokio::select! {
            biased;
            sig = signals.recv() => StartupAbort::Signal(sig),
            () = disconnected => StartupAbort::Disconnected,
            () = broken => StartupAbort::BrokenOutput,
        });
    };
    let mut mcp_pool = match McpSessionPool::start(
        &mut spec,
        McpSessionConfig {
            run_id: run_id.clone(),
            started_at,
            sink: Arc::clone(&sink),
            redactor: Arc::clone(&redactor),
            body_excerpt_max_bytes,
            metadata_only: mcp_metadata_only,
        },
        cancelled,
    )
    .await
    {
        Ok(pool) => check_startup_output(pool, streaming_sink.as_deref()).await?,
        Err(McpSessionStartError::Cancelled) => match abort.expect("startup cancellation source") {
            StartupAbort::Signal(sig) => {
                let kept = kept_worktrees(git.as_ref(), &run_id).await;
                return Err(report_startup_interrupt(&sink, &run_id, sig, kept)
                    .await
                    .into());
            },
            StartupAbort::Disconnected => {
                bail!("SDK client disconnected before the callback started")
            },
            StartupAbort::BrokenOutput => bail!(STREAM_WRITE_FAILED),
        },
        Err(error) => return Err(report_startup_failure(&sink, &run_id, error).await),
    };

    // One executor for `ctx.cmd` and the `cmd.<name>` tools, so both share caps, sink and sandbox.
    let shell = Arc::new(
        ShellExecutor::with_config(
            sink.clone(),
            runner_config.max_node_output_bytes,
            Arc::clone(&redactor),
        )
        .with_private_capture(spec.default_middleware().pii.is_some())
        .with_sandbox(sandbox_backend.clone()),
    );
    let runner = (|| {
        let builtin_tools = assemble_builtin_tools(ToolAssembly {
            redactor: &redactor,
            body_excerpt_max_bytes,
            mcp_tools: mcp_pool.take_tool_handlers(),
            sandbox_backend,
            commands: &spec.commands,
            shell: &shell,
            callback_tools: &spec.callback_tools,
            callbacks: callbacks.as_ref(),
        })?;
        assemble_runner(
            BuildLoopAgentArgs {
                transport,
                builtin_tools,
                spec: &spec,
                sink: sink.clone(),
                redactor: Arc::clone(&redactor),
                body_excerpt_max_bytes,
                run_deadline: Some(run_deadline.into_std()),
                hooks,
            },
            runner_config,
            shell,
            git.clone(),
        )
    })();
    let runner = match runner {
        Ok(runner) => runner,
        Err(error) => {
            mcp_pool.shutdown().await;
            return Err(error);
        },
    };

    let inputs = ScriptRunInputs {
        run_id: run_id.clone(),
        spec: Arc::new(spec),
        env,
        clock_ms,
        plan_value,
        tape: ScriptTape {
            recorder: recorder.clone(),
            replay: resume,
        },
        started_at,
    };
    // SDK callbacks mark the start after its writer receipt.
    let runner_started = Cell::new(false);
    let on_signal =
        async |signals: &mut ShutdownSignals, sig, started, mcp_pool: McpSessionPool| {
            let kept = kept_worktrees(git.as_ref(), &run_id).await;
            emit_interrupted(&sink, &run_id, started, kept).await;
            if let Some(vm) = vm {
                vm.cancel();
            }
            tokio::select! {
                () = mcp_pool.shutdown() => {},
                second = signals.recv() => tracing::warn!(
                    signal = second.name(),
                    "second signal; skipping graceful shutdown"
                ),
            }
            Err(Interrupted(sig).into())
        };
    let outcome = match runtime {
        Runtime::File { vm, .. } => {
            match runner
                .run_admitted_with_interrupt(vm, inputs, signals.recv())
                .await
            {
                Ok(outcome) => outcome,
                Err(sig) => return on_signal(&mut signals, sig, true, mcp_pool).await,
            }
        },
        Runtime::Sdk(session) => {
            tokio::select! {
                biased;
                sig = signals.recv() => return on_signal(&mut signals, sig, false, mcp_pool).await,
                () = std::future::ready(()) => {},
            }
            let mut bridge = JoinSet::new();
            let sdk_sink = sdk_sink.expect("SDK runtime has an event sink");
            let sdk_hooks = session.hooks.clone();
            let script = match session.start_with_sink(&mut bridge, redactor, sdk_sink.clone()) {
                Ok(script) => script,
                Err(error) => {
                    mcp_pool.shutdown().await;
                    return Err(error);
                },
            };
            let result = Box::pin(runner.run_with_interrupt(
                inputs,
                |_| {
                    runner_started.set(true);
                    Ok(script)
                },
                signals.recv(),
                || {
                    // Queued callbacks must retire even if their writer receipt is blocked.
                    if let Some(callbacks) = &callbacks {
                        callbacks.close();
                    }
                    // Seal admission before publishing the interrupt's terminal event.
                    if let Some(hooks) = &sdk_hooks {
                        hooks.close();
                    }
                    bridge.abort_all();
                },
            ))
            .await;
            let mut outcome = match result {
                Ok(outcome) => outcome,
                Err(sig) => {
                    return on_signal(&mut signals, sig, runner_started.get(), mcp_pool).await;
                },
            };
            tokio::select! {
                biased;
                sig = signals.recv() => return on_signal(&mut signals, sig, runner_started.get(), mcp_pool).await,
                () = bridge.shutdown() => {},
            }
            outcome.failed_nodes = sdk_sink.failed_nodes();
            outcome
        },
    };

    // File runs have already published RunFinished. The SDK still owes its final frame.
    let mut draining = std::pin::pin!(mcp_pool.shutdown());
    tokio::select! {
        biased;
        sig = signals.recv(), if streaming_sink.is_none() => {
            draining.await;
            return Err(Interrupted(sig).into());
        },
        () = &mut draining => {},
    }
    if let Some(streaming_sink) = streaming_sink {
        return finish_script_run(&streaming_sink, &outcome);
    }
    let result = check_run_outcome(&outcome);
    let finished = sdk::send_finished(&sdk_out.expect("SDK runtime has stdout"), &outcome).await;
    result.and(finished)
}

/// What an interrupted run left on disk, for its closing `run_finished`.
async fn kept_worktrees(git: Option<&GitRun>, run_id: &str) -> Vec<String> {
    let Some(git) = git else {
        return Vec::new();
    };
    let kept = git.worktrees.kept(run_id);
    if git.private {
        kept.with_subscriber(tracing::Dispatch::none()).await
    } else {
        kept.await
    }
}

/// What a run with a `git` block needs to build its git executors.
#[derive(Clone)]
struct GitRun {
    worktrees: Arc<WorktreeExecutor>,
    spec: GitSpec,
    private: bool,
}

/// The executors a script run dispatches through, over one loop agent and
/// a shell executor that share the run's sink and redactor.
fn assemble_runner(
    loop_args: BuildLoopAgentArgs<'_>,
    runner_config: RunnerConfig,
    shell: Arc<ShellExecutor>,
    git: Option<GitRun>,
) -> Result<ScriptRunner> {
    let sink = loop_args.sink.clone();
    let redactor = Arc::clone(&loop_args.redactor);
    let workspaces = git.as_ref().map(|git| Arc::clone(&git.worktrees));
    let git = git
        .map(
            |GitRun {
                 worktrees, spec, ..
             }| {
                let merge = MergeExecutor::new(MergeDeps {
                    worktrees: Arc::clone(&worktrees),
                    shell: shell.clone(),
                    sink: sink.clone(),
                    redactor: Arc::clone(&redactor),
                    git: spec,
                    max_output_bytes: runner_config.max_output_bytes,
                })?;
                Ok::<_, orno_core::PipelineError>(GitExecutors {
                    worktree: worktrees,
                    merge: Arc::new(merge),
                })
            },
        )
        .transpose()?;
    let agent = build_agent_executor(loop_args);
    let mut registry = build_registry(agent, shell, git);
    if let Some(provider) = workspaces {
        Arc::get_mut(&mut registry)
            .expect("a newly built registry has one owner")
            .register_workspace_provider(provider);
    }
    Ok(ScriptRunner::new(sink, registry, redactor, runner_config))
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
    use std::future::poll_fn;
    use std::io::{self, Write};
    use std::process::Command;
    use std::sync::mpsc;
    use std::task::Poll;

    use orno_core::agent::loop_agent::{HookContext, LlmCallKind};
    use orno_core::error::ToolError;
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
    use crate::commands::run::sdk_hooks::HookKind;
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
        assert_eq!(candidate.reply().id, 41);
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
        let request: sdk::StartRequest = serde_json::from_value(json!({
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
        let flags = request.run_flags().expect("SDK fixture run limits");
        let plan = PipelineSpec::from_plan_value(request.plan, &[]).expect("run plan");
        let spec = plan
            .resolve_secrets(&request.secrets)
            .expect("fixture has no credentials");
        (
            Prepared {
                plan,
                spec,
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
        for fail_sync in [false, true] {
            assert_cli_recording_finalization(fail_sync).await;
        }
    }

    use orno_core::execution::TapeRecorder;

    const SYNC_FIXTURE_CANARY: &str = "private-sync-fixture-value";

    async fn recorder_at_sync_gate(
        path: &Path,
        fail_sync: bool,
        entered: tokio::sync::mpsc::UnboundedSender<()>,
        blocked: mpsc::Receiver<()>,
    ) -> Arc<TapeRecorder> {
        use orno_core::events::InMemorySink;
        use orno_core::execution::{ScriptRef, TAPE_FORMAT_VERSION, TapeIoHooks};

        let blocked = std::sync::Mutex::new(blocked);
        let recorder = TapeRecorder::create_with_hooks(
            path,
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                script: ScriptRef {
                    path: "pipeline.js".to_string(),
                    blake3: "0".repeat(64),
                },
                run_id: "run_fixture".to_string(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
            },
            Arc::new(InMemorySink::new()),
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

    async fn assert_cli_recording_finalization(fail_sync: bool) {
        use orno_core::execution::{OnMiss, ReplayTape};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("terminal.ndjson");
        let (entered, mut sync_started) = tokio::sync::mpsc::unbounded_channel();
        let (release, blocked) = mpsc::channel();
        let recorder = recorder_at_sync_gate(&path, fail_sync, entered, blocked).await;
        let redactor = Redactor::default();
        redactor.register(SYNC_FIXTURE_CANARY);
        let mut finishing = std::pin::pin!(finish_recording(Some(&recorder), &redactor));
        tokio::select! {
            result = &mut finishing => panic!("finished before the durable sync acknowledgment: {result:?}"),
            started = timeout(STEP_BOUND, sync_started.recv()) => {
                assert_eq!(started.expect("sync entered"), Some(()));
            },
        }
        let readable = std::fs::read_to_string(&path).expect("lines are already in the page cache");
        let lines: Vec<Value> = readable
            .lines()
            .map(|line| serde_json::from_str(line).expect("complete line"))
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["event"]["type"], "mcp_server_handshaked");
        assert!(
            poll_fn(|cx| Poll::Ready(finishing.as_mut().poll(cx)))
                .await
                .is_pending()
        );

        release.send(()).expect("release durable sync");
        let result = timeout(STEP_BOUND, finishing)
            .await
            .expect("adapter returns");
        if fail_sync {
            let rendered = format!("{:#}", result.expect_err("sync failure must fail the run"));
            assert!(rendered.contains("finishing the recording"), "{rendered}");
            assert!(rendered.contains("sync failed for"), "{rendered}");
            assert!(!rendered.contains(SYNC_FIXTURE_CANARY), "{rendered}");
        } else {
            result.expect("durably finished recording");
            ReplayTape::load(&path, OnMiss::Fail).expect("finished tape is immediately readable");
        }
    }
}
