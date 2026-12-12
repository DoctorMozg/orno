//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};

use orno_core::events::sink::GitEventSink;
use orno_core::events::{EventSink, Redactor, StreamingSink};
use orno_core::execution::{
    RunnerConfig, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, ScriptTape, TapeHeader,
    new_run_id,
};
use orno_core::node::merge::{MergeDeps, MergeExecutor};
use orno_core::node::shell::ShellExecutor;
use orno_core::node::worktree::WorktreeExecutor;
use orno_core::pipeline::checks::check_endpoint;
use orno_core::pipeline::{GitSpec, PipelineSpec, expand_agent_wildcards};
use orno_core::script::ScriptVm;
use orno_core::tool::CallbackHub;
use tokio::task::JoinSet;
use tracing::instrument::WithSubscriber;

use super::agent::{
    BuildLoopAgentArgs, GitExecutors, ToolAssembly, assemble_builtin_tools, build_agent_executor,
    build_registry, prepare_sandboxes,
};
use super::js_tape::{HeaderInputs, open_resume, start_recording};
use super::sdk;
use super::sdk_out::{DrainGuard, SdkOut};
use super::transport::build_transport;
use super::{
    ExcerptPolicy, McpLaunch, RunFlags, drain_mcp_servers, referenced_servers, runner_config,
    secrets, spawn_mcp_servers,
};
use crate::commands::{ShutdownSignals, progress::with_progress, script::load_script_deferred};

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
    let signals = ShutdownSignals::install();
    // Loading and plan() block on the VM thread; signals queue meanwhile.
    let loaded = tokio::task::block_in_place(|| load_script_deferred(path, &flags))?;
    refuse_callback_tools(&loaded.spec)?;
    let spec = loaded
        .spec
        .resolve_secrets(&loaded.secrets)
        .with_context(|| format!("resolving secrets of `{}`", path.display()))?;
    let redactor = Arc::new(Redactor::new(&secrets::redaction_values(
        &spec,
        &loaded.secrets,
    )));
    if flags.record.is_some() || flags.resume.is_some() {
        loaded.check_tape_env(&redactor)?;
    }
    let prepared = Prepared {
        plan: loaded.spec,
        spec,
        env: loaded.env,
        secrets: loaded.secrets,
        redactor,
        callbacks: None,
    };
    run_prepared(
        signals,
        Runtime::File {
            path,
            vm: &loaded.vm,
        },
        prepared,
        flags,
    )
    .await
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
    let (session, request) = tokio::select! {
        biased;
        sig = signals.recv() => return Err(crate::commands::Interrupted(sig).into()),
        result = sdk::Session::open(out, Arc::clone(&callbacks), callback_calls) => result?,
    };
    ensure!(
        request
            .secrets
            .keys()
            .all(|name| !request.env.contains_key(name)),
        "SDK pipeline secrets cannot also appear in env"
    );
    let flags = request.run_flags()?;
    // The SDK sends values, so the worker never reads secrets from its environment.
    let secrets = request.secrets;
    let declared: Vec<String> = secrets.keys().cloned().collect();
    let plan = PipelineSpec::from_plan_value(request.plan, &declared)
        .context("validating the SDK pipeline plan")?;
    let spec = plan
        .resolve_secrets(&secrets)
        .context("resolving secrets of the SDK pipeline")?;
    let redactor = Arc::new(Redactor::new(&secrets::redaction_values(&spec, &secrets)));
    let prepared = Prepared {
        plan,
        spec,
        env: request.env,
        secrets,
        redactor,
        callbacks: Some(callbacks),
    };
    run_prepared(signals, Runtime::Sdk(session), prepared, flags).await
}

struct Prepared {
    plan: PipelineSpec,
    spec: PipelineSpec,
    env: BTreeMap<String, String>,
    secrets: BTreeMap<String, String>,
    redactor: Arc<Redactor>,
    /// The SDK session's callback hub; `None` for `orno run`, which refuses callback tools.
    callbacks: Option<Arc<CallbackHub>>,
}

enum Runtime<'a> {
    File { path: &'a Path, vm: &'a ScriptVm },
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
    } = prepared;
    let (path, vm) = match &runtime {
        Runtime::File { path, vm } => (Some(*path), Some(*vm)),
        Runtime::Sdk(_) => (None, None),
    };
    let runner_config = runner_config(&flags);
    let body_excerpt_max_bytes = runner_config.max_output_bytes;
    let resume = open_resume(&flags)?;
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
    let bwrap = prepare_sandboxes(&mut spec)?;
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
    let sdk_sink = sdk_out.clone().map(sdk::event_sink);
    let sink: Arc<dyn EventSink> = match &streaming_sink {
        Some(sink) => sink.clone(),
        None => sdk_sink.clone().expect("SDK runtime has an event sink"),
    };
    let event_sink = with_progress(sink, flags.progress);
    let recorder = if let Some(path) = path {
        start_recording(
            &flags,
            &HeaderInputs {
                script: path,
                run_id: &run_id,
                clock_ms,
                env: &env,
                policy_digest,
            },
            event_sink.clone(),
        )?
    } else {
        None
    };
    if let Some(vm) = vm {
        vm.admit_console(&plan, &redactor);
    }
    let sink: Arc<dyn EventSink> = match &recorder {
        Some(recorder) => recorder.clone(),
        None => event_sink,
    };
    let defaults = plan.middleware.resolve(None);
    let private_git = defaults.pii.is_some() || !redactor.is_noop();
    let sink: Arc<dyn EventSink> = if git_setup.is_some() && private_git {
        Arc::new(GitEventSink::new(sink, defaults, Arc::clone(&redactor)))
    } else {
        sink
    };

    let git = git_setup.map(|(repo, spec)| GitRun {
        worktrees: Arc::new(WorktreeExecutor::new(repo, sink.clone())),
        spec,
        private: private_git,
    });
    let providers = spec.agents.values().map(|agent| agent.provider.as_str());
    let transport = build_transport(providers, &secrets)?;

    // MCP connections are shared across agents, and their background diagnostics
    // do not have a calling policy to attribute them to.
    let mcp_metadata_only = spec.middleware.resolve(None).pii.is_some()
        || spec.agents.values().any(|agent| {
            spec.middleware
                .resolve(Some(&agent.middleware))
                .pii
                .is_some()
        });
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
    let launch = McpLaunch::for_run(&spec, started_at, sdk_out.as_ref());
    let servers = referenced_servers(&spec);
    let spawn = spawn_mcp_servers(
        &servers,
        &sink,
        &run_id,
        ExcerptPolicy {
            max_bytes: body_excerpt_max_bytes,
            redactor: &redactor,
            metadata_only: mcp_metadata_only,
        },
        launch,
    );
    let disconnected = async {
        match &mut runtime {
            Runtime::Sdk(session) => {
                let _ = (&mut session.disconnected).await;
            },
            Runtime::File { .. } => std::future::pending().await,
        }
    };
    let (mcp_clients, mcp_tools, server_tool_names) = tokio::select! {
        biased;
        sig = signals.recv() => {
            let kept = kept_worktrees(git.as_ref(), &run_id).await;
            crate::commands::emit_interrupted(&sink, &run_id, false, kept).await;
            return Err(crate::commands::Interrupted(sig).into());
        }
        () = disconnected => bail!("SDK client disconnected before the callback started"),
        res = spawn => res?,
    };

    expand_agent_wildcards(&mut spec.agents, &server_tool_names);

    // One executor for `ctx.cmd` and the `cmd.<name>` tools, so both share caps, sink and sandbox.
    let shell = Arc::new(
        ShellExecutor::with_config(
            sink.clone(),
            runner_config.max_node_output_bytes,
            Arc::clone(&redactor),
        )
        .with_private_capture(spec.middleware.resolve(None).pii.is_some())
        .with_sandbox(bwrap.clone()),
    );
    let builtin_tools = assemble_builtin_tools(ToolAssembly {
        redactor: &redactor,
        body_excerpt_max_bytes,
        mcp_tools,
        bwrap,
        commands: &spec.commands,
        shell: &shell,
        callback_tools: &spec.callback_tools,
        callbacks: callbacks.as_ref(),
    })?;
    let runner = assemble_runner(
        BuildLoopAgentArgs {
            transport,
            builtin_tools,
            spec: &spec,
            sink: sink.clone(),
            redactor: Arc::clone(&redactor),
            body_excerpt_max_bytes,
            run_deadline: Some(run_deadline.into_std()),
        },
        runner_config,
        shell,
        git.clone(),
    )?;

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
    // A signal that wins before the first poll leaves the runner without a
    // `RunStarted`, which the interrupt path then owes.
    let runner_started = Cell::new(false);
    let run = async {
        match runtime {
            Runtime::File { vm, .. } => {
                runner_started.set(true);
                Ok(runner.run(vm, inputs).await)
            },
            Runtime::Sdk(session) => {
                let mut bridge = JoinSet::new();
                let script = session.start_with_sink(
                    &mut bridge,
                    redactor,
                    sdk_sink.expect("SDK runtime has an event sink"),
                )?;
                runner_started.set(true);
                let outcome = runner.run_with(inputs, |_| Ok(script)).await;
                bridge.shutdown().await;
                Ok::<_, anyhow::Error>(outcome)
            },
        }
    };
    let is_sdk = sdk_out.is_some();
    let mut run = Box::pin(run);
    let outcome = tokio::select! {
        biased;
        sig = signals.recv() => {
            if is_sdk {
                // Retire provisional calls before the interrupt envelope takes the event lock.
                drop(run);
            }
            let kept = kept_worktrees(git.as_ref(), &run_id).await;
            crate::commands::emit_interrupted(&sink, &run_id, runner_started.get(), kept).await;
            if let Some(vm) = vm {
                vm.cancel();
            }
            tokio::select! {
                () = drain_mcp_servers(&sink, &run_id, &mcp_clients) => {},
                second = signals.recv() => tracing::warn!(
                    signal = second.name(),
                    "second signal; skipping graceful shutdown"
                ),
            }
            return Err(crate::commands::Interrupted(sig).into());
        }
        outcome = &mut run => outcome,
    };

    tokio::select! {
        biased;
        sig = signals.recv() => return Err(crate::commands::Interrupted(sig).into()),
        () = drain_mcp_servers(&sink, &run_id, &mcp_clients) => {},
    }
    if let Some(recorder) = &recorder {
        recorder.finish().context("finishing the recording")?;
    }
    let outcome = outcome?;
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
    Ok(ScriptRunner::new(
        sink,
        build_registry(agent, shell, git),
        redactor,
        runner_config,
    ))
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
