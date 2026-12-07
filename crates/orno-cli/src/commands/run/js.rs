//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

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
use orno_core::pipeline::GitSpec;
use orno_core::pipeline::checks::check_endpoint;
use orno_core::pipeline::expand_agent_wildcards;
use orno_core::sandbox::Bwrap;
use tracing::instrument::WithSubscriber;

use super::agent::{
    BuildLoopAgentArgs, GitExecutors, assemble_builtin_tools, build_agent_executor, build_registry,
    prepare_sandboxes,
};
use super::js_tape::{HeaderInputs, open_resume, start_recording};
use super::transport::build_transport;
use super::{
    ExcerptPolicy, RunFlags, drain_mcp_servers, runner_config, secrets, spawn_mcp_servers,
};
use crate::commands::{progress::with_progress, script::load_script_deferred};

fn clock_now_ms() -> f64 {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    // A millisecond count fits an f64 mantissa for any realistic date.
    #[expect(clippy::cast_precision_loss, reason = "ms since the epoch fits f64")]
    let ms = since_epoch.as_millis() as f64;
    ms
}

#[expect(
    clippy::too_many_lines,
    reason = "linear setup, run, cleanup sequence; splitting would only thread the same state through helpers"
)]
pub async fn run_script(path: &Path, flags: RunFlags) -> Result<()> {
    let mut signals = crate::commands::ShutdownSignals::install();
    let runner_config = runner_config(&flags);
    let body_excerpt_max_bytes = runner_config.max_output_bytes;

    // Loading and `plan()` block on the VM thread; signals queue meanwhile.
    let loaded = tokio::task::block_in_place(|| load_script_deferred(path, &flags))?;
    let mut spec = loaded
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
    let resume = open_resume(&flags)?;
    let policy_digest = if flags.record.is_some() || resume.is_some() {
        TapeHeader::policy_digest(&loaded.spec)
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

    let plan_value = loaded
        .spec
        .to_plan_value()
        .context("serializing the spec for request hashes")?;
    // A resumed run keeps the recorded id and clock: they seed `Math.random`,
    // `Date` and the fence nonce, which the replayed prompts were hashed with.
    let (run_id, clock_ms) = match &resume {
        Some(tape) => (tape.header().run_id.clone(), tape.header().clock_ms),
        None => (new_run_id(), clock_now_ms()),
    };
    let streaming_sink = Arc::new(StreamingSink::stdout());
    let event_sink = with_progress(streaming_sink.clone(), flags.progress);
    let recorder = start_recording(
        &flags,
        &HeaderInputs {
            script: path,
            run_id: &run_id,
            clock_ms,
            env: &loaded.env,
            policy_digest,
        },
        event_sink.clone(),
    )?;
    loaded.vm.admit_console(&loaded.spec, &redactor);
    let sink: Arc<dyn EventSink> = match &recorder {
        Some(recorder) => recorder.clone(),
        None => event_sink,
    };
    let defaults = loaded.spec.middleware.resolve(None);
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
    let transport = build_transport(providers, &loaded.secrets)?;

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
    let spawn = spawn_mcp_servers(
        &spec.mcp_servers,
        &sink,
        &run_id,
        ExcerptPolicy {
            max_bytes: body_excerpt_max_bytes,
            redactor: &redactor,
            metadata_only: mcp_metadata_only,
        },
    );
    let (mcp_clients, mcp_tools, server_tool_names) = tokio::select! {
        biased;
        sig = signals.recv() => {
            let kept = kept_worktrees(git.as_ref(), &run_id).await;
            crate::commands::emit_interrupted(&sink, &run_id, false, kept).await;
            return Err(crate::commands::Interrupted(sig).into());
        }
        res = spawn => res?,
    };

    expand_agent_wildcards(&mut spec.agents, &server_tool_names);

    let builtin_tools =
        assemble_builtin_tools(&redactor, body_excerpt_max_bytes, mcp_tools, bwrap.clone());
    let runner = assemble_runner(
        BuildLoopAgentArgs {
            transport,
            builtin_tools,
            spec: &spec,
            sink: sink.clone(),
            redactor,
            body_excerpt_max_bytes,
        },
        runner_config,
        bwrap,
        git.clone(),
    )?;

    let inputs = ScriptRunInputs {
        run_id: run_id.clone(),
        spec: Arc::new(spec),
        env: loaded.env,
        clock_ms,
        plan_value,
        tape: ScriptTape {
            recorder: recorder.clone(),
            replay: resume,
        },
    };
    // A signal that wins before the first poll leaves the runner without a
    // `RunStarted`, which the interrupt path then owes.
    let runner_started = Cell::new(false);
    let run = async {
        runner_started.set(true);
        runner.run(&loaded.vm, inputs).await
    };
    let outcome = tokio::select! {
        biased;
        sig = signals.recv() => {
            let kept = kept_worktrees(git.as_ref(), &run_id).await;
            crate::commands::emit_interrupted(&sink, &run_id, runner_started.get(), kept).await;
            loaded.vm.cancel();
            tokio::select! {
                () = drain_mcp_servers(&sink, &run_id, &mcp_clients) => {},
                second = signals.recv() => tracing::warn!(
                    signal = second.name(),
                    "second signal; skipping graceful shutdown"
                ),
            }
            return Err(crate::commands::Interrupted(sig).into());
        }
        outcome = run => outcome,
    };

    tokio::select! {
        biased;
        sig = signals.recv() => return Err(crate::commands::Interrupted(sig).into()),
        () = drain_mcp_servers(&sink, &run_id, &mcp_clients) => {},
    }
    if let Some(recorder) = &recorder {
        recorder.finish().context("finishing the recording")?;
    }
    finish_script_run(&streaming_sink, &outcome)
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
    bwrap: Option<Arc<Bwrap>>,
    git: Option<GitRun>,
) -> Result<ScriptRunner> {
    let sink = loop_args.sink.clone();
    let redactor = Arc::clone(&loop_args.redactor);
    let shell = Arc::new(
        ShellExecutor::with_config(
            sink.clone(),
            runner_config.max_node_output_bytes,
            Arc::clone(&redactor),
        )
        .with_private_capture(loop_args.spec.middleware.resolve(None).pii.is_some())
        .with_sandbox(bwrap),
    );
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
        bail!("event stream write failed (downstream closed?); run output is incomplete");
    }
    if outcome.ok {
        return Ok(());
    }
    match &outcome.error {
        Some(error) => bail!("run failed: {error}"),
        None => bail!("run failed"),
    }
}
