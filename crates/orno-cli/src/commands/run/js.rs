//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};

use orno_core::events::{EventSink, Redactor, StreamingSink};
use orno_core::execution::{
    RunnerConfig, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, ScriptTape, new_run_id,
};
use orno_core::node::NodeExecutor;
use orno_core::node::shell::ShellExecutor;
use orno_core::node::worktree::WorktreeExecutor;
use orno_core::pipeline::checks::check_endpoint;
use orno_core::pipeline::expand_agent_wildcards;
use orno_core::sandbox::Bwrap;

use super::agent::{
    BuildLoopAgentArgs, assemble_builtin_tools, build_loop_agent, build_registry, prepare_sandboxes,
};
use super::js_tape::{HeaderInputs, open_resume, start_recording};
use super::transport::build_transport;
use super::{
    ExcerptPolicy, RunFlags, drain_mcp_servers, runner_config, secrets, spawn_mcp_servers,
};
use crate::commands::script::load_script;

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
    let loaded = tokio::task::block_in_place(|| load_script(path, &flags))?;
    let mut spec = loaded
        .spec
        .resolve_secrets(&loaded.secrets)
        .with_context(|| format!("resolving secrets of `{}`", path.display()))?;
    for (name, cfg) in &spec.agents {
        check_endpoint(name, cfg.base_url.as_deref(), &cfg.headers)?;
    }

    // Before any recording, server or call: a run that needs a sandbox it
    // cannot get must not start.
    let bwrap = prepare_sandboxes(&mut spec)?;
    let git_repo = spec
        .git
        .as_ref()
        .map(|git| git.check_repo(Path::new(".")))
        .transpose()
        .context("the run needs a git repository it cannot find")?;

    let plan_value = loaded
        .spec
        .to_plan_value()
        .context("serializing the spec for request hashes")?;
    let resume = open_resume(&flags)?;
    // A resumed run keeps the recorded id and clock: they seed `Math.random`,
    // `Date` and the fence nonce, which the replayed prompts were hashed with.
    let (run_id, clock_ms) = match &resume {
        Some(tape) => (tape.header().run_id.clone(), tape.header().clock_ms),
        None => (new_run_id(), clock_now_ms()),
    };
    let redactor = Arc::new(Redactor::new(&secrets::redaction_values(
        &spec,
        &loaded.secrets,
    )));
    let streaming_sink = Arc::new(StreamingSink::stdout());
    let recorder = start_recording(
        &flags,
        &HeaderInputs {
            script: path,
            run_id: &run_id,
            clock_ms,
            env: &loaded.env,
            redactor: &redactor,
        },
        streaming_sink.clone(),
    )?;
    let sink: Arc<dyn EventSink> = match &recorder {
        Some(recorder) => recorder.clone(),
        None => streaming_sink.clone(),
    };

    let worktrees = git_repo.map(|repo| Arc::new(WorktreeExecutor::new(repo, sink.clone())));
    let transport = build_transport(&spec.agents, &loaded.secrets)?;

    let spawn = spawn_mcp_servers(
        &spec.mcp_servers,
        &sink,
        &run_id,
        ExcerptPolicy {
            max_bytes: body_excerpt_max_bytes,
            redactor: &redactor,
        },
    );
    let (mcp_clients, mcp_tools, server_tool_names) = tokio::select! {
        biased;
        sig = signals.recv() => {
            let kept = kept_worktrees(worktrees.as_deref(), &run_id).await;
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
            agents: &spec.agents,
            sink: sink.clone(),
            redactor,
            body_excerpt_max_bytes,
        },
        runner_config,
        bwrap,
        worktrees.clone(),
    );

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
            let kept = kept_worktrees(worktrees.as_deref(), &run_id).await;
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
async fn kept_worktrees(worktrees: Option<&WorktreeExecutor>, run_id: &str) -> Vec<String> {
    match worktrees {
        Some(worktrees) => worktrees.kept(run_id).await,
        None => Vec::new(),
    }
}

/// The executors a script run dispatches through, over one loop agent and
/// a shell executor that share the run's sink and redactor.
fn assemble_runner(
    loop_args: BuildLoopAgentArgs<'_>,
    runner_config: RunnerConfig,
    bwrap: Option<Arc<Bwrap>>,
    worktrees: Option<Arc<WorktreeExecutor>>,
) -> ScriptRunner {
    let sink = loop_args.sink.clone();
    let redactor = Arc::clone(&loop_args.redactor);
    let shell = Arc::new(
        ShellExecutor::with_config(
            sink.clone(),
            runner_config.max_node_output_bytes,
            Arc::clone(&redactor),
        )
        .with_sandbox(bwrap),
    );
    let loop_agent = build_loop_agent(loop_args);
    ScriptRunner::new(
        sink,
        build_registry(
            loop_agent,
            shell,
            worktrees.map(|w| w as Arc<dyn NodeExecutor>),
        ),
        redactor,
        runner_config,
    )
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
