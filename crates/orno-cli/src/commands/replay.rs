//! `orno replay <recording>`: run the pipeline's `run()` again with every
//! agent and command call answered from the recording.
//!
//! Nothing live is wired in. The registry is empty, so a call the recording
//! cannot answer ends the run instead of reaching a model or a process; MCP
//! servers are never spawned, and their recorded lifecycle events are
//! re-emitted around the run.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};

use orno_core::events::{Redactor, StreamingSink};
use orno_core::execution::{
    OnMiss, ReplayTape, RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape, TapeHeader,
    TapeHost,
};
use orno_core::node::NodeRegistry;
use orno_core::pipeline::PipelineSpec;
use orno_core::script::ScriptEntry;
use serde_json::Value;

use super::run::js::finish_script_run;
use super::script::{LoadedScript, load_script_recorded};
use super::{Interrupted, ShutdownRequest, emit_interrupted, progress::with_progress};

/// Everything a replay needs from the recording and the script it names.
struct Prepared {
    tape: ReplayTape,
    loaded: LoadedScript,
    plan_value: Value,
    spec: PipelineSpec,
    redactor: Arc<Redactor>,
}

async fn prepare(tape: ReplayTape, recording: &Path, script: Option<&Path>) -> Result<Prepared> {
    let header = tape.header();
    let path = match (&header.script, script) {
        (_, Some(script)) => script.to_path_buf(),
        (Some(recorded), None) => recorded.resolve(recording),
        (None, None) => bail!(
            "`{}` was recorded by {}; pass --script <pipeline.js>",
            recording.display(),
            header.host,
        ),
    };
    let entry = ScriptEntry::read_async(&path).await?;
    // A recording without a script came from an SDK host; its identity is the workflow.
    if let Some(recorded) = &header.script {
        let found = entry.blake3();
        if found != recorded.blake3 {
            bail!(
                "`{}` changed since it was recorded (recorded {}, found {}); \
                 replay the recording with the script it was made from, or use `orno run --resume`",
                path.display(),
                recorded.blake3,
                found,
            );
        }
    }
    let loaded = load_script_recorded(entry, &header.env).await?;
    tape.check_playback(TapeHost::Cli, loaded.spec.workflow.as_deref())?;
    ensure!(
        header.policy_digest == TapeHeader::policy_digest(&loaded.spec),
        "recording middleware policy does not match the pipeline"
    );
    let plan_value = loaded
        .spec
        .to_plan_value()
        .context("serializing the spec for request hashes")?;
    let spec = loaded
        .spec
        .resolve_secrets(&loaded.secrets)
        .with_context(|| format!("resolving secrets of `{}`", path.display()))?;
    let redactor = Arc::new(Redactor::for_pipeline(
        &loaded.spec,
        &BTreeMap::new(),
        super::run::secrets::host_env,
    ));
    loaded.vm.admit_console_async(&loaded.spec, &redactor).await;
    Ok(Prepared {
        tape,
        loaded,
        plan_value,
        spec,
        redactor,
    })
}

pub async fn run(recording: &Path, script: Option<&Path>, progress: bool) -> Result<()> {
    let mut signals = super::ShutdownSignals::install();
    let tape = ReplayTape::load_async(recording, OnMiss::Fail)
        .await
        .with_context(|| format!("loading recording `{}`", recording.display()))?;
    let run_id = tape.header().run_id.clone();
    let streaming_sink = Arc::new(StreamingSink::stdout());
    let sink = with_progress(streaming_sink.clone(), progress);
    let Prepared {
        tape,
        loaded,
        plan_value,
        spec,
        redactor,
    } = tokio::select! {
        biased;
        sig = signals.recv() => {
            emit_interrupted(&sink, &run_id, false, Vec::new()).await;
            return Err(Interrupted(sig).into());
        }
        result = prepare(tape, recording, script) => result?,
    };
    if let Some(refusal) = tape.header().refused.as_ref() {
        bail!(
            "recording refused before start ({}): {}",
            refusal.kind,
            refusal.message
        );
    }

    let runner = ScriptRunner::new(
        sink.clone(),
        Arc::new(NodeRegistry::new()),
        redactor,
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: run_id.clone(),
        spec: Arc::new(spec),
        env: loaded.env,
        clock_ms: tape.header().clock_ms,
        plan_value,
        tape: ScriptTape {
            recorder: None,
            replay: Some(tape),
        },
        started_at: tokio::time::Instant::now(),
    };
    let shutdown = ShutdownRequest::new();
    let replay = Box::pin(runner.run_replay(&loaded.vm, inputs, &shutdown.signal));
    signals
        .drive(&shutdown, async {
            let (outcome, cancelled) = replay.await;
            if cancelled {
                return Err(shutdown.interrupted().into());
            }
            finish_script_run(&streaming_sink, &outcome)
        })
        .await
}
