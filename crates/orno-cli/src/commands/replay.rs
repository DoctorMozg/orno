//! `orno replay <recording>`: run the pipeline's `run()` again with every
//! agent and command call answered from the recording.
//!
//! Nothing live is wired in. The registry is empty, so a call the recording
//! cannot answer ends the run instead of reaching a model or a process; MCP
//! servers are never spawned, and their recorded lifecycle events are
//! re-emitted around the run.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};

use orno_core::events::{Redactor, StreamingSink};
use orno_core::execution::{
    OnMiss, ReplayTape, RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape, TapeHeader,
    TapePhase,
};
use orno_core::node::NodeRegistry;
use orno_core::pipeline::PipelineSpec;
use orno_core::script::ScriptEntry;
use serde_json::Value;

use super::run::js::finish_script_run;
use super::script::{LoadedScript, load_script_recorded};
use super::{Interrupted, emit_interrupted, progress::with_progress};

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
    let path = script.map_or_else(|| header.script.resolve(recording), Path::to_path_buf);
    let entry = ScriptEntry::read_async(&path).await?;
    let found = entry.blake3();
    if found != header.script.blake3 {
        bail!(
            "`{}` changed since it was recorded (recorded {}, found {}); \
             replay the recording with the script it was made from, or use `orno run --resume`",
            path.display(),
            header.script.blake3,
            found,
        );
    }
    let loaded = load_script_recorded(entry, &header.env).await?;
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
    let redactor = Arc::new(Redactor::new(&loaded.spec.literal_credentials()));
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

    for event in tape.run_events(TapePhase::Before) {
        sink.record(event.clone()).await;
    }
    let after: Vec<_> = tape.run_events(TapePhase::After).cloned().collect();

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
    let outcome = match runner
        .run_admitted_with_interrupt(&loaded.vm, inputs, signals.recv())
        .await
    {
        Ok(outcome) => outcome,
        Err(sig) => {
            emit_interrupted(&sink, &run_id, true, Vec::new()).await;
            loaded.vm.cancel();
            return Err(Interrupted(sig).into());
        },
    };
    for event in after {
        sink.record(event).await;
    }
    finish_script_run(&streaming_sink, &outcome)
}
