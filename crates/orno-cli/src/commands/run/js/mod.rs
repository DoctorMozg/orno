//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

mod host;
mod managed;
mod sdk_entry;
mod sdk_replay;
mod tape;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Result, bail, ensure};
use orno_core::events::{Redactor, StreamingSink};
use orno_core::execution::{ScriptRunOutcome, new_run_id};
use orno_core::pipeline::PipelineSpec;

#[cfg(test)]
use super::sdk;
use super::shared::STREAM_WRITE_FAILED;
#[cfg(test)]
use super::shared::SdkRefusal;
use super::{RunFlags, secrets};
use crate::commands::{
    Interrupted, ShutdownSignals, emit_interrupted, progress::with_progress,
    script::load_script_deferred,
};
use host::RunHost;
use managed::{Prepared, run_prepared};
pub use sdk_entry::run_sdk;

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
        clock_ms: None,
    };
    Box::pin(run_prepared(
        signals,
        RunHost::File {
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

#[cfg(test)]
mod host_tests;

#[cfg(test)]
mod workspace_loader_tests;

#[cfg(all(test, unix))]
mod tests;

#[cfg(test)]
mod sdk_tape_unit_tests;
