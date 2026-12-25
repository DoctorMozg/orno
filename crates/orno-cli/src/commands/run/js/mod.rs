//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

mod managed;
mod sdk_entry;
mod sdk_replay;
mod tape;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail, ensure};
use orno_core::agent::loop_agent::LoopHooks;
use orno_core::events::{Redactor, StreamingSink};
use orno_core::execution::sdk_protocol::RefusalKind;
use orno_core::execution::{ReplayTape, ScriptRunOutcome, TapeHost, new_run_id};
use orno_core::pipeline::PipelineSpec;
use orno_core::script::ScriptVm;
use orno_core::tool::CallbackHub;

use super::{RunFlags, sdk, secrets};
use crate::commands::{
    Interrupted, ShutdownSignals, emit_interrupted, progress::with_progress,
    script::load_script_deferred,
};
use managed::run_prepared;
pub use sdk_entry::run_sdk;

/// The SDK and file runner both fail when their output stream loses frames.
pub(super) const STREAM_WRITE_FAILED: &str =
    "event stream write failed (downstream closed?); run output is incomplete";

/// Typed pre-start refusal emitted as `EngineFrame::Refused` before `started`.
#[derive(Debug)]
pub(super) struct SdkRefusal {
    pub kind: RefusalKind,
    pub message: String,
}

impl std::fmt::Display for SdkRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SdkRefusal {}

fn sdk_refusal(kind: RefusalKind, message: impl Into<String>) -> anyhow::Error {
    let message = message.into();
    let message = if message.trim().is_empty() {
        "***".to_owned()
    } else {
        message
    };
    anyhow::Error::new(SdkRefusal { kind, message })
}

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

struct SdkRuntime {
    session: sdk::Session,
    host: Option<TapeHost>,
    record: Option<PathBuf>,
    resume: Option<ReplayTape>,
    preliminary: Redactor,
}

#[cfg(test)]
impl SdkRuntime {
    fn for_test(session: sdk::Session) -> Box<Self> {
        Box::new(Self {
            session,
            host: None,
            record: None,
            resume: None,
            preliminary: Redactor::default(),
        })
    }
}

enum Runtime<'a> {
    File {
        path: &'a Path,
        vm: &'a ScriptVm,
        entry_blake3: &'a str,
    },
    Sdk(Box<SdkRuntime>),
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
mod workspace_loader_tests;

#[cfg(all(test, unix))]
mod tests;

#[cfg(test)]
mod sdk_tape_unit_tests;
