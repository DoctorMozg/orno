//! `--record` / `--resume` for `.js` pipelines: opening the recording to
//! resume from and the one to write.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};

use orno_core::events::{EventSink, Redactor};
use orno_core::execution::{
    OnMiss, ReplayTape, ScriptRef, TAPE_FORMAT_VERSION, TapeHeader, TapeRecorder,
};

use super::RunFlags;

/// The recording `--resume` names, loaded so a bad file fails the run
/// before any side effect.
pub(super) fn open_resume(flags: &RunFlags) -> Result<Option<ReplayTape>> {
    flags
        .resume
        .as_deref()
        .map(|path| {
            ReplayTape::load(path, OnMiss::GoLive)
                .with_context(|| format!("loading recording `{}`", path.display()))
        })
        .transpose()
}

/// What `--record` writes the header from.
pub(super) struct HeaderInputs<'a> {
    pub script: &'a Path,
    pub run_id: &'a str,
    pub clock_ms: f64,
    pub env: &'a BTreeMap<String, String>,
    pub redactor: &'a Redactor,
}

/// Create the `--record` file, if asked for, over `inner`.
pub(super) fn start_recording(
    flags: &RunFlags,
    inputs: &HeaderInputs<'_>,
    inner: Arc<dyn EventSink>,
) -> Result<Option<Arc<TapeRecorder>>> {
    let Some(path) = &flags.record else {
        return Ok(None);
    };
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        script: ScriptRef::for_recording(inputs.script, path)?,
        run_id: inputs.run_id.to_string(),
        clock_ms: inputs.clock_ms,
        env: inputs
            .env
            .iter()
            .map(|(k, v)| (k.clone(), inputs.redactor.redact(v).into_owned()))
            .collect(),
    };
    let recorder = TapeRecorder::create(path, header, inner)
        .with_context(|| format!("creating recording `{}`", path.display()))?;
    Ok(Some(recorder))
}
