//! `--record` / `--resume` for `.js` pipelines: opening the recording to
//! resume from and the one to write.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};

use orno_core::events::EventSink;
use orno_core::execution::{
    OnMiss, ReplayTape, ScriptRef, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder,
};

use super::flags::RunFlags;

/// The recording `--resume` names, loaded so a bad file fails the run
/// before any side effect.
pub(super) async fn open_resume(flags: &RunFlags) -> Result<Option<ReplayTape>> {
    let Some(path) = &flags.resume else {
        return Ok(None);
    };
    let tape = ReplayTape::load_async(path, OnMiss::GoLive)
        .await
        .with_context(|| format!("loading recording `{}`", path.display()))?;
    Ok(Some(tape))
}

/// What `--record` writes the header from.
pub(super) struct HeaderInputs<'a> {
    pub script: &'a Path,
    pub entry_blake3: &'a str,
    pub run_id: &'a str,
    pub clock_ms: f64,
    pub env: &'a BTreeMap<String, String>,
    pub policy_digest: Option<String>,
    pub workflow: Option<&'a str>,
}

/// Whether two tape paths refer to the same file (handling relative bare
/// filenames, `..` segments, and existing symlinks).
pub(super) fn paths_collide(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (resolve_collision_path(a), resolve_collision_path(b)) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

fn resolve_collision_path(path: &Path) -> Option<PathBuf> {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return Some(canon);
    }
    let file_name = path.file_name()?;
    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    std::fs::canonicalize(parent)
        .ok()
        .map(|dir| dir.join(file_name))
}

/// Create an external `--record` file for an SDK worker session.
pub(super) async fn start_sdk_recording(
    path: &Path,
    header: TapeHeader,
) -> Result<Arc<TapeRecorder>> {
    TapeRecorder::create_external(path, header)
        .await
        .with_context(|| format!("creating recording `{}`", path.display()))
}

/// Create the `--record` file, if asked for, over `inner`.
pub(super) async fn start_recording(
    flags: &RunFlags,
    inputs: &HeaderInputs<'_>,
    inner: Arc<dyn EventSink>,
) -> Result<Option<Arc<TapeRecorder>>> {
    let Some(path) = &flags.record else {
        return Ok(None);
    };
    let script = inputs.script.to_path_buf();
    let recording = path.clone();
    let digest = inputs.entry_blake3.to_owned();
    let script = tokio::task::spawn_blocking(move || {
        ScriptRef::for_recording_with_digest(&script, &recording, digest)
    })
    .await
    .context("resolving the recording's script path")??;
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Cli,
        workflow: inputs.workflow.map(str::to_owned),
        script: Some(script),
        run_id: inputs.run_id.to_string(),
        clock_ms: inputs.clock_ms,
        env: inputs.env.clone(),
        policy_digest: inputs.policy_digest.clone(),
        refused: None,
    };
    let recorder = TapeRecorder::create(path, header, inner)
        .await
        .with_context(|| format!("creating recording `{}`", path.display()))?;
    Ok(Some(recorder))
}

#[cfg(test)]
mod tests;
