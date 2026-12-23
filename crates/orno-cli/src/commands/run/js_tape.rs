//! `--record` / `--resume` for `.js` pipelines: opening the recording to
//! resume from and the one to write.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};

use orno_core::events::{EventSink, Redactor};
use orno_core::execution::{
    OnMiss, ReplayTape, ScriptRef, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder,
};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::privacy::{self, Boundary, Disposition, Payload};

use super::RunFlags;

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

/// The plan's workflow, if a recording may store it: neither privacy policy
/// nor secret redaction may change it. Mirrors `LoadedScript::check_tape_env`.
pub(super) fn admit_workflow(
    workflow: Option<&str>,
    policy: &ResolvedMiddleware,
    redactor: &Redactor,
) -> Result<Option<String>> {
    let Some(workflow) = workflow else {
        return Ok(None);
    };
    let mut context = serde_json::json!({ "workflow": workflow });
    let decision = privacy::apply(
        Payload::Json(&mut context),
        Boundary::Identity,
        policy,
        Some(redactor),
    );
    ensure!(
        matches!(decision.disposition, Disposition::Unchanged)
            && matches!(redactor.redact(workflow), Cow::Borrowed(_)),
        "the plan's workflow name is not safe to store in a recording"
    );
    Ok(Some(workflow.to_owned()))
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
    };
    let recorder = TapeRecorder::create(path, header, inner)
        .await
        .with_context(|| format!("creating recording `{}`", path.display()))?;
    Ok(Some(recorder))
}
