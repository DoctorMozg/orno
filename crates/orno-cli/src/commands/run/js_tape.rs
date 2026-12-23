//! `--record` / `--resume` for `.js` pipelines: opening the recording to
//! resume from and the one to write.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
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

fn is_safe_tape_text(text: &str, policy: &ResolvedMiddleware, redactor: &Redactor) -> bool {
    if !matches!(redactor.redact(text), Cow::Borrowed(_)) {
        return false;
    }
    let mut copy = text.to_owned();
    matches!(
        privacy::apply(
            Payload::Text(&mut copy),
            Boundary::Content,
            policy,
            Some(redactor),
        )
        .disposition,
        Disposition::Unchanged
    )
}

/// The tape must reproduce the exact inputs that selected the plan and
/// will select its run branch. Check the environment in its header shape.
pub(crate) fn check_tape_env(
    env: &BTreeMap<String, String>,
    policy: &ResolvedMiddleware,
    redactor: &Redactor,
) -> Result<()> {
    if env.is_empty() {
        return Ok(());
    }
    for (key, value) in env {
        ensure!(
            is_safe_tape_text(key, policy, redactor),
            "declared environment contains a variable name that is not safe to store in a recording",
        );
        ensure!(
            is_safe_tape_text(value, policy, redactor),
            "declared environment variable `{key}` is not safe to store in a recording",
        );
    }
    let mut context = serde_json::json!({ "env": env });
    let decision = privacy::apply(
        Payload::Json(&mut context),
        Boundary::Identity,
        policy,
        Some(redactor),
    );
    ensure!(
        matches!(decision.disposition, Disposition::Unchanged),
        "declared environment contains entries blocked by privacy or secret rules and is not safe to store in a recording",
    );
    Ok(())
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
        refused: None,
    };
    let recorder = TapeRecorder::create(path, header, inner)
        .await
        .with_context(|| format!("creating recording `{}`", path.display()))?;
    Ok(Some(recorder))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::paths_collide;

    #[test]
    fn paths_collide_handles_relative_bare_filename_and_file_symlink() {
        assert!(paths_collide(
            Path::new("out.ndjson"),
            Path::new("./out.ndjson")
        ));
        assert!(!paths_collide(
            Path::new("out.ndjson"),
            Path::new("other.ndjson")
        ));

        let dir = tempfile::tempdir().expect("tempdir");
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub).expect("create subdir");
        let direct = dir.path().join("tape.ndjson");
        let normalized = sub.join("../tape.ndjson");
        let distinct = dir.path().join("distinct.ndjson");
        assert!(paths_collide(&direct, &normalized));
        assert!(!paths_collide(&direct, &distinct));

        #[cfg(unix)]
        {
            let target = dir.path().join("record.ndjson");
            std::fs::write(&target, b"{}\n").expect("create target file");
            let link = dir.path().join("resume-link.ndjson");
            std::os::unix::fs::symlink(&target, &link).expect("create file symlink");
            assert!(paths_collide(&target, &link));
            assert!(paths_collide(&link, &target));
            assert!(!paths_collide(&link, &distinct));
        }
    }
}
