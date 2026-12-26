//! Pure tape admission, workflow/env privacy checks, preflight scrubbing, and `TapeError` mapping.

use std::borrow::Cow;
use std::collections::BTreeMap;

use crate::error::TapeError;
use crate::events::Redactor;
use crate::execution::script_run::{ReplayTape, TapeHeader, TapeHost};
use crate::execution::sdk_protocol::RefusalKind;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::pipeline::PipelineSpec;

const POLICY_MISMATCH: &str = "recording middleware policy does not match the pipeline";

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
pub fn check_tape_env(
    env: &BTreeMap<String, String>,
    policy: &ResolvedMiddleware,
    redactor: &Redactor,
) -> Result<(), String> {
    if env.is_empty() {
        return Ok(());
    }
    for (key, value) in env {
        if !is_safe_tape_text(key, policy, redactor) {
            return Err(
                "declared environment contains a variable name that is not safe to store in a recording"
                    .to_owned(),
            );
        }
        if !is_safe_tape_text(value, policy, redactor) {
            return Err(format!(
                "declared environment variable `{key}` is not safe to store in a recording"
            ));
        }
    }
    let mut context = serde_json::json!({ "env": env });
    let decision = privacy::apply(
        Payload::Json(&mut context),
        Boundary::Identity,
        policy,
        Some(redactor),
    );
    if !matches!(decision.disposition, Disposition::Unchanged) {
        return Err(
            "declared environment contains entries blocked by privacy or secret rules and is not safe to store in a recording"
                .to_owned(),
        );
    }
    Ok(())
}

/// The plan's workflow, if a recording may store it: neither privacy policy
/// nor secret redaction may change it.
pub fn admit_workflow(
    workflow: Option<&str>,
    policy: &ResolvedMiddleware,
    redactor: &Redactor,
) -> Result<Option<String>, String> {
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
    if !matches!(decision.disposition, Disposition::Unchanged)
        || !matches!(redactor.redact(workflow), Cow::Borrowed(_))
    {
        return Err("the plan's workflow name is not safe to store in a recording".to_owned());
    }
    Ok(Some(workflow.to_owned()))
}

/// Redact and privacy-screen a raw preflight failure message before emitting an SDK refusal.
pub fn scrub_preflight_message(
    raw_message: &str,
    setup_redactor: &Redactor,
    default_middleware: &ResolvedMiddleware,
    has_pii: bool,
) -> String {
    let fallback = || {
        let safe = setup_redactor.redact("preflight failed").into_owned();
        if safe.trim().is_empty() {
            "***".to_owned()
        } else {
            safe
        }
    };
    if has_pii && default_middleware.pii.is_none() {
        return fallback();
    }
    let mut text = setup_redactor.redact(raw_message).into_owned();
    if default_middleware.pii.is_some() {
        let decision = privacy::apply(
            Payload::Text(&mut text),
            Boundary::Content,
            default_middleware,
            Some(setup_redactor),
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return fallback();
        }
        text = setup_redactor.redact(&text).into_owned();
    }
    if text.trim().is_empty() {
        fallback()
    } else {
        text
    }
}

/// Map a stage-1 tape load error to the SDK wire refusal kind and message.
pub fn map_stage1_tape_error(error: &TapeError) -> (RefusalKind, String) {
    match error {
        TapeError::Io { .. } => (
            RefusalKind::TapeIo,
            "failed to read recording file".to_owned(),
        ),
        TapeError::CorruptBody { .. } => (
            RefusalKind::TapeFormat,
            "recording body is malformed".to_owned(),
        ),
        TapeError::DuplicateCall { .. } => (
            RefusalKind::TapeFormat,
            "recording contains a duplicate call entry".to_owned(),
        ),
        TapeError::Header { reason, .. } => (RefusalKind::TapeFormat, reason.clone()),
        TapeError::Timeline { fault, .. } => (RefusalKind::TapeFormat, fault.to_string()),
        TapeError::Identity { reason, .. } => (RefusalKind::TapeIdentity, (*reason).to_owned()),
    }
}

/// Verify that a tape may be played back by `host` and `workflow`, mapping errors to SDK refusals.
pub fn check_playback_identity(
    tape: &ReplayTape,
    host: TapeHost,
    workflow: Option<&str>,
) -> Result<(), (RefusalKind, String)> {
    tape.check_playback(host, workflow)
        .map_err(|err| match err {
            TapeError::Identity { reason, .. } => (RefusalKind::TapeIdentity, reason.to_owned()),
            other => (RefusalKind::TapeIdentity, other.to_string()),
        })
}

/// Verify that a tape's middleware policy digest matches `expected_digest`.
pub fn check_policy_digest(
    tape: &ReplayTape,
    expected_digest: Option<&str>,
) -> Result<(), &'static str> {
    if tape.header().policy_digest.as_deref() != expected_digest {
        return Err(POLICY_MISMATCH);
    }
    Ok(())
}

/// Verify SDK offline replay admission: playback identity, policy digest, env, and refusal header.
pub fn check_replay_admission(
    tape: &ReplayTape,
    host: TapeHost,
    plan: &PipelineSpec,
    env: &BTreeMap<String, String>,
) -> Result<(), (RefusalKind, String)> {
    check_playback_identity(tape, host, plan.workflow.as_deref())?;
    check_policy_digest(tape, TapeHeader::policy_digest(plan).as_deref())
        .map_err(|msg| (RefusalKind::TapeIdentity, msg.to_owned()))?;
    if env != &tape.header().env {
        return Err((
            RefusalKind::TapeIdentity,
            "recording environment does not match the start request".to_owned(),
        ));
    }
    if let Some(refusal) = tape.header().refused.as_ref() {
        return Err((refusal.kind, refusal.message.clone()));
    }
    Ok(())
}
