//! Tape admission, preflight failure scrubbing, and recorder opening for managed runs.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Result, ensure};
use orno_core::error::TapeError;
use orno_core::events::{EventSink, Redactor};
use orno_core::execution::sdk_protocol::{PreStartRefusal, RefusalKind};
use orno_core::execution::{ReplayTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::privacy::{self, Boundary, Disposition, Payload};
use orno_core::pipeline::PipelineSpec;
use orno_core::script::ScriptVm;

use super::super::js_tape::{
    HeaderInputs, admit_workflow, check_tape_env, open_resume, start_recording, start_sdk_recording,
};
use super::super::shared::sdk_refusal;
use super::super::{RunFlags, sdk};
use crate::commands::ShutdownRequest;

pub(super) fn check_sdk_playback(
    tape: &ReplayTape,
    host: TapeHost,
    workflow: Option<&str>,
) -> Result<()> {
    tape.check_playback(host, workflow)
        .map_err(|err| match err {
            TapeError::Identity { reason, .. } => sdk_refusal(RefusalKind::TapeIdentity, reason),
            other => sdk_refusal(RefusalKind::TapeIdentity, format!("{other:#}")),
        })
}

pub(super) struct AdmittedTape {
    pub(super) resume: Option<ReplayTape>,
    pub(super) policy_digest: Option<String>,
    pub(super) workflow: Option<String>,
}

pub(super) async fn admit_file_tape(
    plan: &PipelineSpec,
    redactor: &Redactor,
    flags: &RunFlags,
) -> Result<AdmittedTape> {
    let resume = open_resume(flags).await?;
    if let Some(tape) = &resume {
        tape.check_playback(TapeHost::Cli, plan.workflow.as_deref())?;
    }
    let policy_digest = if flags.record.is_some() || resume.is_some() {
        TapeHeader::policy_digest(plan)
    } else {
        None
    };
    if let Some(tape) = &resume {
        ensure!(
            tape.header().policy_digest == policy_digest,
            "recording middleware policy does not match the pipeline"
        );
    }
    let workflow = if flags.record.is_some() {
        admit_workflow(
            plan.workflow.as_deref(),
            &plan.default_middleware(),
            redactor,
        )?
    } else {
        None
    };
    Ok(AdmittedTape {
        resume,
        policy_digest,
        workflow,
    })
}

pub(super) struct SdkTapeRequest {
    pub(super) resume: Option<ReplayTape>,
    pub(super) host: Option<TapeHost>,
    pub(super) has_record: bool,
}

pub(super) fn admit_sdk_tape(
    req: SdkTapeRequest,
    plan: &PipelineSpec,
    env: &BTreeMap<String, String>,
    redactor: &Redactor,
) -> Result<AdmittedTape> {
    let SdkTapeRequest {
        resume,
        host,
        has_record,
    } = req;
    if let Some(tape) = &resume {
        let host = host.expect("SDK resume requires host");
        check_sdk_playback(tape, host, plan.workflow.as_deref())?;
    }
    let policy_digest = if has_record || resume.is_some() {
        TapeHeader::policy_digest(plan)
    } else {
        None
    };
    if let Some(tape) = &resume
        && tape.header().policy_digest != policy_digest
    {
        return Err(sdk_refusal(
            RefusalKind::TapeIdentity,
            "recording middleware policy does not match the pipeline",
        ));
    }
    if has_record || resume.is_some() {
        check_tape_env(env, &plan.default_middleware(), redactor)
            .map_err(|err| sdk_refusal(RefusalKind::TapePrivacy, format!("{err:#}")))?;
    }
    let workflow = if has_record {
        admit_workflow(
            plan.workflow.as_deref(),
            &plan.default_middleware(),
            redactor,
        )
        .map_err(|err| sdk_refusal(RefusalKind::TapePrivacy, format!("{err:#}")))?
    } else {
        None
    };
    Ok(AdmittedTape {
        resume,
        policy_digest,
        workflow,
    })
}

pub(super) struct PreflightMeta<'a> {
    pub(super) redactor: &'a Redactor,
    pub(super) default_middleware: ResolvedMiddleware,
    pub(super) has_pii: bool,
    pub(super) workflow: Option<String>,
    pub(super) run_id: String,
    pub(super) clock_ms: f64,
    pub(super) env: BTreeMap<String, String>,
    pub(super) policy_digest: Option<String>,
}

pub(super) struct SdkPreflightFailure<'a> {
    pub(super) raw_message: String,
    pub(super) setup_redactor: Redactor,
    pub(super) record: Option<PathBuf>,
    pub(super) host: Option<TapeHost>,
    pub(super) meta: PreflightMeta<'a>,
}

fn scrub_preflight_message(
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

pub(super) async fn handle_sdk_preflight_failure(
    failure: SdkPreflightFailure<'_>,
    shutdown: &ShutdownRequest,
) -> anyhow::Error {
    let message = scrub_preflight_message(
        &failure.raw_message,
        &failure.setup_redactor,
        &failure.meta.default_middleware,
        failure.meta.has_pii,
    );
    if let Some(path) = failure.record {
        let header = TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: failure.host.expect("SDK recording requires host"),
            workflow: failure.meta.workflow,
            script: None,
            run_id: failure.meta.run_id,
            clock_ms: failure.meta.clock_ms,
            env: failure.meta.env,
            policy_digest: failure.meta.policy_digest,
            refused: Some(PreStartRefusal {
                kind: RefusalKind::PreflightFailed,
                message: message.clone(),
            }),
        };
        let write_res = tokio::select! {
            biased;
            () = shutdown.signal.cancelled() => return shutdown.interrupted().into(),
            res = TapeRecorder::write_refused_header(&path, header) => res,
        };
        if let Err(err) = write_res {
            tracing::debug!(
                target: "orno::commands::run::js",
                error = %err,
                "failed to write refused recording header"
            );
            return sdk_refusal(RefusalKind::TapeIo, "failed to create recording file");
        }
    }
    sdk_refusal(RefusalKind::PreflightFailed, message)
}

pub(super) struct RecorderRequest<'a> {
    pub(super) flags: &'a RunFlags,
    pub(super) run_id: &'a str,
    pub(super) clock_ms: f64,
    pub(super) env: &'a BTreeMap<String, String>,
    pub(super) policy_digest: Option<String>,
    pub(super) workflow: Option<String>,
}

pub(super) async fn open_file_recorder(
    path: &Path,
    entry_blake3: &str,
    vm: &ScriptVm,
    sink: &Arc<dyn EventSink>,
    req: RecorderRequest<'_>,
) -> Result<Option<Arc<TapeRecorder>>> {
    debug_assert_eq!(entry_blake3, vm.entry_blake3());
    start_recording(
        req.flags,
        &HeaderInputs {
            script: path,
            entry_blake3,
            run_id: req.run_id,
            clock_ms: req.clock_ms,
            env: req.env,
            policy_digest: req.policy_digest,
            workflow: req.workflow.as_deref(),
        },
        Arc::clone(sink),
    )
    .await
}

pub(super) async fn open_sdk_recorder(
    record: Option<&Path>,
    host: Option<TapeHost>,
    sdk_sink: &Arc<sdk::SdkEventSink>,
    req: RecorderRequest<'_>,
) -> Result<Option<Arc<TapeRecorder>>> {
    let Some(path) = record else {
        return Ok(None);
    };
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: host.expect("SDK recording requires host"),
        workflow: req.workflow,
        script: None,
        run_id: req.run_id.to_owned(),
        clock_ms: req.clock_ms,
        env: req.env.clone(),
        policy_digest: req.policy_digest,
        refused: None,
    };
    let recorder = start_sdk_recording(path, header).await.map_err(|err| {
        tracing::debug!(
            target: "orno::commands::run::js",
            error = %format_args!("{err:#}"),
            "failed to create SDK recording"
        );
        sdk_refusal(RefusalKind::TapeIo, "failed to create recording file")
    })?;
    sdk_sink.attach_recorder(Arc::clone(&recorder));
    Ok(Some(recorder))
}
