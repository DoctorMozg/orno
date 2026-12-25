//! Tape admission, preflight failure scrubbing, and recorder opening for managed runs.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Result, ensure};
use orno_core::error::TapeError;
use orno_core::events::{EventSink, Redactor};
use orno_core::execution::sdk_protocol::{PreStartRefusal, RefusalKind};
use orno_core::execution::{ReplayTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::privacy::{self, Boundary, Disposition, Payload};
use orno_core::pipeline::PipelineSpec;

use super::super::js_tape::{
    HeaderInputs, admit_workflow, check_tape_env, open_resume, start_recording, start_sdk_recording,
};
use super::super::shared::sdk_refusal;
use super::super::{RunFlags, sdk};
use super::{Runtime, SdkRuntime};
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

async fn admit_file_tape(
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

fn admit_sdk_tape(
    sdk: &mut SdkRuntime,
    plan: &PipelineSpec,
    env: &BTreeMap<String, String>,
    redactor: &Redactor,
) -> Result<AdmittedTape> {
    let resume = sdk.resume.take();
    if let Some(tape) = &resume {
        let host = sdk.host.expect("SDK resume requires host");
        check_sdk_playback(tape, host, plan.workflow.as_deref())?;
    }
    let has_record = sdk.record.is_some();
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

pub(super) async fn admit_managed_tape(
    runtime: &mut Runtime<'_>,
    plan: &PipelineSpec,
    env: &BTreeMap<String, String>,
    redactor: &Redactor,
    flags: &RunFlags,
) -> Result<AdmittedTape> {
    match runtime {
        Runtime::File { .. } => admit_file_tape(plan, redactor, flags).await,
        Runtime::Sdk(sdk) => admit_sdk_tape(sdk, plan, env, redactor),
    }
}

pub(super) struct SdkPreflightFailure {
    pub(super) raw_message: String,
    pub(super) setup_redactor: Redactor,
    pub(super) default_middleware: ResolvedMiddleware,
    pub(super) has_pii: bool,
    pub(super) record: Option<PathBuf>,
    pub(super) host: Option<TapeHost>,
    pub(super) workflow: Option<String>,
    pub(super) run_id: String,
    pub(super) clock_ms: f64,
    pub(super) env: BTreeMap<String, String>,
    pub(super) policy_digest: Option<String>,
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
    failure: SdkPreflightFailure,
    shutdown: &ShutdownRequest,
) -> anyhow::Error {
    let message = scrub_preflight_message(
        &failure.raw_message,
        &failure.setup_redactor,
        &failure.default_middleware,
        failure.has_pii,
    );
    if let Some(path) = failure.record {
        let header = TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: failure.host.expect("SDK recording requires host"),
            workflow: failure.workflow,
            script: None,
            run_id: failure.run_id,
            clock_ms: failure.clock_ms,
            env: failure.env,
            policy_digest: failure.policy_digest,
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

pub(super) struct ManagedRecorderInputs<'a> {
    pub(super) flags: &'a RunFlags,
    pub(super) run_id: &'a str,
    pub(super) clock_ms: f64,
    pub(super) env: &'a BTreeMap<String, String>,
    pub(super) policy_digest: Option<String>,
    pub(super) workflow: Option<String>,
    pub(super) sink: &'a Arc<dyn EventSink>,
    pub(super) sdk_sink: Option<&'a Arc<sdk::SdkEventSink>>,
}

pub(super) async fn open_managed_recorder(
    runtime: &Runtime<'_>,
    inputs: ManagedRecorderInputs<'_>,
) -> Result<Option<Arc<TapeRecorder>>> {
    match runtime {
        Runtime::File {
            path,
            entry_blake3,
            vm,
        } => {
            debug_assert_eq!(*entry_blake3, vm.entry_blake3());
            start_recording(
                inputs.flags,
                &HeaderInputs {
                    script: path,
                    entry_blake3,
                    run_id: inputs.run_id,
                    clock_ms: inputs.clock_ms,
                    env: inputs.env,
                    policy_digest: inputs.policy_digest,
                    workflow: inputs.workflow.as_deref(),
                },
                Arc::clone(inputs.sink),
            )
            .await
        },
        Runtime::Sdk(sdk) => match &sdk.record {
            Some(path) => {
                let header = TapeHeader {
                    format_version: TAPE_FORMAT_VERSION,
                    host: sdk.host.expect("SDK recording requires host"),
                    workflow: inputs.workflow,
                    script: None,
                    run_id: inputs.run_id.to_owned(),
                    clock_ms: inputs.clock_ms,
                    env: inputs.env.clone(),
                    policy_digest: inputs.policy_digest,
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
                inputs
                    .sdk_sink
                    .expect("SDK runtime has an event sink")
                    .attach_recorder(Arc::clone(&recorder));
                Ok(Some(recorder))
            },
            None => Ok(None),
        },
    }
}
