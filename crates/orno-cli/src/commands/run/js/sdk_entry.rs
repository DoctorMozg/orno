//! Stage-1 validation, handshake, and live/replay session entry for `orno sdk-run`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use orno_core::agent::loop_agent::LoopHooks;
use orno_core::error::TapeError;
use orno_core::events::Redactor;
use orno_core::execution::sdk_protocol::{EngineFrame, RefusalKind, StartRequest};
use orno_core::execution::{OnMiss, ReplayTape, TapeHost, new_run_id};
use orno_core::pipeline::ValidationOptions;
use orno_core::tool::CallbackHub;

use super::super::js_tape::paths_collide;
use super::super::sdk_hooks::SdkHooks;
use super::super::sdk_out::{DrainGuard, SdkOut};
use super::super::{SdkRunArgs, sdk, secrets};
use super::managed::run_managed;
use super::sdk_replay::{prepare_sdk_replay, run_sdk_replay, validate_sdk_plan};
use super::{Prepared, Runtime, SdkRefusal, SdkRuntime, sdk_refusal};
use crate::commands::{ShutdownRequest, ShutdownSignals};

pub async fn run_sdk(args: SdkRunArgs) -> Result<()> {
    let out = SdkOut::stdout().context("starting the SDK stdout writer")?;
    let signals = ShutdownSignals::install();
    let shutdown = ShutdownRequest::new();
    let drain = DrainGuard::new(out.clone());
    let hook_out = out.clone();
    let shutdown_ref = &shutdown;
    signals
        .drive_with_hook(
            shutdown_ref,
            move || hook_out.trigger_shutdown(),
            async move {
                let result = run_sdk_session(args, out.clone(), shutdown_ref).await;
                let result = emit_sdk_refusal(&out, result).await;
                drain.finish_with_shutdown(result, shutdown_ref).await
            },
        )
        .await
}

async fn emit_sdk_refusal(out: &SdkOut, result: Result<()>) -> Result<()> {
    if let Err(error) = &result
        && let Some(refusal) = error.downcast_ref::<SdkRefusal>()
        && !out.is_broken()
    {
        let message = if refusal.message.trim().is_empty() {
            "***"
        } else {
            refusal.message.as_str()
        };
        let frame = EngineFrame::Refused {
            kind: refusal.kind,
            message,
        };
        if let Ok(receipt) = sdk::send(out, &frame) {
            drop(out.wait_for_terminal_flush(receipt).await);
        }
    }
    result
}

struct SdkStage1 {
    host: Option<TapeHost>,
    mode: SdkTapeMode,
}

enum SdkTapeMode {
    Live,
    Record {
        path: PathBuf,
    },
    Replay {
        tape: ReplayTape,
    },
    Resume {
        tape: ReplayTape,
        record: Option<PathBuf>,
    },
}

impl SdkTapeMode {
    fn ready_identity(&self) -> (String, Option<&BTreeMap<String, String>>) {
        match self {
            Self::Replay { tape } => (tape.header().run_id.clone(), Some(&tape.header().env)),
            Self::Resume { tape, .. } => (tape.header().run_id.clone(), None),
            Self::Live | Self::Record { .. } => (new_run_id(), None),
        }
    }
}

fn validate_stage1_flags(args: &SdkRunArgs) -> Result<Option<TapeHost>> {
    if args.replay.is_some() && args.resume.is_some() {
        return Err(sdk_refusal(
            RefusalKind::InvalidOptions,
            "--replay cannot be combined with --resume",
        ));
    }
    if args.replay.is_some() && args.record.is_some() {
        return Err(sdk_refusal(
            RefusalKind::InvalidOptions,
            "--replay cannot be combined with --record",
        ));
    }
    let host = match args.host.as_deref() {
        None => None,
        Some("python") => Some(TapeHost::Python),
        Some("node") => Some(TapeHost::Node),
        Some(_) => {
            return Err(sdk_refusal(
                RefusalKind::InvalidOptions,
                "invalid SDK host; expected `python` or `node`",
            ));
        },
    };
    let has_tape_flag = args.record.is_some() || args.replay.is_some() || args.resume.is_some();
    if has_tape_flag && host.is_none() {
        return Err(sdk_refusal(
            RefusalKind::InvalidOptions,
            "SDK tape options require `--host python` or `--host node`",
        ));
    }
    if let (Some(record), Some(resume)) = (&args.record, &args.resume)
        && paths_collide(record, resume)
    {
        return Err(sdk_refusal(
            RefusalKind::InvalidOptions,
            "record and resume paths must be different files",
        ));
    }
    if let Some(record) = &args.record
        && std::fs::symlink_metadata(record).is_ok()
    {
        return Err(sdk_refusal(
            RefusalKind::TapeIo,
            format!("recording `{}` already exists", record.display()),
        ));
    }
    Ok(host)
}

async fn load_sdk_tape(
    path: &Path,
    on_miss: OnMiss,
    shutdown: &ShutdownRequest,
) -> Result<ReplayTape> {
    tokio::select! {
        biased;
        () = shutdown.signal.cancelled() => Err(shutdown.interrupted().into()),
        res = ReplayTape::load_async(path, on_miss) => res.map_err(map_stage1_tape_error),
    }
}

async fn prepare_sdk_stage1(args: SdkRunArgs, shutdown: &ShutdownRequest) -> Result<SdkStage1> {
    let host = validate_stage1_flags(&args)?;
    let mode = match (args.replay, args.resume, args.record) {
        (Some(path), None, None) => {
            let tape = load_sdk_tape(&path, OnMiss::Fail, shutdown).await?;
            SdkTapeMode::Replay { tape }
        },
        (None, Some(path), record) => {
            let tape = load_sdk_tape(&path, OnMiss::GoLive, shutdown).await?;
            SdkTapeMode::Resume { tape, record }
        },
        (None, None, Some(path)) => SdkTapeMode::Record { path },
        (None, None, None) => SdkTapeMode::Live,
        _ => unreachable!("checked conflicting tape flags above"),
    };
    Ok(SdkStage1 { host, mode })
}

fn map_stage1_tape_error(error: TapeError) -> anyhow::Error {
    match error {
        TapeError::Io { .. } => sdk_refusal(RefusalKind::TapeIo, "failed to read recording file"),
        TapeError::CorruptBody { .. } => {
            sdk_refusal(RefusalKind::TapeFormat, "recording body is malformed")
        },
        TapeError::DuplicateCall { .. } => sdk_refusal(
            RefusalKind::TapeFormat,
            "recording contains a duplicate call entry",
        ),
        TapeError::Header { reason, .. } => sdk_refusal(RefusalKind::TapeFormat, reason),
        TapeError::Timeline { fault, .. } => {
            sdk_refusal(RefusalKind::TapeFormat, fault.to_string())
        },
        TapeError::Identity { reason, .. } => sdk_refusal(RefusalKind::TapeIdentity, reason),
        _ => sdk_refusal(RefusalKind::TapeFormat, "recording cannot be loaded"),
    }
}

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

async fn open_sdk_session(
    inputs: sdk::SessionOpen<'_>,
    shutdown: &ShutdownRequest,
) -> Result<(sdk::Session, StartRequest)> {
    match sdk::Session::open_with(inputs).await {
        Ok(opened) => Ok(opened),
        Err(sdk::SessionOpenError::Interrupted) => Err(shutdown.interrupted().into()),
        Err(sdk::SessionOpenError::Disconnected) => bail!("expected an SDK run plan"),
        Err(sdk::SessionOpenError::BrokenOutput(err)) => Err(err),
        Err(sdk::SessionOpenError::InvalidStart(err)) => {
            Err(sdk_refusal(RefusalKind::InvalidOptions, format!("{err:#}")))
        },
    }
}

async fn run_sdk_session(args: SdkRunArgs, out: SdkOut, shutdown: &ShutdownRequest) -> Result<()> {
    let stage1 = prepare_sdk_stage1(args, shutdown).await?;
    let (callbacks, callback_calls) = CallbackHub::new();
    let (run_id, ready_env) = stage1.mode.ready_identity();
    let (session, request) = open_sdk_session(
        sdk::SessionOpen {
            out,
            callbacks: Arc::clone(&callbacks),
            callback_calls,
            cancel: &shutdown.signal,
            run_id,
            ready_env,
        },
        shutdown,
    )
    .await?;
    if !request
        .secrets
        .keys()
        .all(|name| !request.env.contains_key(name))
    {
        return Err(sdk_refusal(
            RefusalKind::InvalidOptions,
            "SDK pipeline secrets cannot also appear in env",
        ));
    }
    if let SdkTapeMode::Replay { tape } = stage1.mode {
        let host = stage1.host.expect("SDK replay requires host");
        let replay = prepare_sdk_replay(session, request, tape, host)?;
        let redactor = Arc::clone(&replay.redactor);
        return Box::pin(run_sdk_replay(replay, shutdown))
            .await
            .map_err(|err| secrets::redacted_error(&redactor, err));
    }
    run_sdk_live(session, request, callbacks, stage1, shutdown).await
}

async fn run_sdk_live(
    mut session: sdk::Session,
    request: StartRequest,
    callbacks: Arc<CallbackHub>,
    stage1: SdkStage1,
    shutdown: &ShutdownRequest,
) -> Result<()> {
    let declared: Vec<String> = request.secrets.keys().cloned().collect();
    let preliminary = secrets::preliminary_redactor(&request.plan, &request.secrets, &declared);
    let flags = sdk::run_flags(&request).map_err(|err| {
        secrets::redacted_error(
            &preliminary,
            sdk_refusal(RefusalKind::InvalidOptions, format!("{err:#}")),
        )
    })?;
    // The SDK sends values, so the worker never reads secrets from its environment.
    let secrets = request.secrets;
    let options = ValidationOptions::default()
        .with_git_only_workspaces()
        .with_masked_schema_errors();
    let plan = validate_sdk_plan(request.plan, &declared, &preliminary, &options)?;
    let redactor = Arc::new(Redactor::for_pipeline(&plan, &secrets, secrets::host_env));
    session.set_structured_replies(&plan, flags.max_output_bytes);
    session.hooks = (!request.hooks.is_empty())
        .then(|| Arc::new(SdkHooks::new(request.hooks, session.out.clone())));
    let hooks = session.hooks.clone().map(|hub| hub as Arc<dyn LoopHooks>);
    let prepared = Prepared {
        plan,
        env: request.env,
        secrets,
        redactor: Arc::clone(&redactor),
        callbacks: Some(callbacks),
        hooks,
    };
    let (record, resume) = match stage1.mode {
        SdkTapeMode::Live => (None, None),
        SdkTapeMode::Record { path } => (Some(path), None),
        SdkTapeMode::Resume { tape, record } => (record, Some(tape)),
        SdkTapeMode::Replay { .. } => unreachable!("handled above"),
    };
    let combined = preliminary.combined_with(&redactor);
    let sdk_runtime = SdkRuntime {
        session,
        host: stage1.host,
        record,
        resume,
        preliminary,
    };
    Box::pin(run_managed(
        shutdown,
        Runtime::Sdk(Box::new(sdk_runtime)),
        prepared,
        flags,
    ))
    .await
    .map_err(|err| secrets::redacted_error(&combined, err))
}
