//! `orno run <pipeline.js>`: load the script, wire the agent and shell
//! executors, and hand `run()` to the `ScriptRunner`.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};

use orno_core::agent::loop_agent::LoopHooks;
use orno_core::error::{ScriptError, TapeError};
use orno_core::events::{EventSink, Redactor, StreamingSink};
use orno_core::execution::sdk_protocol::{EngineFrame, PreStartRefusal, RefusalKind, StartRequest};
use orno_core::execution::{
    ManagedHooks, OnMiss, ReplayHooks, ReplayTape, RunBindings, RunBuilder, RunCompletion,
    RunPreparationError, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, ScriptTape,
    TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder, masked_secrets, new_run_id,
};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::privacy::{self, Boundary, Disposition, Payload};
use orno_core::node::NodeRegistry;
use orno_core::pipeline::{PipelineSpec, ValidationOptions};
use orno_core::script::{ScriptRun, ScriptVm};
use orno_core::tool::CallbackHub;
use serde_json::Value;

use super::js_tape::{
    HeaderInputs, admit_workflow, check_tape_env, open_resume, paths_collide, start_recording,
    start_sdk_recording,
};
use super::mcp::{
    FileOutput, check_startup_output, report_startup_failure, report_startup_interrupt,
};
use super::sdk;
use super::sdk_hooks::SdkHooks;
use super::sdk_out::{DrainGuard, SdkOut};
use super::transport::try_test_transport;
use super::{RunFlags, SdkRunArgs, runner_config, secrets};
use crate::commands::{
    Interrupted, ShutdownRequest, ShutdownSignals, emit_interrupted, progress::with_progress,
    script::load_script_deferred,
};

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

fn check_sdk_playback(tape: &ReplayTape, host: TapeHost, workflow: Option<&str>) -> Result<()> {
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

struct PreparedSdkReplay {
    session: sdk::Session,
    tape: ReplayTape,
    plan: PipelineSpec,
    spec: PipelineSpec,
    plan_value: Value,
    redactor: Arc<Redactor>,
    flags: RunFlags,
}

fn check_replay_admission(
    tape: &ReplayTape,
    host: TapeHost,
    plan: &PipelineSpec,
    env: &BTreeMap<String, String>,
) -> Result<()> {
    check_sdk_playback(tape, host, plan.workflow.as_deref())?;
    if tape.header().policy_digest != TapeHeader::policy_digest(plan) {
        return Err(sdk_refusal(
            RefusalKind::TapeIdentity,
            "recording middleware policy does not match the pipeline",
        ));
    }
    if env != &tape.header().env {
        return Err(sdk_refusal(
            RefusalKind::TapeIdentity,
            "recording environment does not match the start request",
        ));
    }
    if let Some(refusal) = tape.header().refused.as_ref() {
        return Err(sdk_refusal(refusal.kind, refusal.message.clone()));
    }
    Ok(())
}

fn validate_sdk_plan(
    plan_json: Value,
    declared: &[String],
    preliminary: &Redactor,
    options: &ValidationOptions,
) -> Result<PipelineSpec> {
    PipelineSpec::from_plan_value_with(plan_json, declared, options)
        .context("validating the SDK pipeline plan")
        .map_err(|err| {
            secrets::redacted_error(
                preliminary,
                sdk_refusal(RefusalKind::PlanInvalid, format!("{err:#}")),
            )
        })
}

fn prepare_sdk_replay(
    session: sdk::Session,
    request: StartRequest,
    tape: ReplayTape,
    host: TapeHost,
) -> Result<PreparedSdkReplay> {
    let provided_secrets: Vec<String> = request.secrets.keys().cloned().collect();
    let preliminary =
        secrets::preliminary_redactor(&request.plan, &request.secrets, &provided_secrets);
    let flags = sdk::run_flags(&request).map_err(|err| {
        secrets::redacted_error(
            &preliminary,
            sdk_refusal(RefusalKind::InvalidOptions, format!("{err:#}")),
        )
    })?;
    let options = ValidationOptions::default()
        .with_git_only_workspaces()
        .with_masked_schema_errors()
        .with_allow_undeclared_secrets();
    let plan = validate_sdk_plan(request.plan, &provided_secrets, &preliminary, &options)?;
    let mut declared_set = plan.referenced_secret_names();
    declared_set.extend(request.secrets.keys().cloned());
    let declared: Vec<String> = declared_set.into_iter().collect();
    check_replay_admission(&tape, host, &plan, &request.env)?;
    let plan_value = plan
        .to_plan_value()
        .context("serializing the SDK plan for request hashes")
        .map_err(|err| {
            secrets::redacted_error(
                &preliminary,
                sdk_refusal(RefusalKind::PlanInvalid, format!("{err:#}")),
            )
        })?;
    // Build from unresolved `plan` + `&request.secrets` (never `&masked`) so `"***"` stays intact.
    let redactor = Arc::new(preliminary.combined_with(&Redactor::for_pipeline(
        &plan,
        &request.secrets,
        secrets::host_env,
    )));
    let masked = masked_secrets(&declared);
    let spec = plan
        .resolve_secrets(&masked)
        .context("resolving masked secrets for SDK replay")
        .map_err(|err| {
            secrets::redacted_error(
                &redactor,
                sdk_refusal(RefusalKind::PlanInvalid, format!("{err:#}")),
            )
        })?;
    Ok(PreparedSdkReplay {
        session,
        tape,
        plan,
        spec,
        plan_value,
        redactor,
        flags,
    })
}

async fn finish_sdk_outcome(
    out: &SdkOut,
    sdk_sink: &sdk::SdkEventSink,
    mut outcome: ScriptRunOutcome,
) -> Result<()> {
    outcome.failed_nodes = sdk_sink.failed_nodes();
    let result = check_run_outcome(&outcome);
    if out.is_broken() {
        return result;
    }
    let finished = sdk::send_finished(out, &outcome).await;
    result.and(finished)
}

async fn run_sdk_replay(prepared: PreparedSdkReplay, shutdown: &ShutdownRequest) -> Result<()> {
    let PreparedSdkReplay {
        mut session,
        tape,
        plan,
        spec,
        plan_value,
        redactor,
        flags,
    } = prepared;
    session.set_structured_replies(&plan, flags.max_output_bytes);
    session.set_offline_replay();
    session.hooks = None;
    let started_at = tokio::time::Instant::now();
    let out = session.out.clone();
    out.set_deadline(started_at + Duration::from_secs(spec.budget.timeout_secs));
    let tape_had_startup_failure = tape.startup_failure().is_some();
    let header = tape.header().clone();
    let sdk_sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let runner = ScriptRunner::new(
        sdk_sink.clone(),
        Arc::new(NodeRegistry::new()),
        Arc::clone(&redactor),
        runner_config(&flags),
    );
    let inputs = ScriptRunInputs {
        run_id: header.run_id,
        spec: Arc::new(spec),
        env: header.env,
        clock_ms: header.clock_ms,
        plan_value,
        tape: ScriptTape {
            recorder: None,
            replay: Some(tape),
        },
        started_at,
    };
    let (outcome, cancelled) = drive_sdk_replay(
        runner,
        inputs,
        SdkReplayBridge {
            session,
            sdk_sink: Arc::clone(&sdk_sink),
            redactor: Arc::clone(&redactor),
        },
        shutdown,
    )
    .await;
    if cancelled {
        return Err(shutdown
            .signal()
            .expect("replay cancel implies shutdown")
            .into());
    }
    if tape_had_startup_failure {
        return check_run_outcome(&outcome);
    }
    finish_sdk_outcome(&out, &sdk_sink, outcome).await
}

struct SdkReplayBridge {
    session: sdk::Session,
    sdk_sink: Arc<sdk::SdkEventSink>,
    redactor: Arc<Redactor>,
}

#[derive(Default)]
struct ManagedBridgePair {
    script: Option<ScriptRun>,
    bridge: Option<sdk::BridgeHandle>,
}

/// Shared handoff slots bridging `before_run_started` -> `start` -> `before_terminal`.
#[derive(Clone, Default)]
struct ManagedBridgeSlots(Arc<std::sync::Mutex<ManagedBridgePair>>);

impl ManagedBridgeSlots {
    fn start(
        &self,
        session: sdk::Session,
        redactor: Arc<Redactor>,
        sdk_sink: Arc<sdk::SdkEventSink>,
    ) -> std::result::Result<(), ScriptError> {
        let (script, bridge) = session
            .start_managed(redactor, sdk_sink)
            .map_err(|err| ScriptError::Engine(err.to_string()))?;
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.script = Some(script);
        guard.bridge = Some(bridge);
        Ok(())
    }

    fn take_script(&self) -> std::result::Result<ScriptRun, ScriptError> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .script
            .take()
            .ok_or_else(|| ScriptError::Engine("SDK script was not started".to_owned()))
    }

    async fn drain(&self) {
        let bridge = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bridge
            .take();
        if let Some(bridge) = bridge {
            bridge.drain().await;
        }
    }
}

async fn drive_sdk_replay(
    runner: ScriptRunner,
    inputs: ScriptRunInputs,
    bridge_ctx: SdkReplayBridge,
    shutdown: &ShutdownRequest,
) -> (ScriptRunOutcome, bool) {
    let SdkReplayBridge {
        session,
        sdk_sink,
        redactor,
    } = bridge_ctx;
    let slots = ManagedBridgeSlots::default();
    let (in_slots, start_slots, drain_slots) = (slots.clone(), slots.clone(), slots);
    let hooks = ReplayHooks {
        before_run_started: move || in_slots.start(session, redactor, sdk_sink),
        start: move |_| start_slots.take_script(),
        before_terminal: move || async move { drain_slots.drain().await },
    };
    runner
        .run_replay_with(inputs, &shutdown.signal, hooks)
        .await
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
        ManagedRuntime::Sdk(Box::new(sdk_runtime)),
        prepared,
        flags,
    ))
    .await
    .map_err(|err| secrets::redacted_error(&combined, err))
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

enum Runtime<'a> {
    File {
        path: &'a Path,
        vm: &'a ScriptVm,
        entry_blake3: &'a str,
    },
    #[cfg(test)]
    Sdk(sdk::Session),
}

struct SdkRuntime {
    session: sdk::Session,
    host: Option<TapeHost>,
    record: Option<PathBuf>,
    resume: Option<ReplayTape>,
    preliminary: Redactor,
}

enum ManagedRuntime<'a> {
    File {
        path: &'a Path,
        vm: &'a ScriptVm,
        entry_blake3: &'a str,
    },
    Sdk(Box<SdkRuntime>),
}

async fn run_prepared(
    signals: ShutdownSignals,
    runtime: Runtime<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let shutdown = ShutdownRequest::new();
    let (sdk_out, managed): (Option<SdkOut>, _) = match runtime {
        Runtime::File {
            path,
            vm,
            entry_blake3,
        } => (
            None,
            ManagedRuntime::File {
                path,
                vm,
                entry_blake3,
            },
        ),
        #[cfg(test)]
        Runtime::Sdk(session) => (
            Some(session.out.clone()),
            ManagedRuntime::Sdk(Box::new(SdkRuntime {
                session,
                host: None,
                record: None,
                resume: None,
                preliminary: Redactor::default(),
            })),
        ),
    };
    signals
        .drive_with_hook(
            &shutdown,
            move || {
                if let Some(out) = sdk_out {
                    out.trigger_shutdown();
                }
            },
            Box::pin(run_managed(&shutdown, managed, prepared, flags)),
        )
        .await
}

struct AdmittedTape {
    resume: Option<ReplayTape>,
    policy_digest: Option<String>,
    workflow: Option<String>,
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

async fn admit_managed_tape(
    runtime: &mut ManagedRuntime<'_>,
    plan: &PipelineSpec,
    env: &BTreeMap<String, String>,
    redactor: &Redactor,
    flags: &RunFlags,
) -> Result<AdmittedTape> {
    match runtime {
        ManagedRuntime::File { .. } => admit_file_tape(plan, redactor, flags).await,
        ManagedRuntime::Sdk(sdk) => admit_sdk_tape(sdk, plan, env, redactor),
    }
}

struct SdkPreflightFailure {
    raw_message: String,
    setup_redactor: Redactor,
    default_middleware: ResolvedMiddleware,
    has_pii: bool,
    record: Option<PathBuf>,
    host: Option<TapeHost>,
    workflow: Option<String>,
    run_id: String,
    clock_ms: f64,
    env: BTreeMap<String, String>,
    policy_digest: Option<String>,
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

async fn handle_sdk_preflight_failure(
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
            tracing::debug!(error = %err, "failed to write refused recording header");
            return sdk_refusal(RefusalKind::TapeIo, "failed to create recording file");
        }
    }
    sdk_refusal(RefusalKind::PreflightFailed, message)
}

struct ManagedRecorderInputs<'a> {
    flags: &'a RunFlags,
    run_id: &'a str,
    clock_ms: f64,
    env: &'a BTreeMap<String, String>,
    policy_digest: Option<String>,
    workflow: Option<String>,
    sink: &'a Arc<dyn EventSink>,
    sdk_sink: Option<&'a Arc<sdk::SdkEventSink>>,
}

async fn open_managed_recorder(
    runtime: &ManagedRuntime<'_>,
    inputs: ManagedRecorderInputs<'_>,
) -> Result<Option<Arc<TapeRecorder>>> {
    match runtime {
        ManagedRuntime::File {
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
        ManagedRuntime::Sdk(sdk) => match &sdk.record {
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

#[expect(
    clippy::too_many_lines,
    reason = "CLI session, recording and stdout handoffs"
)]
async fn run_managed(
    shutdown: &ShutdownRequest,
    mut runtime: ManagedRuntime<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let Prepared {
        plan,
        env,
        secrets,
        redactor,
        callbacks,
        hooks,
    } = prepared;
    let AdmittedTape {
        resume,
        policy_digest,
        workflow,
    } = tokio::select! {
        biased;
        () = shutdown.signal.cancelled() => return Err(shutdown.interrupted().into()),
        res = admit_managed_tape(&mut runtime, &plan, &env, &redactor, &flags) => res?,
    };
    let (run_id, clock_ms) = match (&runtime, &resume) {
        (_, Some(tape)) => (tape.header().run_id.clone(), tape.header().clock_ms),
        (ManagedRuntime::Sdk(sdk), None) => (sdk.session.run_id.clone(), clock_now_ms()),
        (ManagedRuntime::File { .. }, None) => (new_run_id(), clock_now_ms()),
    };
    let (file_out, sdk_out) = match &runtime {
        ManagedRuntime::File { .. } => (
            Some(Arc::new(
                FileOutput::stdout(shutdown.signal.clone())
                    .context("starting the file stdout writer")?,
            )),
            None,
        ),
        ManagedRuntime::Sdk(sdk) => (None, Some(sdk.session.out.clone())),
    };
    let sdk_sink = sdk_out
        .clone()
        .map(|out| sdk::SdkEventSink::new(out, Some(redactor.clone())));
    let sink: Arc<dyn EventSink> = match &file_out {
        Some(out) => out.clone(),
        None => sdk_sink.clone().expect("SDK runtime has an event sink"),
    };
    let sink = with_progress(sink, flags.progress);
    let default_middleware = plan.default_middleware();
    let has_pii = plan.has_any_pii();
    let timeout_secs = plan.budget.timeout_secs;
    let mut builder = RunBuilder::new(plan, sink.clone(), Arc::clone(&redactor))
        .with_config(runner_config(&flags))
        .with_callbacks(callbacks.clone())
        .with_hooks(hooks);
    if let Some(transport) = try_test_transport()? {
        builder = builder.with_transport(transport);
    }
    let preparation = match builder.preflight(&secrets) {
        Ok(prep) => prep,
        Err(RunPreparationError::Setup { message })
            if matches!(runtime, ManagedRuntime::Sdk(_)) =>
        {
            let ManagedRuntime::Sdk(sdk) = runtime else {
                unreachable!()
            };
            return Err(handle_sdk_preflight_failure(
                SdkPreflightFailure {
                    raw_message: message,
                    setup_redactor: sdk.preliminary.combined_with(&redactor),
                    default_middleware,
                    has_pii,
                    record: sdk.record,
                    host: sdk.host,
                    workflow,
                    run_id,
                    clock_ms,
                    env,
                    policy_digest,
                },
                shutdown,
            )
            .await);
        },
        Err(err) => return Err(err.into()),
    };
    let recorder = tokio::select! {
        biased;
        () = shutdown.signal.cancelled() => return Err(shutdown.interrupted().into()),
        res = open_managed_recorder(
            &runtime,
            ManagedRecorderInputs {
                flags: &flags,
                run_id: &run_id,
                clock_ms,
                env: &env,
                policy_digest,
                workflow,
                sink: &sink,
                sdk_sink: sdk_sink.as_ref(),
            },
        ) => res?,
    };

    if has_pii {
        crate::suppress_mcp_dependency_tracing();
    }
    let started_at = tokio::time::Instant::now();
    if let Some(out) = &sdk_out {
        out.set_deadline(started_at + Duration::from_secs(timeout_secs));
    }
    let abort = Cell::new(None);
    let cancelled = async {
        let disconnected = async {
            match &mut runtime {
                ManagedRuntime::Sdk(sdk) => {
                    let _ = (&mut sdk.session.disconnected).await;
                },
                ManagedRuntime::File { .. } => std::future::pending().await,
            }
        };
        let broken = async {
            if let Some(out) = &sdk_out {
                out.broken().await;
            } else if let Some(out) = &file_out {
                while !out.streaming_sink().is_broken() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        abort.set(Some(tokio::select! {
            biased;
            () = shutdown.signal.cancelled() => StartupAbort::Signal,
            () = disconnected => StartupAbort::Disconnected,
            () = broken => StartupAbort::BrokenOutput,
        }));
    };
    let run = match preparation
        .start(
            RunBindings {
                run_id: run_id.clone(),
                env,
                clock_ms,
                started_at,
                tape: ScriptTape {
                    recorder,
                    replay: resume,
                },
            },
            cancelled,
        )
        .await
    {
        Ok(run) => run,
        Err(RunPreparationError::Cancelled {
            recording_error, ..
        }) => {
            if let Some(error) = recording_error {
                tracing::error!(%error, "recording finalization failed");
            }
            match abort.into_inner().expect("startup cancellation source") {
                StartupAbort::Signal => {
                    if let ManagedRuntime::File { vm, .. } = runtime {
                        vm.cancel();
                    }
                    return Err(
                        report_startup_interrupt(&sink, &run_id, shutdown.interrupted())
                            .await
                            .into(),
                    );
                },
                StartupAbort::Disconnected => {
                    bail!("SDK client disconnected before the callback started")
                },
                StartupAbort::BrokenOutput => bail!(STREAM_WRITE_FAILED),
            }
        },
        Err(error) => return Err(report_startup_failure(&sink, &run_id, error).await),
    };
    let run =
        check_startup_output(run, file_out.as_deref().map(FileOutput::streaming_sink)).await?;
    let completion = match runtime {
        ManagedRuntime::File { vm, .. } => run.run(vm, &shutdown.signal).await,
        ManagedRuntime::Sdk(sdk) => {
            let sdk_sink = sdk_sink.clone().expect("SDK runtime has an event sink");
            let sdk_hooks = sdk.session.hooks.clone();
            let session = sdk.session;
            let slots = ManagedBridgeSlots::default();
            let (in_slots, start_slots, drain_slots) = (slots.clone(), slots.clone(), slots);
            let hooks = ManagedHooks {
                before_run_started: move || in_slots.start(session, redactor, sdk_sink),
                start: move |_| start_slots.take_script(),
                stop: || {
                    if let Some(callbacks) = &callbacks {
                        callbacks.close();
                    }
                    if let Some(hooks) = &sdk_hooks {
                        hooks.close();
                    }
                },
                before_terminal: move || async move { drain_slots.drain().await },
            };
            run.run_with_drain(&shutdown.signal, hooks).await
        },
    };
    let outcome = commit_cli_completion(completion, shutdown, &sink, &run_id).await?;
    if let Some(out) = file_out {
        if out.terminal_timed_out() {
            bail!(STREAM_WRITE_FAILED);
        }
        return finish_script_run(out.streaming_sink(), &outcome);
    }
    let sdk_sink = sdk_sink.expect("SDK runtime has an event sink");
    let out = sdk_out.expect("SDK runtime has stdout");
    finish_sdk_outcome(&out, &sdk_sink, outcome).await
}

async fn commit_cli_completion(
    completion: RunCompletion,
    shutdown: &ShutdownRequest,
    sink: &Arc<dyn EventSink>,
    run_id: &str,
) -> Result<ScriptRunOutcome> {
    if completion.interrupt_stage.is_some()
        && let Some(sig) = shutdown.signal()
    {
        if let Some(error) = completion.recording_error {
            tracing::error!(%error, "recording finalization failed");
        }
        if !completion.started {
            return Err(report_startup_interrupt(sink, run_id, sig).await.into());
        }
        return Err(sig.into());
    }
    if let Some(error) = completion.recording_error {
        return Err(error.into());
    }
    Ok(completion.outcome)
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

// U11 B3 SDK worker loader tests begin
#[cfg(test)]
mod workspace_loader_tests {
    use serde_json::json;

    use super::super::SdkRunArgs;
    use super::{Result, run_sdk};
    use crate::commands::script::workspace_loader_tests::{
        in_loader_child, loader_child, overlap_plan,
    };

    #[tokio::test]
    async fn b3_workspace_loader_worker_rejects_fixed_overlap() -> Result<()> {
        check_worker_loader(false, false).await
    }

    #[tokio::test]
    async fn b3_workspace_loader_worker_rejects_an_ancestors_overlap() -> Result<()> {
        check_worker_loader(true, false).await
    }

    #[tokio::test]
    async fn b3_workspace_loader_worker_accepts_declared_relocation() -> Result<()> {
        check_worker_loader(false, true).await
    }

    async fn check_worker_loader(delegated: bool, git: bool) -> Result<()> {
        if in_loader_child() {
            return run_sdk(SdkRunArgs::default()).await;
        }

        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        let mut plan = overlap_plan(dir.path(), delegated);
        let mut child = loader_child(dir.path());
        if git {
            plan["git"] = json!({"repo": "absent-repo", "max_worktrees": 1});
            // Sandbox admission precedes Git admission. Use a PATH without a backend.
            child.env("PATH", dir.path());
        }
        let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
        let output = child
            .write_stdin(format!("{start}\n"))
            .output()
            .expect("run the SDK Worker fixture");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
        assert!(
            !stdout.contains(r#""type":"started""#),
            "{stdout}\n{stderr}"
        );
        if git {
            assert!(
                stderr.contains("the run needs a sandbox it cannot set up"),
                "{stderr}"
            );
            return Ok(());
        }
        for message in [
            "validating the SDK pipeline plan",
            "`cmd.local`",
            "overlaps the read-only root",
        ] {
            assert!(stderr.contains(message), "{stderr}");
        }
        let protected = dir.path().join("protected");
        assert!(
            stderr.contains(protected.to_str().expect("fixture path is UTF-8")),
            "{stderr}"
        );
        if delegated {
            assert!(
                stderr.contains("agent `leaf` delegates from rooted agent `parent`"),
                "{stderr}"
            );
        }
        Ok(())
    }
    // Begin SDK loader tests for managed Git roots

    #[tokio::test]
    async fn repair3_sdk_loader_rejects_direct_overlap_retained_by_managed_git() -> Result<()> {
        check_managed_overlap(false).await
    }

    #[tokio::test]
    async fn repair3_sdk_loader_rejects_delegated_overlap_retained_by_managed_git() -> Result<()> {
        check_managed_overlap(true).await
    }

    async fn check_managed_overlap(delegated: bool) -> Result<()> {
        use crate::commands::script::workspace_loader_tests::{
            managed_loader_child, managed_overlap_plan,
        };

        if in_loader_child() {
            return run_sdk(SdkRunArgs::default()).await;
        }

        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        let cwd = dir
            .path()
            .canonicalize()
            .expect("resolve the fixture checkout");
        let plan = managed_overlap_plan(&cwd, delegated);
        let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
        let output = managed_loader_child(&cwd)
            .write_stdin(format!("{start}\n"))
            .output()
            .expect("run the SDK Worker fixture");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
        assert!(
            !stdout.contains(r#""type":"started""#),
            "{stdout}\n{stderr}"
        );
        for message in [
            "validating the SDK pipeline plan",
            "`cmd.local`",
            "overlaps the read-only root",
            cwd.join(".git").to_str().expect("fixture path is UTF-8"),
        ] {
            assert!(stderr.contains(message), "missing {message:?} in {stderr}");
        }
        if delegated {
            assert!(
                stderr.contains("agent `leaf` delegates from rooted agent `parent`"),
                "{stderr}"
            );
        }
        Ok(())
    }
    // Begin U11 repair 4 SDK loader regression
    #[tokio::test]
    async fn repair4_sdk_loader_admits_relocation_with_invalid_inner_git_metadata() -> Result<()> {
        use crate::commands::script::workspace_loader_tests::{
            invalid_inner_git_plan, managed_loader_child,
        };

        if in_loader_child() {
            return run_sdk(SdkRunArgs::default()).await;
        }

        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        let cwd = dir
            .path()
            .canonicalize()
            .expect("resolve the fixture checkout");
        let plan = invalid_inner_git_plan(&cwd);
        let system_path = std::env::var_os("PATH").expect("PATH for the fixture Git binary");
        let git_name = format!("git{}", std::env::consts::EXE_SUFFIX);
        let git = std::env::split_paths(&system_path)
            .map(|path| path.join(&git_name))
            .find(|path| path.is_file())
            .expect("find the fixture Git binary");
        std::fs::copy(git, cwd.join(git_name))
            .expect("keep Git available without a sandbox backend");
        let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
        let output = managed_loader_child(&cwd)
            .env("PATH", &cwd)
            .write_stdin(format!("{start}\n"))
            .output()
            .expect("run the SDK worker fixture");

        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
        assert!(
            stderr.contains("the run needs a sandbox it cannot set up"),
            "the plan must pass SDK admission and reach sandbox setup: {stderr}"
        );
        Ok(())
    }
    // End U11 repair 4 SDK loader regression
    // End SDK loader tests for managed Git roots
}
// U11 B3 SDK worker loader tests end

#[cfg(all(test, unix))]
mod tests {
    use std::future::{Future, poll_fn};
    use std::io::{self, Write};
    use std::process::Command;
    use std::sync::mpsc;
    use std::task::Poll;

    use orno_core::agent::loop_agent::{HookContext, LlmCallKind};
    use orno_core::error::ToolError;
    use orno_core::execution::sdk_protocol::{HookKind, StartRequest};
    use orno_core::pipeline::BashEnv;
    use orno_core::tool::ToolHandler;
    use serde_json::{Value, json};
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::*;
    use crate::commands::Interrupted;
    use crate::commands::run::sdk::tests::{
        CapturedFrames, drain_captured_frames, invocation, lookup, signal_fixture_session,
    };
    use crate::commands::run::sdk_out::{Drain, STDOUT_DRAIN_GRACE};

    const STEP_BOUND: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn sigterm_retires_a_completed_sdk_call_while_the_candidate_is_held() {
        assert_sigterm_with_completed_call(InterruptFixture::CandidateHeld).await;
    }

    #[tokio::test]
    async fn sigterm_seals_hook_admission_before_publishing_the_terminal_event() {
        if !in_sigterm_child().await {
            return;
        }
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let drain = DrainGuard::new(out.clone());
        let (callbacks, calls) = CallbackHub::new();
        let (mut session, _connection, mut held) =
            signal_fixture_session(out.clone(), callbacks.clone(), calls, true);
        let hooks = Arc::new(SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone()));
        session.hooks = Some(hooks.clone());
        let (mut prepared, flags) = failed_command_fixture(callbacks);
        prepared.hooks = Some(hooks.clone());
        let mut run = Box::pin(run_prepared(
            ShutdownSignals::install(),
            Runtime::Sdk(session),
            prepared,
            flags,
        ));
        let _candidate = timeout(STEP_BOUND, async {
            tokio::select! {
                result = &mut run => panic!("run ended before the candidate arrived: {result:?}"),
                candidate = held.recv() => candidate.expect("completed candidate"),
            }
        })
        .await
        .expect("command finishes before SIGTERM");
        let context = HookContext {
            run_id: "run_test",
            node_id: "helper#1",
            agent_name: "helper",
            depth: 0,
            iteration: 0,
        };
        let mut late_hook = hooks.before_llm_call(&context, LlmCallKind::Turn);
        send_sigterm();
        let interrupted = timeout(STEP_BOUND, run)
            .await
            .expect("interrupt finishes with the candidate still held");
        // Poll before yielding to the bridge task's asynchronous teardown.
        let late_result = poll_fn(|cx| Poll::Ready(late_hook.as_mut().poll(cx))).await;
        finish_sigterm(drain, interrupted).await;
        assert!(
            matches!(late_result, Poll::Ready(Err(_))),
            "the interrupt must refuse late hook admission: {late_result:?}"
        );
        assert_interrupt_frames(&drain_captured_frames(&out, &captured), false);
        write_child_evidence();
    }

    #[tokio::test]
    async fn sigterm_cuts_off_queued_callbacks_and_preserves_the_admitted_reply() {
        assert_sigterm_with_completed_call(InterruptFixture::FlushHeld).await;
    }

    #[tokio::test]
    async fn sigterm_preserves_an_admitted_sdk_reply_while_flush_is_held() {
        assert_sigterm_with_completed_call(InterruptFixture::Admitted).await;
    }

    #[tokio::test]
    async fn sigterm_with_an_admitted_sdk_reply_blocked_bounds_stdout_drain() {
        assert_sigterm_with_completed_call(InterruptFixture::FlushStalled).await;
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum InterruptFixture {
        CandidateHeld,
        Admitted,
        FlushHeld,
        FlushStalled,
    }

    async fn assert_sigterm_with_completed_call(fixture: InterruptFixture) {
        if !in_sigterm_child().await {
            return;
        }
        let captured = CapturedFrames::default();
        let (at_reply, reply_held) = oneshot::channel();
        let (resume, held) = mpsc::channel();
        let gating_writer = HoldReplyFlush {
            captured: captured.clone(),
            gate: Some((at_reply, held)),
            wrote_reply: false,
        };
        let out = SdkOut::new(gating_writer, 4096).expect("start writer");
        let drain = DrainGuard::new(out.clone());
        let (hub, calls) = CallbackHub::new();
        let hold_candidate = fixture == InterruptFixture::CandidateHeld;
        let (session, _connection, mut held) =
            signal_fixture_session(out.clone(), hub.clone(), calls, hold_candidate);
        let (prepared, flags) = failed_command_fixture(hub.clone());
        let signals = ShutdownSignals::install();
        let run = Box::pin(run_prepared(
            signals,
            Runtime::Sdk(session),
            prepared,
            flags,
        ));
        if hold_candidate {
            assert_sigterm_retires_held_candidate(run, &mut held, drain, &out, &captured).await;
            write_child_evidence();
            return;
        }

        let writer = HeldReplyWriter {
            out,
            captured,
            drain,
            resume,
        };
        assert_sigterm_after_admission(fixture, run, writer, hub, reply_held).await;
        write_child_evidence();
    }

    const CHILD_EVIDENCE: &str = "completed SDK SIGTERM fixture";

    async fn in_sigterm_child() -> bool {
        const CHILD: &str = "ORNO_TEST_SIGTERM_RETIRES_HELD_CANDIDATE";
        if std::env::var_os(CHILD).is_some() {
            return true;
        }
        let thread = std::thread::current();
        let mut child =
            tokio::process::Command::new(std::env::current_exe().expect("current test binary"));
        child
            .args(["--exact", thread.name().expect("test name"), "--nocapture"])
            .env(CHILD, "1")
            .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
            .kill_on_drop(true);
        let result = timeout(
            Duration::from_secs(4 * STEP_BOUND.as_secs()),
            child.output(),
        )
        .await
        .expect("the isolated signal fixture exits within its test bound")
        .expect("run signal test in isolation");
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(
            result.status.success() && stderr.lines().any(|line| line == CHILD_EVIDENCE),
            "{stderr}\n{}",
            String::from_utf8_lossy(&result.stdout)
        );
        false
    }

    fn write_child_evidence() {
        writeln!(io::stderr().lock(), "{CHILD_EVIDENCE}").expect("write test evidence");
    }

    struct HeldReplyWriter {
        out: SdkOut,
        captured: CapturedFrames,
        drain: DrainGuard,
        resume: mpsc::Sender<()>,
    }

    async fn assert_sigterm_after_admission(
        fixture: InterruptFixture,
        mut run: std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
        writer: HeldReplyWriter,
        hub: Arc<CallbackHub>,
        reply_held: oneshot::Receiver<()>,
    ) {
        timeout(STEP_BOUND, async {
            tokio::select! {
                result = &mut run => panic!("run ended before the reply reached the writer: {result:?}"),
                held = reply_held => held.expect("admitted reply reached flush"),
            }
        })
        .await
        .expect("admit command before SIGTERM");
        let callback = lookup(&hub);
        let bash_env = BashEnv::default();
        let mut queued = callback.invoke(invocation(&bash_env), json!({"q": "ada"}));
        if fixture == InterruptFixture::FlushHeld {
            assert!(
                poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            assert!(hub.is_pending(1), "callback queued at the hub");
        }
        send_sigterm();
        let interrupted = timeout(STEP_BOUND, run)
            .await
            .expect("interrupt does not wait for the admitted receipt");
        let cutoff = if fixture == InterruptFixture::FlushHeld {
            Some(poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx))).await)
        } else {
            None
        };
        let pending = hub.is_pending(1);
        if fixture != InterruptFixture::FlushStalled {
            writer.resume.send(()).expect("resume admitted reply");
        }
        finish_sigterm(writer.drain, interrupted).await;
        if fixture == InterruptFixture::FlushStalled {
            assert_eq!(
                writer.out.shutdown_with_grace(Duration::ZERO),
                Drain::TimedOut
            );
            writer.resume.send(()).expect("release stalled reply");
        } else {
            assert_interrupt_frames(&drain_captured_frames(&writer.out, &writer.captured), true);
        }
        if let Some(cutoff) = cutoff {
            assert_callback_cutoff(&cutoff, pending);
        }
    }

    fn assert_callback_cutoff(cutoff: &Poll<Result<String, ToolError>>, pending: bool) {
        assert!(
            matches!(cutoff, Poll::Ready(Err(ToolError::Invocation { source, .. }))
                if source.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::BrokenPipe))
                && !pending,
            "shutdown must retire the queued callback while the reply is held: {cutoff:?}"
        );
    }

    struct HoldReplyFlush {
        captured: CapturedFrames,
        gate: Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>,
        wrote_reply: bool,
    }

    impl Write for HoldReplyFlush {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.wrote_reply =
                serde_json::from_slice::<Value>(bytes).is_ok_and(|frame| frame["type"] == "reply");
            self.captured.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            if self.wrote_reply
                && let Some((entered, release)) = self.gate.take()
            {
                entered.send(()).expect("test is waiting for the reply");
                let _ = release.recv();
            }
            Ok(())
        }
    }

    async fn assert_sigterm_retires_held_candidate(
        mut run: std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
        held: &mut tokio::sync::mpsc::UnboundedReceiver<orno_core::script::ExternalSettlement>,
        drain: DrainGuard,
        out: &SdkOut,
        captured: &CapturedFrames,
    ) {
        let candidate = timeout(STEP_BOUND, async {
            tokio::select! {
                result = &mut run => panic!("run ended before the candidate arrived: {result:?}"),
                candidate = held.recv() => candidate.expect("completed candidate"),
            }
        })
        .await
        .expect("command finishes before SIGTERM");
        assert_eq!(candidate.node_id(), "failed#1");
        // U20-T01 held SIGTERM candidate ID assertion begin
        assert_eq!(candidate.reply().id, std::num::NonZeroU64::new(41).unwrap());
        // U20-T01 held SIGTERM candidate ID assertion end
        assert_eq!(candidate.reply().value["exit_code"], 3);
        send_sigterm();
        let interrupted = timeout(STEP_BOUND, run)
            .await
            .expect("interrupt finishes with the candidate still held");
        finish_sigterm(drain, interrupted).await;
        assert_interrupt_frames(&drain_captured_frames(out, captured), false);
        let committed = candidate
            .commit::<io::Error>(|_| panic!("candidate can still admit after the interrupt"))
            .expect("check retirement");
        assert!(!committed);
    }

    fn send_sigterm() {
        assert!(
            Command::new("kill")
                .args(["-TERM", &std::process::id().to_string()])
                .status()
                .expect("invoke kill")
                .success()
        );
    }

    async fn finish_sigterm(drain: DrainGuard, run: Result<()>) {
        let interrupted = timeout(STDOUT_DRAIN_GRACE + STEP_BOUND, drain.finish(run))
            .await
            .expect("interrupt drain observes the grace bound")
            .expect_err("SIGTERM interrupts the run");
        let signal = interrupted
            .downcast_ref::<Interrupted>()
            .expect("typed interrupt")
            .0;
        assert_eq!(signal.exit_code(), 143);
    }

    fn failed_command_fixture(hub: Arc<CallbackHub>) -> (Prepared, RunFlags) {
        let request: StartRequest = serde_json::from_value(json!({
            "plan": {
                "budget": {"max_agent_calls": 1, "timeout_secs": 30},
                "commands": {"failed": {"argv": ["sh", "-c", "printf 'sigterm fixture' >&2; exit 3"]}},
                "callback_tools": {"lookup": {
                    "description": "Look a user up by name.",
                    "input_schema": {"type": "object"},
                    "effect": "read_only"
                }}
            },
            "env": {},
            "secrets": {},
        }))
        .expect("SDK fixture start request");
        let flags = sdk::run_flags(&request).expect("SDK fixture run limits");
        let plan = PipelineSpec::from_plan_value(request.plan, &[]).expect("run plan");
        (
            Prepared {
                plan,
                env: request.env,
                secrets: request.secrets,
                redactor: Arc::new(Redactor::default()),
                callbacks: Some(hub),
                hooks: None,
            },
            flags,
        )
    }

    fn assert_interrupt_frames(frames: &[Value], admitted: bool) {
        assert!(frames.iter().all(|frame| frame["type"] != "tool_call"));
        let terminal: Vec<_> = frames
            .iter()
            .filter(|frame| {
                matches!(frame["type"].as_str(), Some("reply" | "finished"))
                    || matches!(
                        frame["event"]["event"]["type"].as_str(),
                        Some("node_finished" | "run_finished")
                    )
            })
            .collect();
        let (node, summary) = match terminal.as_slice() {
            [node, reply, summary] if admitted => {
                assert_eq!(reply["type"], "reply");
                assert_eq!(reply["id"], 41);
                assert_eq!(reply["ok"], true);
                assert_eq!(reply["value"]["ok"], false);
                assert_eq!(reply["value"]["exit_code"], 3);
                assert_eq!(reply["value"]["stderr"], "sigterm fixture");
                (node, summary)
            },
            [node, summary] if !admitted => (node, summary),
            _ => panic!("completed node must finish before the interrupt: {terminal:?}"),
        };
        let node = &node["event"]["event"];
        assert_eq!(node["type"], "node_finished");
        assert_eq!(node["node_id"], "failed#1");
        assert_eq!(node["ok"], false);
        assert_eq!(node["failure"]["kind"], "node_payload_failure");
        assert_eq!(node["failure"]["exit_code"], 3);
        assert_eq!(node["failure"]["stderr_tail"], "sigterm fixture");
        let summary = &summary["event"]["event"];
        assert_eq!(summary["type"], "run_finished");
        assert_eq!(summary["ok"], false);
        assert_eq!(
            summary["failed_nodes"],
            json!(["failed#1", "<interrupted>"])
        );
        assert_eq!(
            &frames.last().expect("wire terminal")["event"]["event"],
            summary
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cli_recording_finalization_waits_for_durable_sync_and_redacts_its_failure() {
        for (boundary, fail_sync) in [
            (SyncSignal::None, false),
            (SyncSignal::Before, false),
            (SyncSignal::Before, true),
            (SyncSignal::During, false),
            (SyncSignal::None, true),
        ] {
            Box::pin(assert_cli_recording_finalization(boundary, fail_sync)).await;
        }
    }

    use orno_core::execution::TapeRecorder;

    const SYNC_FIXTURE_CANARY: &str = "private-sync-fixture-value";

    async fn recorder_at_sync_gate(
        path: &Path,
        fail_sync: bool,
        sink: Arc<dyn EventSink>,
        entered: tokio::sync::mpsc::UnboundedSender<()>,
        blocked: mpsc::Receiver<()>,
    ) -> Arc<TapeRecorder> {
        use orno_core::execution::{ScriptRef, TAPE_FORMAT_VERSION, TapeIoHooks};

        let blocked = std::sync::Mutex::new(blocked);
        let recorder = TapeRecorder::create_with_hooks(
            path,
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                host: TapeHost::Cli,
                workflow: None,
                script: Some(ScriptRef {
                    path: "pipeline.js".to_string(),
                    blake3: "0".repeat(64),
                }),
                run_id: "run_fixture".to_string(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
                refused: None,
            },
            sink,
            TapeIoHooks {
                before_sync: Some(Arc::new(move || {
                    entered.send(()).expect("report sync has started");
                    blocked
                        .lock()
                        .expect("sync gate")
                        .recv_timeout(STEP_BOUND)
                        .map_err(io::Error::other)?;
                    if fail_sync {
                        return Err(io::Error::other(format!(
                            "sync failed for {SYNC_FIXTURE_CANARY}"
                        )));
                    }
                    Ok(())
                })),
                ..TapeIoHooks::default()
            },
        )
        .await
        .expect("open recording");
        recorder
            .record(orno_core::events::Event::McpServerHandshaked {
                run_id: "run_fixture".to_string(),
                server: "fixture".to_string(),
                tool_count: 0,
            })
            .await;

        recorder
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SyncSignal {
        None,
        Before,
        During,
    }

    fn signal_recording(shutdown: &ShutdownRequest) {
        shutdown
            .first
            .set(Some(crate::commands::ShutdownSignal::Terminate));
        shutdown.handle.cancel();
    }

    async fn recording_fixture(
        sink: Arc<dyn EventSink>,
        recorder: Arc<TapeRecorder>,
    ) -> orno_core::execution::PreparedRun {
        use orno_core::events::Usage;
        use orno_core::llm::{LlmResponse, ScriptedTransport};

        let redactor = Arc::new(Redactor::default());
        redactor.register(SYNC_FIXTURE_CANARY);
        let spec = PipelineSpec::from_plan_value(
            json!({
                "budget": {"max_agent_calls": 1, "timeout_secs": 30},
                "agents": {"worker": {
                    "model": "m", "provider": "openai",
                    "policy": {"max_iterations": 1, "max_total_tokens": 100,
                               "max_tool_calls": 0, "max_subagent_depth": 0,
                               "allow_mutations": false, "allow_network": false}
                }},
            }),
            &[],
        )
        .unwrap();
        let mut reply = LlmResponse::text("complete");
        reply.usage = Some(Usage {
            input_tokens: 5,
            output_tokens: 2,
            total_tokens: 7,
            ..Usage::default()
        });
        RunBuilder::new(spec, sink, redactor)
            .with_transport(Arc::new(ScriptedTransport::new(vec![reply])))
            .preflight(&BTreeMap::new())
            .unwrap()
            .start(
                RunBindings {
                    run_id: "run_fixture".to_owned(),
                    env: BTreeMap::new(),
                    clock_ms: 0.0,
                    started_at: tokio::time::Instant::now(),
                    tape: ScriptTape {
                        recorder: Some(recorder),
                        replay: None,
                    },
                },
                std::future::pending(),
            )
            .await
            .unwrap()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "compare public outcomes and tape bytes across the durable write barrier"
    )]
    async fn assert_cli_recording_finalization(boundary: SyncSignal, fail_sync: bool) {
        use orno_core::events::{Event, InMemorySink};
        use orno_core::execution::{InterruptStage, OnMiss, ReplayTape};
        use orno_core::script::{CallRequest, HostCall, HostKind, ScriptEvent, ScriptRun};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("terminal.ndjson");
        let (entered, mut sync_started) = tokio::sync::mpsc::unbounded_channel();
        let (release, blocked) = mpsc::channel();
        let sink = Arc::new(InMemorySink::new());
        let recorder =
            recorder_at_sync_gate(&path, fail_sync, sink.clone(), entered, blocked).await;
        let public_sink: Arc<dyn EventSink> = sink.clone();
        let prepared = recording_fixture(public_sink.clone(), recorder).await;
        let (events, script) = tokio::sync::mpsc::unbounded_channel();
        let (replies, mut answered) = tokio::sync::mpsc::unbounded_channel();
        let call = HostCall::external(
            std::num::NonZeroU64::MIN,
            CallRequest {
                kind: HostKind::Agent,
                name: "worker".to_owned(),
                seq: 1,
                payload: json!({"prompt": "charge usage"}),
                metadata: Default::default(),
            },
            replies,
        )
        .expect("agent call");
        events.send(ScriptEvent::Call(call)).unwrap();
        let shutdown = ShutdownRequest::new();
        let mut finishing = Box::pin(prepared.run_with(
            |_| Ok(ScriptRun::external(script)),
            &shutdown.signal,
            || {},
        ));
        tokio::select! {
            result = &mut finishing => panic!("finished before the agent reply: {result:?}"),
            reply = timeout(STEP_BOUND, answered.recv()) => assert!(reply.unwrap().unwrap().ok),
        }
        let interrupted = boundary == SyncSignal::Before;
        if interrupted {
            signal_recording(&shutdown);
        } else {
            events
                .send(ScriptEvent::Finished(Ok(Some(json!("complete")))))
                .unwrap();
        }
        tokio::select! {
            result = &mut finishing => panic!("finished before the durable sync acknowledgment: {result:?}"),
            started = timeout(STEP_BOUND, sync_started.recv()) => {
                assert_eq!(started.expect("sync entered"), Some(()));
            },
        }
        if boundary == SyncSignal::During {
            signal_recording(&shutdown);
        }
        let readable = std::fs::read_to_string(&path).expect("lines are already in the page cache");
        let persisted =
            ReplayTape::load(&path, OnMiss::Fail).expect("complete tape in the page cache");
        assert_eq!(
            persisted.interrupt_stage(),
            interrupted.then_some(InterruptStage::DuringScript)
        );
        assert!(
            sink.snapshot()
                .iter()
                .all(|item| !matches!(item.event, Event::RunFinished { .. }))
        );
        assert!(
            poll_fn(|cx| Poll::Ready(finishing.as_mut().poll(cx)))
                .await
                .is_pending()
        );

        release.send(()).expect("release durable sync");
        let result = timeout(STEP_BOUND, finishing)
            .await
            .expect("adapter returns");
        assert_eq!(result.outcome.ok, !(fail_sync || interrupted));
        assert_eq!(result.outcome.output.is_none(), fail_sync || interrupted);
        assert_eq!(result.recording_error.is_some(), fail_sync);
        if let Some(error) = &result.recording_error {
            assert!(error.to_string().contains("sync failed for"));
            assert!(!error.to_string().contains(SYNC_FIXTURE_CANARY));
        }
        let events = sink.snapshot();
        assert_eq!(
            events
                .iter()
                .filter(|item| matches!(item.event, Event::RunFinished { .. }))
                .count(),
            1
        );
        assert!(matches!(&events.last().unwrap().event,
            Event::RunFinished { usage, error, .. } if usage.total_tokens == 7 && error.is_some() == (fail_sync && !interrupted)));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), readable);

        let cli_result =
            commit_cli_completion(result, &shutdown, &public_sink, "run_fixture").await;
        if interrupted {
            let error = cli_result.unwrap_err();
            assert_eq!(
                error.downcast_ref::<Interrupted>().unwrap().0.exit_code(),
                143
            );
        } else if fail_sync {
            let error = cli_result.unwrap_err();
            assert!(error.is::<orno_core::execution::RunRecordingError>());
        } else {
            check_run_outcome(&cli_result.unwrap()).unwrap();
        }
    }
}

#[cfg(test)]
mod sdk_tape_unit_tests {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, ExitStatus, Stdio};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    use orno_core::agent::cancel_pair;
    use orno_core::error::{NodeError, ScriptError};
    use orno_core::events::{Event, EventSink, Redactor};
    use orno_core::execution::sdk_protocol::{ClientFrame as Incoming, RefusalKind};
    use orno_core::execution::{
        InterruptStage, ManagedHooks, OnMiss, PreparedRun, ReplayHooks, ReplayTape, RunBindings,
        RunBuilder, RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape, TAPE_FORMAT_VERSION,
        TapeHeader, TapeHost, TapeRecorder,
    };
    use orno_core::node::{
        NodeExecutor, NodeRegistry, NodeRequest, NodeResponse, ShellNodeRequest, ShellOutput,
    };
    use orno_core::pipeline::PipelineSpec;
    use serde_json::{Value, json};
    use tokio::time::timeout;

    use super::super::SdkRunArgs;
    use super::{SdkRefusal, run_sdk, sdk, secrets};
    use crate::commands::run::sdk::tests::{
        CapturedFrames, NotifyingFrames, drain_captured_frames, session_with_output,
    };
    use crate::commands::run::sdk_out::SdkOut;

    const TEST_BOUND: Duration = Duration::from_secs(10);
    const MARKER_REPLAY_CHILD_ENV: &str = "ORNO_TEST_SDK_MARKER_REPLAY_TAPE";

    #[test]
    fn sdk_refusal_redacts_secrets_and_guarantees_non_empty_message() {
        let redactor = Redactor::new(&BTreeMap::from([(
            "API_KEY".to_owned(),
            "top-secret-token".to_owned(),
        )]));

        let direct = anyhow::Error::new(SdkRefusal {
            kind: RefusalKind::PlanInvalid,
            message: "invalid header top-secret-token".to_owned(),
        });
        let redacted = secrets::redacted_error(&redactor, direct);
        let refusal = redacted
            .downcast_ref::<SdkRefusal>()
            .expect("redacted_error preserves SdkRefusal");
        assert_eq!(refusal.kind, RefusalKind::PlanInvalid);
        assert!(!refusal.message.contains("top-secret-token"), "{refusal:?}");
        assert!(refusal.message.contains("***"), "{refusal:?}");

        let wrapped = anyhow::Error::new(SdkRefusal {
            kind: RefusalKind::PreflightFailed,
            message: "inner failure top-secret-token".to_owned(),
        })
        .context("outer preflight context top-secret-token");
        let redacted = secrets::redacted_error(&redactor, wrapped);
        let refusal = redacted
            .downcast_ref::<SdkRefusal>()
            .expect("redacted_error preserves wrapped SdkRefusal");
        assert_eq!(refusal.kind, RefusalKind::PreflightFailed);
        let rendered = format!("{redacted:#}");
        assert!(!rendered.contains("top-secret-token"), "{rendered}");
        assert!(rendered.contains("outer preflight context"), "{rendered}");
        assert!(rendered.contains("inner failure"), "{rendered}");

        let empty = anyhow::Error::new(SdkRefusal {
            kind: RefusalKind::PreflightFailed,
            message: String::new(),
        });
        let redacted = secrets::redacted_error(&redactor, empty);
        let refusal = redacted
            .downcast_ref::<SdkRefusal>()
            .expect("empty SdkRefusal preserved");
        assert_eq!(refusal.kind, RefusalKind::PreflightFailed);
        assert_eq!(refusal.message, "***");
    }

    struct SecretMarkerShell;

    #[async_trait::async_trait]
    impl NodeExecutor for SecretMarkerShell {
        async fn execute(
            &self,
            _run_id: &str,
            _id: &str,
            _request: NodeRequest,
        ) -> Result<NodeResponse, NodeError> {
            panic!("marker replay fixture expects only shell calls");
        }

        async fn run_shell(
            &self,
            _run_id: &str,
            _id: &str,
            _request: ShellNodeRequest,
        ) -> Result<ShellOutput, NodeError> {
            Ok(ShellOutput {
                stdout: "token=super-secret-value\n".to_owned(),
                stderr: String::new(),
                exit_code: Some(0),
                signal: None,
                timed_out: false,
            })
        }
    }

    fn marker_replay_plan() -> Value {
        json!({
            "workflow": "marker-replay",
            "budget": {"max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 30},
            "agents": {
                "helper": {
                    "model": "m",
                    "provider": "openai",
                    "headers": {"Authorization": {"$secret": "API_KEY"}},
                    "policy": {
                        "max_iterations": 1,
                        "max_total_tokens": 1000,
                        "max_tool_calls": 0,
                        "max_subagent_depth": 0,
                        "allow_mutations": false,
                        "allow_network": false
                    }
                }
            },
            "commands": {"spy": {"argv": ["echo", "unused"]}}
        })
    }

    fn sdk_tape_header(workflow: &str, run_id: &str, spec: &PipelineSpec) -> TapeHeader {
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Python,
            workflow: Some(workflow.to_owned()),
            script: None,
            run_id: run_id.to_owned(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: TapeHeader::policy_digest(spec),
            refused: None,
        }
    }

    fn marker_seed_inputs(
        resolved: PipelineSpec,
        plan_value: Value,
        recorder: Arc<TapeRecorder>,
    ) -> ScriptRunInputs {
        ScriptRunInputs {
            run_id: "run_marker_replay".to_owned(),
            spec: Arc::new(resolved),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value,
            tape: ScriptTape {
                recorder: Some(recorder),
                replay: None,
            },
            started_at: tokio::time::Instant::now(),
        }
    }

    async fn record_marker_replay_tape(tape_path: &Path, plan_value: &Value) {
        let secrets_map = BTreeMap::from([("API_KEY".to_owned(), "super-secret-value".to_owned())]);
        let spec = PipelineSpec::from_plan_value(plan_value.clone(), &["API_KEY".to_owned()])
            .expect("valid plan");
        let resolved = spec.resolve_secrets(&secrets_map).expect("resolve secrets");
        let redactor = Arc::new(Redactor::for_pipeline(
            &spec,
            &secrets_map,
            secrets::host_env,
        ));
        let header = sdk_tape_header("marker-replay", "run_marker_replay", &spec);
        let recorder = TapeRecorder::create_external(tape_path, header)
            .await
            .expect("create external tape");
        let frames = NotifyingFrames::default();
        let out = SdkOut::new(frames.clone(), 64 * 1024).expect("start stdout");
        let sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
        sink.attach_recorder(Arc::clone(&recorder));
        let (mut session, requests) = session_with_output(out.clone());
        session.set_structured_replies(&spec, RunnerConfig::default().max_output_bytes);
        let (script, bridge) = session
            .start_managed(Arc::clone(&redactor), Arc::clone(&sink))
            .expect("start managed session");
        let call = serde_json::from_value(json!({
            "type": "call", "id": 1, "kind": "cmd", "name": "spy", "payload": {"args": []}
        }))
        .expect("call frame");
        requests.try_send(Ok(call)).expect("send call");
        let mut registry = NodeRegistry::new();
        registry.register("shell", Arc::new(SecretMarkerShell));
        let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
        let inputs = marker_seed_inputs(
            resolved,
            spec.to_plan_value().expect("plan value"),
            Arc::clone(&recorder),
        );
        let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(script)));
        tokio::select! {
            early = &mut run => panic!("marker seed run ended before reply 1: {early:?}"),
            res = timeout(TEST_BOUND, frames.wait_for_reply_ids(&[1])) => {
                res.expect("marker seed reply 1 flushed");
            }
        }
        requests
            .try_send(Ok(Incoming::Finish {
                output: Some(json!("got ***")),
            }))
            .expect("send finish");
        let outcome = timeout(TEST_BOUND, run).await.expect("record run finishes");
        assert!(outcome.ok, "{outcome:?}");
        bridge.drain().await;
        recorder.finish().await.expect("finish tape");
        assert_eq!(out.shutdown(), crate::commands::run::sdk_out::Drain::Clean);
        assert_marker_seed_tape_has_call(tape_path);
    }

    fn assert_marker_seed_tape_has_call(tape_path: &Path) {
        let raw = std::fs::read_to_string(tape_path).expect("read marker seed tape");
        let calls: Vec<Value> = raw
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("tape JSON"))
            .filter(|entry| entry["type"] == "call")
            .collect();
        assert_eq!(calls.len(), 1, "expected 1 call line in marker seed: {raw}");
        assert_eq!(calls[0]["node_id"], "spy#1");
    }

    struct TestChildGuard {
        child: Child,
        exited: bool,
    }

    impl TestChildGuard {
        fn new(child: Child) -> Self {
            Self {
                child,
                exited: false,
            }
        }

        fn wait_bounded(&mut self, bound: Duration) -> ExitStatus {
            let deadline = Instant::now() + bound;
            loop {
                if let Some(status) = self.child.try_wait().expect("poll child exit") {
                    self.exited = true;
                    return status;
                }
                if Instant::now() >= deadline {
                    drop(self.child.kill());
                    reap_child_bounded(&mut self.child, Duration::from_secs(2));
                    self.exited = true;
                    panic!("child did not exit within {bound:?}");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    fn reap_child_bounded(child: &mut Child, bound: Duration) {
        let deadline = Instant::now() + bound;
        while Instant::now() < deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    impl Drop for TestChildGuard {
        fn drop(&mut self) {
            if !self.exited {
                drop(self.child.kill());
                reap_child_bounded(&mut self.child, Duration::from_secs(2));
            }
        }
    }

    fn spawn_pipe_reader(mut pipe: impl Read + Send + 'static) -> mpsc::Receiver<Vec<u8>> {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            drop(pipe.read_to_end(&mut buf));
            drop(tx.send(buf));
        });
        rx
    }

    async fn assert_marker_strict_replay_preserves_stars() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tape_path = dir.path().join("marker.ndjson");
        let plan_value = marker_replay_plan();
        record_marker_replay_tape(&tape_path, &plan_value).await;
        let recorded = std::fs::read_to_string(&tape_path).expect("read recorded tape");
        assert!(recorded.contains(r"token=***\n"), "{recorded}");
        assert!(!recorded.contains("super-secret-value"), "{recorded}");

        let thread = std::thread::current();
        let mut child = Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", thread.name().expect("test name"), "--nocapture"])
            .env(MARKER_REPLAY_CHILD_ENV, &tape_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn strict replay child");
        let stdout_rx = spawn_pipe_reader(child.stdout.take().expect("child stdout"));
        let stderr_rx = spawn_pipe_reader(child.stderr.take().expect("child stderr"));
        let mut stdin = child.stdin.take().expect("child stdin");
        let mut guard = TestChildGuard::new(child);
        for frame in [
            json!({"type": "start", "plan": plan_value, "env": {}, "secrets": {}}),
            json!({"type": "call", "id": 1, "kind": "cmd", "name": "spy", "payload": {"args": []}}),
            json!({"type": "finish", "output": "got ***"}),
        ] {
            writeln!(stdin, "{frame}").expect("write stdin frame");
        }
        drop(stdin);
        let status = guard.wait_bounded(TEST_BOUND);
        let stdout = String::from_utf8(
            stdout_rx
                .recv_timeout(TEST_BOUND)
                .expect("bounded stdout read"),
        )
        .expect("UTF-8 stdout");
        let stderr = String::from_utf8(
            stderr_rx
                .recv_timeout(TEST_BOUND)
                .expect("bounded stderr read"),
        )
        .expect("UTF-8 stderr");
        assert!(status.success(), "{stdout}\n{stderr}");
        assert_marker_replay_frames(&stdout);
    }

    fn assert_marker_replay_frames(stdout: &str) {
        let frames: Vec<Value> = stdout
            .lines()
            .filter(|line| line.starts_with('{'))
            .map(|line| serde_json::from_str(line).expect("NDJSON frame"))
            .collect();
        let ready = frames.iter().find(|f| f["type"] == "ready").expect("ready");
        assert_eq!(ready["run_id"], "run_marker_replay");
        assert_eq!(ready["env"], json!({}));
        assert!(frames.iter().any(|f| f["type"] == "started"));
        let reply = frames.iter().find(|f| f["type"] == "reply").expect("reply");
        assert_eq!(reply["id"], 1);
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"]["stdout"], "token=***\n");
        let run_finished = frames
            .iter()
            .find(|f| f["event"]["event"]["type"] == "run_finished")
            .expect("run_finished");
        assert_eq!(run_finished["event"]["event"]["ok"], true);
        assert_eq!(run_finished["event"]["event"]["output"], json!("got ***"));
        let finished = frames
            .iter()
            .find(|f| f["type"] == "finished")
            .expect("finished");
        assert_eq!(finished["ok"], true);
    }

    struct StartGate {
        inner: Arc<sdk::SdkEventSink>,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl EventSink for StartGate {
        async fn record(&self, event: Event) {
            let is_start = matches!(event, Event::RunStarted { .. });
            self.inner.record(event).await;
            if is_start {
                self.entered.notify_one();
                self.release.notified().await;
            }
        }
    }

    async fn start_gate_prepared_run(
        tape_path: &Path,
        spec: &PipelineSpec,
        redactor: &Arc<Redactor>,
        out: &SdkOut,
    ) -> (PreparedRun, Arc<sdk::SdkEventSink>, Arc<StartGate>) {
        let header = sdk_tape_header("start-gate-demo", "run_start_gate", spec);
        let recorder = TapeRecorder::create_external(tape_path, header)
            .await
            .expect("create tape");
        let sdk_sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(redactor)));
        sdk_sink.attach_recorder(Arc::clone(&recorder));
        let gate = Arc::new(StartGate {
            inner: Arc::clone(&sdk_sink),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let prepared = RunBuilder::new(spec.clone(), gate.clone(), Arc::clone(redactor))
            .preflight(&BTreeMap::new())
            .expect("preflight")
            .start(
                RunBindings {
                    run_id: "run_start_gate".to_owned(),
                    env: BTreeMap::new(),
                    clock_ms: 0.0,
                    started_at: tokio::time::Instant::now(),
                    tape: ScriptTape {
                        recorder: Some(recorder),
                        replay: None,
                    },
                },
                std::future::pending(),
            )
            .await
            .expect("start prepared");
        (prepared, sdk_sink, gate)
    }

    fn assert_before_script_live_frames(out: &SdkOut, captured: &CapturedFrames) {
        let frames = drain_captured_frames(out, captured);
        assert!(frames.iter().any(|f| f["type"] == "started"));
        assert!(
            frames
                .iter()
                .any(|f| f["event"]["event"]["type"] == "run_started")
        );
    }

    async fn record_before_script_run_started_true(
        tape_path: &Path,
        spec: &PipelineSpec,
        redactor: &Arc<Redactor>,
    ) {
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 64 * 1024).expect("start stdout");
        let (prepared, sdk_sink, gate) =
            start_gate_prepared_run(tape_path, spec, redactor, &out).await;
        let (session, _requests) = session_with_output(out.clone());
        let (cancel_handle, cancel_signal) = cancel_pair();
        let (script_slot, bridge_slot) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(None)));
        let (s_in, b_in, r_in) = (
            Arc::clone(&script_slot),
            Arc::clone(&bridge_slot),
            Arc::clone(redactor),
        );
        let hooks = ManagedHooks {
            before_run_started: move || {
                let (script, bridge) = session
                    .start_managed(r_in, sdk_sink)
                    .map_err(|err| ScriptError::Engine(err.to_string()))?;
                *s_in.lock().unwrap() = Some(script);
                *b_in.lock().unwrap() = Some(bridge);
                Ok(())
            },
            start: move |_| Ok(script_slot.lock().unwrap().take().unwrap()),
            stop: || {},
            before_terminal: move || async move {
                let bridge = bridge_slot.lock().unwrap().take();
                if let Some(bridge) = bridge {
                    bridge.drain().await;
                }
            },
        };
        let mut live = Box::pin(prepared.run_with_drain(&cancel_signal, hooks));
        tokio::select! {
            early = &mut live => panic!("run ended before StartGate: {early:?}"),
            entered = timeout(TEST_BOUND, gate.entered.notified()) => entered.expect("start gate"),
        }
        cancel_handle.cancel();
        gate.release.notify_one();
        let completion = timeout(TEST_BOUND, live).await.expect("live interrupt");
        assert!(completion.started);
        assert_eq!(
            completion.interrupt_stage,
            Some(InterruptStage::BeforeScript)
        );
        assert_before_script_live_frames(&out, &captured);
    }

    async fn assert_before_script_replay_omits_started(
        tape_path: &Path,
        plan_value: Value,
        spec: PipelineSpec,
        redactor: Arc<Redactor>,
    ) {
        let tape = ReplayTape::load(tape_path, OnMiss::Fail).expect("load strict tape");
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 64 * 1024).expect("start replay stdout");
        let replay_sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
        let runner = ScriptRunner::new(
            replay_sink,
            Arc::new(NodeRegistry::new()),
            redactor,
            RunnerConfig::default(),
        );
        let inputs = ScriptRunInputs {
            run_id: tape.header().run_id.clone(),
            spec: Arc::new(spec),
            env: tape.header().env.clone(),
            clock_ms: tape.header().clock_ms,
            plan_value,
            tape: ScriptTape {
                recorder: None,
                replay: Some(tape),
            },
            started_at: tokio::time::Instant::now(),
        };
        let (_cancel_handle, cancel_signal) = cancel_pair();
        let started_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started_flag = Arc::clone(&started_called);
        let hooks = ReplayHooks {
            before_run_started: move || {
                started_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            },
            start: |_| panic!("before_script replay must not start script"),
            before_terminal: || async {},
        };
        let (outcome, cancelled) = timeout(
            TEST_BOUND,
            runner.run_replay_with(inputs, &cancel_signal, hooks),
        )
        .await
        .expect("replay finishes");
        assert!(!cancelled && !started_called.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!outcome.ok && outcome.error.is_none());
        sdk::send_finished(&out, &outcome).await.expect("finished");
        assert_before_script_replay_frames(&drain_captured_frames(&out, &captured));
    }

    fn assert_before_script_replay_frames(frames: &[Value]) {
        assert!(
            frames.iter().all(|f| f["type"] != "started"),
            "strict replay of BeforeScript must omit Started: {frames:?}"
        );
        assert!(
            frames
                .iter()
                .any(|f| f["event"]["event"]["type"] == "run_started")
        );
        let run_finished = frames
            .iter()
            .find_map(|f| {
                let ev = &f["event"]["event"];
                (ev["type"] == "run_finished").then_some(ev)
            })
            .expect("replayed run_finished event");
        assert_eq!(run_finished["ok"], false, "{run_finished}");
        assert!(run_finished["error"].is_null(), "{run_finished}");
        assert!(
            run_finished["failed_nodes"]
                .as_array()
                .is_some_and(|nodes| nodes.iter().any(|n| n == "<interrupted>")),
            "expected <interrupted> in failed_nodes: {run_finished}"
        );
        assert_eq!(
            frames.last().expect("finished"),
            &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
        );
    }

    async fn assert_start_gate_before_script_true_recording_and_replay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tape_path = dir.path().join("start-gate.ndjson");
        let plan_value = json!({
            "workflow": "start-gate-demo",
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "commands": {"noop": {"argv": ["echo", "never"]}}
        });
        let spec = PipelineSpec::from_plan_value(plan_value.clone(), &[]).expect("valid plan");
        let redactor = Arc::new(Redactor::default());
        record_before_script_run_started_true(&tape_path, &spec, &redactor).await;

        let raw = std::fs::read_to_string(&tape_path).expect("read tape");
        let entries: Vec<Value> = raw
            .lines()
            .map(|line| serde_json::from_str(line).expect("tape JSON"))
            .collect();
        assert!(!entries.iter().any(|e| e["type"] == "call"), "{entries:?}");
        assert_eq!(
            entries.last().expect("terminal marker"),
            &json!({"type": "interrupted", "stage": "before_script", "run_started": true})
        );
        assert_before_script_replay_omits_started(&tape_path, plan_value, spec, redactor).await;
    }

    #[tokio::test]
    async fn sdk_replay_redactor_preserves_literal_redaction_marker_and_start_gate_before_script_true()
     {
        if let Ok(tape) = std::env::var(MARKER_REPLAY_CHILD_ENV) {
            run_sdk(SdkRunArgs {
                host: Some("python".to_owned()),
                replay: Some(PathBuf::from(tape)),
                record: None,
                resume: None,
            })
            .await
            .expect("strict replay with literal *** succeeds");
            return;
        }
        assert_marker_strict_replay_preserves_stars().await;
        assert_start_gate_before_script_true_recording_and_replay().await;
    }
}
