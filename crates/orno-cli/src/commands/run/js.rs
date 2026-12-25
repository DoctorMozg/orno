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
        Runtime::Sdk(Box::new(sdk_runtime)),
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

async fn run_prepared(
    signals: ShutdownSignals,
    runtime: Runtime<'_>,
    prepared: Prepared,
    flags: RunFlags,
) -> Result<()> {
    let shutdown = ShutdownRequest::new();
    let sdk_out = match &runtime {
        Runtime::File { .. } => None,
        Runtime::Sdk(sdk) => Some(sdk.session.out.clone()),
    };
    signals
        .drive_with_hook(
            &shutdown,
            move || {
                if let Some(out) = sdk_out {
                    out.trigger_shutdown();
                }
            },
            Box::pin(run_managed(&shutdown, runtime, prepared, flags)),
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
    mut runtime: Runtime<'_>,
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
        (Runtime::Sdk(sdk), None) => (sdk.session.run_id.clone(), clock_now_ms()),
        (Runtime::File { .. }, None) => (new_run_id(), clock_now_ms()),
    };
    let (file_out, sdk_out) = match &runtime {
        Runtime::File { .. } => (
            Some(Arc::new(
                FileOutput::stdout(shutdown.signal.clone())
                    .context("starting the file stdout writer")?,
            )),
            None,
        ),
        Runtime::Sdk(sdk) => (None, Some(sdk.session.out.clone())),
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
        Err(RunPreparationError::Setup { message }) if matches!(runtime, Runtime::Sdk(_)) => {
            let Runtime::Sdk(sdk) = runtime else {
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
                Runtime::Sdk(sdk) => {
                    let _ = (&mut sdk.session.disconnected).await;
                },
                Runtime::File { .. } => std::future::pending().await,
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
                    if let Runtime::File { vm, .. } = runtime {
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
        Runtime::File { vm, .. } => run.run(vm, &shutdown.signal).await,
        Runtime::Sdk(sdk) => {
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

#[cfg(test)]
mod workspace_loader_tests;

#[cfg(all(test, unix))]
mod tests;

#[cfg(test)]
mod sdk_tape_unit_tests;
