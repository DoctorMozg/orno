//! Host abstraction separating file-mode and SDK-mode managed run lifecycles.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use orno_core::events::{EventSink, Redactor};
use orno_core::execution::{
    ManagedHooks, PreparedRun, ReplayTape, RunCompletion, RunPreparationError, RunRecordingError,
    ScriptRunOutcome, TapeHost, TapeRecorder, new_run_id,
};
use orno_core::pipeline::PipelineSpec;
use orno_core::script::ScriptVm;
use orno_core::tool::CallbackHub;

use super::super::file_output::FileOutput;
use super::super::mcp::{check_startup_output, report_startup_interrupt};
use super::super::sdk_out::SdkOut;
use super::super::shared::{STREAM_WRITE_FAILED, finish_script_run};
use super::super::{flags::RunFlags, sdk};
use super::sdk_replay::{ManagedBridgeSlots, finish_sdk_outcome};
use super::tape::{
    AdmittedTape, PreflightMeta, RecorderRequest, SdkPreflightFailure, SdkTapeRequest,
    admit_file_tape, admit_sdk_tape, handle_sdk_preflight_failure, open_file_recorder,
    open_sdk_recorder,
};
use crate::commands::{ShutdownRequest, progress::with_progress};

fn clock_now_ms() -> f64 {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    // A millisecond count fits an f64 mantissa for any realistic date.
    #[expect(clippy::cast_precision_loss, reason = "ms since the epoch fits f64")]
    let ms = since_epoch.as_millis() as f64;
    ms
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartupAbort {
    Signal,
    Disconnected,
    BrokenOutput,
}

pub(super) struct SdkRuntime {
    pub(super) session: sdk::Session,
    pub(super) host: Option<TapeHost>,
    pub(super) record: Option<PathBuf>,
    pub(super) resume: Option<ReplayTape>,
    pub(super) preliminary: Redactor,
}

#[cfg(test)]
impl SdkRuntime {
    pub(super) fn for_test(session: sdk::Session) -> Box<Self> {
        Box::new(Self {
            session,
            host: None,
            record: None,
            resume: None,
            preliminary: Redactor::default(),
        })
    }
}

/// Pre-output managed host selected by either `orno run` or `orno sdk-run`.
pub(super) enum RunHost<'a> {
    File {
        path: &'a Path,
        vm: &'a ScriptVm,
        entry_blake3: &'a str,
    },
    Sdk(Box<SdkRuntime>),
}

impl<'a> RunHost<'a> {
    pub(super) fn shutdown_out(&self) -> Option<SdkOut> {
        match self {
            Self::File { .. } => None,
            Self::Sdk(sdk) => Some(sdk.session.out.clone()),
        }
    }

    pub(super) async fn admit_tape(
        &mut self,
        plan: &PipelineSpec,
        env: &BTreeMap<String, String>,
        redactor: &Redactor,
        flags: &RunFlags,
    ) -> Result<AdmittedTape> {
        match self {
            Self::File { .. } => admit_file_tape(plan, redactor, flags).await,
            Self::Sdk(sdk) => admit_sdk_tape(
                SdkTapeRequest {
                    resume: sdk.resume.take(),
                    host: sdk.host,
                    has_record: sdk.record.is_some(),
                },
                plan,
                env,
                redactor,
            ),
        }
    }

    pub(super) fn run_identity(
        &self,
        resume: Option<&ReplayTape>,
        clock_ms: Option<f64>,
    ) -> (String, f64) {
        if let Some(tape) = resume {
            return (tape.header().run_id.clone(), tape.header().clock_ms);
        }
        let run_id = match self {
            Self::Sdk(sdk) => sdk.session.run_id.clone(),
            Self::File { .. } => new_run_id(),
        };
        let clock_ms = clock_ms.unwrap_or_else(clock_now_ms);
        (run_id, clock_ms)
    }

    pub(super) fn activate(
        self,
        shutdown: &ShutdownRequest,
        redactor: &Arc<Redactor>,
        progress: bool,
    ) -> Result<ActiveHost<'a>> {
        match self {
            Self::File {
                path,
                vm,
                entry_blake3,
            } => {
                let out = Arc::new(
                    FileOutput::stdout(shutdown.signal.clone())
                        .context("starting the file stdout writer")?,
                );
                let sink = with_progress(out.clone(), progress);
                Ok(ActiveHost::File(FileActive {
                    path,
                    vm,
                    entry_blake3,
                    out,
                    sink,
                }))
            },
            Self::Sdk(sdk) => {
                let sdk_sink =
                    sdk::SdkEventSink::new(sdk.session.out.clone(), Some(Arc::clone(redactor)));
                let sink = with_progress(sdk_sink.clone(), progress);
                Ok(ActiveHost::Sdk(Box::new(SdkActive {
                    sdk,
                    sdk_sink,
                    sink,
                })))
            },
        }
    }
}

pub(super) struct FileActive<'a> {
    path: &'a Path,
    vm: &'a ScriptVm,
    entry_blake3: &'a str,
    out: Arc<FileOutput>,
    sink: Arc<dyn EventSink>,
}

pub(super) struct SdkActive {
    sdk: Box<SdkRuntime>,
    sdk_sink: Arc<sdk::SdkEventSink>,
    sink: Arc<dyn EventSink>,
}

/// Host after opening its output stream and constructing its event sink.
pub(super) enum ActiveHost<'a> {
    File(FileActive<'a>),
    Sdk(Box<SdkActive>),
}

impl ActiveHost<'_> {
    pub(super) fn sink(&self) -> Arc<dyn EventSink> {
        match self {
            Self::File(file) => Arc::clone(&file.sink),
            Self::Sdk(sdk) => Arc::clone(&sdk.sink),
        }
    }

    pub(super) async fn handle_preflight_error(
        self,
        error: RunPreparationError,
        meta: PreflightMeta<'_>,
        shutdown: &ShutdownRequest,
    ) -> anyhow::Error {
        match (self, error) {
            (Self::Sdk(active), RunPreparationError::Setup { message }) => {
                handle_sdk_preflight_failure(
                    SdkPreflightFailure {
                        raw_message: message,
                        setup_redactor: active.sdk.preliminary.combined_with(meta.redactor),
                        record: active.sdk.record,
                        host: active.sdk.host,
                        meta,
                    },
                    shutdown,
                )
                .await
            },
            (_, err) => err.into(),
        }
    }

    pub(super) async fn open_recorder(
        &self,
        req: RecorderRequest<'_>,
    ) -> Result<Option<Arc<TapeRecorder>>> {
        match self {
            Self::File(file) => {
                open_file_recorder(file.path, file.entry_blake3, file.vm, &file.sink, req).await
            },
            Self::Sdk(active) => {
                open_sdk_recorder(
                    active.sdk.record.as_deref(),
                    active.sdk.host,
                    &active.sdk_sink,
                    req,
                )
                .await
            },
        }
    }

    pub(super) fn arm_deadline(&self, deadline: tokio::time::Instant) {
        if let Self::Sdk(active) = self {
            active.sdk.session.out.set_deadline(deadline);
        }
    }

    pub(super) async fn wait_startup_abort(
        &mut self,
        shutdown: &ShutdownRequest,
        abort: &Cell<Option<StartupAbort>>,
    ) {
        let source = match self {
            Self::File(file) => {
                let broken = async {
                    while !file.out.streaming_sink().is_broken() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                };
                tokio::select! {
                    biased;
                    () = shutdown.signal.cancelled() => StartupAbort::Signal,
                    () = broken => StartupAbort::BrokenOutput,
                }
            },
            Self::Sdk(active) => {
                let out = &active.sdk.session.out;
                tokio::select! {
                    biased;
                    () = shutdown.signal.cancelled() => StartupAbort::Signal,
                    _ = &mut active.sdk.session.disconnected => StartupAbort::Disconnected,
                    () = out.broken() => StartupAbort::BrokenOutput,
                }
            },
        };
        abort.set(Some(source));
    }

    pub(super) async fn handle_startup_cancel(
        &self,
        recording_error: Option<RunRecordingError>,
        abort: Option<StartupAbort>,
        run_id: &str,
        shutdown: &ShutdownRequest,
    ) -> anyhow::Error {
        if let Some(error) = recording_error {
            tracing::error!(
                target: "orno::commands::run::js",
                %error,
                "recording finalization failed"
            );
        }
        match abort.expect("startup cancellation source") {
            StartupAbort::Signal => {
                if let Self::File(file) = self {
                    file.vm.cancel();
                }
                report_startup_interrupt(&self.sink(), run_id, shutdown.interrupted())
                    .await
                    .into()
            },
            StartupAbort::Disconnected => {
                anyhow!("SDK client disconnected before the callback started")
            },
            StartupAbort::BrokenOutput => anyhow!(STREAM_WRITE_FAILED),
        }
    }

    pub(super) async fn check_startup_output(&self, run: PreparedRun) -> Result<PreparedRun> {
        let streaming_sink = match self {
            Self::File(file) => Some(file.out.streaming_sink()),
            Self::Sdk(_) => None,
        };
        check_startup_output(run, streaming_sink).await
    }

    pub(super) async fn execute(
        self,
        run: PreparedRun,
        shutdown: &ShutdownRequest,
        redactor: Arc<Redactor>,
        callbacks: Option<Arc<CallbackHub>>,
    ) -> (RunCompletion, HostOutput) {
        match self {
            Self::File(file) => {
                let completion = run.run(file.vm, &shutdown.signal).await;
                (completion, HostOutput::File(file.out))
            },
            Self::Sdk(active) => {
                let out = active.sdk.session.out.clone();
                let sdk_hooks = active.sdk.session.hooks.clone();
                let session = active.sdk.session;
                let sdk_sink = Arc::clone(&active.sdk_sink);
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
                let completion = run.run_with_drain(&shutdown.signal, hooks).await;
                (
                    completion,
                    HostOutput::Sdk {
                        out,
                        sink: active.sdk_sink,
                    },
                )
            },
        }
    }
}

/// Output handle retained after execution to flush and report the final outcome.
pub(super) enum HostOutput {
    File(Arc<FileOutput>),
    Sdk {
        out: SdkOut,
        sink: Arc<sdk::SdkEventSink>,
    },
}

impl HostOutput {
    pub(super) async fn finish(self, outcome: ScriptRunOutcome) -> Result<()> {
        match self {
            Self::File(out) => {
                if out.terminal_timed_out() {
                    bail!(STREAM_WRITE_FAILED);
                }
                finish_script_run(out.streaming_sink(), &outcome)
            },
            Self::Sdk { out, sink } => finish_sdk_outcome(&out, &sink, outcome).await,
        }
    }
}
