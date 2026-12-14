//! JS pipeline files: a sandboxed `QuickJS` VM that loads the pipeline module
//! and runs its `plan()` and `run()`.
//!
//! One VM lives on its own thread per load, because `QuickJS` values are not
//! `Send`; callers talk to it over channels. The engine types stay private
//! to this module, like `genai` behind `LlmTransport`.

mod host;
mod jail;
mod modules;
mod run;
mod vm;
mod watchdog;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::oneshot;

use crate::error::ScriptError;
use crate::events::Redactor;
use crate::pipeline::PipelineSpec;

use host::ConsolePolicy;
use jail::PipelineDir;
pub use jail::read_bounded_regular_file;
pub(crate) use run::Thrown;
pub use run::{
    CallRequest, ExternalReply, ExternalSettlement, HostCall, HostKind, RunParams, ScriptEvent,
    ScriptRun, SettlementDisposition,
};
use run::{Reply, RunLink, RunRequest};
pub(crate) use run::{SettlementGate, SettlementNotice};

/// Bounds on a script. Wall-clock and memory limits are the only thing
/// standing between a pipeline author's bug and a hung CI job.
#[derive(Debug, Clone)]
pub struct ScriptLimits {
    /// Loading the module, including its top-level code and imports.
    pub load_deadline: Duration,
    /// One `plan()` call.
    pub plan_deadline: Duration,
    /// VM heap limit. Deferred console storage is capped independently at this amount or 64 MiB,
    /// whichever is lower. An unlimited VM heap still has a 64 MiB deferred console cap.
    pub memory_bytes: usize,
    /// Stack limit of the VM.
    pub stack_bytes: usize,
}

impl Default for ScriptLimits {
    fn default() -> Self {
        Self {
            load_deadline: Duration::from_secs(5),
            plan_deadline: Duration::from_secs(5),
            memory_bytes: 64 * 1024 * 1024,
            stack_bytes: 1024 * 1024,
        }
    }
}

/// Names a pipeline file declares through `export const env` / `secrets`.
#[derive(Debug, Clone, Default)]
pub struct Declared {
    pub env: Vec<String>,
    pub secrets: Vec<String>,
    /// Whether the module exports a `run` function; `plan` alone loads.
    pub exports_run: bool,
}

/// A pre-read pipeline entry script bound to its raw-byte BLAKE3 digest and
/// root-anchored directory jail.
pub struct ScriptEntry {
    jail: PipelineDir,
    main: PathBuf,
    file: PathBuf,
    source: String,
    blake3: String,
}

impl std::fmt::Debug for ScriptEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptEntry")
            .field("file", &self.file)
            .field("main", &self.main)
            .field("blake3", &self.blake3)
            .field("source_len", &self.source.len())
            .finish_non_exhaustive()
    }
}

impl ScriptEntry {
    /// Read and pin an entry as in [`Self::read`] using Tokio's blocking pool.
    #[tracing::instrument(skip_all)]
    pub async fn read_async(file: &Path) -> Result<Self, ScriptError> {
        let file = file.to_path_buf();
        tokio::task::spawn_blocking(move || Self::read(&file))
            .await
            .map_err(|e| ScriptError::Engine(format!("entry read task failed: {e}")))?
    }

    /// Read a `.js` or `.mjs` entry script once as a bounded regular file,
    /// hash its exact raw bytes with BLAKE3, and pin its directory jail.
    pub fn read(file: &Path) -> Result<Self, ScriptError> {
        #[cfg(unix)]
        {
            Self::read_with_pre_root_open_hook(file, || {})
        }
        #[cfg(not(unix))]
        {
            ensure_script_extension(file)?;
            let io_err = |source| ScriptError::Io {
                path: file.display().to_string(),
                source,
            };
            let bytes = read_bounded_regular_file(file).map_err(io_err)?;
            let blake3 = blake3::hash(&bytes).to_hex().to_string();
            let source = String::from_utf8(bytes).map_err(|e| {
                io_err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid UTF-8: {e}"),
                ))
            })?;
            let (jail, main) = PipelineDir::from_verified_entry(file)?;
            Ok(Self {
                jail,
                main,
                file: file.to_path_buf(),
                source,
                blake3,
            })
        }
    }

    /// Read and anchor an entry script, running `after_parent_inspect` after
    /// capturing the expected parent directory identity and `before_root_open`
    /// immediately before opening the jail root directory descriptor.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn read_with_acquisition_hooks(
        file: &Path,
        after_parent_inspect: impl FnOnce(),
        before_root_open: impl FnOnce(),
    ) -> Result<Self, ScriptError> {
        ensure_script_extension(file)?;
        let io_err = |source| ScriptError::Io {
            path: file.display().to_string(),
            source,
        };
        let (jail, main, bytes) = PipelineDir::acquire_entry_with_hooks(
            file,
            after_parent_inspect,
            jail::read_bounded_regular_file_with_stat,
            before_root_open,
        )?;
        let blake3 = blake3::hash(&bytes).to_hex().to_string();
        let source = String::from_utf8(bytes).map_err(|e| {
            io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid UTF-8: {e}"),
            ))
        })?;
        Ok(Self {
            jail,
            main,
            file: file.to_path_buf(),
            source,
            blake3,
        })
    }

    /// Read and anchor an entry script, running `before_root_open` immediately
    /// before opening the jail root directory descriptor.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn read_with_pre_root_open_hook(
        file: &Path,
        before_root_open: impl FnOnce(),
    ) -> Result<Self, ScriptError> {
        Self::read_with_acquisition_hooks(file, || {}, before_root_open)
    }

    /// Lowercase hex BLAKE3 digest of the exact raw bytes read from disk.
    #[must_use]
    pub fn blake3(&self) -> &str {
        &self.blake3
    }
}

fn ensure_script_extension(file: &Path) -> Result<(), ScriptError> {
    let is_script = file
        .extension()
        .is_some_and(|ext| ext == "js" || ext == "mjs");
    if !is_script {
        return Err(ScriptError::NotAScript {
            path: file.display().to_string(),
        });
    }
    Ok(())
}

pub(crate) enum Response<T> {
    Sync(mpsc::Sender<T>),
    Async(oneshot::Sender<T>),
}

impl<T> Response<T> {
    fn send(self, value: T) -> Result<(), T> {
        match self {
            Self::Sync(tx) => tx.send(value).map_err(|error| error.0),
            Self::Async(tx) => tx.send(value),
        }
    }
}

pub(crate) enum Request {
    Plan {
        env: BTreeMap<String, String>,
        reply: Response<Result<Value, ScriptError>>,
    },
    AdmitConsole {
        policy: Box<ConsolePolicy>,
        subscriber: tracing::Dispatch,
        reply: Response<bool>,
    },
    Run(Box<RunRequest>),
    /// An answer to a host call of the running `run()`.
    Reply(Reply),
    /// Stop the specific `run()` identified by `epoch`.
    Abort {
        epoch: u64,
    },
    /// Wake a parked `run()` after a VM-wide [`ScriptVm::cancel`].
    CancelVm,
    /// Leave the request loop; sent when the owning `ScriptVm` drops.
    Shutdown,
}

/// A loaded pipeline module and the VM thread that owns it.
///
/// Clean requests reuse the realm. After dirty cleanup, bounded recovery rebuilds from pinned
/// startup inputs and attempts to replay and verify prior plan setup. When setup cannot be
/// verified, a successful explicit [`plan()`](Self::plan) on a fresh realm restores run access.
/// Recovery does not recreate arbitrary `JavaScript` state from the retired realm.
pub struct ScriptVm {
    requests: Option<mpsc::Sender<Request>>,
    thread: Option<JoinHandle<()>>,
    cancel: Arc<AtomicBool>,
    next_epoch: AtomicU64,
    declared: Declared,
    file: PathBuf,
    entry_blake3: String,
}

impl ScriptVm {
    /// Load the pipeline file and read its declared `env` and `secrets`.
    ///
    /// Errors: `NotAScript` for a path without a `.js`/`.mjs` extension,
    /// `ScriptError::Io` for an unreadable file, `ModuleRejected`
    /// for a forbidden import, `Exception` for a throw or syntax error,
    /// `Timeout` / `MemoryLimit` for a limit, `MissingExport` when `plan` is
    /// absent, `InvalidExport` for a malformed `env` or `secrets`.
    pub fn load(file: &Path, limits: &ScriptLimits) -> Result<Self, ScriptError> {
        let entry = ScriptEntry::read(file)?;
        Self::load_entry(entry, limits)
    }

    /// Evaluate a pre-read [`ScriptEntry`] under its already-pinned directory
    /// jail without reopening the entry file on disk.
    pub fn load_entry(entry: ScriptEntry, limits: &ScriptLimits) -> Result<Self, ScriptError> {
        let (ready, answer) = mpsc::channel();
        let mut vm = Self::start_thread(entry, limits, Response::Sync(ready))?;
        vm.declared = answer.recv().map_err(|_| ScriptError::VmUnavailable)??;
        Ok(vm)
    }

    /// Read and load a pipeline as in [`Self::load`] without blocking Tokio's scheduler.
    #[tracing::instrument(skip_all)]
    pub async fn load_async(file: &Path, limits: &ScriptLimits) -> Result<Self, ScriptError> {
        let entry = ScriptEntry::read_async(file).await?;
        Self::load_entry_async(entry, limits).await
    }

    /// Start the VM off the scheduler and await evaluation of the pinned entry.
    #[tracing::instrument(skip_all)]
    pub async fn load_entry_async(
        entry: ScriptEntry,
        limits: &ScriptLimits,
    ) -> Result<Self, ScriptError> {
        let (ready, answer) = oneshot::channel();
        let limits = limits.clone();
        let mut vm = tokio::task::spawn_blocking(move || {
            Self::start_thread(entry, &limits, Response::Async(ready))
        })
        .await
        .map_err(|e| ScriptError::Engine(format!("VM setup task failed: {e}")))??;
        vm.declared = answer.await.map_err(|_| ScriptError::VmUnavailable)??;
        Ok(vm)
    }

    fn start_thread(
        entry: ScriptEntry,
        limits: &ScriptLimits,
        ready: Response<Result<Declared, ScriptError>>,
    ) -> Result<Self, ScriptError> {
        let cancel = Arc::new(AtomicBool::new(false));
        let (requests, inbox) = mpsc::channel();
        let boot = vm::Boot {
            jail: entry.jail,
            main: entry.main,
            source: entry.source,
            limits: limits.clone(),
            cancel: Arc::clone(&cancel),
        };
        let thread = std::thread::Builder::new()
            .name("orno-js".to_string())
            .stack_size(vm::THREAD_STACK_BYTES)
            .spawn(move || vm::run(boot, ready, &inbox))
            .map_err(|e| ScriptError::Engine(format!("cannot start the VM thread: {e}")))?;

        Ok(Self {
            requests: Some(requests),
            thread: Some(thread),
            cancel,
            next_epoch: AtomicU64::new(0),
            declared: Declared::default(),
            file: entry.file,
            entry_blake3: entry.blake3,
        })
    }

    /// Lowercase hex BLAKE3 digest of the loaded entry script's raw bytes.
    #[must_use]
    pub fn entry_blake3(&self) -> &str {
        &self.entry_blake3
    }

    /// Release console snapshots only after the caller has accepted the plan
    /// and any recording preflight. The policy applies to subsequent logs too.
    /// If recovery requires an explicit replacement plan, admit that plan again.
    /// If the deferred buffer fills, admission reports the number of later records omitted.
    pub fn admit_console(&self, spec: &PipelineSpec, redactor: &Arc<Redactor>) {
        let (reply, answer) = mpsc::channel();
        if let Some(hide_path) =
            self.request_console_admission(spec, redactor, Response::Sync(reply))
            && answer.recv().unwrap_or(false)
        {
            self.trace_admission(hide_path, redactor);
        }
    }

    /// Admit deferred console output as in [`Self::admit_console`] and await the flush.
    #[tracing::instrument(skip_all)]
    pub async fn admit_console_async(&self, spec: &PipelineSpec, redactor: &Arc<Redactor>) {
        let (reply, answer) = oneshot::channel();
        if let Some(hide_path) =
            self.request_console_admission(spec, redactor, Response::Async(reply))
            && answer.await.unwrap_or(false)
        {
            self.trace_admission(hide_path, redactor);
        }
    }

    fn request_console_admission(
        &self,
        spec: &PipelineSpec,
        redactor: &Arc<Redactor>,
        reply: Response<bool>,
    ) -> Option<bool> {
        let requests = self.requests.as_ref()?;
        let middleware = spec.middleware.resolve(None);
        let metadata_only = middleware.pii.is_none()
            && spec.agents.values().any(|agent| {
                spec.middleware
                    .resolve(Some(&agent.middleware))
                    .pii
                    .is_some()
            });
        let hide_path = metadata_only || middleware.pii.is_some();
        let policy = ConsolePolicy {
            middleware,
            redactor: Arc::clone(redactor),
            metadata_only,
        };
        let request = Request::AdmitConsole {
            policy: Box::new(policy),
            subscriber: tracing::dispatcher::get_default(Clone::clone),
            reply,
        };
        requests.send(request).ok()?;
        Some(hide_path)
    }

    fn trace_admission(&self, hide_path: bool, redactor: &Redactor) {
        let env = self.declared.env.len();
        let secrets = self.declared.secrets.len();
        if hide_path {
            tracing::debug!(env, secrets, "pipeline module loaded");
        } else {
            let file = self.file.to_string_lossy();
            tracing::debug!(file = %redactor.redact(&file), env, secrets, "pipeline module loaded");
        }
    }

    /// Declared `env` / `secrets` exports and whether the module exports `run`.
    pub fn declared(&self) -> &Declared {
        &self.declared
    }

    /// Run `plan(ctx)` with `env` as `ctx.env` and return its result as JSON.
    /// `env` must hold exactly the declared names.
    ///
    /// Errors: the same limit and exception variants as `load`, plus
    /// `PlanResult` when the return value is a promise, `undefined`, or not
    /// JSON-serializable.
    pub fn plan(&self, env: BTreeMap<String, String>) -> Result<Value, ScriptError> {
        let (reply, answer) = mpsc::channel();
        self.request_plan(env, Response::Sync(reply))?;
        answer.recv().map_err(|_| ScriptError::VmUnavailable)?
    }

    /// Evaluate `plan(ctx)` as in [`Self::plan`] without blocking Tokio's scheduler.
    #[tracing::instrument(skip_all)]
    pub async fn plan_async(&self, env: BTreeMap<String, String>) -> Result<Value, ScriptError> {
        let (reply, answer) = oneshot::channel();
        self.request_plan(env, Response::Async(reply))?;
        answer.await.map_err(|_| ScriptError::VmUnavailable)?
    }

    fn request_plan(
        &self,
        env: BTreeMap<String, String>,
        reply: Response<Result<Value, ScriptError>>,
    ) -> Result<(), ScriptError> {
        self.requests
            .as_ref()
            .ok_or(ScriptError::VmUnavailable)?
            .send(Request::Plan { env, reply })
            .map_err(|_| ScriptError::VmUnavailable)
    }

    /// Start `run(ctx)` and return the channel its host calls arrive on.
    ///
    /// The script executes on the VM thread; this returns at once. Each call
    /// gets its own run epoch and cancellation token so aborting one run does
    /// not poison the VM for a later run. Clean runs share the loaded JS realm.
    ///
    /// Errors: `ScriptError::VmUnavailable` when the VM thread is gone. If recovery
    /// could not verify the prior plan setup, the terminal event reports an engine
    /// error until a new [`plan()`](Self::plan) succeeds.
    pub fn run(&self, params: RunParams) -> Result<ScriptRun, ScriptError> {
        let requests = self.requests.as_ref().ok_or(ScriptError::VmUnavailable)?;
        let epoch = self.next_epoch.fetch_add(1, Ordering::Relaxed) + 1;
        let run_cancel = Arc::new(AtomicBool::new(false));
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let link = RunLink {
            epoch,
            events,
            requests: requests.clone(),
        };
        requests
            .send(Request::Run(Box::new(RunRequest {
                epoch,
                params,
                link,
                cancel: Arc::clone(&run_cancel),
            })))
            .map_err(|_| ScriptError::VmUnavailable)?;
        Ok(ScriptRun::vm(epoch, receiver, requests.clone(), run_cancel))
    }

    /// Permanently cancel this VM, interrupting any active or subsequent run.
    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Relaxed);
        if let Some(requests) = &self.requests
            && requests.send(Request::CancelVm).is_err()
        {
            tracing::debug!("the VM thread had already stopped");
        }
    }

    /// The flag behind [`ScriptVm::cancel`], for a test thread that cannot hold
    /// the VM while a call is in flight.
    #[cfg(test)]
    pub(crate) fn cancel_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel)
    }
}

impl Drop for ScriptVm {
    fn drop(&mut self) {
        // A `ScriptRun` or an unanswered `HostCall` may still hold a sender,
        // so closing ours would not wake the VM thread.
        self.cancel.store(true, Ordering::Relaxed);
        if let Some(requests) = self.requests.take()
            && requests.send(Request::Shutdown).is_err()
        {
            tracing::debug!("the VM thread had already stopped");
        }
        if let Some(thread) = self.thread.take() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                drop(runtime.spawn_blocking(move || join(thread)));
            } else {
                join(thread);
            }
        }
    }
}

fn join(thread: JoinHandle<()>) {
    if thread.join().is_err() {
        tracing::error!("the JS VM thread panicked");
    }
}

#[cfg(test)]
mod run_tests;
#[cfg(test)]
mod tests;
