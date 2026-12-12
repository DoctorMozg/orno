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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::Value;

use crate::error::ScriptError;
use crate::events::Redactor;
use crate::pipeline::PipelineSpec;

use host::ConsolePolicy;
use jail::PipelineDir;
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
    /// Heap limit of the VM.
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

pub(crate) enum Request {
    Plan {
        env: BTreeMap<String, String>,
        reply: mpsc::Sender<Result<Value, ScriptError>>,
    },
    AdmitConsole {
        policy: Box<ConsolePolicy>,
        subscriber: tracing::Dispatch,
        reply: mpsc::Sender<bool>,
    },
    Run(Box<RunRequest>),
    /// An answer to a host call of the running `run()`.
    Reply(Reply),
    /// Stop the running `run()`.
    Abort,
    /// Leave the request loop; sent when the owning `ScriptVm` drops.
    Shutdown,
}

/// A loaded pipeline module and the VM thread that owns it.
pub struct ScriptVm {
    requests: Option<mpsc::Sender<Request>>,
    thread: Option<JoinHandle<()>>,
    cancel: Arc<AtomicBool>,
    declared: Declared,
    file: PathBuf,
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
        let is_script = file
            .extension()
            .is_some_and(|ext| ext == "js" || ext == "mjs");
        if !is_script {
            return Err(ScriptError::NotAScript {
                path: file.display().to_string(),
            });
        }
        let (jail, main) = PipelineDir::of_file(file)?;
        let cancel = Arc::new(AtomicBool::new(false));
        let (requests, inbox) = mpsc::channel();
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let boot = vm::Boot {
            jail,
            main,
            limits: limits.clone(),
            cancel: Arc::clone(&cancel),
        };
        let thread = std::thread::Builder::new()
            .name("orno-js".to_string())
            .stack_size(vm::THREAD_STACK_BYTES)
            .spawn(move || vm::run(&boot, &ready_tx, &inbox))
            .map_err(|e| ScriptError::Engine(format!("cannot start the VM thread: {e}")))?;

        let declared = match ready_rx.recv() {
            Ok(Ok(declared)) => declared,
            Ok(Err(e)) => {
                join(thread);
                return Err(e);
            },
            Err(_) => {
                join(thread);
                return Err(ScriptError::VmUnavailable);
            },
        };
        Ok(Self {
            requests: Some(requests),
            thread: Some(thread),
            cancel,
            declared,
            file: file.to_path_buf(),
        })
    }

    /// Release console snapshots only after the caller has accepted the plan
    /// and any recording preflight. The policy applies to subsequent logs too.
    pub fn admit_console(&self, spec: &PipelineSpec, redactor: &Arc<Redactor>) {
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
        let Some(requests) = &self.requests else {
            return;
        };
        let (reply, answer) = mpsc::channel();
        let request = Request::AdmitConsole {
            policy: Box::new(policy),
            subscriber: tracing::dispatcher::get_default(Clone::clone),
            reply,
        };
        let admitted = requests.send(request).is_ok() && answer.recv().unwrap_or(false);
        if admitted {
            let env = self.declared.env.len();
            let secrets = self.declared.secrets.len();
            if hide_path {
                tracing::debug!(env, secrets, "pipeline module loaded");
            } else {
                let file = self.file.to_string_lossy();
                tracing::debug!(file = %redactor.redact(&file), env, secrets, "pipeline module loaded");
            }
        }
    }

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
        let requests = self.requests.as_ref().ok_or(ScriptError::VmUnavailable)?;
        let (reply, answer) = mpsc::channel();
        requests
            .send(Request::Plan { env, reply })
            .map_err(|_| ScriptError::VmUnavailable)?;
        answer.recv().map_err(|_| ScriptError::VmUnavailable)?
    }

    /// Start `run(ctx)` and return the channel its host calls arrive on.
    ///
    /// The script executes on the VM thread; this returns at once. A VM runs
    /// one `run()`, so a second call after an abort or a limit breach fails
    /// with the same error the first one ended on.
    ///
    /// Errors: `ScriptError::VmUnavailable` when the VM thread is gone.
    pub fn run(&self, params: RunParams) -> Result<ScriptRun, ScriptError> {
        let requests = self.requests.as_ref().ok_or(ScriptError::VmUnavailable)?;
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let link = RunLink {
            events,
            requests: requests.clone(),
        };
        requests
            .send(Request::Run(Box::new(RunRequest { params, link })))
            .map_err(|_| ScriptError::VmUnavailable)?;
        Ok(ScriptRun::vm(
            receiver,
            requests.clone(),
            Arc::clone(&self.cancel),
        ))
    }

    /// Ask the running script to stop at its next interrupt check.
    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Relaxed);
    }

    /// The flag behind [`ScriptVm::cancel`], for a thread that cannot hold
    /// the VM while a call is in flight.
    pub fn cancel_flag(&self) -> Arc<AtomicBool> {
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
            join(thread);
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
