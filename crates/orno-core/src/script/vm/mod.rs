//! The VM thread: builds the sandboxed runtime, loads the pipeline module
//! and serves requests until the owning `ScriptVm` is dropped.

mod bootstrap;
mod execute;
mod guards;
#[cfg(test)]
mod guards_tests;
mod load;
mod plan;
mod realm;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Receiver;

use serde_json::Value as Json;

use crate::error::ScriptError;

use super::host::{ConsolePolicy, ScriptConsole};
use super::jail::PipelineDir;
use super::modules::{StartupInputs, StartupMode, StartupSnapshot};
use super::{Declared, Request, Response, ScriptLimits, trace_admission};
use execute::run_script;
use plan::{PlanHistory, observe_plan};
use realm::{Realm, declared_matches, snapshot_error};

/// The native stack of the VM thread. The engine is capped at 1 MiB, but
/// native callbacks and the regexp engine need room beyond that.
pub(crate) const THREAD_STACK_BYTES: usize = 4 * 1024 * 1024;

pub(crate) struct Boot {
    pub(crate) jail: PipelineDir,
    pub(crate) main: PathBuf,
    pub(crate) file: PathBuf,
    pub(crate) source: String,
    pub(crate) limits: ScriptLimits,
    pub(crate) cancel: Arc<AtomicBool>,
}

pub(crate) fn run(
    boot: Boot,
    ready: Response<Result<Declared, ScriptError>>,
    inbox: &Receiver<Request>,
) {
    let snapshot = match StartupSnapshot::new(
        boot.limits.memory_bytes,
        boot.main.capacity(),
        boot.source.capacity(),
    ) {
        Ok(snapshot) => Rc::new(RefCell::new(snapshot)),
        Err(reason) => {
            report_load_failure(ready, snapshot_error(reason));
            return;
        },
    };
    let startup = Rc::new(StartupInputs::new(
        Rc::clone(&snapshot),
        StartupMode::Record,
    ));
    let console = Rc::new(RefCell::new(ScriptConsole::new(boot.limits.memory_bytes)));
    let realm = match Realm::build(&boot, &startup, &console, false) {
        Ok(realm) => realm,
        Err(e) => {
            report_load_failure(ready, e);
            return;
        },
    };
    let Some(declared) = realm.loaded.as_ref().map(|l| l.declared.clone()) else {
        report_load_failure(
            ready,
            ScriptError::Engine("missing loaded module".to_string()),
        );
        return;
    };
    let initial_declared = declared.clone();
    if ready.send(Ok(declared)).is_err() {
        return;
    }
    let mut state = ServeState {
        boot,
        snapshot,
        initial_declared,
        realm: Some(realm),
        console,
        plans: PlanHistory::default(),
        rebuild_failure: None,
        unresolved: tracing::Dispatch::none(),
    };
    while let Ok(request) = inbox.recv() {
        if !state.handle_request(inbox, request) {
            break;
        }
    }
}

fn report_load_failure(ready: Response<Result<Declared, ScriptError>>, error: ScriptError) {
    if ready.send(Err(error)).is_err() {
        tracing::debug!("loader stopped waiting before the load failed");
    }
}

struct ServeState {
    boot: Boot,
    snapshot: Rc<RefCell<StartupSnapshot>>,
    initial_declared: Declared,
    realm: Option<Realm>,
    console: Rc<RefCell<ScriptConsole>>,
    plans: PlanHistory,
    rebuild_failure: Option<String>,
    unresolved: tracing::Dispatch,
}

impl ServeState {
    fn unavailable_error(&self) -> ScriptError {
        if self.boot.cancel.load(Ordering::Relaxed) {
            ScriptError::Cancelled
        } else if let Some(msg) = &self.rebuild_failure {
            ScriptError::Engine(msg.clone())
        } else {
            ScriptError::VmUnavailable
        }
    }

    fn rebuild(&mut self) {
        drop(self.realm.take());
        if self.boot.cancel.load(Ordering::Relaxed) {
            return;
        }
        let rebuilt = tracing::dispatcher::with_default(&self.unresolved, || self.rebuild_realm());
        match rebuilt {
            Ok((fresh, setup_failure)) => {
                self.realm = Some(fresh);
                self.rebuild_failure = setup_failure;
                if self.rebuild_failure.is_some() {
                    self.plans = PlanHistory::default();
                    self.console.borrow_mut().defer_until_admitted();
                    tracing::debug!("rebuilt script VM realm requires a new plan");
                } else {
                    self.plans.unrecorded_work = false;
                }
            },
            Err(ScriptError::Cancelled) => {},
            Err(err) => {
                // Keep tracing output static so unredacted paths or script messages never leak.
                tracing::warn!("failed to rebuild script VM realm after dirty cleanup");
                self.rebuild_failure = Some(format!("failed to rebuild JS realm: {err}"));
            },
        }
    }

    fn rebuild_realm(&self) -> Result<(Realm, Option<String>), ScriptError> {
        let mut realm = self.build_pinned_realm()?;
        let setup_failure = if let Some(failure) = &self.rebuild_failure {
            Some(failure.clone())
        } else if self.plans.unavailable {
            let reason = "accepted plan setup cannot be safely replayed";
            let error = snapshot_error(reason);
            Some(format!("failed to rebuild JS realm: {error}"))
        } else {
            match self.plans.restore(&realm) {
                Ok(()) => None,
                Err(ScriptError::Cancelled) => return Err(ScriptError::Cancelled),
                Err(err) => {
                    // Replay may have mutated the candidate before a mismatch was detected.
                    drop(realm);
                    realm = self.build_pinned_realm()?;
                    Some(format!("failed to rebuild JS realm: {err}"))
                },
            }
        };
        let loaded = realm.loaded.as_ref().expect("rebuilt realm loaded");
        loaded.host_state.replaying.set(false);
        Ok((realm, setup_failure))
    }

    fn build_pinned_realm(&self) -> Result<Realm, ScriptError> {
        let startup = Rc::new(StartupInputs::new(
            Rc::clone(&self.snapshot),
            StartupMode::Replay,
        ));
        let realm = Realm::build(&self.boot, &startup, &self.console, true)?;
        let loaded = realm.loaded.as_ref().expect("rebuilt realm loaded");
        if !declared_matches(&loaded.declared, &self.initial_declared) {
            return Err(snapshot_error("declared exports diverged"));
        }
        Ok(realm)
    }

    fn plan(&mut self, env: BTreeMap<String, String>) -> (Result<Json, ScriptError>, bool) {
        let Some(active) = &self.realm else {
            return (Err(self.unavailable_error()), true);
        };
        let observed = tracing::dispatcher::with_default(&self.unresolved, || {
            observe_plan(active, &env, active.guards.limits.plan_deadline)
        });
        if let Ok(spec) = &observed.result {
            self.plans.record(env, observed.inputs, spec);
            self.rebuild_failure = None;
        } else {
            // A failed plan may have mutated the old realm before throwing.
            self.plans.unrecorded_work = true;
        }
        (observed.result, observed.clean)
    }

    fn admit_console(&self, policy: Box<ConsolePolicy>, subscriber: &tracing::Dispatch) {
        if self.realm.is_none() || self.rebuild_failure.is_some() {
            return;
        }
        let hide_path = policy.metadata_only || policy.middleware.pii.is_some();
        let redactor = Arc::clone(&policy.redactor);
        if self.console.borrow_mut().admit(policy, subscriber) {
            tracing::dispatcher::with_default(subscriber, || {
                trace_admission(
                    &self.boot.file,
                    &self.initial_declared,
                    hide_path,
                    &redactor,
                );
            });
        }
    }

    fn handle_request(&mut self, inbox: &Receiver<Request>, request: Request) -> bool {
        match request {
            Request::Plan { env, reply } => {
                let (result, clean) = self.plan(env);
                if reply.send(result).is_err() {
                    tracing::debug!("plan() caller stopped waiting");
                }
                if !clean {
                    self.rebuild();
                }
            },
            Request::AdmitConsole {
                policy,
                subscriber,
                reply,
            } => {
                self.admit_console(policy, &subscriber);
                if reply.send(()).is_err() {
                    tracing::debug!("console admission caller stopped waiting");
                }
            },
            Request::Run(run) => {
                let (keep_serving, clean) = if let Some(active) = self.realm.as_ref()
                    && self.rebuild_failure.is_none()
                {
                    self.plans.unrecorded_work = true;
                    run_script(active, inbox, &run)
                } else {
                    run.link.finish(Err(self.unavailable_error()), None);
                    (true, true)
                };
                if !keep_serving {
                    return false;
                }
                if !clean {
                    self.rebuild();
                }
            },
            Request::Shutdown => return false,
            Request::Reply(_) | Request::Abort { .. } | Request::CancelVm => {
                tracing::debug!("ignoring a run message while no run is active");
            },
        }
        true
    }
}
