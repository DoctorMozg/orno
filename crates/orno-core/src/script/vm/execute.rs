//! Driving `run(ctx)` on the VM thread, settling host replies, and reading outcomes.

use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

use rquickjs::{Ctx, Object, Value};
use serde_json::Value as Json;

use crate::error::ScriptError;

use super::super::Request;
use super::super::run::{RunParams, RunRequest, Thrown};
use super::guards::{Guards, Phase, SavedFailure};
use super::load::namespace_function;
use super::realm::{Loaded, Realm, retire_phase};

macro_rules! vm_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::script::vm", tracing::Level::DEBUG, $($tt)*)
    };
}

/// What `drive_run` ended with. `shutdown` means the VM must stop serving.
struct RunEnd {
    result: Result<Option<Json>, ScriptError>,
    thrown: Option<Thrown>,
    shutdown: bool,
}

impl RunEnd {
    fn done(result: Result<Option<Json>, ScriptError>) -> Self {
        Self {
            result,
            thrown: None,
            shutdown: false,
        }
    }
}

/// Run `run(ctx)` to completion and report it on the run's channel. Returns
/// `(keep_serving, realm_clean)`: `keep_serving == false` means the VM was
/// told to shut down, and `realm_clean == false` means leftover cleanup did
/// not finish cleanly so the realm should be rebuilt.
pub(super) fn run_script(
    realm: &Realm,
    inbox: &Receiver<Request>,
    run: &RunRequest,
) -> (bool, bool) {
    let Some(loaded) = realm.loaded.as_ref() else {
        run.link.finish(Err(ScriptError::Cancelled), None);
        return (true, false);
    };
    realm
        .guards
        .watchdog
        .arm_run(run.params.timeout, Arc::clone(&run.cancel));
    *loaded.host_state.run.borrow_mut() = Some(run.link.clone());
    let mut end = drive_run(realm, loaded, inbox, run);
    let memory_failure = matches!(&end.result, Err(ScriptError::MemoryLimit { .. }));
    // Accept the outcome only after active jobs and error inspection are finished.
    let watchdog = &realm.guards.watchdog;
    let interruption = if watchdog.cancelled() {
        Some(ScriptError::Cancelled)
    } else if watchdog.expired() {
        Some(realm.guards.timeout_error(Phase::Run(run.params.timeout)))
    } else {
        None
    };
    if let Some(error) = interruption {
        end.result = Err(error);
        end.thrown = None;
    }
    *loaded.host_state.run.borrow_mut() = None;
    realm.guards.watchdog.disarm();
    let exhausted = memory_failure && realm.guards.heap_requires_rebuild();
    let clean = end.shutdown || (!exhausted && retire_phase(realm, loaded));
    run.link.finish(end.result, end.thrown);
    (!end.shutdown, clean)
}

enum StartTurn {
    Started,
    Invalid(ScriptError),
    Failure(SavedFailure),
}

enum PollTurn {
    Pending,
    End(RunEnd),
    Failure(SavedFailure),
}

fn poll_run_turn(realm: &Realm, loaded: &Loaded, phase: Phase) -> Option<RunEnd> {
    let poll = realm.context().with(|ctx| {
        let watchdog = &realm.guards.watchdog;
        if watchdog.cancelled() || watchdog.expired() {
            return PollTurn::Pending;
        }
        if let Err(job) = ctx.drain_jobs() {
            return PollTurn::Failure(SavedFailure::from_job(&ctx, &job));
        }
        if watchdog.cancelled() || watchdog.expired() {
            return PollTurn::Pending;
        }
        match read_outcome(&ctx, loaded, &realm.guards) {
            Ok(Some(end)) => {
                // The slot fallback can run finalization outside the first drain.
                if !watchdog.cancelled()
                    && !watchdog.expired()
                    && let Err(job) = ctx.drain_jobs()
                {
                    return PollTurn::Failure(SavedFailure::from_job(&ctx, &job));
                }
                PollTurn::End(end)
            },
            Ok(None) => PollTurn::Pending,
            Err(e) => PollTurn::Failure(SavedFailure::from_error(&ctx, e)),
        }
    });
    match poll {
        PollTurn::Failure(failure) => Some(RunEnd::done(Err(realm.guards.classify(
            realm.context(),
            failure,
            phase,
        )))),
        PollTurn::End(end) => Some(end),
        PollTurn::Pending => None,
    }
}

fn drive_run(
    realm: &Realm,
    loaded: &Loaded,
    inbox: &Receiver<Request>,
    run: &RunRequest,
) -> RunEnd {
    let params = &run.params;
    let phase = Phase::Run(params.timeout);

    if realm.guards.watchdog.cancelled() {
        return RunEnd::done(Err(ScriptError::Cancelled));
    }
    let started = realm
        .context()
        .with(|ctx| match start_run(&ctx, loaded, params) {
            Ok(Ok(())) => StartTurn::Started,
            Ok(Err(e)) => StartTurn::Invalid(e),
            Err(e) => StartTurn::Failure(SavedFailure::from_error(&ctx, e)),
        });
    match started {
        StartTurn::Started => {},
        StartTurn::Invalid(e) => return RunEnd::done(Err(e)),
        StartTurn::Failure(failure) => {
            return RunEnd::done(Err(realm.guards.classify(realm.context(), failure, phase)));
        },
    }

    loop {
        if let Some(end) = poll_run_turn(realm, loaded, phase) {
            return end;
        }

        let request = match recv_run_request(&realm.guards, inbox, params.timeout) {
            NextEvent::Request(request) => request,
            NextEvent::End(end) => return end,
        };
        if let Some(end) = handle_run_request(realm, loaded, run, request) {
            return end;
        }
    }
}

enum NextEvent {
    Request(Request),
    End(RunEnd),
}

fn recv_run_request(guards: &Guards, inbox: &Receiver<Request>, timeout: Duration) -> NextEvent {
    if guards.watchdog.cancelled() {
        return NextEvent::End(RunEnd::done(Err(ScriptError::Cancelled)));
    }
    let shutdown = || {
        NextEvent::End(RunEnd {
            result: Err(ScriptError::Cancelled),
            thrown: None,
            shutdown: true,
        })
    };
    let timed_out = || {
        let err = if guards.watchdog.cancelled() {
            ScriptError::Cancelled
        } else {
            ScriptError::Timeout {
                phase: "run()",
                limit: timeout,
            }
        };
        NextEvent::End(RunEnd::done(Err(err)))
    };
    match guards.watchdog.remaining() {
        Some(Duration::ZERO) => timed_out(),
        Some(remaining) => match inbox.recv_timeout(remaining) {
            Ok(request) => NextEvent::Request(request),
            Err(RecvTimeoutError::Timeout) => timed_out(),
            Err(RecvTimeoutError::Disconnected) => shutdown(),
        },
        None => inbox.recv().map_or_else(|_| shutdown(), NextEvent::Request),
    }
}

fn handle_run_request(
    realm: &Realm,
    loaded: &Loaded,
    run: &RunRequest,
    request: Request,
) -> Option<RunEnd> {
    let phase = Phase::Run(run.params.timeout);
    match request {
        Request::Reply(reply) if reply.epoch != run.epoch => {
            vm_debug!(
                stale.epoch = reply.epoch,
                active.epoch = run.epoch,
                call.id = reply.id,
                "ignoring stale host-call reply from an earlier run"
            );
            None
        },
        Request::Reply(reply) => {
            let failure = realm.context().with(|ctx| {
                let settle = match loaded.prelude.settle.clone().restore(&ctx) {
                    Ok(f) => f,
                    Err(e) => return Some(SavedFailure::from_error(&ctx, e)),
                };
                settle
                    .call::<_, ()>((reply.id, reply.ok, reply.json))
                    .err()
                    .map(|e| SavedFailure::from_error(&ctx, e))
            });
            failure.map(|f| RunEnd::done(Err(realm.guards.classify(realm.context(), f, phase))))
        },
        Request::Abort { epoch } if epoch != run.epoch => {
            vm_debug!(
                stale.epoch = epoch,
                active.epoch = run.epoch,
                "ignoring stale abort from an earlier run"
            );
            None
        },
        Request::Abort { .. } | Request::CancelVm => {
            Some(RunEnd::done(Err(ScriptError::Cancelled)))
        },
        Request::Shutdown => Some(RunEnd {
            result: Err(ScriptError::Cancelled),
            thrown: None,
            shutdown: true,
        }),
        Request::Plan { reply, .. } => {
            let busy = ScriptError::Engine("run() is executing; plan() must come first".into());
            if reply.send(Err(busy)).is_err() {
                vm_debug!("plan() caller stopped waiting");
            }
            None
        },
        Request::Run(other) => {
            let busy = ScriptError::Engine("a run is already executing".into());
            other.link.finish(Err(busy), None);
            None
        },
        Request::AdmitConsole { reply, .. } => {
            if reply.send(()).is_err() {
                vm_debug!("console admission caller stopped waiting");
            }
            None
        },
    }
}

/// Reseed the sandbox, build the run's `ctx` and queue `run(ctx)`. The outer
/// `Result` is the engine's, the inner one is about the module's exports.
fn start_run(
    ctx: &Ctx<'_>,
    loaded: &Loaded,
    params: &RunParams,
) -> rquickjs::Result<Result<(), ScriptError>> {
    let namespace = loaded.namespace.clone().restore(ctx)?;
    let run_fn = match namespace_function(&namespace, "run")? {
        Ok(f) => f,
        Err(e) => return Ok(Err(e)),
    };
    let digest = blake3::hash(params.run_id.as_bytes());
    let seed = u32::from_le_bytes([
        digest.as_bytes()[0],
        digest.as_bytes()[1],
        digest.as_bytes()[2],
        digest.as_bytes()[3],
    ]);
    loaded
        .prelude
        .configure
        .clone()
        .restore(ctx)?
        .call::<_, ()>((params.clock_ms, seed))?;

    let env = Object::new(ctx.clone())?;
    for (key, value) in &params.env {
        env.set(key.as_str(), value.as_str())?;
    }
    let run_ctx: Object = loaded.prelude.make_run_ctx.clone().restore(ctx)?.call((
        env,
        params.run_id.as_str(),
        params.agents.clone(),
        params.commands.clone(),
        params.worktrees,
    ))?;
    loaded
        .prelude
        .start_run
        .clone()
        .restore(ctx)?
        .call::<_, ()>((run_fn, run_ctx))?;
    Ok(Ok(()))
}

/// `Some` once `run()` has settled: its JSON (`None` for `undefined` or
/// `null`), or why it failed.
fn read_outcome(
    ctx: &Ctx<'_>,
    loaded: &Loaded,
    guards: &Guards,
) -> rquickjs::Result<Option<RunEnd>> {
    let value: Value = loaded.prelude.take_outcome.clone().restore(ctx)?.call(())?;
    let Some(outcome) = value.as_object() else {
        return Ok(None);
    };
    let ok: bool = outcome.get("ok")?;
    if ok {
        let json: Option<String> = outcome.get("json")?;
        return Ok(Some(RunEnd::done(match json {
            None => Ok(None),
            Some(text) => serde_json::from_str::<Json>(&text)
                .map(|v| (!v.is_null()).then_some(v))
                .map_err(|e| ScriptError::RunResult {
                    reason: e.to_string(),
                }),
        })));
    }
    let invalid: Option<String> = outcome.get("invalid")?;
    if let Some(reason) = invalid {
        return Ok(Some(RunEnd::done(Err(ScriptError::RunResult { reason }))));
    }
    if let Some(rejected) = outcome.get::<_, Option<Object>>("rejected")? {
        let importer: String = rejected.get("importer")?;
        let specifier: String = rejected.get("specifier")?;
        let reason: String = rejected.get("reason")?;
        return Ok(Some(RunEnd::done(Err(ScriptError::ModuleRejected {
            importer,
            specifier,
            reason,
        }))));
    }
    if outcome
        .get::<_, Value>("allocationError")?
        .is_uncatchable_error()
    {
        return Ok(Some(RunEnd::done(Err(guards.memory_error()))));
    }
    let message: String = outcome.get("message")?;
    let stack: String = outcome.get("stack")?;
    let thrown_json: Option<String> = outcome.get("thrown_json")?;
    let opaque_throw: Option<bool> = outcome.get("opaque_throw")?;
    let mut end = RunEnd::done(Err(ScriptError::Exception { message, stack }));
    if let Some(json) = thrown_json {
        end.thrown = Some(serde_json::from_str(&json).map_or(Thrown::Opaque, Thrown::Json));
    } else if opaque_throw == Some(true) {
        end.thrown = Some(Thrown::Opaque);
    }
    Ok(Some(end))
}
