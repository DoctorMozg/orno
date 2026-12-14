//! The VM thread: builds the sandboxed runtime, loads the pipeline module
//! and serves requests until the owning `ScriptVm` is dropped.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use rquickjs::promise::PromiseState;
use rquickjs::{Context, Ctx, Exception, Function, JobError, Object, Persistent, Runtime, Value};
use serde_json::Value as Json;

use crate::error::ScriptError;
use crate::pipeline::spec::is_secret_name;

use super::host::{ConsolePolicy, HostState, ScriptConsole, build_orno_host, build_prelude_host};
use super::jail::PipelineDir;
use super::modules::{
    JailLoader, JailResolver, MakeRejectionSlot, ORNO_SOURCE, ORNO_SPECIFIER, Rejection,
    StartupInputs, StartupMode, StartupSnapshot, declare_source,
};
use super::run::{RunParams, RunRequest, Thrown};
use super::watchdog::Watchdog;
use super::{Declared, Request, Response, ScriptLimits, trace_admission};

/// The native stack of the VM thread. The engine is capped at 1 MiB, but
/// native callbacks and the regexp engine need room beyond that.
pub(crate) const THREAD_STACK_BYTES: usize = 4 * 1024 * 1024;

/// `Date` reads as the epoch and `Math.random` starts from this seed in
/// validate and plan, so two runs of one pipeline plan identically.
const PLAN_CLOCK_MS: f64 = 0.0;
const PLAN_RNG_SEED: u32 = 0x4f52_4e4f;
const PLAN_RUN_ID: &str = "plan";

const PRELUDE: &str = include_str!("prelude.js");

pub(crate) struct Boot {
    pub(crate) jail: PipelineDir,
    pub(crate) main: PathBuf,
    pub(crate) file: PathBuf,
    pub(crate) source: String,
    pub(crate) limits: ScriptLimits,
    pub(crate) cancel: Arc<AtomicBool>,
}

const HEADROOM_BYTES: usize = 256 * 1024;

/// Temporarily raises `QuickJS`'s memory limit during internal error
/// classification and post-run teardown so already-exhausted heaps do not fail
/// cleanup or error inspection. Always constructed outside `Context::with`.
#[must_use]
struct MemoryHeadroomGuard<'a> {
    runtime: &'a Runtime,
    restore_bytes: usize,
}

impl<'a> MemoryHeadroomGuard<'a> {
    fn enter(runtime: &'a Runtime, base_bytes: usize) -> Self {
        let limit = if base_bytes == 0 {
            0
        } else {
            base_bytes.saturating_add(HEADROOM_BYTES)
        };
        runtime.set_memory_limit(limit);
        Self {
            runtime,
            restore_bytes: base_bytes,
        }
    }
}

impl Drop for MemoryHeadroomGuard<'_> {
    fn drop(&mut self) {
        self.runtime.set_memory_limit(self.restore_bytes);
    }
}

enum SavedFailure {
    Error(rquickjs::Error),
    Value {
        value: Persistent<Value<'static>>,
        is_exception: bool,
    },
}

impl SavedFailure {
    fn from_error(ctx: &Ctx<'_>, error: rquickjs::Error) -> Self {
        if let rquickjs::Error::Exception = error {
            let value = ctx.catch();
            let is_exception = value
                .as_object()
                .and_then(|obj| Exception::from_object(obj.clone()))
                .is_some();
            Self::Value {
                value: Persistent::save(ctx, value),
                is_exception,
            }
        } else {
            Self::Error(error)
        }
    }

    fn from_job(ctx: &Ctx<'_>, job: &JobError) -> Self {
        match job.into_value(ctx) {
            Ok(value) => {
                let is_exception = value
                    .as_object()
                    .and_then(|obj| Exception::from_object(obj.clone()))
                    .is_some();
                Self::Value {
                    value: Persistent::save(ctx, value),
                    is_exception,
                }
            },
            Err(e) => Self::Error(e),
        }
    }

    fn discard(self, context: &Context) {
        if let Self::Value { value, .. } = self {
            context.with(|_| drop(value));
        }
    }
}

/// What the error classifier needs to explain a failure.
struct Guards {
    watchdog: Rc<Watchdog>,
    runtime: Runtime,
    make_rejection: MakeRejectionSlot,
    take_rejection: MakeRejectionSlot,
    limits: ScriptLimits,
    allocation_failed: Cell<bool>,
}

#[derive(Clone, Copy)]
enum Phase {
    Load,
    Plan,
    /// Carries the run's wall-clock limit for the error message.
    Run(Duration),
}

impl Guards {
    fn memory_error(&self) -> ScriptError {
        ScriptError::MemoryLimit {
            limit_bytes: self.limits.memory_bytes,
        }
    }

    fn heap_requires_rebuild(&self) -> bool {
        if self.allocation_failed.replace(false) {
            return true;
        }
        let limit = self.limits.memory_bytes;
        if limit == 0 {
            return false;
        }
        // An allocation error can unwind away its allocations before the next request.
        self.runtime.run_gc();
        let used = usize::try_from(self.runtime.memory_usage().malloc_size).unwrap_or_default();
        limit.saturating_sub(used) <= HEADROOM_BYTES.min(limit / 8)
    }

    fn take_matching_rejection<'js>(
        &self,
        ctx: &Ctx<'js>,
        value: &Value<'js>,
    ) -> Option<Rejection> {
        let _suspend = self.watchdog.suspend();
        let take_rejection = self.take_rejection.borrow().clone()?;
        let Ok(take_fn) = take_rejection.restore(ctx) else {
            return None;
        };
        let rej_obj = match take_fn.call::<_, Option<Object<'_>>>((value.clone(),)) {
            Ok(Some(obj)) => obj,
            Ok(None) => return None,
            Err(_) => {
                if ctx.has_exception() {
                    drop(ctx.catch());
                }
                return None;
            },
        };
        let importer = rej_obj.get::<_, String>("importer").ok()?;
        let specifier = rej_obj.get::<_, String>("specifier").ok()?;
        let reason = rej_obj.get::<_, String>("reason").ok()?;
        Some(Rejection {
            importer,
            specifier,
            reason,
        })
    }

    fn timeout_error(&self, phase: Phase) -> ScriptError {
        match phase {
            Phase::Load => ScriptError::Timeout {
                phase: "module load",
                limit: self.limits.load_deadline,
            },
            Phase::Plan => ScriptError::Timeout {
                phase: "plan()",
                limit: self.limits.plan_deadline,
            },
            Phase::Run(limit) => ScriptError::Timeout {
                phase: "run()",
                limit,
            },
        }
    }

    fn classify_value(
        &self,
        ctx: &Ctx<'_>,
        value: Persistent<Value<'static>>,
        is_exception: bool,
        phase: Phase,
    ) -> ScriptError {
        let Ok(value) = value.restore(ctx) else {
            return ScriptError::Engine("failed to inspect JS error".to_string());
        };
        let ex = if is_exception {
            value.clone().into_object().and_then(Exception::from_object)
        } else {
            None
        };
        if self.watchdog.cancelled() {
            return ScriptError::Cancelled;
        }
        if self.watchdog.expired() {
            return self.timeout_error(phase);
        }
        if let Some(Rejection {
            importer,
            specifier,
            reason,
        }) = self.take_matching_rejection(ctx, &value)
        {
            return ScriptError::ModuleRejected {
                importer,
                specifier,
                reason,
            };
        }
        let err = if let Some(ex) = ex {
            let message = ex.message().unwrap_or_default();
            if value.is_uncatchable_error() && message == "out of memory" {
                self.memory_error()
            } else {
                ScriptError::Exception {
                    message,
                    stack: ex.stack().unwrap_or_default(),
                }
            }
        } else {
            ScriptError::Exception {
                message: describe_thrown(&value),
                stack: String::new(),
            }
        };
        if self.watchdog.cancelled() {
            return ScriptError::Cancelled;
        }
        if self.watchdog.expired() {
            return self.timeout_error(phase);
        }
        err
    }

    fn classify(&self, context: &Context, failure: SavedFailure, phase: Phase) -> ScriptError {
        if self.watchdog.cancelled() {
            failure.discard(context);
            return ScriptError::Cancelled;
        }
        if self.watchdog.expired() {
            failure.discard(context);
            return self.timeout_error(phase);
        }
        let (value, is_exception) = match failure {
            SavedFailure::Error(rquickjs::Error::Allocation) => {
                self.allocation_failed.set(true);
                return self.memory_error();
            },
            SavedFailure::Error(rquickjs::Error::Resolving {
                base,
                name,
                message: Some(reason),
            }) => {
                return ScriptError::ModuleRejected {
                    importer: base,
                    specifier: name,
                    reason,
                };
            },
            SavedFailure::Error(e) => return ScriptError::Engine(e.to_string()),
            SavedFailure::Value {
                value,
                is_exception,
            } => (value, is_exception),
        };

        let _headroom = MemoryHeadroomGuard::enter(&self.runtime, self.limits.memory_bytes);
        context.with(|ctx| self.classify_value(&ctx, value, is_exception, phase))
    }
}

fn describe_thrown(value: &Value<'_>) -> String {
    value
        .ctx()
        .json_stringify(value.clone())
        .ok()
        .flatten()
        .and_then(|s| s.to_string().ok())
        .unwrap_or_else(|| "a non-error value was thrown".to_string())
}

struct Realm {
    loaded: Option<Loaded>,
    context: Option<Context>,
    guards: Guards,
}

impl Realm {
    fn context(&self) -> &Context {
        self.context
            .as_ref()
            .expect("realm context is alive while serving")
    }

    fn runtime(&self) -> &Runtime {
        &self.guards.runtime
    }

    fn build(
        boot: &Boot,
        startup: &Rc<StartupInputs>,
        console: &Rc<RefCell<ScriptConsole>>,
        replaying: bool,
    ) -> Result<Self, ScriptError> {
        if boot.cancel.load(Ordering::Relaxed) {
            return Err(ScriptError::Cancelled);
        }
        let (runtime, context) = build_runtime(boot)?;
        let watchdog = Rc::new(Watchdog::new(Arc::clone(&boot.cancel)));
        let handler_watchdog = Rc::clone(&watchdog);
        runtime.set_interrupt_handler(Some(Box::new(move || handler_watchdog.should_interrupt())));

        let make_rejection: MakeRejectionSlot = Rc::new(RefCell::new(None));
        let take_rejection: MakeRejectionSlot = Rc::new(RefCell::new(None));
        runtime.set_loader(
            JailResolver {
                jail: boot.jail.clone(),
                make_rejection: Rc::clone(&make_rejection),
                startup: Rc::clone(startup),
            },
            JailLoader {
                jail: boot.jail.clone(),
            }
            .with_startup(Rc::clone(startup)),
        );
        let guards = Guards {
            watchdog,
            runtime,
            make_rejection,
            take_rejection,
            limits: boot.limits.clone(),
            allocation_failed: Cell::new(false),
        };
        let mut realm = Self {
            loaded: None,
            context: Some(context),
            guards,
        };

        let host_state = Rc::new(HostState {
            jail: boot.jail.clone(),
            startup: Rc::clone(startup),
            console: Rc::clone(console),
            replaying: Cell::new(replaying),
            declared_secrets: RefCell::new(None),
            run: RefCell::new(None),
            draining: Cell::new(false),
        });
        // The import resolver can log details before the plan establishes policy.
        let unresolved = tracing::Dispatch::none();
        let loaded = tracing::dispatcher::with_default(&unresolved, || {
            load(realm.context(), &realm.guards, boot, &host_state)
        });
        realm.loaded = Some(loaded.map_err(|error| match error {
            ScriptError::Cancelled | ScriptError::Timeout { .. } => error,
            _ => startup.failure().map_or(error, snapshot_error),
        })?);
        if let Some(reason) = startup.failure() {
            return Err(snapshot_error(reason));
        }
        startup.go_live();

        Ok(realm)
    }
}

impl Drop for Realm {
    fn drop(&mut self) {
        let loaded = self.loaded.take();
        if let Some(context) = self.context.take() {
            // Clear Persistent handles inside context.with before Context and Runtime drop.
            context.with(|_ctx| {
                *self.guards.make_rejection.borrow_mut() = None;
                *self.guards.take_rejection.borrow_mut() = None;
                drop(loaded);
            });
            drop(context);
        }
    }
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

fn snapshot_error(reason: &str) -> ScriptError {
    ScriptError::Engine(reason.to_owned())
}

fn report_load_failure(ready: Response<Result<Declared, ScriptError>>, error: ScriptError) {
    if ready.send(Err(error)).is_err() {
        tracing::debug!("loader stopped waiting before the load failed");
    }
}

fn build_runtime(boot: &Boot) -> Result<(Runtime, Context), ScriptError> {
    let engine = |e: rquickjs::Error| ScriptError::Engine(e.to_string());
    let runtime = Runtime::new().map_err(engine)?;
    runtime.set_memory_limit(boot.limits.memory_bytes);
    runtime.set_max_stack_size(boot.limits.stack_bytes);
    let context = Context::full(&runtime).map_err(engine)?;
    Ok((runtime, context))
}

/// The functions the prelude hands back.
struct Prelude {
    make_ctx: Persistent<Function<'static>>,
    make_run_ctx: Persistent<Function<'static>>,
    configure: Persistent<Function<'static>>,
    retire_run: Persistent<Function<'static>>,
    settle: Persistent<Function<'static>>,
    start_run: Persistent<Function<'static>>,
    take_outcome: Persistent<Function<'static>>,
}

struct Loaded {
    plan: Persistent<Function<'static>>,
    namespace: Persistent<Object<'static>>,
    prelude: Prelude,
    declared: Declared,
    host_state: Rc<HostState>,
}

fn declared_matches(a: &Declared, b: &Declared) -> bool {
    a.env == b.env && a.secrets == b.secrets && a.exports_run == b.exports_run
}

const MAX_REPLAY_PLANS: usize = 64;
const MAX_REPLAY_ENV_BYTES: usize = 1024 * 1024;

struct AcceptedPlan {
    env: BTreeMap<String, String>,
    inputs: blake3::Hash,
    spec: blake3::Hash,
}

#[derive(Default)]
struct PlanHistory {
    accepted: Vec<AcceptedPlan>,
    retained_bytes: usize,
    unrecorded_work: bool,
    unavailable: bool,
}

impl PlanHistory {
    fn record(&mut self, env: BTreeMap<String, String>, inputs: blake3::Hash, spec: &Json) {
        if self.unavailable {
            return;
        }
        let bytes = env.iter().fold(self.retained_bytes, |bytes, (key, value)| {
            bytes
                .saturating_add(size_of::<(String, String)>())
                .saturating_add(key.capacity())
                .saturating_add(value.capacity())
        });
        if self.unrecorded_work
            || self.accepted.len() >= MAX_REPLAY_PLANS
            || bytes > MAX_REPLAY_ENV_BYTES
        {
            self.unavailable = true;
            self.accepted.clear();
            return;
        }
        self.retained_bytes = bytes;
        self.accepted.push(AcceptedPlan {
            env,
            inputs,
            spec: spec_digest(spec),
        });
    }

    fn restore(&self, realm: &Realm) -> Result<(), ScriptError> {
        let start = Instant::now();
        for accepted in &self.accepted {
            let limit = realm
                .guards
                .limits
                .plan_deadline
                .saturating_sub(start.elapsed());
            let observation = observe_plan(realm, &accepted.env, limit);
            match observation.result {
                Ok(spec)
                    if observation.inputs == accepted.inputs
                        && spec_digest(&spec) == accepted.spec => {},
                Err(ScriptError::Cancelled) => return Err(ScriptError::Cancelled),
                _ => {
                    return Err(snapshot_error(
                        "could not reproduce the accepted plan setup",
                    ));
                },
            }
        }
        Ok(())
    }
}

fn spec_digest(spec: &Json) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new();
    serde_json::to_writer(&mut hasher, spec).expect("JSON value serialization cannot fail here");
    hasher.finalize()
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

fn inspect_promise_state<'js>(ctx: Ctx<'js>, value: &Value<'js>) -> rquickjs::Result<Value<'js>> {
    let Some(promise) = value.as_promise() else {
        return Ok(Value::new_null(ctx));
    };
    match promise.state() {
        PromiseState::Pending => Ok(Value::new_int(ctx, 0)),
        PromiseState::Resolved => {
            let obj = Object::new_proto(ctx.clone(), None)?;
            let val: Value<'js> = match promise.result() {
                Some(Ok(v)) => v,
                Some(Err(e)) => return Err(e),
                None => Value::new_undefined(ctx),
            };
            obj.set("state", 1)?;
            obj.set("value", val)?;
            Ok(obj.into_value())
        },
        PromiseState::Rejected => {
            let obj = Object::new_proto(ctx.clone(), None)?;
            let reason = match promise.result::<Value<'js>>() {
                Some(Err(rquickjs::Error::Exception)) => ctx.catch(),
                Some(Err(e)) => return Err(e),
                Some(Ok(v)) => v,
                None => Value::new_undefined(ctx),
            };
            obj.set("state", 2)?;
            obj.set("reason", reason)?;
            Ok(obj.into_value())
        },
    }
}

fn bootstrap_orno(
    context: &Context,
    guards: &Guards,
    host_state: &Rc<HostState>,
    fence: Persistent<Function<'static>>,
    deadline: Duration,
) -> Result<(), ScriptError> {
    let res = context.with(|ctx| {
        let fence_fn = fence
            .restore(&ctx)
            .map_err(|e| SavedFailure::from_error(&ctx, e))?;
        let orno_host = build_orno_host(&ctx, host_state, fence_fn)
            .map_err(|e| SavedFailure::from_error(&ctx, e))?;
        ctx.globals()
            .set("__orno_host", orno_host)
            .map_err(|e| SavedFailure::from_error(&ctx, e))?;
        guards.watchdog.arm(deadline);
        let orno_namespace = evaluate_module(&ctx, ORNO_SPECIFIER, ORNO_SOURCE)
            .map_err(|e| SavedFailure::from_error(&ctx, e));
        let cancelled = guards.watchdog.cancelled();
        let expired = guards.watchdog.expired();
        guards.watchdog.disarm();
        if let Err(e) = ctx.globals().remove("__orno_host") {
            tracing::debug!(error = %e, "host handoff global already gone");
        }
        orno_namespace?;
        Ok((cancelled, expired))
    });
    match res {
        Ok((cancelled, expired)) => {
            if cancelled {
                return Err(ScriptError::Cancelled);
            }
            if expired {
                return Err(ScriptError::Timeout {
                    phase: "module load",
                    limit: deadline,
                });
            }
            Ok(())
        },
        Err(failure) => {
            let cancelled = guards.watchdog.cancelled();
            let expired = guards.watchdog.expired();
            let err = guards.classify(context, failure, Phase::Load);
            if cancelled {
                Err(ScriptError::Cancelled)
            } else if expired {
                Err(ScriptError::Timeout {
                    phase: "module load",
                    limit: deadline,
                })
            } else {
                Err(err)
            }
        },
    }
}

fn bootstrap_prelude_ctx<'js>(
    ctx: &Ctx<'js>,
    guards: &Guards,
    host_state: &Rc<HostState>,
) -> rquickjs::Result<(Prelude, Persistent<Function<'static>>)> {
    let prelude_host = build_prelude_host(ctx, host_state)?;

    let prelude_fn: Function = ctx.eval(PRELUDE)?;
    let cfg = Object::new(ctx.clone())?;
    cfg.set("clock_ms", PLAN_CLOCK_MS)?;
    cfg.set("rng_seed", PLAN_RNG_SEED)?;
    // Keep the class check private to the prelude. JS_IsProxy never runs traps.
    let is_proxy = Function::new(ctx.clone(), |value: Value<'js>| value.is_proxy())?;
    let is_promise = Function::new(ctx.clone(), |value: Value<'js>| value.is_promise())?;
    let promise_state = Function::new(ctx.clone(), |ctx: Ctx<'js>, value: Value<'js>| {
        inspect_promise_state(ctx, &value)
    })?;
    let prelude_out: Object =
        prelude_fn.call((prelude_host, cfg, is_proxy, is_promise, promise_state))?;
    let fence: Function = prelude_out.get("fence")?;
    let make_rejection: Function = prelude_out.get("makeRejection")?;
    let take_rejection: Function = prelude_out.get("takeRejection")?;
    *guards.make_rejection.borrow_mut() = Some(Persistent::save(ctx, make_rejection));
    *guards.take_rejection.borrow_mut() = Some(Persistent::save(ctx, take_rejection));
    let save_fn = |name: &str| -> rquickjs::Result<Persistent<Function<'static>>> {
        let f: Function = prelude_out.get(name)?;
        Ok(Persistent::save(ctx, f))
    };
    let prelude = Prelude {
        make_ctx: save_fn("makeCtx")?,
        make_run_ctx: save_fn("makeRunCtx")?,
        configure: save_fn("configure")?,
        retire_run: save_fn("retireRun")?,
        settle: save_fn("settle")?,
        start_run: save_fn("startRun")?,
        take_outcome: save_fn("takeOutcome")?,
    };
    Ok((prelude, Persistent::save(ctx, fence)))
}

fn bootstrap_prelude(
    context: &Context,
    guards: &Guards,
    host_state: &Rc<HostState>,
) -> Result<(Prelude, Persistent<Function<'static>>), ScriptError> {
    let res = context.with(|ctx| {
        bootstrap_prelude_ctx(&ctx, guards, host_state)
            .map_err(|e| SavedFailure::from_error(&ctx, e))
    });
    res.map_err(|failure| guards.classify(context, failure, Phase::Load))
}

fn check_load_guards(guards: &Guards) -> Result<(), ScriptError> {
    if guards.watchdog.cancelled() {
        return Err(ScriptError::Cancelled);
    }
    if guards.watchdog.expired() {
        return Err(ScriptError::Timeout {
            phase: "module load",
            limit: guards.limits.load_deadline,
        });
    }
    Ok(())
}

enum ExportOutcome {
    Ok(
        Persistent<Object<'static>>,
        Persistent<Function<'static>>,
        Declared,
    ),
    Invalid(ScriptError),
    Failure(SavedFailure),
}

fn extract_declared_names(
    ctx: &Ctx<'_>,
    namespace: &Object<'_>,
    name: &'static str,
    guards: &Guards,
) -> Result<Vec<String>, ExportOutcome> {
    let res = match declared_names(namespace, name) {
        Ok(res) => res,
        Err(e) => return Err(ExportOutcome::Failure(SavedFailure::from_error(ctx, e))),
    };
    if let Err(e) = check_load_guards(guards) {
        return Err(ExportOutcome::Invalid(e));
    }
    res.map_err(ExportOutcome::Invalid)
}

fn build_declared(
    env: Vec<String>,
    secrets: Vec<String>,
    exports_run: bool,
) -> Result<Declared, ScriptError> {
    for name in &env {
        if secrets.contains(name) {
            return Err(ScriptError::InvalidExport {
                name: "secrets",
                reason: format!(
                    "`{name}` is also in `env`; keep it in `secrets` so it stays redacted"
                ),
            });
        }
    }
    Ok(Declared {
        env,
        secrets,
        exports_run,
    })
}

fn evaluate_and_extract_exports(
    ctx: &Ctx<'_>,
    name: &str,
    source: &str,
    guards: &Guards,
) -> ExportOutcome {
    let wrap = |e: rquickjs::Error| ExportOutcome::Failure(SavedFailure::from_error(ctx, e));
    let namespace = match evaluate_module(ctx, name, source) {
        Ok(ns) => ns,
        Err(e) => return wrap(e),
    };
    if let Err(job) = ctx.drain_jobs() {
        return ExportOutcome::Failure(SavedFailure::from_job(ctx, &job));
    }
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }

    let plan_res = match namespace_function(&namespace, "plan") {
        Ok(res) => res,
        Err(e) => return wrap(e),
    };
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }
    let plan = match plan_res {
        Ok(f) => f,
        Err(e) => return ExportOutcome::Invalid(e),
    };

    let env = match extract_declared_names(ctx, &namespace, "env", guards) {
        Ok(names) => names,
        Err(outcome) => return outcome,
    };
    let secrets = match extract_declared_names(ctx, &namespace, "secrets", guards) {
        Ok(names) => names,
        Err(outcome) => return outcome,
    };

    let exports_run = match namespace_function(&namespace, "run") {
        Ok(res) => res.is_ok(),
        Err(e) => return wrap(e),
    };
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }
    if let Err(job) = ctx.drain_jobs() {
        return ExportOutcome::Failure(SavedFailure::from_job(ctx, &job));
    }
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }

    match build_declared(env, secrets, exports_run) {
        Ok(declared) => ExportOutcome::Ok(
            Persistent::save(ctx, namespace),
            Persistent::save(ctx, plan),
            declared,
        ),
        Err(e) => ExportOutcome::Invalid(e),
    }
}

fn load(
    context: &Context,
    guards: &Guards,
    boot: &Boot,
    host_state: &Rc<HostState>,
) -> Result<Loaded, ScriptError> {
    if guards.watchdog.cancelled() {
        return Err(ScriptError::Cancelled);
    }
    let (prelude, fence) = bootstrap_prelude(context, guards, host_state)?;

    // Pre-evaluate built-in `orno` with its own capability-scoped host before
    // any user entry or helper module runs, then remove the bootstrap global.
    bootstrap_orno(
        context,
        guards,
        host_state,
        fence,
        boot.limits.load_deadline,
    )?;

    let name = boot
        .main
        .to_str()
        .ok_or_else(|| ScriptError::Io {
            path: boot.main.display().to_string(),
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "script path is not valid UTF-8",
            ),
        })?
        .to_owned();
    guards.watchdog.arm(boot.limits.load_deadline);
    let outcome =
        context.with(|ctx| evaluate_and_extract_exports(&ctx, &name, &boot.source, guards));
    let classified = match outcome {
        ExportOutcome::Ok(namespace, plan, declared) => Ok((namespace, plan, declared)),
        ExportOutcome::Invalid(err) => Err(err),
        ExportOutcome::Failure(failure) => Err(guards.classify(context, failure, Phase::Load)),
    };
    guards.watchdog.disarm();
    let (namespace, plan, declared) = classified?;
    *host_state.declared_secrets.borrow_mut() = Some(declared.secrets.clone());

    Ok(Loaded {
        plan,
        namespace,
        prelude,
        declared,
        host_state: Rc::clone(host_state),
    })
}

fn evaluate_module<'js>(ctx: &Ctx<'js>, name: &str, source: &str) -> rquickjs::Result<Object<'js>> {
    let module = declare_source(ctx, name, source)?;
    let (module, promise) = module.eval()?;
    promise.finish::<()>()?;
    module.namespace()
}

fn namespace_function<'js>(
    namespace: &Object<'js>,
    name: &'static str,
) -> rquickjs::Result<Result<Function<'js>, ScriptError>> {
    let value: Value = namespace.get(name)?;
    Ok(match value.into_function() {
        Some(f) => Ok(f),
        None => Err(ScriptError::MissingExport { name }),
    })
}

/// `export const env = ["A", "B"]`: absent means none; anything but an
/// array of distinct environment-variable names is an error.
fn declared_names(
    namespace: &Object<'_>,
    name: &'static str,
) -> rquickjs::Result<Result<Vec<String>, ScriptError>> {
    let value: Value = namespace.get(name)?;
    if value.is_undefined() {
        return Ok(Ok(Vec::new()));
    }
    let invalid = |reason: String| ScriptError::InvalidExport { name, reason };
    let Some(array) = value.as_array() else {
        return Ok(Err(invalid("must be an array of strings".to_string())));
    };
    let mut names: Vec<String> = Vec::new();
    for i in 0..array.len() {
        let item: Value = array.get(i)?;
        let Some(text) = item.as_string() else {
            return Ok(Err(invalid(format!("item {i} is not a string"))));
        };
        let text = text.to_string()?;
        if !is_secret_name(&text) {
            return Ok(Err(invalid(format!(
                "`{text}` is not a valid variable name (letters, digits, `_`; no leading digit)"
            ))));
        }
        if names.contains(&text) {
            return Ok(Err(invalid(format!("`{text}` is listed twice"))));
        }
        names.push(text);
    }
    Ok(Ok(names))
}

enum PlanTurn {
    Ok(Json),
    Invalid(ScriptError),
    Failure(SavedFailure),
}

struct PlanObservation {
    result: Result<Json, ScriptError>,
    inputs: blake3::Hash,
    clean: bool,
}

fn observe_plan(realm: &Realm, env: &BTreeMap<String, String>, limit: Duration) -> PlanObservation {
    let loaded = realm.loaded.as_ref().expect("planning with a loaded realm");
    let startup = &loaded.host_state.startup;
    startup.begin_plan();
    let (result, clean) = run_plan(realm, loaded, env, limit);
    PlanObservation {
        result,
        inputs: startup.end_plan(),
        clean,
    }
}

fn run_plan(
    realm: &Realm,
    loaded: &Loaded,
    env: &BTreeMap<String, String>,
    limit: Duration,
) -> (Result<Json, ScriptError>, bool) {
    if realm.guards.watchdog.cancelled() {
        return (Err(ScriptError::Cancelled), true);
    }
    realm.guards.watchdog.arm(limit);
    let turn = realm
        .context()
        .with(|ctx| match call_plan(&ctx, loaded, env) {
            Ok(Ok(spec)) => {
                if let Err(job) = ctx.drain_jobs() {
                    PlanTurn::Failure(SavedFailure::from_job(&ctx, &job))
                } else if realm.guards.watchdog.cancelled() {
                    PlanTurn::Invalid(ScriptError::Cancelled)
                } else if realm.guards.watchdog.timed_out() || realm.guards.watchdog.expired() {
                    PlanTurn::Invalid(ScriptError::Timeout {
                        phase: "plan()",
                        limit,
                    })
                } else {
                    PlanTurn::Ok(spec)
                }
            },
            Ok(Err(err)) => {
                if realm.guards.watchdog.cancelled() {
                    PlanTurn::Invalid(ScriptError::Cancelled)
                } else if realm.guards.watchdog.expired() {
                    PlanTurn::Invalid(ScriptError::Timeout {
                        phase: "plan()",
                        limit,
                    })
                } else {
                    PlanTurn::Invalid(err)
                }
            },
            Err(e) => PlanTurn::Failure(SavedFailure::from_error(&ctx, e)),
        });
    let result = match turn {
        PlanTurn::Ok(spec) => Ok(spec),
        PlanTurn::Invalid(err) => Err(err),
        PlanTurn::Failure(failure) => {
            Err(realm.guards.classify(realm.context(), failure, Phase::Plan))
        },
    };
    realm.guards.watchdog.disarm();
    let clean = match &result {
        Err(ScriptError::MemoryLimit { .. }) if realm.guards.heap_requires_rebuild() => false,
        Err(_) => retire_phase(realm, loaded),
        Ok(_) => true,
    };
    (result, clean)
}

/// The outer `Result` is the engine's (a throw or a limit), the inner one is
/// about the shape of what `plan()` returned.
fn call_plan(
    ctx: &Ctx<'_>,
    loaded: &Loaded,
    env: &BTreeMap<String, String>,
) -> rquickjs::Result<Result<Json, ScriptError>> {
    let env_object = Object::new(ctx.clone())?;
    for (key, value) in env {
        env_object.set(key.as_str(), value.as_str())?;
    }
    let make_ctx = loaded.prelude.make_ctx.clone().restore(ctx)?;
    let plan_fn = loaded.plan.clone().restore(ctx)?;
    let plan_ctx: Object = make_ctx.call((env_object, PLAN_RUN_ID))?;
    let result: Value = plan_fn.call((plan_ctx,))?;

    let unusable = |reason: &str| {
        Ok(Err(ScriptError::PlanResult {
            reason: reason.to_string(),
        }))
    };
    if result.is_promise() {
        return unusable("plan() must be synchronous but returned a promise");
    }
    let Some(json) = ctx.json_stringify(result)? else {
        return unusable("plan() returned undefined; return the spec object");
    };
    let json = json.to_string()?;
    Ok(
        serde_json::from_str(&json).map_err(|e| ScriptError::PlanResult {
            reason: e.to_string(),
        }),
    )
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

fn retire_active_run(realm: &Realm, loaded: &Loaded) -> bool {
    let _headroom = MemoryHeadroomGuard::enter(realm.runtime(), realm.guards.limits.memory_bytes);
    let _suspend = realm.guards.watchdog.suspend();
    realm.context().with(
        |ctx| match loaded.prelude.retire_run.clone().restore(&ctx) {
            Ok(retire_run) => {
                if retire_run.call::<_, ()>(()).is_ok() {
                    true
                } else {
                    if ctx.has_exception() {
                        drop(ctx.catch());
                    }
                    false
                }
            },
            Err(_) => false,
        },
    )
}

fn retire_phase(realm: &Realm, loaded: &Loaded) -> bool {
    loaded.host_state.draining.set(true);
    let retired = retire_active_run(realm, loaded);
    loaded.host_state.draining.set(false);
    if !retired {
        tracing::warn!("failed to retire JS run cleanly; rebuilding realm");
        return false;
    }
    // Bulk draining can run arbitrary jobs. Dropping a dirty runtime discards them.
    if realm.runtime().is_job_pending() {
        tracing::warn!("leftover JS jobs require a realm rebuild");
        return false;
    }
    true
}

/// Run `run(ctx)` to completion and report it on the run's channel. Returns
/// `(keep_serving, realm_clean)`: `keep_serving == false` means the VM was
/// told to shut down, and `realm_clean == false` means leftover cleanup did
/// not finish cleanly so the realm should be rebuilt.
fn run_script(realm: &Realm, inbox: &Receiver<Request>, run: &RunRequest) -> (bool, bool) {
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
            tracing::debug!(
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
            tracing::debug!(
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
                tracing::debug!("plan() caller stopped waiting");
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
                tracing::debug!("console admission caller stopped waiting");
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
