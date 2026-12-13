//! The VM thread: builds the sandboxed runtime, loads the pipeline module
//! and serves requests until the owning `ScriptVm` is dropped.

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use rquickjs::{
    CaughtError, Context, Ctx, Exception, Function, JobError, Module, Object, Persistent, Runtime,
    Value,
};
use serde_json::Value as Json;

use crate::error::ScriptError;
use crate::pipeline::spec::is_secret_name;

use super::host::{ConsolePolicy, HostState, build_orno_host, build_prelude_host};
use super::jail::PipelineDir;
use super::modules::{
    JailLoader, JailResolver, MakeRejectionSlot, ORNO_SOURCE, ORNO_SPECIFIER, Rejection,
};
use super::run::{RunParams, RunRequest, Thrown};
use super::watchdog::Watchdog;
use super::{Declared, Request, ScriptLimits};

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
    pub(crate) source: String,
    pub(crate) limits: ScriptLimits,
    pub(crate) cancel: Arc<AtomicBool>,
}

/// What the error classifier needs to explain a failure.
struct Guards {
    watchdog: Rc<Watchdog>,
    make_rejection: MakeRejectionSlot,
    take_rejection: MakeRejectionSlot,
    limits: ScriptLimits,
}

/// Drops JS `Persistent` handles inside `context.with(...)` before `Context`
/// and `Runtime` drop, preventing leaked GC references during runtime teardown.
struct SlotCleanup {
    make_rejection: MakeRejectionSlot,
    take_rejection: MakeRejectionSlot,
}

impl Drop for SlotCleanup {
    fn drop(&mut self) {
        *self.make_rejection.borrow_mut() = None;
        *self.take_rejection.borrow_mut() = None;
    }
}

#[derive(Clone, Copy)]
enum Phase {
    Load,
    Plan,
    /// Carries the run's wall-clock limit for the error message.
    Run(Duration),
}

impl Guards {
    fn take_matching_rejection(&self, error: &CaughtError<'_>) -> Option<Rejection> {
        let value = match error {
            CaughtError::Exception(ex) => ex.as_object().as_value(),
            CaughtError::Value(val) => val,
            CaughtError::Error(rquickjs::Error::Resolving {
                base,
                name,
                message,
            }) => {
                return message.clone().map(|reason| Rejection {
                    importer: base.clone(),
                    specifier: name.clone(),
                    reason,
                });
            },
            CaughtError::Error(_) => return None,
        };
        let take_rejection = self.take_rejection.borrow().clone()?;
        let ctx = value.ctx();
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

    fn classify(&self, error: CaughtError<'_>, phase: Phase) -> ScriptError {
        if self.watchdog.cancelled() {
            return ScriptError::Cancelled;
        }
        if self.watchdog.expired() {
            return match phase {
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
            };
        }
        let memory_limit = || ScriptError::MemoryLimit {
            limit_bytes: self.limits.memory_bytes,
        };
        match &error {
            CaughtError::Error(rquickjs::Error::Allocation) => return memory_limit(),
            CaughtError::Exception(ex)
                if ex.message().unwrap_or_default().contains("out of memory") =>
            {
                return memory_limit();
            },
            _ => {},
        }
        if let Some(Rejection {
            importer,
            specifier,
            reason,
        }) = self.take_matching_rejection(&error)
        {
            return ScriptError::ModuleRejected {
                importer,
                specifier,
                reason,
            };
        }
        match error {
            CaughtError::Exception(ex) => ScriptError::Exception {
                message: ex.message().unwrap_or_default(),
                stack: ex.stack().unwrap_or_default(),
            },
            CaughtError::Value(value) => ScriptError::Exception {
                message: describe_thrown(&value),
                stack: String::new(),
            },
            CaughtError::Error(e) => ScriptError::Engine(e.to_string()),
        }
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

pub(crate) fn run(
    boot: Boot,
    ready: &SyncSender<Result<Declared, ScriptError>>,
    inbox: &Receiver<Request>,
) {
    let (runtime, context) = match build_runtime(&boot) {
        Ok(pair) => pair,
        Err(e) => {
            report_load_failure(ready, e);
            return;
        },
    };
    let watchdog = Rc::new(Watchdog::new(Arc::clone(&boot.cancel)));
    let handler_watchdog = Rc::clone(&watchdog);
    runtime.set_interrupt_handler(Some(Box::new(move || handler_watchdog.should_interrupt())));

    let make_rejection: MakeRejectionSlot = Rc::new(RefCell::new(None));
    let take_rejection: MakeRejectionSlot = Rc::new(RefCell::new(None));
    runtime.set_loader(
        JailResolver {
            jail: boot.jail.clone(),
            make_rejection: Rc::clone(&make_rejection),
        },
        JailLoader {
            jail: boot.jail.clone(),
        },
    );
    let guards = Guards {
        watchdog,
        make_rejection: Rc::clone(&make_rejection),
        take_rejection: Rc::clone(&take_rejection),
        limits: boot.limits.clone(),
    };

    context.with(|ctx| {
        let _slot_cleanup = SlotCleanup {
            make_rejection,
            take_rejection,
        };
        serve(&ctx, boot, &guards, ready, inbox);
    });
}

fn report_load_failure(ready: &SyncSender<Result<Declared, ScriptError>>, error: ScriptError) {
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
struct Prelude<'js> {
    make_ctx: Function<'js>,
    make_run_ctx: Function<'js>,
    configure: Function<'js>,
    retire_run: Function<'js>,
    set_draining: Function<'js>,
    flush_console: Function<'js>,
    settle: Function<'js>,
    start_run: Function<'js>,
    take_outcome: Function<'js>,
}

struct Loaded<'js> {
    plan: Function<'js>,
    namespace: Object<'js>,
    prelude: Prelude<'js>,
    declared: Declared,
    host_state: Rc<HostState>,
    needs_plan_reseed: Cell<bool>,
}

fn serve(
    ctx: &Ctx<'_>,
    boot: Boot,
    guards: &Guards,
    ready: &SyncSender<Result<Declared, ScriptError>>,
    inbox: &Receiver<Request>,
) {
    let host_state = Rc::new(HostState {
        jail: boot.jail.clone(),
        console: RefCell::new(None),
        declared_secrets: RefCell::new(None),
        run: RefCell::new(None),
        draining: Cell::new(false),
    });
    // The import resolver can log details before the plan establishes policy.
    let unresolved = tracing::Dispatch::none();
    let loaded = match tracing::dispatcher::with_default(&unresolved, || {
        load(ctx, boot, guards, &host_state)
    }) {
        Ok(loaded) => loaded,
        Err(e) => {
            report_load_failure(ready, e);
            return;
        },
    };
    if ready.send(Ok(loaded.declared.clone())).is_err() {
        return;
    }

    while let Ok(request) = inbox.recv() {
        match request {
            Request::Plan { env, reply } => {
                let result = tracing::dispatcher::with_default(&unresolved, || {
                    run_plan(ctx, &loaded, guards, &env)
                });
                if reply.send(result).is_err() {
                    tracing::debug!("plan() caller stopped waiting");
                }
            },
            Request::AdmitConsole {
                policy,
                subscriber,
                reply,
            } => {
                let admitted =
                    release_console(ctx, &loaded.prelude, &host_state, policy, &subscriber);
                if reply.send(admitted).is_err() {
                    tracing::debug!("console admission caller stopped waiting");
                }
            },
            Request::Run(run) => {
                let keep_serving = run_script(ctx, &loaded, guards, inbox, &run);
                if !keep_serving {
                    break;
                }
            },
            Request::Shutdown => break,
            Request::Reply(_) | Request::Abort { .. } | Request::CancelVm => {
                tracing::debug!("ignoring a run message while no run is active");
            },
        }
    }
}

fn release_console(
    ctx: &Ctx<'_>,
    prelude: &Prelude<'_>,
    host: &HostState,
    policy: Box<ConsolePolicy>,
    subscriber: &tracing::Dispatch,
) -> bool {
    if host.console.borrow().is_some() {
        return false;
    }
    *host.console.borrow_mut() = Some(policy);
    tracing::dispatcher::with_default(subscriber, || {
        if prelude.flush_console.call::<_, ()>(()).is_err() {
            ctx.catch();
            tracing::warn!("failed to release pending JS console records");
        }
    });
    true
}

fn bootstrap_orno<'js>(
    ctx: &Ctx<'js>,
    guards: &Guards,
    host_state: &Rc<HostState>,
    fence: Function<'js>,
    deadline: Duration,
) -> Result<(), ScriptError> {
    let classify =
        |e: rquickjs::Error| guards.classify(CaughtError::from_error(ctx, e), Phase::Load);
    let orno_host = build_orno_host(ctx, host_state, fence).map_err(classify)?;
    ctx.globals()
        .set("__orno_host", orno_host)
        .map_err(classify)?;
    guards.watchdog.arm(deadline);
    let orno_namespace = evaluate_module(ctx, ORNO_SPECIFIER, ORNO_SOURCE.to_string());
    let orno_result = orno_namespace.map_err(classify);
    let cancelled = guards.watchdog.cancelled();
    let expired = guards.watchdog.expired();
    guards.watchdog.disarm();
    if let Err(e) = ctx.globals().remove("__orno_host") {
        tracing::debug!(error = %e, "host handoff global already gone");
    }
    orno_result?;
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
}

fn bootstrap_prelude<'js>(
    ctx: &Ctx<'js>,
    guards: &Guards,
    host_state: &Rc<HostState>,
) -> Result<(Prelude<'js>, Function<'js>), ScriptError> {
    let classify =
        |e: rquickjs::Error| guards.classify(CaughtError::from_error(ctx, e), Phase::Load);
    let prelude_host = build_prelude_host(ctx, host_state).map_err(classify)?;

    let prelude: Function = ctx.eval(PRELUDE).map_err(classify)?;
    let cfg = Object::new(ctx.clone()).map_err(classify)?;
    cfg.set("clock_ms", PLAN_CLOCK_MS).map_err(classify)?;
    cfg.set("rng_seed", PLAN_RNG_SEED).map_err(classify)?;
    // Keep the class check private to the prelude. JS_IsProxy never runs traps.
    let is_proxy =
        Function::new(ctx.clone(), |value: Value<'js>| value.is_proxy()).map_err(classify)?;
    let prelude_out: Object = prelude
        .call((prelude_host, cfg, is_proxy))
        .map_err(classify)?;
    let fence: Function = prelude_out.get("fence").map_err(classify)?;
    let make_rejection: Function = prelude_out.get("makeRejection").map_err(classify)?;
    let take_rejection: Function = prelude_out.get("takeRejection").map_err(classify)?;
    *guards.make_rejection.borrow_mut() = Some(Persistent::save(ctx, make_rejection));
    *guards.take_rejection.borrow_mut() = Some(Persistent::save(ctx, take_rejection));
    let prelude = Prelude {
        make_ctx: prelude_out.get("makeCtx").map_err(classify)?,
        make_run_ctx: prelude_out.get("makeRunCtx").map_err(classify)?,
        configure: prelude_out.get("configure").map_err(classify)?,
        retire_run: prelude_out.get("retireRun").map_err(classify)?,
        set_draining: prelude_out.get("setDraining").map_err(classify)?,
        flush_console: prelude_out.get("flushConsole").map_err(classify)?,
        settle: prelude_out.get("settle").map_err(classify)?,
        start_run: prelude_out.get("startRun").map_err(classify)?,
        take_outcome: prelude_out.get("takeOutcome").map_err(classify)?,
    };
    Ok((prelude, fence))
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

fn evaluate_and_extract_exports<'js>(
    ctx: &Ctx<'js>,
    name: &str,
    source: String,
    guards: &Guards,
) -> Result<(Object<'js>, Function<'js>, Declared), ScriptError> {
    let classify =
        |e: rquickjs::Error| guards.classify(CaughtError::from_error(ctx, e), Phase::Load);
    let namespace = evaluate_module(ctx, name, source).map_err(classify)?;
    if let Err(job) = ctx.drain_jobs() {
        return Err(classify_job(ctx, guards, &job, Phase::Load));
    }
    check_load_guards(guards)?;

    let plan_res = namespace_function(&namespace, "plan").map_err(classify)?;
    check_load_guards(guards)?;
    let plan = plan_res?;

    let env_res = declared_names(&namespace, "env").map_err(classify)?;
    check_load_guards(guards)?;
    let env = env_res?;

    let secrets_res = declared_names(&namespace, "secrets").map_err(classify)?;
    check_load_guards(guards)?;
    let secrets = secrets_res?;

    let exports_run = namespace_function(&namespace, "run")
        .map_err(classify)?
        .is_ok();
    check_load_guards(guards)?;
    if let Err(job) = ctx.drain_jobs() {
        return Err(classify_job(ctx, guards, &job, Phase::Load));
    }
    check_load_guards(guards)?;

    let declared = Declared {
        env,
        secrets,
        exports_run,
    };
    for name in &declared.env {
        if declared.secrets.contains(name) {
            return Err(ScriptError::InvalidExport {
                name: "secrets",
                reason: format!(
                    "`{name}` is also in `env`; keep it in `secrets` so it stays redacted"
                ),
            });
        }
    }
    Ok((namespace, plan, declared))
}

fn load<'js>(
    ctx: &Ctx<'js>,
    boot: Boot,
    guards: &Guards,
    host_state: &Rc<HostState>,
) -> Result<Loaded<'js>, ScriptError> {
    if guards.watchdog.cancelled() {
        return Err(ScriptError::Cancelled);
    }
    let (prelude, fence) = bootstrap_prelude(ctx, guards, host_state)?;

    // Pre-evaluate built-in `orno` with its own capability-scoped host before
    // any user entry or helper module runs, then remove the bootstrap global.
    bootstrap_orno(ctx, guards, host_state, fence, boot.limits.load_deadline)?;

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
    let load_result = evaluate_and_extract_exports(ctx, &name, boot.source, guards);
    guards.watchdog.disarm();
    let (namespace, plan, declared) = load_result?;
    *host_state.declared_secrets.borrow_mut() = Some(declared.secrets.clone());

    Ok(Loaded {
        plan,
        namespace,
        prelude,
        declared,
        host_state: Rc::clone(host_state),
        needs_plan_reseed: Cell::new(false),
    })
}

fn evaluate_module<'js>(
    ctx: &Ctx<'js>,
    name: &str,
    source: String,
) -> rquickjs::Result<Object<'js>> {
    let module = Module::declare(ctx.clone(), name, source)?;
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

fn run_plan<'js>(
    ctx: &Ctx<'js>,
    loaded: &Loaded<'js>,
    guards: &Guards,
    env: &std::collections::BTreeMap<String, String>,
) -> Result<Json, ScriptError> {
    if guards.watchdog.cancelled() {
        return Err(ScriptError::Cancelled);
    }
    guards.watchdog.arm(guards.limits.plan_deadline);
    let outcome = reseed_for_plan(loaded).and_then(|()| call_plan(ctx, loaded, env));
    let result = match outcome {
        Ok(inner) => {
            if guards.watchdog.cancelled() {
                Err(ScriptError::Cancelled)
            } else if guards.watchdog.expired() {
                Err(ScriptError::Timeout {
                    phase: "plan()",
                    limit: guards.limits.plan_deadline,
                })
            } else {
                match inner {
                    Ok(spec) => {
                        if let Err(job) = ctx.drain_jobs() {
                            Err(classify_job(ctx, guards, &job, Phase::Plan))
                        } else if guards.watchdog.cancelled() {
                            Err(ScriptError::Cancelled)
                        } else if guards.watchdog.timed_out() || guards.watchdog.expired() {
                            Err(ScriptError::Timeout {
                                phase: "plan()",
                                limit: guards.limits.plan_deadline,
                            })
                        } else {
                            Ok(spec)
                        }
                    },
                    Err(err) => Err(err),
                }
            }
        },
        Err(e) => Err(guards.classify(CaughtError::from_error(ctx, e), Phase::Plan)),
    };
    guards.watchdog.disarm();
    if result.is_err() {
        drain_leftover_jobs(ctx, loaded, guards);
    }
    result
}

fn reseed_for_plan(loaded: &Loaded<'_>) -> rquickjs::Result<()> {
    if loaded.needs_plan_reseed.replace(false) {
        loaded
            .prelude
            .configure
            .call::<_, ()>((PLAN_CLOCK_MS, PLAN_RNG_SEED))?;
    }
    Ok(())
}

/// The outer `Result` is the engine's (a throw or a limit), the inner one is
/// about the shape of what `plan()` returned.
fn call_plan<'js>(
    ctx: &Ctx<'js>,
    loaded: &Loaded<'js>,
    env: &std::collections::BTreeMap<String, String>,
) -> rquickjs::Result<Result<Json, ScriptError>> {
    let env_object = Object::new(ctx.clone())?;
    for (key, value) in env {
        env_object.set(key.as_str(), value.as_str())?;
    }
    let plan_ctx: Object = loaded.prelude.make_ctx.call((env_object, PLAN_RUN_ID))?;
    let result: Value = loaded.plan.call((plan_ctx,))?;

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

const MAX_DRAIN_JOB_ERRORS: usize = 262_144;
const DRAIN_DEADLINE: Duration = Duration::from_millis(250);

struct DrainGuard<'a, 'js> {
    host_state: &'a HostState,
    set_draining: &'a Function<'js>,
    watchdog: &'a Watchdog,
}

impl<'a, 'js> DrainGuard<'a, 'js> {
    fn enter(
        host_state: &'a HostState,
        set_draining: &'a Function<'js>,
        watchdog: &'a Watchdog,
    ) -> Self {
        host_state.draining.set(true);
        if set_draining.call::<_, ()>((true,)).is_err() {
            set_draining.ctx().catch();
        }
        Self {
            host_state,
            set_draining,
            watchdog,
        }
    }
}

impl Drop for DrainGuard<'_, '_> {
    fn drop(&mut self) {
        self.host_state.draining.set(false);
        self.watchdog.disarm();
        if self.set_draining.call::<_, ()>((false,)).is_err() {
            self.set_draining.ctx().catch();
        }
    }
}

/// Drain any `QuickJS` microtasks left behind by an interrupted or finished phase
/// while `host_state.run` is `None`, native host capabilities and console
/// buffering are gated, and the active run token is retired. If the job queue
/// cannot empty cleanly within the bound, permanently cancel the VM so a
/// poisoned queue can never execute inside a later run.
fn drain_leftover_jobs<'js>(ctx: &Ctx<'js>, loaded: &Loaded<'js>, guards: &Guards) {
    let drain_guard = DrainGuard::enter(
        &loaded.host_state,
        &loaded.prelude.set_draining,
        &guards.watchdog,
    );
    if loaded.prelude.retire_run.call::<_, ()>(()).is_err() {
        ctx.catch();
    }
    guards.watchdog.arm_drain_abort();
    let drain_deadline = Instant::now().checked_add(DRAIN_DEADLINE);
    let mut drained = false;
    for _ in 0..MAX_DRAIN_JOB_ERRORS {
        match ctx.drain_jobs() {
            Ok(()) => {
                drained = true;
                break;
            },
            Err(_job) => {
                if drain_deadline.is_some_and(|d| Instant::now() >= d) {
                    break;
                }
            },
        }
    }
    drop(drain_guard);
    if !drained {
        tracing::warn!("leftover JS job queue did not drain cleanly; cancelling VM");
        guards.watchdog.cancel_vm();
    }
}

/// Run `run(ctx)` to completion and report it on the run's channel. Returns
/// `false` when the VM has been told to shut down.
fn run_script<'js>(
    ctx: &Ctx<'js>,
    loaded: &Loaded<'js>,
    guards: &Guards,
    inbox: &Receiver<Request>,
    run: &RunRequest,
) -> bool {
    guards
        .watchdog
        .arm_run(run.params.timeout, Arc::clone(&run.cancel));
    *loaded.host_state.run.borrow_mut() = Some(run.link.clone());
    let end = drive_run(ctx, loaded, guards, inbox, run);
    *loaded.host_state.run.borrow_mut() = None;
    guards.watchdog.disarm();
    if !end.shutdown {
        drain_leftover_jobs(ctx, loaded, guards);
    }
    run.link.finish(end.result, end.thrown);
    !end.shutdown
}

fn drive_run<'js>(
    ctx: &Ctx<'js>,
    loaded: &Loaded<'js>,
    guards: &Guards,
    inbox: &Receiver<Request>,
    run: &RunRequest,
) -> RunEnd {
    let params = &run.params;
    let phase = Phase::Run(params.timeout);
    let caught = |e: rquickjs::Error| guards.classify(CaughtError::from_error(ctx, e), phase);

    if guards.watchdog.cancelled() {
        return RunEnd::done(Err(ScriptError::Cancelled));
    }
    match start_run(ctx, loaded, params) {
        Ok(Ok(())) => {},
        Ok(Err(e)) => return RunEnd::done(Err(e)),
        Err(e) => return RunEnd::done(Err(caught(e))),
    }

    loop {
        if let Err(job) = ctx.drain_jobs() {
            return RunEnd::done(Err(classify_job(ctx, guards, &job, phase)));
        }
        if guards.watchdog.cancelled() {
            return RunEnd::done(Err(ScriptError::Cancelled));
        }
        if guards.watchdog.timed_out() || guards.watchdog.expired() {
            return RunEnd::done(Err(ScriptError::Timeout {
                phase: "run()",
                limit: params.timeout,
            }));
        }
        match read_outcome(loaded) {
            Ok(Some(end)) => return end,
            Ok(None) => {},
            Err(e) => return RunEnd::done(Err(caught(e))),
        }

        let request = match recv_run_request(guards, inbox, params.timeout) {
            NextEvent::Request(request) => request,
            NextEvent::End(end) => return end,
        };
        if let Some(end) = handle_run_request(ctx, loaded, guards, run, request) {
            return end;
        }
    }
}

enum NextEvent {
    Request(Request),
    End(RunEnd),
}

fn recv_run_request(guards: &Guards, inbox: &Receiver<Request>, timeout: Duration) -> NextEvent {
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

fn handle_run_request<'js>(
    ctx: &Ctx<'js>,
    loaded: &Loaded<'js>,
    guards: &Guards,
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
            let settled = loaded
                .prelude
                .settle
                .call::<_, ()>((reply.id, reply.ok, reply.json));
            settled
                .err()
                .map(|e| RunEnd::done(Err(guards.classify(CaughtError::from_error(ctx, e), phase))))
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
            if reply.send(false).is_err() {
                tracing::debug!("console admission caller stopped waiting");
            }
            None
        },
    }
}

/// Reseed the sandbox, build the run's `ctx` and queue `run(ctx)`. The outer
/// `Result` is the engine's, the inner one is about the module's exports.
fn start_run<'js>(
    ctx: &Ctx<'js>,
    loaded: &Loaded<'js>,
    params: &RunParams,
) -> rquickjs::Result<Result<(), ScriptError>> {
    let run_fn = match namespace_function(&loaded.namespace, "run")? {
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
    loaded.needs_plan_reseed.set(true);
    loaded
        .prelude
        .configure
        .call::<_, ()>((params.clock_ms, seed))?;

    let env = Object::new(ctx.clone())?;
    for (key, value) in &params.env {
        env.set(key.as_str(), value.as_str())?;
    }
    let run_ctx: Object = loaded.prelude.make_run_ctx.call((
        env,
        params.run_id.as_str(),
        params.agents.clone(),
        params.commands.clone(),
        params.worktrees,
    ))?;
    loaded.prelude.start_run.call::<_, ()>((run_fn, run_ctx))?;
    Ok(Ok(()))
}

/// `Some` once `run()` has settled: its JSON (`None` for `undefined` or
/// `null`), or why it failed.
fn read_outcome(loaded: &Loaded<'_>) -> rquickjs::Result<Option<RunEnd>> {
    let value: Value = loaded.prelude.take_outcome.call(())?;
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

fn classify_job(ctx: &Ctx<'_>, guards: &Guards, job: &JobError, phase: Phase) -> ScriptError {
    let caught = match job.into_value(ctx) {
        Ok(value) => match value.clone().into_object().and_then(Exception::from_object) {
            Some(exception) => CaughtError::Exception(exception),
            None => CaughtError::Value(value),
        },
        Err(e) => CaughtError::Error(e),
    };
    guards.classify(caught, phase)
}
