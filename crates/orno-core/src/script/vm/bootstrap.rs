//! Prelude installation and built-in `orno` module bootstrap.

use std::rc::Rc;
use std::time::Duration;

use rquickjs::promise::PromiseState;
use rquickjs::{Context, Ctx, Function, Object, Persistent, Value};

use crate::error::ScriptError;

use super::super::host::{HostState, build_orno_host, build_prelude_host};
use super::super::modules::{ORNO_SOURCE, ORNO_SPECIFIER};
use super::guards::{Guards, Phase, SavedFailure};
use super::load::evaluate_module;
use super::realm::Prelude;

/// `Date` reads as the epoch and `Math.random` starts from this seed in
/// validate and plan, so two runs of one pipeline plan identically.
const PLAN_CLOCK_MS: f64 = 0.0;
const PLAN_RNG_SEED: u32 = 0x4f52_4e4f;

const PRELUDE: &str = include_str!("../prelude.js");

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

pub(super) fn bootstrap_orno(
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
            tracing::event!(
                target: "orno_core::script::vm",
                tracing::Level::DEBUG,
                error = %e,
                "host handoff global already gone"
            );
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

pub(super) fn bootstrap_prelude(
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
