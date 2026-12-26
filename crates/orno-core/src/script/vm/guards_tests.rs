use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rquickjs::{Context, Runtime};

use super::guards::{Guards, MemoryHeadroomGuard, Phase, RejectionHooks, SavedFailure};
use crate::error::ScriptError;
use crate::script::ScriptLimits;
use crate::script::watchdog::Watchdog;

fn make_guards(memory_bytes: usize) -> (Guards, Context, Arc<AtomicBool>) {
    let runtime = Runtime::new().expect("quickjs runtime");
    runtime.set_memory_limit(memory_bytes);
    let context = Context::full(&runtime).expect("quickjs context");
    let cancel = Arc::new(AtomicBool::new(false));
    let guards = Guards {
        watchdog: Rc::new(Watchdog::new(Arc::clone(&cancel))),
        runtime,
        rejections: RejectionHooks::new(),
        limits: ScriptLimits {
            memory_bytes,
            load_deadline: Duration::from_secs(7),
            ..ScriptLimits::default()
        },
        allocation_failed: Cell::new(false),
    };
    (guards, context, cancel)
}

#[test]
fn memory_headroom_and_timeout_and_interruption_precedence() {
    let (guards, _ctx, cancel) = make_guards(0);
    // Zero base limit stays zero under MemoryHeadroomGuard and never forces rebuild.
    {
        let _guard = MemoryHeadroomGuard::enter(&guards.runtime, 0);
        assert!(!guards.heap_requires_rebuild());
    }
    guards.allocation_failed.set(true);
    assert!(guards.heap_requires_rebuild());
    assert!(!guards.heap_requires_rebuild());

    assert!(matches!(
        guards.timeout_error(Phase::Load),
        ScriptError::Timeout {
            phase: "module load",
            limit,
        } if limit == Duration::from_secs(7)
    ));
    assert!(matches!(
        guards.timeout_error(Phase::Plan(Duration::from_secs(3))),
        ScriptError::Timeout {
            phase: "plan()",
            limit,
        } if limit == Duration::from_secs(3)
    ));
    assert!(matches!(
        guards.timeout_error(Phase::Run(Duration::from_secs(9))),
        ScriptError::Timeout {
            phase: "run()",
            limit,
        } if limit == Duration::from_secs(9)
    ));

    // Expired deadline reports Timeout, but Cancelled always takes precedence.
    guards.watchdog.arm(Duration::ZERO);
    assert!(guards.interrupted());
    assert!(matches!(
        guards.interruption(Phase::Load),
        Some(ScriptError::Timeout {
            phase: "module load",
            ..
        })
    ));
    cancel.store(true, Ordering::SeqCst);
    assert!(matches!(
        guards.interruption(Phase::Load),
        Some(ScriptError::Cancelled)
    ));
    guards.watchdog.disarm();
}

#[test]
fn classify_maps_allocation_resolving_and_engine_errors() {
    let (guards, ctx, _cancel) = make_guards(8 * 1024 * 1024);

    let alloc = guards.classify(
        &ctx,
        SavedFailure::Error(rquickjs::Error::Allocation),
        Phase::Load,
    );
    assert!(matches!(alloc, ScriptError::MemoryLimit { .. }));
    assert!(guards.heap_requires_rebuild());

    let rejected = guards.classify(
        &ctx,
        SavedFailure::Error(rquickjs::Error::Resolving {
            base: "entry.mjs".into(),
            name: "./evil.mjs".into(),
            message: Some("escaped jail".into()),
        }),
        Phase::Load,
    );
    assert!(matches!(
        rejected,
        ScriptError::ModuleRejected {
            importer,
            specifier,
            reason,
        } if importer == "entry.mjs" && specifier == "./evil.mjs" && reason == "escaped jail"
    ));

    let engine = guards.classify(
        &ctx,
        SavedFailure::Error(rquickjs::Error::Unknown),
        Phase::Load,
    );
    assert!(matches!(engine, ScriptError::Engine(_)));
}

#[test]
fn classify_handles_thrown_values_rejection_hooks_and_cancel() {
    let (guards, ctx, cancel) = make_guards(8 * 1024 * 1024);

    let thrown_obj = ctx.with(|js| {
        let err = js.eval::<(), _>("throw { code: 42 };").unwrap_err();
        SavedFailure::from_error(&js, err)
    });
    assert!(matches!(
        guards.classify(&ctx, thrown_obj, Phase::Run(Duration::from_secs(1))),
        ScriptError::Exception { message, stack } if message.contains("42") && stack.is_empty()
    ));

    let thrown_bigint = ctx.with(|js| {
        let err = js.eval::<(), _>("throw 1n;").unwrap_err();
        SavedFailure::from_error(&js, err)
    });
    assert!(matches!(
        guards.classify(&ctx, thrown_bigint, Phase::Run(Duration::from_secs(1))),
        ScriptError::Exception { message, .. } if message == "a non-error value was thrown"
    ));

    ctx.with(|js| {
        let make = js.eval::<rquickjs::Function, _>("(() => {})").unwrap();
        let take = js
            .eval::<rquickjs::Function, _>("(() => { throw new Error('hook boom'); })")
            .unwrap();
        guards.rejections.install(&js, make, take);
    });
    let thrown_err = ctx.with(|js| {
        let err = js
            .eval::<(), _>("throw new Error('real err');")
            .unwrap_err();
        SavedFailure::from_error(&js, err)
    });
    assert!(matches!(
        guards.classify(&ctx, thrown_err, Phase::Load),
        ScriptError::Exception { message, .. } if message == "real err"
    ));
    guards.rejections.clear();

    let saved = ctx.with(|js| {
        let err = js
            .eval::<(), _>("throw new Error('discarded');")
            .unwrap_err();
        SavedFailure::from_error(&js, err)
    });
    cancel.store(true, Ordering::SeqCst);
    assert!(matches!(
        guards.classify(&ctx, saved, Phase::Load),
        ScriptError::Cancelled
    ));
}
