//! `QuickJS` realm construction, persistent handles, and post-phase retirement.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use rquickjs::{Context, Function, Object, Persistent, Runtime};

use crate::error::ScriptError;

use super::super::Declared;
use super::super::host::{HostState, ScriptConsole};
use super::super::modules::{JailLoader, JailResolver, MakeRejectionSlot, StartupInputs};
use super::super::watchdog::Watchdog;
use super::Boot;
use super::guards::{Guards, MemoryHeadroomGuard};
use super::load::load;

/// The functions the prelude hands back.
pub(super) struct Prelude {
    pub(super) make_ctx: Persistent<Function<'static>>,
    pub(super) make_run_ctx: Persistent<Function<'static>>,
    pub(super) configure: Persistent<Function<'static>>,
    pub(super) retire_run: Persistent<Function<'static>>,
    pub(super) settle: Persistent<Function<'static>>,
    pub(super) start_run: Persistent<Function<'static>>,
    pub(super) take_outcome: Persistent<Function<'static>>,
}

pub(super) struct Loaded {
    pub(super) plan: Persistent<Function<'static>>,
    pub(super) namespace: Persistent<Object<'static>>,
    pub(super) prelude: Prelude,
    pub(super) declared: Declared,
    pub(super) host_state: Rc<HostState>,
}

pub(super) struct Realm {
    pub(super) loaded: Option<Loaded>,
    context: Option<Context>,
    pub(super) guards: Guards,
}

impl Realm {
    pub(super) fn context(&self) -> &Context {
        self.context
            .as_ref()
            .expect("realm context is alive while serving")
    }

    pub(super) fn runtime(&self) -> &Runtime {
        &self.guards.runtime
    }

    pub(super) fn build(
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

pub(super) fn snapshot_error(reason: &str) -> ScriptError {
    ScriptError::Engine(reason.to_owned())
}

fn build_runtime(boot: &Boot) -> Result<(Runtime, Context), ScriptError> {
    let engine = |e: rquickjs::Error| ScriptError::Engine(e.to_string());
    let runtime = Runtime::new().map_err(engine)?;
    runtime.set_memory_limit(boot.limits.memory_bytes);
    runtime.set_max_stack_size(boot.limits.stack_bytes);
    let context = Context::full(&runtime).map_err(engine)?;
    Ok((runtime, context))
}

pub(super) fn declared_matches(a: &Declared, b: &Declared) -> bool {
    a.env == b.env && a.secrets == b.secrets && a.exports_run == b.exports_run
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

pub(super) fn retire_phase(realm: &Realm, loaded: &Loaded) -> bool {
    loaded.host_state.draining.set(true);
    let retired = retire_active_run(realm, loaded);
    loaded.host_state.draining.set(false);
    if !retired {
        tracing::event!(
            target: "orno_core::script::vm",
            tracing::Level::WARN,
            "failed to retire JS run cleanly; rebuilding realm"
        );
        return false;
    }
    // Bulk draining can run arbitrary jobs. Dropping a dirty runtime discards them.
    if realm.runtime().is_job_pending() {
        tracing::event!(
            target: "orno_core::script::vm",
            tracing::Level::WARN,
            "leftover JS jobs require a realm rebuild"
        );
        return false;
    }
    true
}
