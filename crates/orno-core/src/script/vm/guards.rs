//! VM heap headroom, saved JS failures, and error classification.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use rquickjs::{Context, Ctx, Exception, Function, JobError, Object, Persistent, Runtime, Value};

use crate::error::ScriptError;

use super::super::ScriptLimits;
use super::super::modules::{MakeRejectionSlot, Rejection};
use super::super::watchdog::Watchdog;

const HEADROOM_BYTES: usize = 256 * 1024;

/// Temporarily raises `QuickJS`'s memory limit during internal error
/// classification and post-run teardown so already-exhausted heaps do not fail
/// cleanup or error inspection. Always constructed outside `Context::with`.
#[must_use]
pub(super) struct MemoryHeadroomGuard<'a> {
    runtime: &'a Runtime,
    restore_bytes: usize,
}

impl<'a> MemoryHeadroomGuard<'a> {
    pub(super) fn enter(runtime: &'a Runtime, base_bytes: usize) -> Self {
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

pub(super) enum SavedFailure {
    Error(rquickjs::Error),
    Value {
        value: Persistent<Value<'static>>,
        is_exception: bool,
    },
}

impl SavedFailure {
    pub(super) fn from_error(ctx: &Ctx<'_>, error: rquickjs::Error) -> Self {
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

    pub(super) fn from_job(ctx: &Ctx<'_>, job: &JobError) -> Self {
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

/// Paired prelude hooks that construct and recognize module-rejection exceptions.
pub(super) struct RejectionHooks {
    make: MakeRejectionSlot,
    take: MakeRejectionSlot,
}

impl RejectionHooks {
    pub(super) fn new() -> Self {
        Self {
            make: Rc::new(RefCell::new(None)),
            take: Rc::new(RefCell::new(None)),
        }
    }

    pub(super) fn make_slot(&self) -> MakeRejectionSlot {
        Rc::clone(&self.make)
    }

    pub(super) fn install<'js>(&self, ctx: &Ctx<'js>, make: Function<'js>, take: Function<'js>) {
        *self.make.borrow_mut() = Some(Persistent::save(ctx, make));
        *self.take.borrow_mut() = Some(Persistent::save(ctx, take));
    }

    pub(super) fn clear(&self) {
        *self.make.borrow_mut() = None;
        *self.take.borrow_mut() = None;
    }

    fn take_matching<'js>(&self, ctx: &Ctx<'js>, value: &Value<'js>) -> Option<Rejection> {
        let take_rejection = self.take.borrow().clone()?;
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
}

/// What the error classifier needs to explain a failure.
pub(super) struct Guards {
    pub(super) watchdog: Rc<Watchdog>,
    pub(super) runtime: Runtime,
    pub(super) rejections: RejectionHooks,
    pub(super) limits: ScriptLimits,
    pub(super) allocation_failed: Cell<bool>,
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Load,
    /// Carries the plan call's wall-clock limit for the error message.
    Plan(Duration),
    /// Carries the run's wall-clock limit for the error message.
    Run(Duration),
}

impl Guards {
    /// Explain an active cancellation or deadline expiry, keeping `Cancelled` ahead of `Timeout`.
    pub(super) fn interruption(&self, phase: Phase) -> Option<ScriptError> {
        if self.watchdog.cancelled() {
            Some(ScriptError::Cancelled)
        } else if self.watchdog.expired() {
            Some(self.timeout_error(phase))
        } else {
            None
        }
    }

    pub(super) fn interrupted(&self) -> bool {
        self.watchdog.cancelled() || self.watchdog.expired()
    }

    pub(super) fn memory_error(&self) -> ScriptError {
        ScriptError::MemoryLimit {
            limit_bytes: self.limits.memory_bytes,
        }
    }

    pub(super) fn heap_requires_rebuild(&self) -> bool {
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
        self.rejections.take_matching(ctx, value)
    }

    pub(super) fn timeout_error(&self, phase: Phase) -> ScriptError {
        match phase {
            Phase::Load => ScriptError::Timeout {
                phase: "module load",
                limit: self.limits.load_deadline,
            },
            Phase::Plan(limit) => ScriptError::Timeout {
                phase: "plan()",
                limit,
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
        if let Some(err) = self.interruption(phase) {
            return err;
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
        self.interruption(phase).unwrap_or(err)
    }

    pub(super) fn classify(
        &self,
        context: &Context,
        failure: SavedFailure,
        phase: Phase,
    ) -> ScriptError {
        if let Some(err) = self.interruption(phase) {
            failure.discard(context);
            return err;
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
