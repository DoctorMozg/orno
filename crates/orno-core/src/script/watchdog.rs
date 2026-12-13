//! The interrupt handler's state: a deadline the VM thread arms around each
//! entry into script code, and a cancel flag any thread may set.

use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Lives on the VM thread; only the cancel flags are shared with other threads.
pub(crate) struct Watchdog {
    deadline: Cell<Option<Instant>>,
    timed_out: Cell<bool>,
    drain_abort: Cell<bool>,
    suspended: Cell<bool>,
    vm_cancel: Arc<AtomicBool>,
    run_cancel: RefCell<Option<Arc<AtomicBool>>>,
}

/// Temporarily suppresses watchdog interrupts while native code runs internal
/// classification helpers.
#[must_use]
pub(crate) struct SuspendGuard<'a> {
    watchdog: &'a Watchdog,
    previous: bool,
}

impl Drop for SuspendGuard<'_> {
    fn drop(&mut self) {
        self.watchdog.suspended.set(self.previous);
    }
}

impl Watchdog {
    pub(crate) fn new(vm_cancel: Arc<AtomicBool>) -> Self {
        Self {
            deadline: Cell::new(None),
            timed_out: Cell::new(false),
            drain_abort: Cell::new(false),
            suspended: Cell::new(false),
            vm_cancel,
            run_cancel: RefCell::new(None),
        }
    }

    /// Start a fresh deadline `limit` from now with no per-run cancel token.
    pub(crate) fn arm(&self, limit: Duration) {
        self.timed_out.set(false);
        self.drain_abort.set(false);
        self.deadline.set(Instant::now().checked_add(limit));
        *self.run_cancel.borrow_mut() = None;
    }

    /// Start a fresh deadline `limit` from now and bind a per-run cancel token
    /// that stays active only until [`Self::disarm`].
    pub(crate) fn arm_run(&self, limit: Duration, run_cancel: Arc<AtomicBool>) {
        self.timed_out.set(false);
        self.drain_abort.set(false);
        self.deadline.set(Instant::now().checked_add(limit));
        *self.run_cancel.borrow_mut() = Some(run_cancel);
    }

    /// Interrupt any leftover JS execution during post-run job draining without
    /// altering `timed_out` or `vm_cancel`.
    pub(crate) fn arm_drain_abort(&self) {
        self.drain_abort.set(true);
    }

    pub(crate) fn disarm(&self) {
        self.deadline.set(None);
        self.drain_abort.set(false);
        *self.run_cancel.borrow_mut() = None;
    }

    pub(crate) fn suspend(&self) -> SuspendGuard<'_> {
        let previous = self.suspended.replace(true);
        SuspendGuard {
            watchdog: self,
            previous,
        }
    }

    pub(crate) fn expired(&self) -> bool {
        if self.timed_out() {
            return true;
        }
        if self.deadline.get().is_some_and(|d| Instant::now() >= d) {
            self.timed_out.set(true);
            return true;
        }
        false
    }

    /// Remaining wall-clock time before the armed deadline expires, or `None`
    /// when disarmed. Marks `timed_out` when the deadline has already passed.
    pub(crate) fn remaining(&self) -> Option<Duration> {
        let deadline = self.deadline.get()?;
        let now = Instant::now();
        if now >= deadline {
            self.timed_out.set(true);
            Some(Duration::ZERO)
        } else {
            Some(deadline.saturating_duration_since(now))
        }
    }

    /// The engine's interrupt callback: `true` aborts the running script
    /// with an exception it cannot catch.
    pub(crate) fn should_interrupt(&self) -> bool {
        if self.suspended.get() {
            return false;
        }
        if self.drain_abort.get() || self.cancelled() {
            return true;
        }
        match self.deadline.get() {
            Some(deadline) if Instant::now() >= deadline => {
                self.timed_out.set(true);
                true
            },
            _ => false,
        }
    }

    pub(crate) fn timed_out(&self) -> bool {
        self.timed_out.get()
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.vm_cancel.load(Ordering::Relaxed)
            || self
                .run_cancel
                .borrow()
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Relaxed))
    }
}
