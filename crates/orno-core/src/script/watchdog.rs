//! The interrupt handler's state: a deadline the VM thread arms around each
//! entry into script code, and a cancel flag any thread may set.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Lives on the VM thread; only `cancel` is shared with other threads.
pub(crate) struct Watchdog {
    deadline: Cell<Option<Instant>>,
    timed_out: Cell<bool>,
    cancel: Arc<AtomicBool>,
}

impl Watchdog {
    pub(crate) fn new(cancel: Arc<AtomicBool>) -> Self {
        Self {
            deadline: Cell::new(None),
            timed_out: Cell::new(false),
            cancel,
        }
    }

    /// Start a fresh deadline `limit` from now.
    pub(crate) fn arm(&self, limit: Duration) {
        self.timed_out.set(false);
        self.deadline.set(Some(Instant::now() + limit));
    }

    pub(crate) fn disarm(&self) {
        self.deadline.set(None);
    }

    /// The engine's interrupt callback: `true` aborts the running script
    /// with an exception it cannot catch.
    pub(crate) fn should_interrupt(&self) -> bool {
        if self.cancel.load(Ordering::Relaxed) {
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
        self.cancel.load(Ordering::Relaxed)
    }
}
