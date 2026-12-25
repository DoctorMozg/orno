use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicUsize};

pub(super) static ACTIVE: AtomicBool = AtomicBool::new(false);
pub(super) static WALKS: AtomicUsize = AtomicUsize::new(0);
pub(super) static NORMAL_FILES: AtomicUsize = AtomicUsize::new(0);
pub(super) static PROBE_FILES: AtomicUsize = AtomicUsize::new(0);
pub(super) static IGNORED_READ_DIR_ENTRIES: AtomicUsize = AtomicUsize::new(0);

pub(super) fn record(counter: &AtomicUsize) {
    if ACTIVE.load(Relaxed) {
        counter.fetch_add(1, Relaxed);
    }
}
