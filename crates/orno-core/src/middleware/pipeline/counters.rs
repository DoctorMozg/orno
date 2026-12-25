use std::cell::Cell;

/// Work the privacy middleware did on this thread since the last `reset`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub(crate) regex_compiles: u64,
    pub(crate) validator_compiles: u64,
    pub(crate) message_clones: u64,
    pub(crate) tool_clones: u64,
}

thread_local! {
    static COUNTS: Cell<Counts> = Cell::new(Counts::default());
}

pub(crate) fn reset() {
    COUNTS.set(Counts::default());
}

pub(crate) fn snapshot() -> Counts {
    COUNTS.get()
}

pub(crate) fn record(update: impl FnOnce(&mut Counts)) {
    let mut counts = COUNTS.get();
    update(&mut counts);
    COUNTS.set(counts);
}
