//! Walk, glob and path-display helpers shared by `Grep` and `Glob`.

mod matcher;
mod walk;

pub(super) use matcher::{PathMatcher, display_path, push_skipped_line, run_search};
#[cfg(test)]
pub(super) use walk::search_files;
pub(super) use walk::{Skipped, visit_files, visit_ordered_files};

/// Most ignored paths a search counts; past it the skipped line reads `N+`.
pub(super) const SKIPPED_COUNT_CAP: usize = 10_000;

/// Raw directory entries the optional count may inspect across all ignored subtrees.
const IGNORED_ENTRY_LIMIT: usize = 1_024;

/// Directory opens and entry reads allowed in the normal walk after ordered results stop.
const FOOTER_WALK_LIMIT: usize = 100_000;

#[cfg(all(test, debug_assertions))]
thread_local! {
    static NORMAL_READ_DIR_ENTRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod measurement;

#[cfg(test)]
pub(super) mod fixtures;

#[cfg(test)]
mod tests;
