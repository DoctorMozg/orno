//! Event sink trait. Concrete impls live in sibling files
//! (`in_memory_sink.rs`, `streaming_sink.rs`, `git_sink.rs`) so the trait
//! file stays a contract page.
//!
//! The sink owns `seq` and `timestamp` assignment. Callers pass bare
//! `Event` values; the sink wraps them into `EventEnvelope` with a
//! monotonic seq so a run's events are totally ordered regardless of
//! which subsystem (runner, executor) emits them.

use async_trait::async_trait;

use super::Event;

/// Temporary re-export of [`super::git_sink::GitEventSink`] for callers
/// migrating to [`crate::events::GitEventSink`].
pub use super::git_sink::GitEventSink;

/// Append-only lifecycle event consumer.
///
/// Implementations own sequence numbering and timestamps so events emitted
/// across the runner and executors share a single total order.
#[async_trait]
pub trait EventSink: Send + Sync {
    /// Wrap `event` in an envelope with a freshly-minted seq and the
    /// current UTC timestamp, then persist it. The runner and executors
    /// both call this — the sink is the single authority on
    /// cross-emitter ordering.
    async fn record(&self, event: Event);
}
