//! Event sink trait. Concrete impls live in sibling files
//! (`in_memory_sink.rs` today; feature-gated `SqliteSink` or OTLP
//! forwarders in later phases) so the trait file stays a contract page.
//!
//! The sink owns `seq` and `timestamp` assignment. Callers pass bare
//! `Event` values; the sink wraps them into `EventEnvelope` with a
//! monotonic seq so a run's events are totally ordered regardless of
//! which subsystem (runner, executor) emits them.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;

use super::{Event, Redactor};

#[async_trait]
pub trait EventSink: Send + Sync {
    /// Wrap `event` in an envelope with a freshly-minted seq and the
    /// current UTC timestamp, then persist it. The runner and executors
    /// both call this — the sink is the single authority on
    /// cross-emitter ordering.
    async fn record(&self, event: Event);
}

/// Protect the Git executors' run-level events before either tape or display.
pub struct GitEventSink {
    inner: Arc<dyn EventSink>,
    defaults: ResolvedMiddleware,
    redactor: Arc<Redactor>,
}

impl GitEventSink {
    #[must_use]
    pub fn new(
        inner: Arc<dyn EventSink>,
        defaults: ResolvedMiddleware,
        redactor: Arc<Redactor>,
    ) -> Self {
        Self {
            inner,
            defaults,
            redactor,
        }
    }

    fn protect(&self, mut details: Value) -> Value {
        if self
            .redactor
            .protect_json(&mut details, &self.defaults, Boundary::Content)
        {
            details
        } else {
            Value::Null
        }
    }
}

#[async_trait]
impl EventSink for GitEventSink {
    async fn record(&self, mut event: Event) {
        if self.defaults.pii.is_some() || !self.redactor.is_noop() {
            match &mut event {
                Event::WorktreeCreated {
                    name,
                    path,
                    branch,
                    base,
                    ..
                } => {
                    let details = self.protect(json!({
                        "name": name, "path": path, "branch": branch, "base": base,
                    }));
                    let field = |key: &str| {
                        details[key]
                            .as_str()
                            .unwrap_or("[omitted by privacy policy]")
                            .to_string()
                    };
                    *name = field("name");
                    *path = field("path");
                    *branch = field("branch");
                    *base = field("base");
                },
                Event::MergeStep {
                    stderr_tail: Some(tail),
                    ..
                } if self.defaults.pii.is_some() => {
                    // Git has already bounded this diagnostic, so an unmatched
                    // fragment is insufficient evidence that it is safe to emit.
                    *tail = "[output omitted: incomplete git diagnostic]".into();
                },
                Event::RunFinished {
                    ok: false,
                    error: None,
                    kept_worktrees,
                    ..
                } => {
                    // On interruption the CLI inventories retained worktrees
                    // directly, before the runner can protect the outcome.
                    let mut details = self.protect(json!({ "kept_worktrees": kept_worktrees }));
                    *kept_worktrees = serde_json::from_value(details["kept_worktrees"].take())
                        .unwrap_or_default();
                },
                _ => {},
            }
        }
        self.inner.record(event).await;
    }
}
