//! Privacy-protecting [`EventSink`] wrapper for run-level Git events.
//!
//! Protects `Event::WorktreeCreated`, `Event::MergeStep`, and interrupted
//! `Event::RunFinished` worktree listings before they reach the downstream
//! sink or recording tape. When no active RFC 6901 JSON Pointer field rule
//! requires object layout, string fields are protected directly on the typed
//! path without constructing intermediate `serde_json::Value` trees.

use std::borrow::Cow;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::events::{Event, EventSink, Redactor};
use crate::vocab::{Boundary, Disposition, Payload};

use super::redactor_glue::protect_json_with_pii;
use super::{PiiSettings, apply_pii};

const OMITTED_BY_PRIVACY: &str = "[omitted by privacy policy]";

/// Protect the Git executors' run-level events before either tape or display.
pub struct GitEventSink {
    inner: Arc<dyn EventSink>,
    pii: Option<PiiSettings>,
    redactor: Arc<Redactor>,
}

impl GitEventSink {
    pub(crate) fn from_pii(
        inner: Arc<dyn EventSink>,
        pii: Option<PiiSettings>,
        redactor: Arc<Redactor>,
    ) -> Self {
        Self {
            inner,
            pii,
            redactor,
        }
    }

    fn has_field_rules(&self) -> bool {
        self.pii.as_ref().is_some_and(|pii| !pii.fields.is_empty())
    }

    fn protect_json(&self, mut details: Value) -> Value {
        if protect_json_with_pii(
            &self.redactor,
            &mut details,
            self.pii.as_ref(),
            Boundary::Content,
        ) {
            details
        } else {
            Value::Null
        }
    }

    fn protect_text(&self, value: &mut String) -> bool {
        let decision = apply_pii(
            Payload::Text(value),
            Boundary::Content,
            self.pii.as_ref(),
            Some(&self.redactor),
        );
        if let Disposition::Blocked(reason) = decision.disposition {
            tracing::debug!(?reason, "privacy protected a host value");
            return false;
        }
        true
    }

    fn protect_worktree_fields(
        &self,
        name: &mut String,
        path: &mut String,
        branch: &mut String,
        base: &mut String,
    ) {
        if self.has_field_rules() {
            let details = self.protect_json(json!({
                "name": name, "path": path, "branch": branch, "base": base,
            }));
            let field = |key: &str| {
                details[key]
                    .as_str()
                    .unwrap_or(OMITTED_BY_PRIVACY)
                    .to_string()
            };
            *name = field("name");
            *path = field("path");
            *branch = field("branch");
            *base = field("base");
            return;
        }
        if self.pii.is_some() {
            let mut candidates = [name.clone(), path.clone(), branch.clone(), base.clone()];
            if candidates
                .iter_mut()
                .all(|candidate| self.protect_text(candidate))
            {
                let [new_name, new_path, new_branch, new_base] = candidates;
                *name = new_name;
                *path = new_path;
                *branch = new_branch;
                *base = new_base;
            } else {
                *name = OMITTED_BY_PRIVACY.to_string();
                *path = OMITTED_BY_PRIVACY.to_string();
                *branch = OMITTED_BY_PRIVACY.to_string();
                *base = OMITTED_BY_PRIVACY.to_string();
            }
            return;
        }
        for field in [name, path, branch, base] {
            if let Cow::Owned(redacted) = self.redactor.redact(field) {
                *field = redacted;
            }
        }
    }

    fn protect_kept_worktrees(&self, kept_worktrees: &mut Vec<String>) {
        if self.has_field_rules() {
            let mut details = self.protect_json(json!({ "kept_worktrees": kept_worktrees }));
            *kept_worktrees =
                serde_json::from_value(details["kept_worktrees"].take()).unwrap_or_default();
            return;
        }
        if self.pii.is_some() {
            let mut candidates = kept_worktrees.clone();
            if candidates
                .iter_mut()
                .all(|candidate| self.protect_text(candidate))
            {
                *kept_worktrees = candidates;
            } else {
                kept_worktrees.clear();
            }
            return;
        }
        for entry in kept_worktrees {
            if let Cow::Owned(redacted) = self.redactor.redact(entry) {
                *entry = redacted;
            }
        }
    }
}

#[async_trait]
impl EventSink for GitEventSink {
    #[tracing::instrument(skip(self, event))]
    async fn record(&self, mut event: Event) {
        if self.pii.is_some() || !self.redactor.is_noop() {
            match &mut event {
                Event::WorktreeCreated {
                    name,
                    path,
                    branch,
                    base,
                    ..
                } => {
                    self.protect_worktree_fields(name, path, branch, base);
                },
                Event::MergeStep {
                    stderr_tail: Some(tail),
                    ..
                } if self.pii.is_some() => {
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
                    self.protect_kept_worktrees(kept_worktrees);
                },
                _ => {},
            }
        }
        self.inner.record(event).await;
    }
}
