//! Public `middleware::privacy` facade and `ResolvedMiddleware` adapters over `crate::privacy`.

use std::sync::Arc;

use serde_json::Value;

use crate::events::redactor::RedactionSnapshot;
use crate::events::{EventSink, Redactor};
use crate::llm::DestinationPolicy;
use crate::privacy::git_sink::GitEventSink;
pub(crate) use crate::privacy::mcp_json::check_json_cap;
use crate::privacy::redactor_glue::{protect_diagnostic_with_pii, protect_json_with_pii};
pub use crate::privacy::{
    ALGORITHM_VERSION, BlockReason, Boundary, CompiledRules, Decision, Disposition, EntityType,
    FieldRule, Payload, PiiSettings, PrivacyAction, Recognizer, RuleCount,
};
pub(crate) use crate::privacy::{MAX_PAYLOAD_BYTES, ReadSpan};

use super::ResolvedMiddleware;

/// Evaluate locally and commit a replacement only when every check passes.
/// With PII disabled, leave the payload alone so callers can keep their
/// existing secret handling. With PII enabled, pass the optional secret
/// redactor here and use the resulting payload only on an allowed decision.
/// Apply before excerpting or formatting values for a sink.
#[must_use]
pub fn apply(
    payload: Payload<'_>,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    secrets: Option<&Redactor>,
) -> Decision {
    crate::privacy::apply_pii(payload, boundary, policy.pii.as_ref(), secrets)
}

/// [`apply`] to text it leaves alone: the replacement comes back only on `Redacted`.
pub(crate) fn evaluate_text(
    text: &str,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    secrets: Option<&Redactor>,
) -> (Decision, Option<String>) {
    crate::privacy::evaluate_text(text, boundary, policy.pii.as_ref(), secrets)
}

/// Check a standalone identity string against PII rules and secret redaction.
pub(crate) fn check_identity(
    value: &str,
    policy: Option<&ResolvedMiddleware>,
    secrets: Option<&Redactor>,
) -> Result<(), Decision> {
    crate::privacy::check_identity(value, policy.and_then(|p| p.pii.as_ref()), secrets)
}

/// Observe both logical lines and contiguous content under one decision budget.
pub(crate) fn evaluate_read_text(
    text: &str,
    policy: &ResolvedMiddleware,
    secrets: Option<&RedactionSnapshot<'_>>,
) -> (Decision, Option<Vec<ReadSpan>>) {
    crate::privacy::evaluate_read_text(text, policy.pii.as_ref(), secrets)
}

/// Check the complete replacement under the same line and text semantics.
pub(crate) fn check_read_replacement(
    text: &str,
    policy: &ResolvedMiddleware,
) -> Result<(), BlockReason> {
    crate::privacy::check_read_replacement(text, policy.pii.as_ref())
}

/// [`apply`] to JSON it leaves alone: the replacement comes back only on `Redacted`.
pub(crate) fn evaluate_json(
    value: &Value,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    secrets: Option<&Redactor>,
) -> (Decision, Option<Value>) {
    crate::privacy::evaluate_json(value, boundary, policy.pii.as_ref(), secrets)
}

/// Validate the JSON documents in rewritten or bounded MCP feedback.
pub(crate) fn check_rendered_json(
    rendered: &str,
    protected: &str,
    middleware: &ResolvedMiddleware,
    redactor: &Redactor,
) -> Result<(), Decision> {
    crate::privacy::mcp_json::check_rendered_json(
        rendered,
        protected,
        middleware.pii.as_ref(),
        redactor,
    )
}

/// Protect a script or protocol diagnostic using an already-held redaction snapshot.
///
/// Applies `metadata_only` omission, `Boundary::Content` PII rules alongside
/// snapshot secret redaction (including marker-collision stability checks), and
/// a single final `truncate_excerpt(..., max_output_bytes)` pass without
/// re-entering [`Redactor`]'s lock.
#[must_use]
pub fn protect_diagnostic_with_snapshot(
    raw: &str,
    snapshot: &RedactionSnapshot<'_>,
    defaults: &ResolvedMiddleware,
    metadata_only: bool,
    max_output_bytes: usize,
) -> String {
    protect_diagnostic_with_pii(
        raw,
        snapshot,
        defaults.pii.as_ref(),
        metadata_only,
        max_output_bytes,
    )
}

impl Redactor {
    /// Protect a complete JSON value before any caller formats or caps it.
    /// Return false for a blocked boundary; the value then remains intact.
    pub fn protect_json(
        &self,
        value: &mut Value,
        policy: &ResolvedMiddleware,
        boundary: Boundary<'_>,
    ) -> bool {
        protect_json_with_pii(self, value, policy.pii.as_ref(), boundary)
    }
}

impl GitEventSink {
    /// Wrap `inner` so Git lifecycle events pass through `defaults` privacy
    /// rules and `redactor` before reaching the underlying sink.
    #[must_use]
    pub fn new(
        inner: Arc<dyn EventSink>,
        defaults: ResolvedMiddleware,
        redactor: Arc<Redactor>,
    ) -> Self {
        Self::from_pii(inner, defaults.pii, redactor)
    }
}

impl DestinationPolicy {
    /// The policy an agent's middleware implies; with `pii` set it checks
    /// destinations through the privacy identity boundary and forbids unprepared probes.
    #[must_use]
    pub fn from_middleware(middleware: Arc<ResolvedMiddleware>) -> Self {
        match Arc::try_unwrap(middleware) {
            Ok(middleware) => Self::from_pii(middleware.pii),
            Err(middleware) => {
                // Populate the shared cache once so repeated clones reuse the compiled rules.
                if let Some(pii) = middleware.pii.as_ref() {
                    pii.precompile();
                }
                Self::from_pii(middleware.pii.clone())
            },
        }
    }
}
