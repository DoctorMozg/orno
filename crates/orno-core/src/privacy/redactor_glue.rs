//! Privacy-aware helpers bridging [`Redactor`] and [`PiiSettings`] without
//! pulling `middleware` into `events` or `privacy`.

use serde_json::Value;

use crate::events::Redactor;
use crate::events::redactor::RedactionSnapshot;
use crate::events::truncate_excerpt;
use crate::vocab::{Boundary, Disposition, Payload};

use super::{PiiSettings, apply_pii, evaluate_text_with_snapshot};

/// Fixed replacement when privacy policy blocks or omits a script diagnostic.
const OMITTED_DIAGNOSTIC: &str = "script diagnostic details omitted by privacy policy";

/// Protect a script or protocol diagnostic using an already-held redaction snapshot.
pub(crate) fn protect_diagnostic_with_pii(
    raw: &str,
    snapshot: &RedactionSnapshot<'_>,
    pii: Option<&PiiSettings>,
    metadata_only: bool,
    max_output_bytes: usize,
) -> String {
    if metadata_only {
        return OMITTED_DIAGNOSTIC.to_owned();
    }
    if pii.is_some() {
        let (decision, replacement) =
            evaluate_text_with_snapshot(raw, Boundary::Content, pii, snapshot);
        if let Disposition::Blocked(reason) = decision.disposition {
            tracing::debug!(?reason, "privacy protected a diagnostic");
            return OMITTED_DIAGNOSTIC.to_owned();
        }
        let allowed = replacement.as_deref().unwrap_or(raw);
        return truncate_excerpt(allowed, max_output_bytes);
    }
    let redacted = snapshot.redact(raw);
    truncate_excerpt(&redacted, max_output_bytes)
}

/// Protect a complete JSON value before any caller formats or caps it.
/// Return false for a blocked boundary; the value then remains intact.
pub(crate) fn protect_json_with_pii(
    redactor: &Redactor,
    value: &mut Value,
    pii: Option<&PiiSettings>,
    boundary: Boundary<'_>,
) -> bool {
    if pii.is_some() {
        let decision = apply_pii(Payload::Json(value), boundary, pii, Some(redactor));
        if let Disposition::Blocked(reason) = decision.disposition {
            tracing::debug!(?reason, "privacy protected a host value");
            return false;
        }
        return true;
    }
    redactor.protect_json_secrets(value, boundary)
}
