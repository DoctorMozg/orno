//! Boundary entry points, rescan stability checks, and JSON size limits.

use std::ops::Range;

use serde_json::Value;

use crate::events::Redactor;
use crate::events::redactor::{REDACTION_MARKER, RedactionSnapshot};
use crate::vocab::{BlockReason, Boundary, Decision, Disposition, Payload, RuleCount};

use super::MAX_PAYLOAD_BYTES;
use super::engine::{Evaluation, SecretMatcher};
use super::settings::{PiiSettings, valid_pointer};
use super::validators::merge_spans;

const MAX_JSON_NODES: usize = 64 * 1024;
const MAX_JSON_DEPTH: usize = 64;

/// Evaluate locally and commit a replacement only when every check passes.
/// With PII disabled, leave the payload alone so callers can keep their
/// existing secret handling. With PII enabled, pass the optional secret
/// redactor here and use the resulting payload only on an allowed decision.
/// Apply before excerpting or formatting values for a sink.
#[must_use]
pub(crate) fn apply_pii(
    payload: Payload<'_>,
    boundary: Boundary<'_>,
    pii: Option<&PiiSettings>,
    secrets: Option<&Redactor>,
) -> Decision {
    match payload {
        Payload::Json(value) => {
            let (decision, replacement) = evaluate_json(value, boundary, pii, secrets);
            if let Some(replacement) = replacement {
                *value = replacement;
            }
            decision
        },
        Payload::Text(text) => {
            let (decision, replacement) = evaluate_text(text, boundary, pii, secrets);
            if let Some(replacement) = replacement {
                *text = replacement;
            }
            decision
        },
        Payload::Malformed => {
            evaluate(pii, secrets, |_, _| {
                Err::<Option<()>, _>(BlockReason::Malformed)
            })
            .0
        },
    }
}

/// [`apply_pii`] to text it leaves alone: the replacement comes back only on `Redacted`.
pub(crate) fn evaluate_text(
    text: &str,
    boundary: Boundary<'_>,
    pii: Option<&PiiSettings>,
    secrets: Option<&Redactor>,
) -> (Decision, Option<String>) {
    evaluate(pii, secrets, |_, eval| apply_text(text, boundary, eval))
}

/// Check a standalone identity string (path, command, target URL) against PII rules
/// and secret redaction. Blocks when PII blocks or would rewrite the value, or when
/// an active secret redactor matches it with PII disabled.
pub(crate) fn check_identity(
    value: &str,
    pii: Option<&PiiSettings>,
    secrets: Option<&Redactor>,
) -> Result<(), Decision> {
    if pii.is_some() {
        return evaluate_text(value, Boundary::Identity, pii, secrets)
            .0
            .into_result()
            .map(|_| ());
    }
    if secrets.is_some_and(|redactor| !redactor.is_noop() && redactor.redact(value) != value) {
        return Err(decision(Disposition::Blocked(BlockReason::Identity)));
    }
    Ok(())
}

/// [`evaluate_text`] using an already-held redaction snapshot without re-entering [`Redactor`].
pub(crate) fn evaluate_text_with_snapshot(
    text: &str,
    boundary: Boundary<'_>,
    pii: Option<&PiiSettings>,
    snapshot: &RedactionSnapshot<'_>,
) -> (Decision, Option<String>) {
    evaluate_with_matcher(pii, Some(SecretMatcher::Snapshot(snapshot)), |_, eval| {
        apply_text(text, boundary, eval)
    })
}

/// A configured replacement mapped to bytes in the original Read text.
pub(crate) struct ReadSpan {
    pub(crate) range: Range<usize>,
    pub(crate) marker: &'static str,
}

impl ReadSpan {
    pub(crate) fn credential(range: Range<usize>) -> Self {
        Self {
            range,
            marker: REDACTION_MARKER,
        }
    }
}

/// Observe both logical lines and contiguous content under one decision budget.
pub(crate) fn evaluate_read_text(
    text: &str,
    pii: Option<&PiiSettings>,
    secrets: Option<&RedactionSnapshot<'_>>,
) -> (Decision, Option<Vec<ReadSpan>>) {
    evaluate(pii, None, |_, eval| {
        let matches = eval.read_spans(text)?;
        let mut spans: Vec<_> = merge_spans(matches)
            .into_iter()
            .map(|span| ReadSpan {
                range: span.start..span.end,
                marker: span.entity.marker(),
            })
            .collect();
        if let Some(secrets) = secrets {
            spans.extend(
                secrets
                    .read_spans(text)
                    .into_iter()
                    .map(ReadSpan::credential),
            );
        }
        Ok((!spans.is_empty()).then_some(spans))
    })
}

/// Check the complete replacement under the same line and text semantics.
pub(crate) fn check_read_replacement(
    text: &str,
    pii: Option<&PiiSettings>,
) -> Result<(), BlockReason> {
    let (checked, _) = evaluate_read_text(text, pii, None);
    match checked.disposition {
        Disposition::Unchanged => Ok(()),
        Disposition::Blocked(BlockReason::Limit) => Err(BlockReason::Limit),
        _ => Err(BlockReason::Unstable),
    }
}

/// [`apply_pii`] to JSON it leaves alone: the replacement comes back only on `Redacted`.
pub(crate) fn evaluate_json(
    value: &Value,
    boundary: Boundary<'_>,
    pii: Option<&PiiSettings>,
    secrets: Option<&Redactor>,
) -> (Decision, Option<Value>) {
    evaluate(pii, secrets, |settings, eval| {
        apply_json(value, boundary, settings, eval)
    })
}

fn evaluate<T>(
    pii: Option<&PiiSettings>,
    secrets: Option<&Redactor>,
    check: impl for<'e> FnOnce(&'e PiiSettings, &mut Evaluation<'e>) -> Result<Option<T>, BlockReason>,
) -> (Decision, Option<T>) {
    evaluate_with_matcher(pii, secrets.map(SecretMatcher::Redactor), check)
}

fn evaluate_with_matcher<T>(
    pii: Option<&PiiSettings>,
    secrets: Option<SecretMatcher<'_>>,
    check: impl for<'e> FnOnce(&'e PiiSettings, &mut Evaluation<'e>) -> Result<Option<T>, BlockReason>,
) -> (Decision, Option<T>) {
    let Some(settings) = pii else {
        return (decision(Disposition::Unchanged), None);
    };
    let set = settings.rule_set();
    let Some(rules) = &set.rules else {
        return (
            decision(Disposition::Blocked(BlockReason::InvalidPolicy)),
            None,
        );
    };
    let mut eval = Evaluation::new(rules, secrets);
    let outcome = check(settings, &mut eval);
    let rules = if matches!(outcome, Err(BlockReason::Limit)) {
        Vec::new()
    } else {
        eval.counts
            .into_iter()
            .map(|((id, entity), count)| RuleCount {
                rule_id: id.to_owned(),
                entity,
                count,
            })
            .collect()
    };
    let (disposition, replacement) = match outcome {
        Ok(None) => (Disposition::Unchanged, None),
        Ok(Some(replacement)) => (Disposition::Redacted, Some(replacement)),
        Err(reason) => (Disposition::Blocked(reason), None),
    };
    (Decision { disposition, rules }, replacement)
}

fn decision(disposition: Disposition) -> Decision {
    Decision {
        disposition,
        rules: Vec::new(),
    }
}

fn apply_json<'e>(
    original: &Value,
    boundary: Boundary<'_>,
    settings: &'e PiiSettings,
    eval: &mut Evaluation<'e>,
) -> Result<Option<Value>, BlockReason> {
    check_json_size(original)?;
    let mut candidate = original.clone();
    eval.json(&mut candidate)?;
    eval.fields(original, &mut candidate, &settings.fields)?;
    eval.require_allowed()?;

    if candidate == *original {
        return Ok(None);
    }
    match boundary {
        Boundary::Identity => return Err(BlockReason::Identity),
        Boundary::Structured {
            protected,
            is_valid,
        } => {
            if protected.iter().any(|path| !valid_pointer(path)) {
                return Err(BlockReason::Malformed);
            }
            if protected
                .iter()
                .any(|path| original.pointer(path) != candidate.pointer(path))
            {
                return Err(BlockReason::Identity);
            }
            if !is_valid(&candidate) {
                return Err(BlockReason::Schema);
            }
        },
        Boundary::Content => {},
    }

    check_json_size(&candidate)?;
    let mut rescan = Evaluation::new(eval.rules, eval.secrets);
    let mut checked = candidate.clone();
    rescan.json(&mut checked)?;
    rescan.fields(&candidate, &mut checked, &settings.fields)?;
    if rescan.blocked.is_some() || checked != candidate {
        return Err(BlockReason::Unstable);
    }
    Ok(Some(candidate))
}

fn apply_text(
    original: &str,
    boundary: Boundary<'_>,
    eval: &mut Evaluation<'_>,
) -> Result<Option<String>, BlockReason> {
    if matches!(boundary, Boundary::Structured { .. }) {
        return Err(BlockReason::Malformed);
    }
    if original.len() > MAX_PAYLOAD_BYTES {
        return Err(BlockReason::Limit);
    }
    let candidate = eval.text(original)?;
    eval.require_allowed()?;
    let Some(candidate) = candidate else {
        return Ok(None);
    };
    if matches!(boundary, Boundary::Identity) {
        return Err(BlockReason::Identity);
    }
    if candidate.len() > MAX_PAYLOAD_BYTES {
        return Err(BlockReason::Limit);
    }
    let mut rescan = Evaluation::new(eval.rules, eval.secrets);
    if rescan.text(&candidate)?.is_some() || rescan.blocked.is_some() {
        return Err(BlockReason::Unstable);
    }
    Ok(Some(candidate))
}

fn check_json_size(value: &Value) -> Result<(), BlockReason> {
    fn visit(value: &Value, depth: usize, nodes: &mut usize, bytes: &mut usize) -> bool {
        if depth > MAX_JSON_DEPTH || *nodes == 0 {
            return false;
        }
        *nodes -= 1;
        match value {
            Value::String(text) => spend(bytes, text.len()).is_ok(),
            Value::Array(items) => items
                .iter()
                .all(|item| visit(item, depth + 1, nodes, bytes)),
            Value::Object(entries) => entries.iter().all(|(key, item)| {
                spend(bytes, key.len()).is_ok() && visit(item, depth + 1, nodes, bytes)
            }),
            _ => true,
        }
    }

    let mut nodes = MAX_JSON_NODES;
    let mut bytes = MAX_PAYLOAD_BYTES;
    visit(value, 0, &mut nodes, &mut bytes)
        .then_some(())
        .ok_or(BlockReason::Limit)
}

pub(super) fn spend(remaining: &mut usize, amount: usize) -> Result<(), BlockReason> {
    *remaining = remaining.checked_sub(amount).ok_or(BlockReason::Limit)?;
    Ok(())
}
