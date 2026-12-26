//! JSON-boundary privacy verification for rendered and bounded MCP tool feedback.

use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::value::RawValue;

use crate::events::Redactor;
use crate::util::json_scan::{
    JsonDocument, JsonScanError, matches_structured_copy, same_json_shape, scan_json_documents,
};
use crate::vocab::{BlockReason, Boundary, Decision, Disposition, Payload};

use super::{PiiSettings, apply_pii};

pub(crate) fn apply_compact_edits(
    content: &str,
    compact: &str,
    checked: &str,
) -> Result<String, Decision> {
    let documents = json_documents(content)?;
    let compact_docs = json_documents(compact)?;
    let checked_docs = json_documents(checked)?;
    if documents.len() != compact_docs.len() || compact_docs.len() != checked_docs.len() {
        return Err(malformed());
    }

    let mut result = content.to_owned();
    let (mut content_end, mut compact_end, mut checked_end) =
        (content.len(), compact.len(), checked.len());
    for ((original, compact_doc), checked_doc) in documents
        .into_iter()
        .zip(compact_docs)
        .zip(checked_docs)
        .rev()
    {
        let gap = &compact[compact_doc.range.end..compact_end];
        if content[original.range.end..content_end] != *gap
            || checked[checked_doc.range.end..checked_end] != *gap
        {
            return Err(malformed());
        }
        (content_end, compact_end, checked_end) = (
            original.range.start,
            compact_doc.range.start,
            checked_doc.range.start,
        );
        if compact[compact_doc.range] != checked[checked_doc.range.clone()] {
            if original.value != compact_doc.value
                || !same_json_shape(&compact_doc.value, &checked_doc.value)
            {
                return Err(malformed());
            }
            let source = &content[original.range.clone()];
            let mut edits = Vec::new();
            collect_compact_edits(source, &compact_doc.value, &checked_doc.value, &mut edits)?;
            let base = source.as_ptr() as usize;
            let mut edits: Vec<_> = edits
                .into_iter()
                .map(|(leaf, replacement)| {
                    let start = original.range.start + (leaf.as_ptr() as usize - base);
                    (start..start + leaf.len(), replacement)
                })
                .collect();
            edits.sort_unstable_by_key(|(range, _)| std::cmp::Reverse(range.start));
            for (range, replacement) in edits {
                result.replace_range(range, &replacement);
            }
        }
    }
    if content[..content_end] != compact[..compact_end]
        || checked[..checked_end] != compact[..compact_end]
    {
        return Err(malformed());
    }
    Ok(result)
}

fn collect_compact_edits<'a>(
    source: &'a str,
    before: &Value,
    after: &Value,
    edits: &mut Vec<(&'a str, String)>,
) -> Result<(), Decision> {
    if before == after {
        return Ok(());
    }

    // RawValue borrows the exact wire span, including any original escapes.
    match (before, after) {
        (Value::Object(before), Value::Object(after)) => {
            let members: BTreeMap<String, &RawValue> =
                serde_json::from_str(source).map_err(|_| malformed())?;
            for (key, raw) in members {
                let before = before.get(&key).ok_or_else(malformed)?;
                let after = after.get(&key).ok_or_else(malformed)?;
                collect_compact_edits(raw.get(), before, after, edits)?;
            }
        },
        (Value::Array(before), Value::Array(after)) => {
            let elements: Vec<&RawValue> = serde_json::from_str(source).map_err(|_| malformed())?;
            for ((raw, before), after) in elements.into_iter().zip(before).zip(after) {
                collect_compact_edits(raw.get(), before, after, edits)?;
            }
        },
        _ => {
            if before.is_number() && !matches_structured_copy(source, before) {
                return Err(malformed());
            }
            edits.push((source, after.to_string()));
        },
    }
    Ok(())
}

/// Validate the JSON documents in rewritten or bounded MCP feedback.
pub(crate) fn check_rendered_json(
    rendered: &str,
    protected: &str,
    pii: Option<&PiiSettings>,
    redactor: &Redactor,
) -> Result<(), Decision> {
    verify_rendered_json(rendered, protected, pii, redactor, true)
}

pub(crate) fn verify_rendered_json(
    rendered: &str,
    protected: &str,
    pii: Option<&PiiSettings>,
    redactor: &Redactor,
    require_canonical: bool,
) -> Result<(), Decision> {
    if rendered == protected {
        return Ok(());
    }
    let original = json_documents(rendered)?;
    let rewritten = json_documents(protected)?;
    if original.len() != rewritten.len() {
        return Err(malformed());
    }
    for (before, after) in original.into_iter().zip(rewritten) {
        let candidate = &protected[after.range];
        if rendered[before.range] == *candidate {
            continue;
        }
        let mut value = after.value;
        if before.value.is_number() || !same_json_shape(&before.value, &value) {
            return Err(malformed());
        }
        let mut decision = apply_pii(
            Payload::Json(&mut value),
            Boundary::Content,
            pii,
            Some(redactor),
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(decision);
        }
        let canonical = value.to_string();
        if decision.disposition == Disposition::Redacted
            || (require_canonical && canonical != candidate)
        {
            decision.disposition = Disposition::Blocked(BlockReason::Unstable);
            return Err(decision);
        }
    }
    Ok(())
}

pub(crate) fn check_json_cap(rendered: &str, bounded: &str) -> Result<(), Decision> {
    for document in json_documents(rendered)? {
        if bounded.get(document.range.clone()) != Some(&rendered[document.range]) {
            return Err(scan_limit());
        }
    }
    Ok(())
}

fn scan_limit() -> Decision {
    Decision {
        disposition: Disposition::Blocked(BlockReason::Limit),
        rules: Vec::new(),
    }
}

fn malformed() -> Decision {
    Decision {
        disposition: Disposition::Blocked(BlockReason::Malformed),
        rules: Vec::new(),
    }
}

pub(crate) fn scan_error_decision(error: JsonScanError) -> Decision {
    match error {
        JsonScanError::Malformed => malformed(),
        JsonScanError::Limit => scan_limit(),
    }
}

pub(crate) fn json_documents(text: &str) -> Result<Vec<JsonDocument>, Decision> {
    let mut documents = Vec::new();
    scan_json_documents(text, true, |document| {
        documents.push(document);
        false
    })
    .map_err(scan_error_decision)?;
    Ok(documents)
}
