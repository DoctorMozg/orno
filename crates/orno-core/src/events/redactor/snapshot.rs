//! Read-only pattern snapshots for payload admission and blocking file scans.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use serde_json::Value;

use crate::vocab::Boundary;

use super::Redactor;
use super::patterns::Patterns;
use super::render::{MatchText, RenderedText};

/// Read-only matcher for validating a payload and its wire bytes before admission.
pub struct RedactionSnapshot<'a>(pub(super) &'a Patterns);

/// Frozen matcher for sizing a Read page on the blocking worker.
pub(crate) struct ReadMatcher(Arc<Patterns>);

impl ReadMatcher {
    pub(super) fn new(patterns: Arc<Patterns>) -> Self {
        Self(patterns)
    }

    pub(crate) fn snapshot(&self) -> RedactionSnapshot<'_> {
        RedactionSnapshot(&self.0)
    }
}

impl<'a> RedactionSnapshot<'a> {
    pub(super) fn new(patterns: &'a Patterns) -> Self {
        Self(patterns)
    }

    /// Redact secrets from plain text using this snapshot without reentering `Redactor`.
    #[must_use]
    pub fn redact<'t>(&self, text: &'t str) -> Cow<'t, str> {
        self.0.redact(text)
    }

    /// Longest raw or derived matcher pattern, in bytes.
    pub(crate) fn max_secret_len(&self) -> usize {
        self.0.max_secret_len
    }

    /// Collect merged source ranges without storing every overlapping observation.
    pub(crate) fn read_spans(&self, text: &str) -> Vec<Range<usize>> {
        let Some(ac) = &self.0.ac else {
            return Vec::new();
        };
        let mut ranges = BTreeMap::<usize, usize>::new();
        for found in MatchText::new(text).overlapping(ac) {
            let (mut start, mut end) = (found.start(), found.end());
            if let Some((&left, &right)) = ranges.range(..=start).next_back()
                && start < right
            {
                if end <= right {
                    continue;
                }
                ranges.remove(&left);
                start = left;
            }
            while let Some((&left, &right)) = ranges.range(start..end).next() {
                end = end.max(right);
                ranges.remove(&left);
            }
            ranges.insert(start, end);
        }
        ranges.into_iter().map(|(start, end)| start..end).collect()
    }

    /// Check or repair joins against the same matcher that located source spans.
    pub(crate) fn redact_read_output<'t>(&self, text: &'t str) -> Cow<'t, str> {
        if !self.has_read_match(text) {
            return Cow::Borrowed(text);
        }
        let mut out = RenderedText::new(self.0, None);
        out.append_spans(
            text,
            self.read_spans(text)
                .into_iter()
                .map(|span| (span.start, span.end)),
        );
        Cow::Owned(out.text)
    }

    pub(crate) fn has_read_match(&self, text: &str) -> bool {
        self.0.has_match(text)
    }

    /// Apply secret redaction without changing the input if the boundary blocks it.
    pub fn protect_json(&self, value: &mut Value, boundary: Boundary<'_>) -> bool {
        let patterns = self.0;
        if patterns.ac.is_none() {
            return true;
        }
        if matches!(boundary, Boundary::Content) {
            Redactor::redact_value(patterns, value);
            return true;
        }
        let mut clean = value.clone();
        Redactor::redact_value(patterns, &mut clean);
        if clean == *value {
            return true;
        }
        match boundary {
            Boundary::Identity => return false,
            Boundary::Structured {
                protected,
                is_valid,
            } if !is_valid(&clean)
                || protected
                    .iter()
                    .any(|path| value.pointer(path) != clean.pointer(path)) =>
            {
                return false;
            },
            _ => {},
        }
        *value = clean;
        true
    }

    /// Check actual frame bytes for matches touching the serialized payload.
    /// Reject an invalid range without attempting to inspect the frame.
    #[must_use]
    pub fn has_wire_match(&self, frame: &[u8], payload: Range<usize>) -> bool {
        if payload.start > payload.end || payload.end > frame.len() {
            return true;
        }
        let Some(ac) = &self.0.ac else {
            return false;
        };
        let overlap = self.0.max_secret_len - 1;
        let start = payload.start.saturating_sub(overlap);
        let end = payload.end.saturating_add(overlap).min(frame.len());
        ac.find_overlapping_iter(&frame[start..end])
            .any(|m| m.start() < payload.end - start && m.end() > payload.start - start)
    }
}
