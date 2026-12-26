//! Generation-tagged stream history for fail-closed late pattern registration.

use std::collections::VecDeque;

use super::patterns::Patterns;
use super::render::{EscapedText, MatchText};

#[derive(Default)]
pub(super) struct StreamHistory {
    text: String,
    pub(super) truncated: bool,
    epochs: VecDeque<HistoryEpoch>,
}

struct HistoryEpoch {
    bytes: usize,
    generation: usize,
}

impl StreamHistory {
    pub(super) fn suffix(&self, bytes: usize) -> &str {
        &self.text[self
            .text
            .floor_char_boundary(self.text.len().saturating_sub(bytes))..]
    }

    fn covers(&self, bytes: usize) -> bool {
        !self.truncated || self.text.len() >= bytes
    }

    pub(super) fn possible_missing_crossing(&self, patterns: &Patterns, generation: usize) -> bool {
        if self.covers(patterns.max_secret_len - 1) {
            return false;
        }
        // A match starting before retained history must traverse its entire suffix.
        let escaped = EscapedText::new(&self.text);
        patterns.values.iter().any(|pattern| {
            pattern.generation > generation
                && (pattern.value.contains(&self.text)
                    || escaped
                        .as_ref()
                        .is_some_and(|text| pattern.value.contains(text.contents())))
        })
    }

    pub(super) fn possible_missing_match(&self, patterns: &Patterns, generation: usize) -> bool {
        let width = patterns.max_secret_len;
        if self.covers(width) {
            return false;
        }
        let Some(&first) = self.text.as_bytes().first() else {
            return true;
        };
        let first_escaped = if first < b' ' || matches!(first, b'"' | b'\\') {
            b'\\'
        } else {
            first
        };
        // Account for the UTF-8 floor on the window and JSON's widest escape per source byte.
        let gap = (width - self.text.len()).saturating_add(3);
        patterns.values.iter().any(|pattern| {
            pattern.generation > generation
                && (pattern.value.len() <= gap.saturating_mul(6)
                    || pattern.value.as_bytes().contains(&first)
                    || pattern.value.as_bytes().contains(&first_escaped))
        })
    }

    pub(super) fn record(&mut self, text: &str, limit: usize, generation: usize) {
        if text.is_empty() {
            return;
        }
        if let Some(epoch) = self.epochs.back_mut()
            && epoch.generation == generation
        {
            epoch.bytes += text.len();
        } else {
            self.epochs.push_back(HistoryEpoch {
                bytes: text.len(),
                generation,
            });
        }
        let dropped = if text.len() >= limit {
            let start = text.floor_char_boundary(text.len() - limit);
            let dropped = self.text.len() + start;
            self.text.clear();
            self.text.push_str(&text[start..]);
            dropped
        } else {
            self.text.push_str(text);
            if self.text.len() <= limit.saturating_mul(2) {
                0
            } else {
                let keep = self.text.floor_char_boundary(self.text.len() - limit);
                self.text.drain(..keep);
                keep
            }
        };
        self.drop_prefix(dropped);
    }

    fn drop_prefix(&mut self, mut bytes: usize) {
        self.truncated |= bytes > 0;
        while bytes > 0 {
            let epoch = self
                .epochs
                .front_mut()
                .expect("recorded history has an epoch");
            if bytes < epoch.bytes {
                epoch.bytes -= bytes;
                break;
            }
            bytes -= epoch.bytes;
            self.epochs.pop_front();
        }
    }

    pub(super) fn take_tail(&mut self, mut bytes: usize) -> Option<String> {
        let start = self.text.len().checked_sub(bytes)?;
        if !self.text.is_char_boundary(start) {
            return None;
        }
        while bytes > 0 {
            let epoch = self
                .epochs
                .back_mut()
                .expect("recorded history has an epoch");
            if bytes < epoch.bytes {
                epoch.bytes -= bytes;
                break;
            }
            bytes -= epoch.bytes;
            self.epochs.pop_back();
        }
        Some(self.text.split_off(start))
    }

    pub(super) fn predates(&self, mut distance_from_end: usize, generation: usize) -> bool {
        for epoch in self.epochs.iter().rev() {
            if distance_from_end <= epoch.bytes {
                return epoch.generation < generation;
            }
            distance_from_end -= epoch.bytes;
        }
        unreachable!("retained history has an epoch for every byte")
    }

    pub(super) fn crosses_update(&self, patterns: &Patterns, held: &str, covered: usize) -> bool {
        let overlap = patterns.max_secret_len - 1;
        let suffix = self.suffix(overlap);
        let boundary = suffix.len();
        if boundary == 0 || held.is_empty() || !self.predates(boundary, patterns.generation) {
            return false;
        }
        // An open span may have discarded original bytes that never appeared in the output.
        let end = held.ceil_char_boundary(overlap.min(held.len()));
        let candidate = [suffix, &held[..end]].concat();
        patterns.ac.as_ref().is_some_and(|ac| {
            MatchText::new(&candidate).overlapping(ac).any(|m| {
                m.start() < boundary
                    && m.end() > boundary + covered
                    && self.predates(boundary - m.start(), patterns.introduced_at(m.pattern()))
            })
        })
    }
}
