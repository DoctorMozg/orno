//! Dual raw/JSON-escaped matching and join-safe replacement rendering.

use aho_corasick::{AhoCorasick, Match};

use super::REDACTION_MARKER;
use super::history::StreamHistory;
use super::patterns::Patterns;

/// Match both a text payload and its JSON string contents in source byte offsets.
pub(super) struct MatchText<'a> {
    raw: &'a str,
    escaped: Option<EscapedText>,
}

impl<'a> MatchText<'a> {
    pub(super) fn new(raw: &'a str) -> Self {
        Self {
            raw,
            escaped: EscapedText::new(raw),
        }
    }

    pub(super) fn first_end(&self, ac: &AhoCorasick) -> Option<usize> {
        let raw = ac.find(self.raw).map(|found| found.end());
        let escaped = self.escaped.as_ref().and_then(|text| {
            ac.find(text.contents())
                .map(|found| text.in_source(found).end())
        });
        raw.into_iter().chain(escaped).min()
    }

    pub(super) fn overlapping<'b>(
        &'b self,
        ac: &'b AhoCorasick,
    ) -> impl Iterator<Item = Match> + 'b {
        ac.find_overlapping_iter(self.raw)
            .chain(self.escaped.iter().flat_map(|text| {
                ac.find_overlapping_iter(text.contents())
                    .map(|found| text.in_source(found))
            }))
    }
}

pub(super) struct EscapedText {
    json: String,
    escapes: Vec<JsonEscape>,
}

struct JsonEscape {
    source: usize,
    encoded: usize,
    extra: usize,
}

impl EscapedText {
    pub(super) fn new(raw: &str) -> Option<Self> {
        let mut escapes = raw
            .bytes()
            .enumerate()
            .filter(|&(_, byte)| byte < b' ' || matches!(byte, b'"' | b'\\'))
            .peekable();
        escapes.peek()?;
        let json = serde_json::to_string(raw).expect("a string can always be encoded as JSON");
        let contents = &json.as_bytes()[1..json.len() - 1];
        let mut extra = 0;
        let escapes = escapes
            .map(|(source, _)| {
                let encoded = source + extra;
                extra += if contents[encoded + 1] == b'u' { 5 } else { 1 };
                JsonEscape {
                    source,
                    encoded,
                    extra,
                }
            })
            .collect();
        Some(Self { json, escapes })
    }

    pub(super) fn contents(&self) -> &str {
        &self.json[1..self.json.len() - 1]
    }

    fn in_source(&self, found: Match) -> Match {
        let start = self.source_byte(found.start());
        let end = self.source_byte(found.end() - 1) + 1;
        Match::new(found.pattern(), start..end)
    }

    fn source_byte(&self, byte: usize) -> usize {
        let preceding = self
            .escapes
            .partition_point(|escape| escape.encoded <= byte);
        let Some(escape) = preceding.checked_sub(1).map(|i| &self.escapes[i]) else {
            return byte;
        };
        // Every byte inside an escape belongs to the same source scalar.
        escape.source.max(byte.saturating_sub(escape.extra))
    }
}

/// Renders clean input runs and atomic markers with the same rules in both modes.
pub(super) struct RenderedText<'a> {
    patterns: &'a Patterns,
    pub(super) text: String,
    committed: Option<&'a StreamHistory>,
    pub(super) committed_len: usize,
    pub(super) pending_marker: Option<usize>,
    pub(super) blocked: bool,
}

impl<'a> RenderedText<'a> {
    pub(super) fn new(patterns: &'a Patterns, committed: Option<&'a StreamHistory>) -> Self {
        let suffix = committed.map_or("", |history| history.suffix(patterns.max_secret_len - 1));
        Self {
            patterns,
            text: suffix.to_owned(),
            committed,
            committed_len: suffix.len(),
            pending_marker: None,
            blocked: false,
        }
    }

    pub(super) fn append_spans(
        &mut self,
        text: &str,
        spans: impl IntoIterator<Item = (usize, usize)>,
    ) {
        let mut last = 0;
        for (start, end) in spans {
            self.append(&text[last..start], false);
            self.append(REDACTION_MARKER, true);
            last = end;
        }
        self.append(&text[last..], false);
    }

    pub(super) fn restore_pending(&mut self, pending: &str) {
        self.pending_marker = Some(self.text.len());
        self.text.push_str(pending);
    }

    pub(super) fn take_pending(&mut self) -> Option<String> {
        match self.pending_marker {
            Some(marker)
                if self.text.len() - marker - REDACTION_MARKER.len()
                    < self.patterns.marker_right_overlap =>
            {
                Some(self.text.split_off(marker))
            },
            _ => None,
        }
    }

    fn marker_can_be_omitted(&self, marker: usize, end: usize, overlap: usize) -> bool {
        let marker_end = marker + REDACTION_MARKER.len();
        if end - marker_end > self.patterns.marker_right_overlap {
            return false;
        }
        let start = self
            .text
            .floor_char_boundary(marker.saturating_sub(overlap));
        let joined = [&self.text[start..marker], &self.text[marker_end..end]].concat();
        !self.patterns.has_match(&joined)
    }

    pub(super) fn append(&mut self, mut piece: &str, marker: bool) {
        let Some(ac) = &self.patterns.ac else {
            self.text.push_str(piece);
            return;
        };
        let overlap = self.patterns.max_secret_len - 1;
        while !self.blocked && !piece.is_empty() {
            let prior_end = self.text.len();
            let start = self
                .text
                .floor_char_boundary(prior_end.saturating_sub(overlap));
            // An ordinary input run is already clean. Only its join can match.
            let checked = if marker {
                piece.len()
            } else {
                piece.ceil_char_boundary(overlap.min(piece.len()))
            };
            self.text.push_str(&piece[..checked]);
            let candidate = MatchText::new(&self.text[start..]);
            let Some(end) = candidate.first_end(ac) else {
                if marker {
                    self.pending_marker = Some(prior_end);
                }
                self.text.push_str(&piece[checked..]);
                return;
            };
            if marker {
                self.text.truncate(prior_end);
                return;
            }
            let after = start + end - prior_end;
            if let Some(marker_start) = self.pending_marker
                && self.marker_can_be_omitted(marker_start, start + end, overlap)
            {
                // Decide at the first failing scalar so chunk boundaries cannot affect the repair.
                self.text.truncate(start + end);
                self.text
                    .drain(marker_start..marker_start + REDACTION_MARKER.len());
                self.pending_marker = None;
                piece = &piece[after..];
                continue;
            }
            if start < self.committed_len
                && self.committed.is_some_and(|history| {
                    candidate.overlapping(ac).any(|m| {
                        let start = start + m.start();
                        start < self.committed_len
                            && history.predates(
                                self.committed_len - start,
                                self.patterns.introduced_at(m.pattern()),
                            )
                    })
                })
            {
                self.blocked = true;
                return;
            }
            // Drop the scalar that completes the first match, then check the new join.
            self.text
                .truncate(prior_end + piece.floor_char_boundary(after - 1));
            piece = &piece[after..];
        }
    }
}
