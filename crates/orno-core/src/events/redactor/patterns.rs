//! Compiled Aho-Corasick pattern sets and derived secret encodings.

use std::borrow::Cow;
use std::collections::VecDeque;

use aho_corasick::{AhoCorasick, MatchKind, PatternID};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use serde_json::{Map, Value};

use super::MIN_DERIVED_PATTERN_LEN;
use super::render::{MatchText, RenderedText};

/// The compiled pattern set. [`super::Redactor::register`] swaps in a new one, so
/// a scan already running keeps the set it started with.
pub(super) struct Patterns {
    /// Patterns registered with the automaton; `Debug` reports their count.
    pub(super) values: Vec<Pattern>,
    /// `None` when no secrets were registered so the no-op path costs nothing.
    pub(super) ac: Option<AhoCorasick>,
    pub(super) max_secret_len: usize,
    pub(super) marker_right_overlap: usize,
    pub(super) generation: usize,
}

#[derive(Clone)]
pub(super) struct Pattern {
    pub(super) value: String,
    pub(super) generation: usize,
    #[cfg(feature = "mcp-auth")]
    pub(super) permanent: bool,
}

impl Default for Patterns {
    fn default() -> Self {
        Self::compile(Vec::new(), 0)
    }
}

impl Patterns {
    pub(super) fn compile(values: Vec<Pattern>, generation: usize) -> Self {
        let ac = if values.is_empty() {
            None
        } else {
            // `Standard` is the only kind that reports overlapping matches.
            // Build only fails on state-id exhaustion, far beyond a
            // pipeline's handful of secrets.
            Some(
                AhoCorasick::builder()
                    .match_kind(MatchKind::Standard)
                    .build(values.iter().map(|pattern| &pattern.value))
                    .expect("Redactor: Aho-Corasick build failed on valid UTF-8 secret values"),
            )
        };
        let max_secret_len = values.iter().map(|p| p.value.len()).max().unwrap_or(0);
        let marker_right_overlap = values
            .iter()
            .filter_map(|p| p.value.find('*').map(|start| p.value.len() - start - 1))
            .max()
            .unwrap_or(0);
        Self {
            values,
            ac,
            max_secret_len,
            marker_right_overlap,
            generation,
        }
    }

    pub(super) fn redact<'a>(&self, s: &'a str) -> Cow<'a, str> {
        let spans = self.secret_spans(s, 0);
        if spans.is_empty() {
            return Cow::Borrowed(s);
        }
        let mut out = RenderedText::new(self, None);
        out.append_spans(s, spans);
        Cow::Owned(out.text)
    }

    pub(super) fn has_match(&self, text: &str) -> bool {
        self.ac
            .as_ref()
            .is_some_and(|ac| MatchText::new(text).first_end(ac).is_some())
    }

    pub(super) fn introduced_at(&self, pattern: PatternID) -> usize {
        self.values[pattern.as_usize()].generation
    }

    pub(super) fn unused_key(&self, map: &Map<String, Value>, target: &str) -> Option<String> {
        let mut suffixes: VecDeque<_> = ('1'..='9').map(|digit| digit.to_string()).collect();
        while let Some(suffix) = suffixes.pop_front() {
            let candidate = format!("{target}#{suffix}");
            if self.has_match(&candidate) {
                continue;
            }
            if suffix != "1" && !map.contains_key(&candidate) {
                return Some(candidate);
            }
            // Unsafe prefixes rule out their descendants. Only occupied keys and #1 can expand.
            suffixes.extend(('0'..='9').map(|digit| format!("{suffix}{digit}")));
        }
        None
    }

    /// Overlaps merge, including matches that touch retained bytes of an open span.
    /// Adjacent matches each keep their own marker.
    pub(super) fn secret_spans(&self, s: &str, open_end: usize) -> Vec<(usize, usize)> {
        let Some(ac) = self.ac.as_ref() else {
            return Vec::new();
        };
        let text = MatchText::new(s);
        let mut matches: Vec<(usize, usize)> =
            text.overlapping(ac).map(|m| (m.start(), m.end())).collect();
        matches.sort_unstable();
        let mut spans: Vec<(usize, usize)> = Vec::with_capacity(matches.len());
        if open_end > 0 {
            spans.push((0, open_end));
        }
        for (start, end) in matches {
            match spans.last_mut() {
                Some(last) if start < last.1 => last.1 = last.1.max(end),
                _ => spans.push((start, end)),
            }
        }
        spans
    }
}

pub(super) fn expand_encodings(raw: &[&str]) -> Vec<String> {
    let mut patterns: Vec<String> = Vec::with_capacity(raw.len() * 16);
    for v in raw {
        patterns.push((*v).to_string());
        let bytes = v.as_bytes();
        patterns.push(STANDARD.encode(bytes));
        patterns.push(STANDARD_NO_PAD.encode(bytes));
        patterns.push(URL_SAFE_NO_PAD.encode(bytes));
        let hex_lower = lower_hex(bytes);
        patterns.push(hex_lower.to_uppercase());
        patterns.push(hex_lower);

        for offset in 0..=2 {
            patterns.extend(embedded_base64(bytes, offset));
        }

        let mut derived = vec![percent_encode(v, false), percent_encode(v, true)];
        if let Ok(json) = serde_json::to_string(v) {
            derived.push(json[1..json.len() - 1].to_string());
        }
        if v.contains('\n') {
            derived.extend(v.lines().map(|l| l.trim().to_string()));
        }
        patterns.extend(
            derived
                .into_iter()
                .filter(|p| p.len() >= MIN_DERIVED_PATTERN_LEN || p == v),
        );
    }
    patterns.retain(|p| !p.is_empty());
    patterns.sort();
    patterns.dedup();
    patterns
}

/// Lowercase hex of `bytes`, without a dependency for one call.
fn lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        write!(out, "{b:02x}").expect("writing to a String cannot fail");
        out
    })
}

/// Base64 forms of `bytes` as they appear inside a larger blob when
/// `offset` (0..=2) bytes precede them. Only characters fully determined
/// by the secret's own bits are kept; the boundary characters depend on
/// the adjacent bytes.
fn embedded_base64(bytes: &[u8], offset: usize) -> Vec<String> {
    let mut padded = vec![0u8; offset];
    padded.extend_from_slice(bytes);
    let skip = (offset * 8).div_ceil(6);
    let full = padded.len() * 8 / 6;
    if full <= skip {
        return Vec::new();
    }
    [
        STANDARD_NO_PAD.encode(&padded),
        URL_SAFE_NO_PAD.encode(&padded),
    ]
    .into_iter()
    .map(|enc| enc[skip..full].to_string())
    .filter(|p| p.len() >= MIN_DERIVED_PATTERN_LEN)
    .collect()
}

/// RFC 3986 percent-encoding of everything except unreserved characters.
fn percent_encode(s: &str, lowercase_hex: bool) -> String {
    let digits = if lowercase_hex {
        b"0123456789abcdef"
    } else {
        b"0123456789ABCDEF"
    };
    let mut out = String::with_capacity(s.len() * 3);
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(digits[usize::from(b >> 4)]));
            out.push(char::from(digits[usize::from(b & 0x0f)]));
        }
    }
    out
}

pub(super) fn add_patterns(
    values: &mut Vec<Pattern>,
    expanded: Vec<String>,
    generation: usize,
    #[cfg(feature = "mcp-auth")] permanent: bool,
) {
    let mut added = Vec::new();
    for value in expanded {
        match values.binary_search_by(|pattern| pattern.value.cmp(&value)) {
            #[cfg(feature = "mcp-auth")]
            Ok(index) => values[index].permanent |= permanent,
            #[cfg(not(feature = "mcp-auth"))]
            Ok(_) => {},
            Err(_) => added.push(Pattern {
                value,
                generation,
                #[cfg(feature = "mcp-auth")]
                permanent,
            }),
        }
    }
    values.extend(added);
    values.sort_unstable_by(|a, b| a.value.cmp(&b.value));
}
