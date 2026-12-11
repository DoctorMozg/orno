//! Secret-value redactor for event emission. Resolved secret
//! values must not reach the event log; the script runner constructs a
//! `Redactor` from the run's secret map and runs every user-visible
//! string through it before handing the envelope to a sink.
//!
//! The redactor is value-based (not key-based): we substitute raw
//! secret strings inside prompts, node outputs, and other payloads,
//! because the sensitive content flows by value once secrets are
//! resolved. An Aho-Corasick automaton finds every match, overlapping
//! ones included, in a single linear scan; overlapping matches merge into
//! one redacted span, so neither a substring secret nor two secrets that
//! share bytes can leave a fragment visible.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

use aho_corasick::{AhoCorasick, MatchKind};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use serde_json::Value;

use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};

use super::{truncate_excerpt, truncate_tail};

/// Derived patterns (embedded base64, per-line, escaped forms) shorter
/// than this are dropped; a short fragment would over-redact ordinary text.
const MIN_DERIVED_PATTERN_LEN: usize = 8;

/// Default replacement for a redacted span.
pub(crate) const REDACTION_MARKER: &str = "***";

/// Marker for pattern sets where some pattern contains `*`.
const BLOCK_MARKER: &str = "\u{2588}\u{2588}\u{2588}";

/// Fallback ranges searched when a pattern contains `█`, for use as visible markers.
const MARKER_SCALARS: [std::ops::RangeInclusive<u32>; 2] = [0x2580..=0x25FF, 0x4E00..=0x9FFF];

/// Which end of an over-long string survives bounding.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Keep {
    Head,
    Tail,
}

/// Replaces every occurrence of a known secret value with `"***"`, or with
/// a marker of a scalar no secret uses when a secret itself contains `*`.
/// If every marker candidate collides, that pattern set suppresses all output.
///
/// Build once per run from the resolved secret map and share across
/// the runner's emission sites. Empty-valued secrets are dropped; an
/// empty-string match would replace every zero-width position in the
/// haystack, which is worse than not redacting at all.
///
/// Each secret is registered alongside the encodings an LLM could use to
/// smuggle it out: base64 (standard, no-pad, URL-safe; also at byte
/// offsets 1 and 2 so a secret embedded in a larger blob matches),
/// lower/upper hex, percent-encoding and the JSON-escaped form. Each
/// line of a multi-line secret is its own pattern. All patterns feed one
/// Aho-Corasick automaton whose overlapping matches are merged.
#[derive(Default)]
pub struct Redactor {
    patterns: RwLock<Arc<Patterns>>,
}

/// The compiled pattern set. [`Redactor::register`] swaps in a new one, so
/// a scan already running keeps the set it started with.
struct Patterns {
    /// Patterns registered with the automaton; `Debug` reports their count.
    values: Vec<String>,
    /// `None` when no secrets were registered so the no-op path costs nothing.
    ac: Option<AhoCorasick>,
    max_secret_len: usize,
    /// Replacement for a span. A missing marker suppresses output when every candidate collides.
    marker: Option<Cow<'static, str>>,
}

impl Default for Patterns {
    fn default() -> Self {
        Self::compile(Vec::new())
    }
}

impl Patterns {
    fn compile(values: Vec<String>) -> Self {
        let ac = if values.is_empty() {
            None
        } else {
            // `Standard` is the only kind that reports overlapping matches.
            // Build only fails on state-id exhaustion, far beyond a
            // pipeline's handful of secrets.
            Some(
                AhoCorasick::builder()
                    .match_kind(MatchKind::Standard)
                    .build(&values)
                    .expect("Redactor: Aho-Corasick build failed on valid UTF-8 secret values"),
            )
        };
        let max_secret_len = values.iter().map(String::len).max().unwrap_or(0);
        let marker = pick_marker(&values);
        Self {
            values,
            ac,
            max_secret_len,
            marker,
        }
    }

    fn redact<'a>(&self, s: &'a str) -> Cow<'a, str> {
        let Some(marker) = self.marker.as_deref() else {
            return if s.is_empty() {
                Cow::Borrowed(s)
            } else {
                Cow::Owned(String::new())
            };
        };
        let spans = self.secret_spans(s, 0);
        if spans.is_empty() {
            return Cow::Borrowed(s);
        }
        let mut out = String::with_capacity(s.len());
        let mut last = 0;
        for (start, end) in spans {
            out.push_str(&s[last..start]);
            out.push_str(marker);
            last = end;
        }
        out.push_str(&s[last..]);
        Cow::Owned(out)
    }

    /// Overlaps merge, including matches that touch retained bytes of an open span.
    /// Adjacent matches each keep their own marker.
    fn secret_spans(&self, s: &str, open_end: usize) -> Vec<(usize, usize)> {
        let Some(ac) = self.ac.as_ref() else {
            return Vec::new();
        };
        let mut matches: Vec<(usize, usize)> = ac
            .find_overlapping_iter(s)
            .map(|m| (m.start(), m.end()))
            .collect();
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

/// A registered secret cannot span a replacement made from an unused scalar.
fn pick_marker(values: &[String]) -> Option<Cow<'static, str>> {
    if !values.iter().any(|value| value.contains('*')) {
        return Some(Cow::Borrowed(REDACTION_MARKER));
    }
    if !values.iter().any(|value| value.contains('\u{2588}')) {
        return Some(Cow::Borrowed(BLOCK_MARKER));
    }
    let used: HashSet<char> = values.iter().flat_map(|value| value.chars()).collect();
    let scalar = MARKER_SCALARS
        .into_iter()
        .flatten()
        .filter_map(char::from_u32)
        .find(|scalar| !used.contains(scalar));
    if scalar.is_none() {
        tracing::warn!(
            pattern_count = values.len(),
            "redaction suppressed because every marker candidate collides with a secret"
        );
    }
    scalar.map(|scalar| Cow::Owned(scalar.to_string().repeat(3)))
}

/// Lowercase hex of `bytes`, without a dependency for one call.
fn lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        write!(out, "{b:02x}").expect("writing to a String cannot fail");
        out
    })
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
        if policy.pii.is_some() {
            let decision = privacy::apply(Payload::Json(value), boundary, policy, Some(self));
            if let Disposition::Blocked(reason) = decision.disposition {
                tracing::debug!(?reason, "privacy protected a host value");
                return false;
            }
            return true;
        }
        if self.is_noop() {
            return true;
        }
        if matches!(boundary, Boundary::Content) {
            self.redact_json(value);
            return true;
        }
        let mut clean = value.clone();
        self.redact_json(&mut clean);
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

    /// Build a redactor from the run's secret values. Duplicate
    /// values collapse to one entry; empty values are dropped because a
    /// zero-width match would corrupt every position in the haystack.
    #[must_use]
    pub fn new(secrets: &BTreeMap<String, String>) -> Self {
        let raw: Vec<&str> = secrets
            .values()
            .map(String::as_str)
            .filter(|v| !v.is_empty())
            .collect();
        Self::from_values(Self::expand_encodings(&raw))
    }

    fn expand_encodings(raw: &[&str]) -> Vec<String> {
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

    fn from_values(values: Vec<String>) -> Self {
        Self {
            patterns: RwLock::new(Arc::new(Patterns::compile(values))),
        }
    }

    fn current(&self) -> Arc<Patterns> {
        Arc::clone(&self.patterns.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Add a secret that only exists after construction, such as an
    /// `OAuth` access token. Secrets registered earlier stay covered, and an empty
    /// one is ignored for the reason [`Self::new`] gives.
    pub fn register(&self, secret: &str) {
        if secret.is_empty() {
            return;
        }
        let mut guard = self
            .patterns
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let mut values = guard.values.clone();
        values.extend(Self::expand_encodings(&[secret]));
        values.sort();
        values.dedup();
        *guard = Arc::new(Patterns::compile(values));
    }

    /// `true` when the redactor holds no secrets and can be skipped.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        self.current().values.is_empty()
    }

    /// Replace every occurrence of any known secret with the marker in a
    /// single scan. Returns `Borrowed` when nothing matched. When no marker is
    /// safe for the current secrets, all nonempty input is suppressed.
    #[must_use]
    pub fn redact<'a>(&self, s: &'a str) -> Cow<'a, str> {
        self.current().redact(s)
    }

    /// Redact first, then bound the length. Bounding first could cut a
    /// secret in half and leave its tail unmatched by every pattern.
    #[must_use]
    pub(crate) fn redact_bounded(&self, s: &str, max_bytes: usize, keep: Keep) -> String {
        let redacted = self.redact(s);
        match keep {
            Keep::Head => truncate_excerpt(&redacted, max_bytes),
            Keep::Tail => truncate_tail(&redacted, max_bytes),
        }
    }

    /// Byte length of the longest registered pattern, derived encodings
    /// included; `0` for a no-op redactor.
    #[must_use]
    pub(crate) fn max_secret_len(&self) -> usize {
        self.current().max_secret_len
    }

    /// Redact `s` and bound the result to `cap` bytes, no marker. `s` may
    /// run past `cap` by up to [`Self::max_secret_len`] bytes so a secret
    /// straddling the cap is matched whole.
    #[must_use]
    pub(crate) fn redact_capped(&self, s: &str, cap: usize) -> String {
        let patterns = self.current();
        if s.len() <= cap {
            // A 1-2 byte secret redacts to a longer marker, so bound this path too.
            let mut out = patterns.redact(s).into_owned();
            out.truncate(out.floor_char_boundary(cap));
            return out;
        }
        let mut cut = s.floor_char_boundary(cap);
        // Only a span starting before the cap may extend the cut; anything
        // else past the cap is dropped before redaction so marker shrinkage
        // cannot pull it into the bounded output.
        for (_, end) in patterns
            .secret_spans(s, 0)
            .into_iter()
            .take_while(|(start, _)| *start < cap)
        {
            cut = cut.max(end);
        }
        let mut redacted = patterns.redact(&s[..cut]).into_owned();
        redacted.truncate(redacted.floor_char_boundary(cap));
        redacted
    }

    /// Recursively redact string leaves and object keys in place.
    /// Numbers, booleans and nulls are left untouched, and nothing is
    /// allocated when no secret matches. A redacted key that collides with
    /// a key already in the object gets a `#2`, `#3`, ... suffix.
    pub fn redact_json(&self, v: &mut Value) {
        if self.is_noop() {
            return;
        }
        match v {
            Value::String(s) => {
                if let Cow::Owned(redacted) = self.redact(s) {
                    *s = redacted;
                }
            },
            Value::Array(items) => items.iter_mut().for_each(|i| self.redact_json(i)),
            Value::Object(map) => {
                let leaking: Vec<String> = map
                    .keys()
                    .filter(|k| matches!(self.redact(k), Cow::Owned(_)))
                    .cloned()
                    .collect();
                for key in leaking {
                    if let Some(val) = map.remove(&key) {
                        let mut target = self.redact(&key).into_owned();
                        if map.contains_key(&target) {
                            // `map.len() + 1` candidates cannot all be taken.
                            target = (2..=map.len() + 2)
                                .map(|n| format!("{target}#{n}"))
                                .find(|k| !map.contains_key(k))
                                .expect("more suffix candidates than keys in the map");
                        }
                        map.insert(target, val);
                    }
                }
                map.values_mut().for_each(|val| self.redact_json(val));
            },
            _ => {},
        }
    }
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

/// Redacts one stream of text, holding enough original bytes to match secrets across chunks.
pub struct DeltaRedactor {
    redactor: Arc<Redactor>,
    held: String,
    /// Bytes at the start of `held` already represented by an emitted marker.
    open_end: usize,
}

impl DeltaRedactor {
    /// Start a stream that uses the run's current patterns on every chunk.
    #[must_use]
    pub fn new(redactor: Arc<Redactor>) -> Self {
        Self {
            redactor,
            held: String::new(),
            open_end: 0,
        }
    }

    /// Return the redacted prefix that future chunks can no longer change.
    #[must_use]
    pub fn push(&mut self, chunk: &str) -> String {
        let patterns = self.redactor.current();
        if patterns.max_secret_len == 0 {
            return chunk.to_owned();
        }
        let Some(marker) = patterns.marker.as_deref() else {
            return self.fail_closed();
        };
        self.held.push_str(chunk);
        self.release(&patterns, marker, patterns.max_secret_len - 1)
    }

    /// Release the redacted tail and reset for a new stream.
    #[must_use]
    pub fn finish(&mut self) -> String {
        let patterns = self.redactor.current();
        match patterns.marker.as_deref() {
            Some(marker) => self.release(&patterns, marker, 0),
            None => self.fail_closed(),
        }
    }

    /// Whole-text redaction drops every payload without a safe marker, so the stream does too.
    fn fail_closed(&mut self) -> String {
        self.held.clear();
        self.open_end = 0;
        String::new()
    }

    fn release(&mut self, patterns: &Patterns, marker: &str, lookbehind: usize) -> String {
        // A later match can only start within `lookbehind` bytes of the end.
        let cut = self
            .held
            .floor_char_boundary(self.held.len().saturating_sub(lookbehind));
        let mut out = String::new();
        let mut last = 0;
        for (start, end) in patterns.secret_spans(&self.held, self.open_end) {
            let already_marked = start == 0 && self.open_end > 0;
            if start >= cut && !already_marked {
                break;
            }
            out.push_str(&self.held[last..start]);
            if !already_marked {
                out.push_str(marker);
            }
            if end > cut {
                // An overlap can extend this span only through its retained tail.
                let keep = self
                    .held
                    .floor_char_boundary(end.saturating_sub(lookbehind))
                    .max(start);
                self.held.drain(..keep);
                self.open_end = end - keep;
                return out;
            }
            last = end;
        }
        out.push_str(&self.held[last..cut]);
        self.held.drain(..cut);
        self.open_end = 0;
        out
    }

    #[cfg(test)]
    pub(crate) fn held_len(&self) -> usize {
        self.held.len()
    }
}

// Report only the count so debug output cannot expose the secret values.
impl fmt::Debug for Redactor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Redactor")
            .field("secret_count", &self.current().values.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use serde_json::json;

    fn redactor_with(secrets: &[(&str, &str)]) -> Redactor {
        let map: BTreeMap<String, String> = secrets
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        Redactor::new(&map)
    }

    fn assert_delta_redaction(redactor: &Arc<Redactor>, chunks: &[&str], expected: &str) {
        let mut stream = DeltaRedactor::new(Arc::clone(redactor));
        let mut joined = String::new();
        for chunk in chunks {
            joined.push_str(&stream.push(chunk));
            assert!(
                expected.starts_with(&joined),
                "unexpected prefix {joined:?}"
            );
        }
        joined.push_str(&stream.finish());
        assert_eq!(joined, expected);
        assert_eq!(joined, redactor.redact(&chunks.concat()));
        assert!(stream.finish().is_empty());
    }

    #[rstest]
    #[case("sk-SECRET-1234", "before sk-SECRET-1234 after", "before *** after")]
    #[case("secret", "before c2VjcmV0 after", "before *** after")]
    #[case("secret", "🍎 é secret 東京", "🍎 é *** 東京")]
    fn delta_redaction_matches_whole_text_at_every_boundary(
        #[case] secret: &str,
        #[case] input: &str,
        #[case] expected: &str,
    ) {
        let redactor = Arc::new(redactor_with(&[("key", secret)]));
        for cut in (0..=input.len()).filter(|&cut| input.is_char_boundary(cut)) {
            let (left, right) = input.split_at(cut);
            assert_delta_redaction(&redactor, &[left, right], expected);
        }
    }

    #[test]
    fn delta_redaction_across_one_to_three_byte_chunks() {
        let secret = "sk-SECRET-1234";
        let redactor = Arc::new(redactor_with(&[("key", secret)]));
        for width in 1..=3 {
            let chunks: Vec<_> = b"before sk-SECRET-1234 after"
                .chunks(width)
                .map(|bytes| std::str::from_utf8(bytes).unwrap())
                .collect();
            assert_delta_redaction(&redactor, &chunks, "before *** after");
        }
    }

    #[test]
    fn delta_redaction_merges_overlaps_at_every_pair_of_cuts() {
        let redactor = Arc::new(redactor_with(&[("a", "abc"), ("b", "cde")]));
        assert_delta_redaction(&redactor, &["abc", "de"], "***");
        let input = "xxabcdeyy";
        for first in 0..=input.len() {
            for second in first..=input.len() {
                assert_delta_redaction(
                    &redactor,
                    &[&input[..first], &input[first..second], &input[second..]],
                    "xx***yy",
                );
            }
        }
    }

    #[test]
    fn delta_redaction_without_secrets_releases_each_chunk() {
        let mut stream = DeltaRedactor::new(Arc::new(Redactor::default()));
        for chunk in ["one", "", "é two"] {
            assert_eq!(stream.push(chunk), chunk);
        }
        assert!(stream.finish().is_empty());
    }

    #[test]
    fn delta_redaction_keeps_long_overlap_chains_bounded() {
        let redactor = Arc::new(redactor_with(&[("key", "aa")]));
        let bound = 2 * redactor.max_secret_len() + 3;
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let mut joined = String::new();
        let input = "a".repeat(1024 * 1024);
        for chunk in input.as_bytes().chunks(3) {
            joined.push_str(&stream.push(std::str::from_utf8(chunk).unwrap()));
            assert!("***".starts_with(&joined));
            assert!(stream.held_len() <= bound);
        }
        joined.push_str(&stream.finish());
        assert_eq!(joined, "***");
        assert_eq!(joined, redactor.redact(&input));
    }

    #[test]
    fn delta_redaction_keeps_adjacent_matches_separate() {
        let redactor = Arc::new(redactor_with(&[("a", "aa"), ("b", "xyz")]));
        assert_delta_redaction(&redactor, &["aaaa", "aa", "xy", "z tail"], "****** tail");
    }

    #[test]
    fn delta_redaction_uses_secrets_registered_between_pushes() {
        let redactor = Arc::new(redactor_with(&[("key", "aa")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let before = stream.push("hello world ");
        assert_eq!(before, "hello wor");
        redactor.register("brand-new-secret");
        let after = stream.push("brand-new-") + &stream.push("secret tail") + &stream.finish();
        assert_eq!(after, "ld *** tail");
    }

    #[test]
    fn delta_redaction_keeps_an_open_span_across_registration() {
        let redactor = Arc::new(redactor_with(&[("key", "aa")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push("aaaaaaaa"), "***");
        redactor.register("abc-longer-secret");
        assert!(stream.push("bc-longer-").is_empty());
        let rest = stream.push("secret tail") + &stream.finish();
        assert_eq!(rest, " tail");
        assert_eq!(redactor.redact("aaaaaaaabc-longer-secret tail"), "*** tail");
    }

    /// Any replacement marker is fine as long as no registered value survives it.
    fn assert_no_secret_formed(out: &str, secrets: &[&str]) {
        for secret in secrets {
            assert!(!out.contains(secret), "{out:?} holds {secret:?}");
        }
    }

    #[rstest]
    #[case::marker_completes_a_secret(&["placeholder", "***fake-token-suffix"], "placeholderfake-token-suffix", ("", ""))]
    #[case::marker_completes_a_secret_in_text(&["placeholder", "***fake-token-suffix"], "a placeholderfake-token-suffix b", ("a ", " b"))]
    #[case::marker_inside_a_secret(&["tok", "x***y"], "say 🍎 xtoky now 東京", ("say 🍎 ", " now 東京"))]
    #[case::marker_is_a_secret(&["***", "real-secret"], "a *** real-secret b", ("a ", " b"))]
    #[case::secret_inside_the_marker(&["**", "real-secret"], "a**b real-secret z", ("a", " z"))]
    fn the_marker_never_forms_a_registered_secret(
        #[case] secrets: &[&str],
        #[case] input: &str,
        #[case] edges: (&str, &str),
    ) {
        let named: BTreeMap<_, _> = secrets
            .iter()
            .enumerate()
            .map(|(idx, value)| (format!("s{idx}"), (*value).to_owned()))
            .collect();
        let redactor = Arc::new(Redactor::new(&named));
        let whole = redactor.redact(input).into_owned();
        assert_no_secret_formed(&whole, secrets);
        assert!(
            whole.starts_with(edges.0) && whole.ends_with(edges.1),
            "{whole:?}"
        );
        assert_eq!(redactor.redact(&whole), whole, "redaction must be stable");
        for first in (0..=input.len()).filter(|&cut| input.is_char_boundary(cut)) {
            for second in (first..=input.len()).filter(|&cut| input.is_char_boundary(cut)) {
                let chunks = [&input[..first], &input[first..second], &input[second..]];
                assert_delta_redaction(&redactor, &chunks, &whole);
            }
        }
        let mut chunks = Vec::new();
        let mut start = 0;
        for (end, _) in input.char_indices().skip(3).step_by(3) {
            chunks.push(&input[start..end]);
            start = end;
        }
        chunks.push(&input[start..]);
        assert_delta_redaction(&redactor, &chunks, &whole);
    }

    #[test]
    fn noop_when_no_secrets() {
        // Default redactor holds no patterns; redaction must short-circuit
        // on the borrowed path so callers pay no allocation cost.
        let r = Redactor::default();
        let result = r.redact("");
        assert!(matches!(result, Cow::Borrowed(_)));
        assert!(r.is_noop());
    }

    #[test]
    fn secret_registered_later_is_redacted_alongside_the_first() {
        let r = redactor_with(&[("a", "first-secret-value")]);
        r.register("late-token-value");
        assert_eq!(
            r.redact("first-secret-value and late-token-value"),
            "*** and ***"
        );
    }

    #[test]
    fn registering_on_a_noop_redactor_activates_it() {
        let r = redactor_with(&[]);
        assert!(r.is_noop());
        r.register("late-token-value");
        assert!(!r.is_noop());
        assert_eq!(r.redact("x late-token-value y"), "x *** y");
    }

    #[test]
    fn registered_secret_gets_its_encodings_and_empty_is_ignored() {
        let r = redactor_with(&[]);
        r.register("");
        assert!(r.is_noop(), "an empty secret must not register");
        r.register("late-token-value");
        let encoded = STANDARD.encode("late-token-value");
        assert_eq!(r.redact(&format!("auth {encoded}")), "auth ***");
    }

    #[test]
    fn single_secret_replaced() {
        // Smoke test for the common path: one registered secret, one
        // occurrence in the haystack, replaced with the canonical marker.
        let r = redactor_with(&[("api_key", "supersecret")]);
        let out = r.redact("token=supersecret end").into_owned();
        assert_eq!(out, "token=*** end");
    }

    #[test]
    fn multiple_secrets_replaced_in_one_pass() {
        // The Aho-Corasick automaton catches every registered secret in a
        // single linear scan. Three distinct secrets must each be replaced
        // independently when they all appear in the same haystack.
        let r = redactor_with(&[("a", "alpha"), ("b", "bravo"), ("c", "charlie")]);
        let out = r.redact("alpha then bravo then charlie done").into_owned();
        assert_eq!(out, "*** then *** then *** done");
    }

    #[test]
    fn longer_secret_wins_over_substring() {
        // A secret nested inside a longer one merges into the longer span,
        // so the output carries one marker, not two adjacent ones.
        let r = redactor_with(&[("short", "api"), ("long", "api_key_secret")]);
        let out = r.redact("see api_key_secret here").into_owned();
        assert_eq!(out, "see *** here");
        assert_eq!(out.matches("***").count(), 1);
    }

    #[rstest]
    #[case::shared_middle("abcXYZ123", "XYZ123def", "key=abcXYZ123def;", "key=***;")]
    #[case::second_starts_first("XYZ123def", "abcXYZ123", "key=abcXYZ123def;", "key=***;")]
    #[case::adjacent_stay_separate("abcXYZ123", "def456ghi", "abcXYZ123def456ghi", "******")]
    fn overlapping_secrets_leave_no_fragment(
        #[case] first: &str,
        #[case] second: &str,
        #[case] input: &str,
        #[case] expected: &str,
    ) {
        let out = redactor_with(&[("a", first), ("b", second)])
            .redact(input)
            .into_owned();
        assert_eq!(out, expected);
    }

    #[test]
    fn redact_capped_extends_cut_over_overlapping_secrets() {
        let r = redactor_with(&[("a", "abcXYZ123"), ("b", "XYZ123def")]);
        let out = r.redact_capped("0123abcXYZ123def tail", 6);
        assert_eq!(out, "0123**");
    }

    #[test]
    fn secret_not_in_string_returns_borrowed() {
        // When the haystack does not contain any registered secret the
        // redactor must return `Cow::Borrowed`. Allocating a fresh String
        // for every clean payload would defeat the no-op fast path.
        let r = redactor_with(&[("k", "supersecret")]);
        let result = r.redact("nothing sensitive here");
        assert!(matches!(result, Cow::Borrowed(_)));
    }

    #[test]
    fn json_redaction_redacts_string_leaves() {
        // Recursive JSON walk: only string leaves are rewritten. Numbers,
        // booleans, and nulls cannot carry a secret by themselves so they
        // must pass through bit-for-bit.
        let r = redactor_with(&[("k", "topsecret")]);
        let mut out = json!({
            "field": "leak topsecret here",
            "count": 42,
            "flag": true,
            "missing": null,
        });
        r.redact_json(&mut out);
        assert_eq!(out["field"], json!("leak *** here"));
        assert_eq!(out["count"], json!(42));
        assert_eq!(out["flag"], json!(true));
        assert_eq!(out["missing"], json!(null));
    }

    #[test]
    fn empty_secret_value_not_registered() {
        // Empty-valued secrets would match every zero-width position in
        // the haystack — strictly worse than no redaction. The constructor
        // must drop them so the resulting redactor is a no-op.
        let r = redactor_with(&[("blank", "")]);
        assert!(r.is_noop());
    }

    #[test]
    fn repeated_secret_in_string_replaces_all_occurrences() {
        // The Aho-Corasick scan walks the haystack to the end, so a secret
        // that appears multiple times in one string must be redacted at
        // every position — not just the first match.
        let r = redactor_with(&[("k", "secret")]);
        let out = r.redact("token=secret and secret again").into_owned();
        assert_eq!(out, "token=*** and *** again");
    }

    #[test]
    fn redact_json_handles_nested_objects_and_arrays() {
        // Recursive walk must descend into nested objects and arrays without
        // collapsing structure or rewriting non-string leaves. Numbers and
        // booleans flow through unchanged; only string leaves get the
        // redaction marker.
        let r = redactor_with(&[("k", "topsecret")]);
        let mut out = json!({
            "outer": { "inner": "topsecret" },
            "list": ["topsecret", 42, true],
        });
        r.redact_json(&mut out);
        assert_eq!(out["outer"]["inner"], json!("***"));
        assert_eq!(out["list"][0], json!("***"));
        assert_eq!(out["list"][1], json!(42));
        assert_eq!(out["list"][2], json!(true));
    }

    #[test]
    fn redactor_literal_still_redacted() {
        // Sanity: registering encoding-aware patterns must not regress the
        // literal-secret path. `"hunter2"` itself has to stay matchable
        // alongside its base64/hex forms.
        let r = redactor_with(&[("k", "hunter2")]);
        let out = r.redact("password=hunter2 done").into_owned();
        assert_eq!(out, "password=*** done");
    }

    #[test]
    fn redactor_redacts_base64_standard_encoded_secret() {
        // Standard base64 (`+` / `/` alphabet, `=` padding) is the form
        // most LLMs reach for when asked to encode a string. `"hunter2"`
        // encodes to `aHVudGVyMg==` and must collapse to the marker.
        let r = redactor_with(&[("k", "hunter2")]);
        let out = r.redact("leak: aHVudGVyMg== here").into_owned();
        assert_eq!(out, "leak: *** here");
    }

    #[test]
    fn redactor_redacts_base64_url_safe_encoded_secret() {
        // URL-safe-no-pad is the form base64 takes inside JWTs and any
        // "URL-friendly" exfiltration channel. `"hunter2"` encodes to
        // `aHVudGVyMg` (no `=` padding) and must also collapse.
        let r = redactor_with(&[("k", "hunter2")]);
        let out = r.redact("token=aHVudGVyMg next").into_owned();
        assert_eq!(out, "token=*** next");
    }

    #[test]
    fn redactor_redacts_hex_encoded_secret() {
        // Lowercase hex is the third common bypass vector, especially in
        // logs and CTF-style payloads. `"hunter2"` encodes to
        // `68756e74657232` and must collapse to the marker.
        let r = redactor_with(&[("k", "hunter2")]);
        let out = r.redact("hex: 68756e74657232 end").into_owned();
        assert_eq!(out, "hex: *** end");
    }

    #[test]
    fn redacts_uppercase_hex_and_no_pad_base64() {
        let r = redactor_with(&[("k", "hunter2")]);
        assert_eq!(r.redact("x 68756E74657232 y"), "x *** y");
        // `aHVudGVyMg` is the no-pad form; the padded form is covered above.
        assert_eq!(r.redact("x aHVudGVyMg y"), "x *** y");
    }

    #[test]
    fn redacts_base64_of_secret_embedded_at_every_offset() {
        let secret = "s3cr3t-token-value";
        let r = redactor_with(&[("k", secret)]);
        for prefix in ["", "A", "AB"] {
            let blob = format!("{prefix}{secret}trailing-bytes");
            for enc in [STANDARD.encode(&blob), URL_SAFE_NO_PAD.encode(&blob)] {
                let text = format!("data={enc}");
                let out = r.redact(&text);
                assert!(
                    out.contains(REDACTION_MARKER),
                    "offset {} not redacted: {out}",
                    prefix.len()
                );
            }
        }
    }

    #[test]
    fn redacts_percent_encoded_secret() {
        let r = redactor_with(&[("k", "p@ss word/1234")]);
        assert_eq!(r.redact("q=p%40ss%20word%2F1234&x=1"), "q=***&x=1");
        assert_eq!(r.redact("q=p%40ss%20word%2f1234"), "q=***");
    }

    #[test]
    fn redacts_json_escaped_secret() {
        let r = redactor_with(&[("k", "line\"quoted\"secret")]);
        assert_eq!(
            r.redact(r#"{"a":"line\"quoted\"secret"}"#),
            r#"{"a":"***"}"#
        );
    }

    #[test]
    fn multiline_secret_redacts_each_long_line() {
        let r = redactor_with(&[(
            "k",
            "-----BEGIN KEY-----\nabcdefghijkl\nshort\n-----END KEY-----",
        )]);
        let out = r.redact("leak: abcdefghijkl and short");
        assert_eq!(out, "leak: *** and short");
    }

    #[test]
    fn redact_json_redacts_object_keys() {
        let r = redactor_with(&[("k", "topsecret")]);
        let mut v = json!({"topsecret": 1, "ok": {"topsecret": "x"}});
        r.redact_json(&mut v);
        assert_eq!(v, json!({"***": 1, "ok": {"***": "x"}}));
    }

    #[test]
    fn redact_bounded_redacts_secret_straddling_the_cut() {
        let r = redactor_with(&[("k", "supersecretvalue")]);
        let input = "0123456789supersecretvalue";
        // A 10-byte tail window would start mid-secret ("ecretvalue").
        let tail = r.redact_bounded(input, 10, Keep::Tail);
        assert!(!tail.contains("ecretvalue"), "{tail}");
        let head = r.redact_bounded(input, 18, Keep::Head);
        assert!(!head.contains("supersecret"), "{head}");
    }

    #[rstest]
    #[case::shrinkage_cannot_pull_tail_in("SECRETVALUESECRETVALUESECRETVAL", 20, "******")]
    #[case::secret_straddling_cap("abcdeSECRETVALUEtail", 10, "abcde***")]
    #[case::secret_starting_at_cap("0123456789SECRETVALUE", 10, "0123456789")]
    fn redact_capped_drops_bytes_past_cap_before_redacting(
        #[case] input: &str,
        #[case] cap: usize,
        #[case] expected: &str,
    ) {
        let out = redactor_with(&[("k", "SECRETVALUE")]).redact_capped(input, cap);
        assert_eq!(out, expected);
        assert!(out.len() <= cap, "{out}");
    }

    #[test]
    fn redact_capped_without_secrets_floors_to_a_char_boundary() {
        let out = Redactor::default().redact_capped(&"é".repeat(8), 5);
        assert_eq!(out, "éé");
    }

    #[test]
    fn redact_capped_bounds_marker_longer_than_short_secret() {
        let out = redactor_with(&[("k", "ab")]).redact_capped("ab", 2);
        assert!(out.len() <= 2, "{out}");
        assert!(!out.contains("ab"), "{out}");
    }

    #[test]
    fn max_secret_len_covers_derived_patterns() {
        assert_eq!(Redactor::default().max_secret_len(), 0);
        // Hex of the 11-byte secret is 22 bytes, the longest registered form.
        assert_eq!(redactor_with(&[("k", "SECRETVALUE")]).max_secret_len(), 22);
    }

    #[test]
    fn colliding_redacted_keys_are_both_kept() {
        let r = redactor_with(&[("k", "hunter2")]);
        // `aHVudGVyMg==` is base64 of the secret, so both keys redact to `***`.
        let mut v = json!({"hunter2": 1, "aHVudGVyMg==": 2});
        r.redact_json(&mut v);

        let map = v.as_object().expect("object");
        let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["***", "***#2"], "{v}");
        let mut values: Vec<i64> = map.values().filter_map(Value::as_i64).collect();
        values.sort_unstable();
        assert_eq!(values, [1, 2], "{v}");
    }
}
