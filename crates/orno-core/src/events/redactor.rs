//! Secret-value redactor for event emission. Resolved secret
//! values must not reach the event log; the script runner constructs a
//! `Redactor` from the run's secret map and runs every user-visible
//! string through it before handing the envelope to a sink.
//!
//! The redactor is value-based (not key-based): we substitute raw
//! secret strings inside prompts, node outputs, and other payloads,
//! because the sensitive content flows by value once secrets are
//! resolved. One Aho-Corasick matcher scans decoded text and its JSON-escaped
//! contents. Match offsets are merged in the decoded text, then the joins
//! created by replacement or omission are checked with the same matcher.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use aho_corasick::{AhoCorasick, Match, MatchKind, PatternID};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use serde_json::{Map, Value};

use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};

use super::{TRUNCATION_MARKER, truncate_excerpt, truncate_tail};

/// Derived patterns (embedded base64, per-line, escaped forms) shorter
/// than this are dropped; a short fragment would over-redact ordinary text.
const MIN_DERIVED_PATTERN_LEN: usize = 8;

/// Every visible replacement uses the same marker, independent of credentials.
pub(crate) const REDACTION_MARKER: &str = "***";

/// Allow typical late registrations to grow beyond the current matching window.
const MIN_STREAM_HISTORY_BYTES: usize = 4096;

/// Which end of an over-long string survives bounding.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Keep {
    Head,
    Tail,
}

/// Replaces known secret values with a fixed marker when safe. Checks
/// replacement and omission boundaries against the same compiled patterns.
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
    #[cfg(feature = "mcp-auth")]
    oauth: std::sync::Mutex<OAuthRegistry>,
    #[cfg(feature = "mcp-auth")]
    oauth_egress: RwLock<Arc<Patterns>>,
}

/// The compiled pattern set. [`Redactor::register`] swaps in a new one, so
/// a scan already running keeps the set it started with.
struct Patterns {
    /// Patterns registered with the automaton; `Debug` reports their count.
    values: Vec<Pattern>,
    /// `None` when no secrets were registered so the no-op path costs nothing.
    ac: Option<AhoCorasick>,
    max_secret_len: usize,
    marker_right_overlap: usize,
    generation: usize,
}

#[derive(Clone)]
struct Pattern {
    value: String,
    generation: usize,
    #[cfg(feature = "mcp-auth")]
    permanent: bool,
}

#[cfg(feature = "mcp-auth")]
#[derive(Default)]
struct OAuthRegistry {
    entries: Vec<OAuthPatterns>,
    history: Arc<()>,
}

#[cfg(feature = "mcp-auth")]
struct OAuthPatterns {
    bearer: String,
    // Permanently covered bearers join the egress matcher without taking a slot.
    lease: Option<std::sync::Weak<()>>,
    values: Vec<String>,
}

#[cfg(feature = "mcp-auth")]
impl OAuthRegistry {
    fn reuse(&mut self, bearer: &str) -> Option<Arc<()>> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.bearer == bearer)?;
        let Some(registered) = &mut entry.lease else {
            return Some(Arc::new(()));
        };
        if let Some(lease) = registered.upgrade() {
            return Some(lease);
        }
        let lease = Arc::new(());
        *registered = Arc::downgrade(&lease);
        Some(lease)
    }

    fn slot_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| entry.lease.is_some())
            .count()
    }

    fn contains_pattern(&self, value: &str) -> bool {
        self.entries.iter().any(|entry| {
            entry
                .values
                .binary_search_by(|pattern| pattern.as_str().cmp(value))
                .is_ok()
        })
    }

    fn make_room(&mut self, values: &mut Vec<Pattern>) -> Option<()> {
        if self.slot_count() < MAX_OAUTH_REGISTRATIONS {
            return Some(());
        }
        // An open history can contain bytes from a credential whose lease has ended.
        if Arc::strong_count(&self.history) > 1 {
            return None;
        }
        self.entries.retain(|entry| {
            entry
                .lease
                .as_ref()
                .is_none_or(|lease| lease.strong_count() != 0)
        });
        if self.slot_count() == MAX_OAUTH_REGISTRATIONS {
            return None;
        }
        values.retain(|pattern| pattern.permanent || self.contains_pattern(&pattern.value));
        Some(())
    }
}

#[cfg(feature = "mcp-auth")]
const MAX_OAUTH_REGISTRATIONS: usize = 64;
#[cfg(feature = "mcp-auth")]
const MAX_OAUTH_TOKEN_BYTES: usize = 16 * 1024;

impl Default for Patterns {
    fn default() -> Self {
        Self::compile(Vec::new(), 0)
    }
}

impl Patterns {
    fn compile(values: Vec<Pattern>, generation: usize) -> Self {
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

    fn redact<'a>(&self, s: &'a str) -> Cow<'a, str> {
        let spans = self.secret_spans(s, 0);
        if spans.is_empty() {
            return Cow::Borrowed(s);
        }
        let mut out = RenderedText::new(self, None);
        out.append_spans(s, spans);
        Cow::Owned(out.text)
    }

    fn has_match(&self, text: &str) -> bool {
        self.ac
            .as_ref()
            .is_some_and(|ac| MatchText::new(text).first_end(ac).is_some())
    }

    fn introduced_at(&self, pattern: PatternID) -> usize {
        self.values[pattern.as_usize()].generation
    }

    fn unused_key(&self, map: &Map<String, Value>, target: &str) -> Option<String> {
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
    fn secret_spans(&self, s: &str, open_end: usize) -> Vec<(usize, usize)> {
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

/// Match both a text payload and its JSON string contents in source byte offsets.
struct MatchText<'a> {
    raw: &'a str,
    escaped: Option<EscapedText>,
}

impl<'a> MatchText<'a> {
    fn new(raw: &'a str) -> Self {
        Self {
            raw,
            escaped: EscapedText::new(raw),
        }
    }

    fn first_end(&self, ac: &AhoCorasick) -> Option<usize> {
        let raw = ac.find(self.raw).map(|found| found.end());
        let escaped = self.escaped.as_ref().and_then(|text| {
            ac.find(text.contents())
                .map(|found| text.in_source(found).end())
        });
        raw.into_iter().chain(escaped).min()
    }

    fn overlapping<'b>(&'b self, ac: &'b AhoCorasick) -> impl Iterator<Item = Match> + 'b {
        ac.find_overlapping_iter(self.raw)
            .chain(self.escaped.iter().flat_map(|text| {
                ac.find_overlapping_iter(text.contents())
                    .map(|found| text.in_source(found))
            }))
    }
}

struct EscapedText {
    json: String,
    escapes: Vec<JsonEscape>,
}

struct JsonEscape {
    source: usize,
    encoded: usize,
    extra: usize,
}

impl EscapedText {
    fn new(raw: &str) -> Option<Self> {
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

    fn contents(&self) -> &str {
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
struct RenderedText<'a> {
    patterns: &'a Patterns,
    text: String,
    committed: Option<&'a StreamHistory>,
    committed_len: usize,
    pending_marker: Option<usize>,
    blocked: bool,
}

impl<'a> RenderedText<'a> {
    fn new(patterns: &'a Patterns, committed: Option<&'a StreamHistory>) -> Self {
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

    fn append_spans(&mut self, text: &str, spans: impl IntoIterator<Item = (usize, usize)>) {
        let mut last = 0;
        for (start, end) in spans {
            self.append(&text[last..start], false);
            self.append(REDACTION_MARKER, true);
            last = end;
        }
        self.append(&text[last..], false);
    }

    fn restore_pending(&mut self, pending: &str) {
        self.pending_marker = Some(self.text.len());
        self.text.push_str(pending);
    }

    fn take_pending(&mut self) -> Option<String> {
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

    fn append(&mut self, mut piece: &str, marker: bool) {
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

/// Lowercase hex of `bytes`, without a dependency for one call.
fn lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        write!(out, "{b:02x}").expect("writing to a String cannot fail");
        out
    })
}

/// Read-only matcher for validating a payload and its wire bytes before admission.
pub struct RedactionSnapshot<'a>(&'a Patterns);

/// Frozen matcher for sizing a Read page on the blocking worker.
pub(crate) struct ReadMatcher(Arc<Patterns>);

impl ReadMatcher {
    pub(crate) fn snapshot(&self) -> RedactionSnapshot<'_> {
        RedactionSnapshot(&self.0)
    }
}

impl RedactionSnapshot<'_> {
    /// Redact secrets from plain text using this snapshot without reentering `Redactor`.
    #[must_use]
    pub fn redact<'a>(&self, text: &'a str) -> Cow<'a, str> {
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
    pub(crate) fn redact_read_output<'a>(&self, text: &'a str) -> Cow<'a, str> {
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

/// Fixed replacement when privacy policy blocks or omits a script diagnostic.
const OMITTED_DIAGNOSTIC: &str = "script diagnostic details omitted by privacy policy";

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
    if metadata_only {
        return OMITTED_DIAGNOSTIC.to_owned();
    }
    if defaults.pii.is_some() {
        let (decision, replacement) =
            privacy::evaluate_text_with_snapshot(raw, Boundary::Content, defaults, snapshot);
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

/// Check a redacted agent result against its declared output schema.
#[must_use]
pub fn valid_output_schema(schema: &Value, output: &Value) -> bool {
    jsonschema::validator_for(schema).is_ok_and(|validator| validator.is_valid(output))
}

impl Redactor {
    /// Collect known secret values for this plan, using the caller's environment lookup.
    /// Identical names in different sources can contribute distinct values.
    #[must_use]
    pub fn for_pipeline(
        spec: &crate::pipeline::PipelineSpec,
        secrets: &BTreeMap<String, String>,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Self {
        let values = Self::pipeline_values(spec, secrets, lookup);
        Self::from_secret_values(values.iter().map(String::as_str))
    }

    pub(crate) fn pipeline_values(
        spec: &crate::pipeline::PipelineSpec,
        secrets: &BTreeMap<String, String>,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> BTreeSet<String> {
        use crate::pipeline::credential_env_key;
        use crate::pipeline::secret::opaque_env_value;

        let mut values: BTreeSet<_> = secrets.values().cloned().collect();
        values.extend(spec.literal_credentials().into_values());
        let provider_keys: BTreeSet<_> = spec
            .agents
            .values()
            .filter_map(|agent| crate::llm::provider_api_key_env(&agent.provider))
            .collect();
        let names: BTreeSet<_> = provider_keys
            .iter()
            .copied()
            .chain(
                spec.agents
                    .values()
                    .flat_map(|agent| agent.policy.bash_env.pass.iter().map(String::as_str)),
            )
            .collect();
        for name in names {
            if let Some(value) = lookup(name)
                && (provider_keys.contains(name)
                    || credential_env_key(name)
                    || opaque_env_value(&value))
            {
                values.insert(value);
            }
        }
        values
    }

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
        RedactionSnapshot(&self.current()).protect_json(value, boundary)
    }

    /// Run synchronous admission before any registration can replace the matcher.
    /// The callback must not reenter the redactor.
    pub fn with_snapshot<T>(&self, admit: impl FnOnce(&RedactionSnapshot<'_>) -> T) -> T {
        let patterns = self.read_patterns();
        admit(&RedactionSnapshot(&patterns))
    }

    /// Prepare without a read guard and commit only under the same matcher.
    #[cfg(feature = "script")]
    pub(crate) fn with_stable_matcher<T, R>(
        &self,
        mut prepare: impl FnMut() -> T,
        commit: impl FnOnce(T, &RedactionSnapshot<'_>) -> R,
    ) -> Option<R> {
        for _ in 0..3 {
            let before = self.current();
            let prepared = prepare();
            let current = self.read_patterns();
            if Arc::ptr_eq(&before, &current) {
                return Some(commit(prepared, &RedactionSnapshot(&current)));
            }
        }
        None
    }

    /// Freeze the matcher for Read's blocking page sizing. Admission uses the live matcher.
    pub(crate) fn snapshot_for_read(&self) -> ReadMatcher {
        ReadMatcher(self.current())
    }

    /// Build a redactor from the run's secret values. Duplicate
    /// values collapse to one entry; empty values are dropped because a
    /// zero-width match would corrupt every position in the haystack.
    #[must_use]
    pub fn new(secrets: &BTreeMap<String, String>) -> Self {
        Self::from_secret_values(secrets.values().map(String::as_str))
    }

    pub(crate) fn from_secret_values<'a>(values: impl IntoIterator<Item = &'a str>) -> Self {
        let raw: Vec<_> = values
            .into_iter()
            .filter(|value| !value.is_empty())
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
        let patterns = values
            .into_iter()
            .map(|value| Pattern {
                value,
                generation: 0,
                #[cfg(feature = "mcp-auth")]
                permanent: true,
            })
            .collect();
        Self {
            patterns: RwLock::new(Arc::new(Patterns::compile(patterns, 0))),
            #[cfg(feature = "mcp-auth")]
            oauth: std::sync::Mutex::default(),
            #[cfg(feature = "mcp-auth")]
            oauth_egress: RwLock::default(),
        }
    }

    fn current(&self) -> Arc<Patterns> {
        Arc::clone(&self.read_patterns())
    }

    fn read_patterns(&self) -> RwLockReadGuard<'_, Arc<Patterns>> {
        self.patterns.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Build a snapshot covering the patterns currently in both redactors.
    #[must_use]
    pub fn combined_with(&self, other: &Self) -> Self {
        let left = self.current();
        let right = other.current();
        let mut values: Vec<_> = left
            .values
            .iter()
            .chain(&right.values)
            .map(|pattern| pattern.value.clone())
            .collect();
        values.sort_unstable();
        values.dedup();
        Self::from_values(values)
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
        let expanded = Self::expand_encodings(&[secret]);
        if expanded.iter().all(|value| {
            let existing = guard.values.binary_search_by(|p| p.value.cmp(value));
            #[cfg(feature = "mcp-auth")]
            return existing.is_ok_and(|index| guard.values[index].permanent);
            #[cfg(not(feature = "mcp-auth"))]
            existing.is_ok()
        }) {
            return;
        }
        let generation = guard.generation + 1;
        let mut values = guard.values.clone();
        add_patterns(
            &mut values,
            expanded,
            generation,
            #[cfg(feature = "mcp-auth")]
            true,
        );
        *guard = Arc::new(Patterns::compile(values, generation));
    }

    #[cfg(all(test, feature = "mcp-auth"))]
    fn register_oauth(&self, secret: &str) -> Option<Arc<()>> {
        self.register_oauth_locked(
            secret,
            &mut self
                .patterns
                .write()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    #[cfg(feature = "mcp-auth")]
    pub(crate) async fn register_oauth_bounded(&self, secret: &str) -> Option<Arc<()>> {
        loop {
            let mut guard = match self.patterns.try_write() {
                Ok(guard) => guard,
                Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    continue;
                },
            };
            return self.register_oauth_locked(secret, &mut guard);
        }
    }

    #[cfg(feature = "mcp-auth")]
    fn register_oauth_locked(&self, secret: &str, guard: &mut Arc<Patterns>) -> Option<Arc<()>> {
        if secret.is_empty() || secret.len() > MAX_OAUTH_TOKEN_BYTES {
            return None;
        }

        let mut oauth = self.oauth.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(lease) = oauth.reuse(secret) {
            return Some(lease);
        }

        let expanded = Self::expand_encodings(&[secret]);
        let permanent = expanded.iter().all(|value| {
            guard
                .values
                .binary_search_by(|pattern| pattern.value.cmp(value))
                .is_ok_and(|index| guard.values[index].permanent)
        });
        let mut values = guard.values.clone();
        if !permanent {
            oauth.make_room(&mut values)?;
        }

        let lease = Arc::new(());
        let generation = guard.generation + 1;
        add_patterns(&mut values, expanded.clone(), generation, false);
        oauth.entries.push(OAuthPatterns {
            bearer: secret.to_owned(),
            lease: (!permanent).then(|| Arc::downgrade(&lease)),
            values: expanded,
        });
        let egress = values
            .iter()
            .filter(|pattern| oauth.contains_pattern(&pattern.value))
            .cloned()
            .collect();
        let egress = Patterns::compile(egress, generation);
        *guard = Arc::new(Patterns::compile(values, generation));
        *self
            .oauth_egress
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(egress);
        Some(lease)
    }

    #[cfg(feature = "mcp-auth")]
    pub(crate) fn protect_oauth_history(&self) -> Arc<()> {
        Arc::clone(
            &self
                .oauth
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .history,
        )
    }

    #[cfg(feature = "mcp-auth")]
    pub(crate) fn oauth_matcher(&self) -> ReadMatcher {
        ReadMatcher(Arc::clone(
            &self
                .oauth_egress
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        ))
    }

    /// `true` when the redactor holds no secrets and can be skipped.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        self.current().values.is_empty()
    }

    /// Redact known secrets, omitting unsafe replacements and checking the joins.
    /// Returns `Borrowed` when nothing matched.
    #[must_use]
    pub fn redact<'a>(&self, s: &'a str) -> Cow<'a, str> {
        self.current().redact(s)
    }

    /// Redact first, then bound the length. Bounding first could cut a
    /// secret in half and leave its tail unmatched by every pattern.
    #[must_use]
    pub(crate) fn redact_bounded(&self, s: &str, max_bytes: usize, keep: Keep) -> String {
        let patterns = self.current();
        let redacted = patterns.redact(s);
        let bounded = match keep {
            Keep::Head => truncate_excerpt(&redacted, max_bytes),
            Keep::Tail => truncate_tail(&redacted, max_bytes),
        };
        if !patterns.has_match(&bounded) {
            return bounded;
        }
        // Only the newly added ellipsis can make this substring unsafe.
        match keep {
            Keep::Head => bounded.strip_suffix(TRUNCATION_MARKER),
            Keep::Tail => bounded.strip_prefix(TRUNCATION_MARKER),
        }
        .unwrap_or_default()
        .to_owned()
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
    /// Numbers, booleans and nulls are left untouched. A redacted key that
    /// collides with another key gets a safe numeric suffix if available.
    pub fn redact_json(&self, v: &mut Value) {
        let patterns = self.current();
        if patterns.ac.is_some() {
            Self::redact_value(&patterns, v);
        }
    }

    fn redact_value(patterns: &Patterns, v: &mut Value) {
        match v {
            Value::String(s) => {
                if let Cow::Owned(redacted) = patterns.redact(s) {
                    *s = redacted;
                }
            },
            Value::Array(items) => items
                .iter_mut()
                .for_each(|item| Self::redact_value(patterns, item)),
            Value::Object(map) => {
                let leaking: Vec<(String, String)> = map
                    .keys()
                    .filter_map(|key| match patterns.redact(key) {
                        Cow::Borrowed(_) => None,
                        Cow::Owned(target) => Some((key.clone(), target)),
                    })
                    .collect();
                for (key, target) in leaking {
                    let Some(val) = map.remove(&key) else {
                        continue;
                    };
                    let target = if map.contains_key(&target) {
                        patterns.unused_key(map, &target)
                    } else {
                        Some(target)
                    };
                    if let Some(target) = target {
                        map.insert(target, val);
                    }
                }
                map.values_mut()
                    .for_each(|val| Self::redact_value(patterns, val));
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

fn add_patterns(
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

/// Redacts one stream of text, holding enough original bytes to match secrets across chunks.
pub struct DeltaRedactor {
    redactor: Arc<Redactor>,
    stream: DeltaStream,
    #[cfg(feature = "mcp-auth")]
    oauth_history: Option<Arc<()>>,
}

#[derive(Default)]
struct DeltaStream {
    generation: usize,
    held: String,
    /// Bytes at the start of `held` already covered by a replacement or omission.
    open_end: usize,
    pending: Option<PendingMarker>,
    original: StreamHistory,
    emitted: StreamHistory,
    blocked: bool,
}

struct PendingMarker {
    /// Last uncommitted marker and the clean output after it.
    text: String,
    /// Consumed source from the start of this marker's original span onward.
    original_bytes: usize,
}

struct RenderedInput {
    consumed: usize,
    open_end: usize,
    new_marker_start: Option<usize>,
}

impl DeltaRedactor {
    /// Start a stream that uses the run's current patterns on every chunk.
    #[must_use]
    pub fn new(redactor: Arc<Redactor>) -> Self {
        Self {
            redactor,
            stream: DeltaStream::default(),
            #[cfg(feature = "mcp-auth")]
            oauth_history: None,
        }
    }

    /// Return the redacted prefix that future chunks can no longer change.
    #[must_use]
    pub fn push(&mut self, chunk: &str) -> String {
        self.push_with(chunk, std::convert::identity)
    }

    /// Release the redacted tail and reset for a new stream.
    #[must_use]
    pub fn finish(&mut self) -> String {
        self.finish_with(std::convert::identity)
    }

    /// Admit a prefix while holding the snapshot. The callback must not reenter the redactor.
    pub fn push_with<T>(&mut self, chunk: &str, admit: impl FnOnce(String) -> T) -> T {
        self.push_with_snapshot(chunk, |text, _| admit(text))
    }

    /// Admit the final tail under the snapshot and reset. The callback must not reenter the redactor.
    pub fn finish_with<T>(&mut self, admit: impl FnOnce(String) -> T) -> T {
        self.finish_with_snapshot(|text, _| admit(text))
    }

    /// Admit a prefix and check its serialized bytes under the same snapshot.
    /// The callback must not reenter the redactor.
    pub fn push_with_snapshot<T>(
        &mut self,
        chunk: &str,
        admit: impl FnOnce(String, &RedactionSnapshot<'_>) -> T,
    ) -> T {
        self.redactor.with_snapshot(|snapshot| {
            #[cfg(feature = "mcp-auth")]
            self.oauth_history
                .get_or_insert_with(|| self.redactor.protect_oauth_history());
            let patterns = snapshot.0;
            let text =
                self.stream
                    .advance(patterns, chunk, patterns.max_secret_len.saturating_sub(1));
            admit(text, snapshot)
        })
    }

    /// Admit the final tail with the snapshot and reset the stream.
    /// The callback must not reenter the redactor.
    pub fn finish_with_snapshot<T>(
        &mut self,
        admit: impl FnOnce(String, &RedactionSnapshot<'_>) -> T,
    ) -> T {
        self.redactor.with_snapshot(|snapshot| {
            let mut stream = std::mem::take(&mut self.stream);
            #[cfg(feature = "mcp-auth")]
            let _history = self.oauth_history.take();
            admit(stream.advance(snapshot.0, "", 0), snapshot)
        })
    }

    #[cfg(test)]
    pub(crate) fn held_len(&self) -> usize {
        self.stream.held.len()
    }
}

impl DeltaStream {
    fn advance(&mut self, patterns: &Patterns, chunk: &str, lookbehind: usize) -> String {
        if self.blocked {
            return String::new();
        }
        if !self.update_patterns(patterns) {
            return self.fail_closed();
        }
        if patterns.ac.is_none() {
            self.original
                .record(chunk, MIN_STREAM_HISTORY_BYTES, self.generation);
            self.emitted
                .record(chunk, MIN_STREAM_HISTORY_BYTES, self.generation);
            return chunk.to_owned();
        }
        self.held.push_str(chunk);
        if self
            .original
            .crosses_update(patterns, &self.held, self.open_end)
        {
            return self.fail_closed();
        }

        let mut out = RenderedText::new(patterns, Some(&self.emitted));
        let pending = self.pending.take();
        if let Some(pending) = &pending {
            out.restore_pending(&pending.text);
        }
        let RenderedInput {
            consumed,
            open_end,
            new_marker_start,
        } = self.render(patterns, &mut out, lookbehind);
        if out.blocked {
            return self.fail_closed();
        }
        if lookbehind > 0 {
            self.pending = out.take_pending().map(|text| PendingMarker {
                text,
                original_bytes: match new_marker_start {
                    Some(start) => consumed - start,
                    None => pending
                        .expect("a carried marker has original input")
                        .original_bytes
                        .saturating_add(consumed),
                },
            });
        }
        let chunk = out.text.split_off(out.committed_len);
        let limit = MIN_STREAM_HISTORY_BYTES.max(patterns.max_secret_len);
        self.emitted.record(&chunk, limit, self.generation);
        self.original
            .record(&self.held[..consumed], limit, self.generation);
        self.held.drain(..consumed);
        self.open_end = open_end;
        if self.held.capacity() > limit.saturating_mul(4) {
            self.held.shrink_to_fit();
        }
        chunk
    }

    fn update_patterns(&mut self, patterns: &Patterns) -> bool {
        if self.generation == patterns.generation {
            return true;
        }
        let limit = patterns.max_secret_len;
        if !self.rewind_pending()
            || self
                .original
                .possible_missing_crossing(patterns, self.generation)
            || self
                .emitted
                .possible_missing_match(patterns, self.generation)
            || patterns.has_match(self.emitted.suffix(limit))
        {
            return false;
        }
        self.generation = patterns.generation;
        true
    }

    fn rewind_pending(&mut self) -> bool {
        let Some(pending) = self.pending.take() else {
            return true;
        };
        let Some(mut source) = self.original.take_tail(pending.original_bytes) else {
            return false;
        };
        // The registered value may cross from pending source into the held tail.
        source.push_str(&self.held);
        self.held = source;
        self.open_end = 0;
        true
    }

    fn fail_closed(&mut self) -> String {
        *self = Self {
            blocked: true,
            ..Self::default()
        };
        String::new()
    }

    fn render(
        &self,
        patterns: &Patterns,
        out: &mut RenderedText<'_>,
        lookbehind: usize,
    ) -> RenderedInput {
        // A later match can only start within `lookbehind` bytes of the end.
        let cut = self
            .held
            .floor_char_boundary(self.held.len().saturating_sub(lookbehind));
        let mut last = 0;
        let mut new_marker_start = None;
        for (start, end) in patterns.secret_spans(&self.held, self.open_end) {
            let already_marked = start == 0 && self.open_end > 0;
            if start >= cut && !already_marked {
                break;
            }
            out.append(&self.held[last..start], false);
            if !already_marked {
                let output_start = out.text.len();
                out.append(REDACTION_MARKER, true);
                if out.pending_marker == Some(output_start) {
                    new_marker_start = Some(start);
                }
            }
            if end > cut {
                // An overlap can extend this span only through its retained tail.
                let keep = self
                    .held
                    .floor_char_boundary(end.saturating_sub(lookbehind))
                    .max(start);
                return RenderedInput {
                    consumed: keep,
                    open_end: end - keep,
                    new_marker_start,
                };
            }
            last = end;
        }
        out.append(&self.held[last..cut], false);
        RenderedInput {
            consumed: cut,
            open_end: 0,
            new_marker_start,
        }
    }
}

#[derive(Default)]
struct StreamHistory {
    text: String,
    truncated: bool,
    epochs: VecDeque<HistoryEpoch>,
}

struct HistoryEpoch {
    bytes: usize,
    generation: usize,
}

impl StreamHistory {
    fn suffix(&self, bytes: usize) -> &str {
        &self.text[self
            .text
            .floor_char_boundary(self.text.len().saturating_sub(bytes))..]
    }

    fn covers(&self, bytes: usize) -> bool {
        !self.truncated || self.text.len() >= bytes
    }

    fn possible_missing_crossing(&self, patterns: &Patterns, generation: usize) -> bool {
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

    fn possible_missing_match(&self, patterns: &Patterns, generation: usize) -> bool {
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

    fn record(&mut self, text: &str, limit: usize, generation: usize) {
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

    fn take_tail(&mut self, mut bytes: usize) -> Option<String> {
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

    fn predates(&self, mut distance_from_end: usize, generation: usize) -> bool {
        for epoch in self.epochs.iter().rev() {
            if distance_from_end <= epoch.bytes {
                return epoch.generation < generation;
            }
            distance_from_end -= epoch.bytes;
        }
        unreachable!("retained history has an epoch for every byte")
    }

    fn crosses_update(&self, patterns: &Patterns, held: &str, covered: usize) -> bool {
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

    // OAuth registration regression tests begin.
    #[cfg(feature = "mcp-auth")]
    #[test]
    fn oauth_capacity_preserves_live_tokens_static_patterns_and_open_delta() {
        let static_token = "fixture-static-credential";
        let redactor = Arc::new(redactor_with(&[("static", static_token)]));
        let static_lease = redactor
            .register_oauth(static_token)
            .expect("an OAuth credential can overlap a static value");
        drop(static_lease);
        let mut live = Vec::new();
        let rejected = (0..256).find_map(|index| {
            let token = format!("test-credential-{index:06}-oauth");
            if let Some(lease) = redactor.register_oauth(&token) {
                live.push((token, lease));
                None
            } else {
                Some(token)
            }
        });
        let rejected = rejected.expect("a finite set of live registrations fills the redactor");
        assert_eq!(
            redactor.redact(&rejected),
            rejected,
            "a refused token is not registered"
        );
        assert!(!live.is_empty(), "there is room for live OAuth credentials");
        for (token, _) in &live {
            assert_eq!(redactor.redact(token), "***");
        }

        let (old, released) = live.pop().expect("a live OAuth registration");
        let (prefix, suffix) = old.split_at(old.len() / 2);
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let mut output = stream.push(&format!("before {prefix}"));
        drop(released);
        let rotation = redactor.register_oauth(&rejected);
        output.push_str(&stream.push(&format!("{suffix} after")));
        output.push_str(&stream.finish());
        assert_eq!(output, "before *** after");
        drop(stream);
        drop(rotation);

        for index in 0..256 {
            let token = format!("rotated-credential-{index:06}-oauth");
            let lease = redactor
                .register_oauth(&token)
                .expect("retired slots can be reused");
            assert_eq!(redactor.redact(&token), "***");
            drop(lease);
        }
        for (token, _) in &live {
            assert_eq!(redactor.redact(token), "***");
        }
        assert_eq!(redactor.redact(static_token), "***");
    }

    #[cfg(feature = "mcp-auth")]
    #[test]
    fn oauth_reuses_live_and_retired_bearers_at_capacity() {
        let permanent = "permanent-bearer-fixture";
        let redactor = redactor_with(&[("static", permanent)]);
        let bearer = "shared-bearer-fixture";
        let original = redactor.register_oauth(bearer).expect("first lease");
        let _other_leases: Vec<_> = (1..MAX_OAUTH_REGISTRATIONS)
            .map(|index| {
                redactor
                    .register_oauth(&format!("different-bearer-{index:06}"))
                    .expect("distinct bearer fits")
            })
            .collect();
        let _history = redactor.protect_oauth_history();

        let shared = redactor.register_oauth(bearer).expect("reuse live slot");
        assert!(Arc::ptr_eq(&original, &shared));
        drop((original, shared));
        let _reissued = redactor.register_oauth(bearer).expect("reuse retired slot");
        let _static = redactor.register_oauth(permanent).expect("no slot needed");
        assert_eq!(
            redactor
                .oauth_matcher()
                .snapshot()
                .redact_read_output(permanent),
            "***"
        );
        assert!(redactor.register_oauth("extra-bearer-fixture").is_none());
    }

    #[cfg(feature = "mcp-auth")]
    #[test]
    fn oauth_registration_updates_the_generation_seen_by_an_open_delta() {
        let redactor = Arc::new(Redactor::default());
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let old = redactor
            .register_oauth("fixture-old-token")
            .expect("old token registered");
        let mut output = stream.push("before fixture-old-");
        drop(old);
        let _new = redactor
            .register_oauth("fixture-new-token")
            .expect("new token registered");
        output.push_str(&stream.push("token and fixture-new-token after"));
        output.push_str(&stream.finish());
        assert_eq!(output, "before *** and *** after");
    }
    // OAuth registration regression tests end.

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

    #[test]
    fn unused_patterns_do_not_change_a_safe_marker() {
        let input = "before placeholder after";
        for unused in ["other", "unused*value", "unused*█value"] {
            let redactor = Arc::new(redactor_with(&[("raw", "placeholder"), ("unused", unused)]));
            assert_delta_redaction(&redactor, &[input], "before *** after");
        }
        let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
        redactor.register("unused*value");
        assert_delta_redaction(&redactor, &[input], "before *** after");
    }

    #[rstest]
    #[case::next_push(true)]
    #[case::direct_finish(false)]
    fn registration_cannot_complete_a_secret_from_an_emitted_marker(#[case] push: bool) {
        let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let input = "placeholderfake-token-suffix";
        let before = stream.push(input);
        assert_eq!(before, "***");
        let late = "***fake-token-suffix";
        redactor.register(late);
        if push {
            assert!(stream.push(&"z".repeat(80)).is_empty());
            assert!(stream.push(&"w".repeat(80)).is_empty());
        }
        assert!(stream.finish().is_empty());
        assert_eq!(before, "***");
        assert!(!redactor.redact(input).contains(late));

        let fresh = "a fresh turn ".repeat(12);
        assert_eq!(stream.push(&fresh) + &stream.finish(), fresh);
    }

    #[test]
    fn registration_checks_an_ordinary_emitted_suffix() {
        let redactor = Arc::new(redactor_with(&[("raw", "aa")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push("safe tailXYZ"), "safe tail");
        redactor.register("tailXYZ");
        assert!(stream.finish().is_empty());
    }

    #[test]
    fn registration_after_the_no_secret_fast_path_checks_the_live_boundary() {
        let redactor = Arc::new(Redactor::default());
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push("safe prefix "), "safe prefix ");
        redactor.register("prefix suffix");
        assert!(stream.push("suf").is_empty());
        assert!(stream.push("fix").is_empty());
        assert!(stream.finish().is_empty());
    }

    #[test]
    fn registration_redacts_a_new_match_wholly_in_the_held_text() {
        let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push("here is a long prefix and NEW"), "here is ");
        redactor.register("NEW");
        assert_eq!(stream.finish(), "a long prefix and ***");
    }

    #[test]
    fn registration_checks_original_bytes_before_an_open_span() {
        let redactor = Arc::new(redactor_with(&[("raw", "aa")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push("aaaaaaaa"), "***");
        redactor.register("aaaaaNEW");
        assert!(stream.push("NEW tail").is_empty());
        assert!(stream.finish().is_empty());
        assert_eq!(redactor.redact("aaaaaaaaNEW tail"), "*** tail");
    }

    #[test]
    fn unrelated_registration_keeps_a_preexisting_boundary_repair() {
        let redactor = Arc::new(redactor_with(&[("raw", "ab"), ("edge", "***xy")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let input = "abxyXXXXXXXX";
        assert!(stream.push(input).is_empty());
        redactor.register("UNUSED");
        let tail = stream.finish();
        assert_eq!(tail, "xyXXXXXXXX");
        assert_eq!(redactor.redact(input), tail);
    }

    #[test]
    fn registration_with_an_unverifiable_emitted_boundary_suppresses_the_stream() {
        let redactor = Arc::new(Redactor::default());
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let key_head: String = (0x4e00..0x5400).filter_map(char::from_u32).collect();
        let prefix = "x".repeat(128 * 1024) + &key_head;
        assert_eq!(stream.push(&prefix), prefix);
        redactor.register(&(key_head + "tail"));
        assert!(stream.push("tail").is_empty());
        assert!(stream.finish().is_empty());
    }

    #[test]
    fn registration_can_rule_out_a_match_in_a_short_gap_in_emitted_history() {
        let redactor = Arc::new(Redactor::default());
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let prefix = "~".repeat(MIN_STREAM_HISTORY_BYTES + 1);
        assert_eq!(stream.push(&prefix), prefix);

        redactor.register(&format!("{}ZZ", "!".repeat(1365)));
        assert_eq!(redactor.max_secret_len(), MIN_STREAM_HISTORY_BYTES + 1);
        let mut tail = stream.push("clean tail");
        tail.push_str(&stream.finish());
        assert_eq!(tail, "clean tail");
    }

    #[test]
    fn registration_blocks_when_a_pattern_matches_across_the_escaped_history_gap() {
        let redactor = Arc::new(Redactor::default());
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let prefix = format!("$\n{}", "~".repeat(MIN_STREAM_HISTORY_BYTES - 1));
        assert_eq!(stream.push(&prefix), prefix);

        redactor.register(&format!("{}ZZ", "!".repeat(1365)));
        redactor.register(&format!(r"$\n{}", "~".repeat(32)));
        assert_eq!(redactor.max_secret_len(), MIN_STREAM_HISTORY_BYTES + 1);
        assert_ne!(redactor.redact(&prefix), prefix);
        assert!(stream.push("clean tail").is_empty());
        assert!(stream.finish().is_empty());
    }

    #[test]
    fn registration_needs_only_crossing_overlap_from_original_history() {
        let redactor = Arc::new(Redactor::from_values(vec!["aa".into(), "bbb".into()]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let prefix = "x".repeat(MIN_STREAM_HISTORY_BYTES + 1);
        assert_eq!(stream.push(&format!("{prefix}aa")), prefix);
        assert_eq!(stream.push("x"), "***");

        redactor.register(&format!("{}ZZ", "!".repeat(1365)));
        assert_eq!(redactor.max_secret_len(), MIN_STREAM_HISTORY_BYTES + 1);
        assert_eq!(stream.finish(), "x");
    }

    #[rstest]
    #[case::regular_delta(false)]
    #[case::final_flush(true)]
    fn registration_waits_until_admission_completes(#[case] finish: bool) {
        let redactor = Arc::new(Redactor::from_values(vec!["tok".into()]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        std::thread::scope(|scope| {
            let (admitting, begin) = std::sync::mpsc::sync_channel(0);
            let (observed, contention) = std::sync::mpsc::sync_channel(0);
            let redactor = &redactor;
            scope.spawn(move || {
                begin.recv().unwrap();
                let blocked = matches!(
                    redactor.patterns.try_write(),
                    Err(std::sync::TryLockError::WouldBlock)
                );
                if !blocked {
                    redactor.register("later");
                }
                observed.send(blocked).unwrap();
                if blocked {
                    redactor.register("later");
                }
            });
            let admit = move |text: String| {
                admitting.send(()).unwrap();
                (text, contention.recv().unwrap())
            };
            let (text, blocked) = if finish {
                assert!(stream.push("ok").is_empty());
                stream.finish_with(admit)
            } else {
                stream.push_with("ok!!", admit)
            };
            assert_eq!(text, "ok");
            assert!(blocked, "registration published before admission");
        });
        assert_eq!(redactor.redact("later"), "***");
    }

    #[test]
    fn late_registration_checks_json_escaping_across_an_emitted_marker() {
        let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push(r#"placeholder"suffix1234567890"#), "***");
        redactor.register(r#"***\"suffix"#);
        assert!(stream.finish().is_empty());
    }

    #[test]
    fn registration_can_omit_an_unsafe_pending_marker_and_keep_the_tail() {
        let redactor = Arc::new(Redactor::from_values(vec!["tok".into(), "long".into()]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push("lefttok"), "left");
        redactor.register("left***");
        assert!(stream.push(" safe tail").is_empty());
        assert_eq!(stream.finish(), " safe tail");
    }

    #[test]
    fn pending_marker_can_be_omitted_at_the_right_edge_after_registration() {
        let redactor = Arc::new(Redactor::from_values(vec!["tok".into(), "long".into()]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        assert_eq!(stream.push("lefttok"), "left");
        redactor.register("left***tail");
        assert!(stream.push("tail").is_empty());
        assert_eq!(stream.finish(), "tail");
        assert_eq!(redactor.redact("lefttoktail"), "lefttail");
    }

    #[test]
    fn fixed_patterns_keep_clean_text_at_the_right_edge_of_a_marker() {
        let redactor = Arc::new(Redactor::from_values(vec!["tok".into(), "***tail".into()]));
        let input = "lefttoktail";
        for cut in 0..=input.len() {
            assert_delta_redaction(&redactor, &[&input[..cut], &input[cut..]], "lefttail");
        }
    }

    #[test]
    fn pending_marker_omission_rechecks_the_next_join_at_every_split() {
        let redactor = Arc::new(Redactor::from_values(vec![
            "tok".into(),
            "***x".into(),
            "leftxy".into(),
        ]));
        let input = "lefttokxy";
        for cut in 0..=input.len() {
            assert_delta_redaction(&redactor, &[&input[..cut], &input[cut..]], "leftx");
        }
    }

    #[rstest]
    #[case::across_pending_and_held(&["tok", "***ZZZZ"], "abcdefg", "abcd", "", "******efg")]
    #[case::across_pending_and_next_push(&["tok", "***ZZZZ"], "abcdefg", "abcd", " safe text", "******efg safe text")]
    #[case::inside_pending_original(&["tok", "key", "******", "***ZZZZZZZ"], "keyXabcdefghij", "keyXa", "", "***bcdefghij")]
    fn registration_rechecks_the_original_source_of_pending_output(
        #[case] patterns: &[&str],
        #[case] tail: &str,
        #[case] secret: &str,
        #[case] next: &str,
        #[case] expected: &str,
    ) {
        let redactor = Arc::new(Redactor::from_values(
            patterns.iter().map(|pattern| (*pattern).into()).collect(),
        ));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        let input = format!("lefttok{tail}");
        assert_eq!(stream.push(&input), "left");
        redactor.register(secret);
        let prefix = if next.is_empty() {
            String::new()
        } else {
            stream.push(next)
        };
        assert_eq!(prefix + &stream.finish(), expected);
        assert_eq!(redactor.redact(&(input + next)), format!("left{expected}"));
    }

    #[rstest]
    #[case::known_suffix_rules_out_a_crossing("old-ABC", 3, "xXYZtail", "tail")]
    #[case::crossing_may_start_in_missing_history("old-ABC", 3, "xABCtail", "")]
    #[case::crossing_in_the_escaped_projection("old-\n", 1, r"x\ntail", "")]
    fn registration_checks_retained_original_bytes_before_withholding_a_tail(
        #[case] original: &str,
        #[case] retained_bytes: usize,
        #[case] secret: &str,
        #[case] expected: &str,
    ) {
        let redactor = Arc::new(Redactor::from_values(vec!["*".into()]));
        let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
        // Model a previously omitted span with a small history cap to keep the fixture cheap.
        stream.stream.original.record(original, retained_bytes, 0);
        assert!(stream.stream.original.truncated);
        stream.stream.held = "tail".into();
        redactor.register(secret);
        assert_eq!(stream.finish(), expected);
    }

    #[test]
    fn dense_patterns_leave_clean_text_and_a_safe_marker_intact() {
        let dense: String = (0x2580..=0x25ff)
            .chain(0x4e00..=0x9fff)
            .filter_map(char::from_u32)
            .collect();
        let redactor = Arc::new(redactor_with(&[
            ("dense", &dense),
            ("unused", "unused*value"),
            ("raw", "placeholder"),
        ]));
        assert_delta_redaction(&redactor, &["clean ", "placeholder"], "clean ***");
    }

    #[test]
    fn truncation_does_not_insert_a_registered_value() {
        let redactor = redactor_with(&[("ellipsis", "…"), ("edge", "…tail")]);
        assert_eq!(
            redactor.redact_bounded("before tail", 7, Keep::Tail),
            "tail"
        );
        assert_eq!(
            redactor.redact_bounded("before tail", 7, Keep::Head),
            "befo"
        );
    }

    #[test]
    fn a_numeric_key_suffix_cannot_form_a_registered_value() {
        let redactor = redactor_with(&[("key", "placeholder"), ("edge", "***#2")]);
        let encoded = STANDARD.encode("placeholder");
        let mut value = json!({"placeholder": 1, (encoded): 2});
        redactor.redact_json(&mut value);
        assert_eq!(value.as_object().unwrap().len(), 2);
        assert!(value.get("***").is_some());
        assert!(value.get("***#3").is_some());
    }

    #[test]
    fn a_key_collision_tries_beyond_matcher_rejected_suffixes() {
        let redactor = redactor_with(&[
            ("key", "placeholder"),
            ("edge2", "***#2"),
            ("edge3", "***#3"),
        ]);
        let mut value = json!({"***": 1, "placeholder": 2});
        redactor.redact_json(&mut value);
        assert_eq!(value, json!({"***": 1, "***#4": 2}));
    }

    #[test]
    fn a_key_collision_can_skip_many_unsafe_numeric_suffixes() {
        let patterns = ('0'..='8')
            .map(|digit| digit.to_string())
            .chain(["placeholder".into()]);
        let redactor = Redactor::from_values(patterns.collect());
        let mut value = json!({"***": 1, "***#9": 2, "***#99": 3, "placeholder": 4});
        redactor.redact_json(&mut value);
        assert_eq!(
            value,
            json!({"***": 1, "***#9": 2, "***#99": 3, "***#999": 4})
        );
    }

    #[test]
    fn a_key_collision_keeps_a_field_beyond_the_integer_range() {
        let patterns = ('0'..='8')
            .map(|digit| digit.to_string())
            .chain(["placeholder".into()]);
        let redactor = Redactor::from_values(patterns.collect());
        let occupied: Map<String, Value> = std::iter::once(("***".into(), json!("original")))
            .chain((1..=19).map(|width| (format!("***#{}", "9".repeat(width)), json!(width))))
            .collect();
        let mut entries = occupied.clone();
        entries.insert("placeholder".into(), json!("preserve this"));
        let mut value = Value::Object(entries);

        redactor.redact_json(&mut value);

        let mut expected = occupied;
        expected.insert(format!("***#{}", "9".repeat(20)), json!("preserve this"));
        assert_eq!(value, Value::Object(expected));
    }

    /// The rendered output must contain no registered value.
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
    #[case::left_edge(&["left***", "placeholder"], "a leftplaceholder b", ("a ", " b"))]
    #[case::adjacent_markers(&["******", "alpha", "bravo"], "a alphabravo b", ("a ", " b"))]
    #[case::json_escaped_edge(&["***\"suffix", "placeholder"], r#"a placeholder\"suffix b"#, ("a ", " b"))]
    #[case::marker_before_escaped_quote(&[r#"***\"suffix"#, "placeholder"], r#"a placeholder"suffix b"#, ("a ", " b"))]
    #[case::marker_after_escaped_control(&[r"0001***", "placeholder"], "a \u{1}placeholder b", ("a ", " b"))]
    #[case::escaped_input_without_marker(&[r"u0001suffix"], "a \u{1}suffix b", ("a ", " b"))]
    #[case::omission_forms_another_secret(&["***", "xhello", "placeholder"], "a xplaceholderhello b", ("a ", " b"))]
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
        let encoded = serde_json::to_string(&whole).unwrap();
        assert_no_secret_formed(&encoded[1..encoded.len() - 1], secrets);
        assert!(redactor.current().secret_spans(&whole, 0).is_empty());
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
        // Decoded and escaped matches share source offsets. Disjoint spans
        // keep separate markers when the rendered joins are safe.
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

    #[test]
    fn redaction_snapshot_redact_and_truncate_excerpt_work_without_script_feature() {
        let r = redactor_with(&[("k", "supersecretvalue")]);
        r.with_snapshot(|snapshot| {
            let clean = snapshot.redact("plain diagnostic");
            assert!(matches!(clean, Cow::Borrowed("plain diagnostic")));
            let scrubbed = snapshot.redact("leak=supersecretvalue!");
            assert_eq!(scrubbed, "leak=***!");
        });

        assert_eq!(truncate_excerpt("hello", 10), "hello");
        let ascii = truncate_excerpt("abcdefghij", 6);
        assert_eq!(ascii, "abc…");
        assert!(ascii.len() <= 6);

        let utf8 = truncate_excerpt("éééé", 6);
        assert_eq!(utf8, "é…");
        assert!(utf8.len() <= 6);

        let tiny = truncate_excerpt("éé", 2);
        assert_eq!(tiny, "é");
        assert!(tiny.len() <= 2);
    }
}
