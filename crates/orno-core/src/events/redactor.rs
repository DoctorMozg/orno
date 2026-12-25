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
mod tests;
