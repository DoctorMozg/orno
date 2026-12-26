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

mod delta;
mod history;
#[cfg(feature = "mcp-auth")]
mod oauth;
mod patterns;
mod render;
mod snapshot;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use serde_json::Value;

use crate::vocab::Boundary;

use super::{TRUNCATION_MARKER, truncate_excerpt, truncate_tail};

pub use delta::DeltaRedactor;
#[cfg(all(test, feature = "mcp-auth"))]
use oauth::MAX_OAUTH_REGISTRATIONS;
#[cfg(feature = "mcp-auth")]
use oauth::OAuthRegistry;
use patterns::{Pattern, Patterns, add_patterns, expand_encodings};
pub(crate) use snapshot::ReadMatcher;
pub use snapshot::RedactionSnapshot;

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

/// Check a redacted agent result against its declared output schema.
#[must_use]
pub fn valid_output_schema(schema: &Value, output: &Value) -> bool {
    jsonschema::validator_for(schema).is_ok_and(|validator| validator.is_valid(output))
}

impl Redactor {
    pub(crate) fn protect_json_secrets(&self, value: &mut Value, boundary: Boundary<'_>) -> bool {
        RedactionSnapshot::new(&self.current()).protect_json(value, boundary)
    }

    /// Run synchronous admission before any registration can replace the matcher.
    /// The callback must not reenter the redactor.
    pub fn with_snapshot<T>(&self, admit: impl FnOnce(&RedactionSnapshot<'_>) -> T) -> T {
        let patterns = self.read_patterns();
        admit(&RedactionSnapshot::new(&patterns))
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
                return Some(commit(prepared, &RedactionSnapshot::new(&current)));
            }
        }
        None
    }

    /// Freeze the matcher for Read's blocking page sizing. Admission uses the live matcher.
    pub(crate) fn snapshot_for_read(&self) -> ReadMatcher {
        ReadMatcher::new(self.current())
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
        Self::from_values(expand_encodings(&raw))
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
        let expanded = expand_encodings(&[secret]);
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
