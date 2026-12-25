//! Bounded text, JSON, and line-level privacy rule evaluation engine.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::LazyLock;

use regex::Regex;
use serde_json::Value;

use crate::events::Redactor;
use crate::events::redactor::RedactionSnapshot;
use crate::vocab::{BlockReason, EntityType};

use super::MAX_PAYLOAD_BYTES;
use super::api::spend;
use super::settings::{FieldRule, PrivacyAction};
use super::validators::{bounded_token, merge_spans, replace_spans, valid_email, valid_luhn_span};

pub(super) const MAX_MATCHES: usize = 4096;
pub(super) const MIN_LUHN_DIGITS: usize = 13;
pub(super) const MAX_LUHN_DIGITS: usize = 19;
// One find can scan the remaining input. Charge that upper bound for each call
// so repeated searches with custom patterns cannot turn into unbounded rescans.
const MAX_CUSTOM_SEARCH_BYTES: usize = 128 * 1024 * 1024;

static EMAIL_CANDIDATE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"[A-Za-z0-9.!#$%&'*+^_`{|}~-]+@[A-Za-z0-9_.@-]+")
        .expect("fixed email candidate pattern")
});
static LUHN_CANDIDATE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[0-9](?:[ -]?[0-9])*").expect("fixed Luhn candidate pattern"));
static PLACEHOLDER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\[REDACTED:(?:FIELD|EMAIL|LUHN|REGEX)\]").expect("fixed placeholder pattern")
});

pub(super) enum TextPattern {
    Email,
    Luhn,
    Custom(Regex),
}

pub(super) struct TextRule {
    pub(super) id: String,
    pub(super) action: PrivacyAction,
    pub(super) pattern: TextPattern,
}

pub(super) struct Span {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) entity: EntityType,
}

struct TextSpans<'a> {
    placeholders: Vec<Range<usize>>,
    matches: Vec<Span>,
    read: Option<ReadObservations<'a>>,
}

#[derive(Default)]
struct ReadObservations<'a> {
    base: usize,
    seen: BTreeSet<(&'a str, usize, usize)>,
}

#[derive(Clone, Copy)]
pub(super) enum SecretMatcher<'a> {
    Redactor(&'a Redactor),
    Snapshot(&'a RedactionSnapshot<'a>),
}

impl SecretMatcher<'_> {
    fn redact(self, text: &str) -> Cow<'_, str> {
        match self {
            Self::Redactor(redactor) => redactor.redact(text),
            Self::Snapshot(snapshot) => snapshot.redact(text),
        }
    }
}

pub(super) struct Evaluation<'a> {
    pub(super) rules: &'a [TextRule],
    pub(super) secrets: Option<SecretMatcher<'a>>,
    pub(super) counts: BTreeMap<(&'a str, EntityType), usize>,
    pub(super) blocked: Option<BlockReason>,
    matches_left: usize,
    search_bytes_left: usize,
}

impl<'a> Evaluation<'a> {
    pub(super) fn new(rules: &'a [TextRule], secrets: Option<SecretMatcher<'a>>) -> Self {
        Self {
            rules,
            secrets,
            counts: BTreeMap::new(),
            blocked: None,
            matches_left: MAX_MATCHES,
            search_bytes_left: MAX_CUSTOM_SEARCH_BYTES,
        }
    }

    fn block(&mut self, reason: BlockReason) {
        // Explicit block rules take precedence over restrictions on replacement.
        if reason == BlockReason::Rule || self.blocked.is_none() {
            self.blocked = Some(reason);
        }
    }

    pub(super) fn require_allowed(&self) -> Result<(), BlockReason> {
        self.blocked.map_or(Ok(()), Err)
    }

    fn matched(
        &mut self,
        id: &'a str,
        entity: EntityType,
        action: PrivacyAction,
    ) -> Result<(), BlockReason> {
        spend(&mut self.matches_left, 1)?;
        *self.counts.entry((id, entity)).or_default() += 1;
        if action == PrivacyAction::Block {
            self.block(BlockReason::Rule);
        }
        Ok(())
    }

    pub(super) fn fields(
        &mut self,
        original: &Value,
        candidate: &mut Value,
        fields: &'a [FieldRule],
    ) -> Result<(), BlockReason> {
        for rule in fields {
            let Some(value) = original.pointer(&rule.pointer) else {
                continue;
            };
            let marker = EntityType::Field.marker();
            if rule.action == PrivacyAction::Redact && value.as_str() == Some(marker) {
                continue;
            }

            self.matched(&rule.id, EntityType::Field, rule.action)?;
            if !value.is_string() {
                self.block(BlockReason::RequiredType);
            } else if let Some(target) = candidate.pointer_mut(&rule.pointer) {
                *target = Value::String(marker.to_owned());
            }
        }
        Ok(())
    }

    pub(super) fn json(&mut self, value: &mut Value) -> Result<(), BlockReason> {
        match value {
            Value::String(text) => {
                if let Some(replacement) = self.text(text)? {
                    *text = replacement;
                }
            },
            Value::Array(items) => {
                for item in items {
                    self.json(item)?;
                }
            },
            Value::Object(entries) => {
                for (key, item) in entries {
                    if self.text(key)?.is_some() {
                        self.block(BlockReason::Identity);
                    }
                    self.json(item)?;
                }
            },
            _ => {},
        }
        Ok(())
    }

    pub(super) fn text(&mut self, text: &str) -> Result<Option<String>, BlockReason> {
        let mut spans = TextSpans {
            placeholders: PLACEHOLDER.find_iter(text).map(|m| m.range()).collect(),
            matches: Vec::new(),
            read: None,
        };
        self.scan(text, &mut spans)?;

        let secret = self
            .secrets
            .and_then(|redactor| match redactor.redact(text) {
                Cow::Owned(redacted) if redacted != text => Some(redacted),
                _ => None,
            });
        if spans.matches.is_empty() {
            return Ok(secret);
        }
        let merged = merge_spans(spans.matches);
        if secret.is_some() {
            // Independent redaction passes can leave a partial match when the
            // original secret and PII spans intersect. Discard the whole leaf.
            return Ok(Some(merged[0].entity.marker().to_owned()));
        }
        Ok(Some(replace_spans(text, &merged)))
    }

    pub(super) fn read_spans(&mut self, text: &str) -> Result<Vec<Span>, BlockReason> {
        if text.len() > MAX_PAYLOAD_BYTES {
            return Err(BlockReason::Limit);
        }
        let mut spans = TextSpans {
            placeholders: PLACEHOLDER.find_iter(text).map(|m| m.range()).collect(),
            matches: Vec::new(),
            read: Some(ReadObservations::default()),
        };
        self.scan(text, &mut spans)?;
        for line in text.split_inclusive('\n') {
            self.scan(line, &mut spans)?;
            spans.read.as_mut().expect("Read scan").base += line.len();
        }
        self.require_allowed()?;
        Ok(spans.matches)
    }

    fn scan(&mut self, text: &str, spans: &mut TextSpans<'a>) -> Result<(), BlockReason> {
        if text.is_empty() {
            return Ok(());
        }
        for rule in self.rules {
            match &rule.pattern {
                TextPattern::Email => {
                    for found in EMAIL_CANDIDATE.find_iter(text) {
                        let candidate = found.as_str().trim_end_matches('.');
                        let end = found.start() + candidate.len();
                        if valid_email(candidate) && bounded_token(text, found.start(), end) {
                            self.span(rule, EntityType::Email, found.start()..end, spans)?;
                        }
                    }
                },
                TextPattern::Luhn => {
                    self.luhn(rule, text, spans)?;
                },
                TextPattern::Custom(pattern) => {
                    self.custom(rule, pattern, text, spans)?;
                },
            }
        }
        Ok(())
    }

    fn luhn(
        &mut self,
        rule: &'a TextRule,
        text: &str,
        spans: &mut TextSpans<'a>,
    ) -> Result<(), BlockReason> {
        for found in LUHN_CANDIDATE.find_iter(text) {
            // Spaces alone cannot establish separate fields within a valid
            // grouped identifier. Mask that whole span before considering parts.
            if valid_luhn_span(text, found.range()) {
                self.span(rule, EntityType::Luhn, found.range(), spans)?;
                continue;
            }
            let mut group_start = found.start();
            let mut start = group_start;
            // A complete contiguous match can stand on its own at a space.
            // Check each remaining grouped run whole, keeping hyphens intact.
            for token in found.as_str().split(' ') {
                let end = start + token.len();
                if (MIN_LUHN_DIGITS..=MAX_LUHN_DIGITS).contains(&token.len())
                    && token.bytes().all(|byte| byte.is_ascii_digit())
                    && valid_luhn_span(text, start..end)
                {
                    if group_start < start && valid_luhn_span(text, group_start..start - 1) {
                        self.span(rule, EntityType::Luhn, group_start..start - 1, spans)?;
                    }
                    self.span(rule, EntityType::Luhn, start..end, spans)?;
                    group_start = end + 1;
                }
                start = end + 1;
            }
            if group_start < found.end() && valid_luhn_span(text, group_start..found.end()) {
                self.span(rule, EntityType::Luhn, group_start..found.end(), spans)?;
            }
        }
        Ok(())
    }

    fn custom(
        &mut self,
        rule: &'a TextRule,
        pattern: &Regex,
        text: &str,
        spans: &mut TextSpans<'a>,
    ) -> Result<(), BlockReason> {
        let mut cursor = 0;
        while cursor < text.len() {
            spend(&mut self.search_bytes_left, text.len() - cursor)?;
            let Some(found) = pattern.find_at(text, cursor) else {
                break;
            };
            if found.is_empty() {
                // Advance by one scalar so contextual zero-width matches never
                // enter the decision or split a UTF-8 code point.
                let Some(next) = text[found.end()..].chars().next() else {
                    break;
                };
                cursor = found.end() + next.len_utf8();
            } else {
                self.span(rule, EntityType::Regex, found.range(), spans)?;
                cursor = found.end();
            }
        }
        Ok(())
    }

    fn span(
        &mut self,
        rule: &'a TextRule,
        entity: EntityType,
        mut span: Range<usize>,
        spans: &mut TextSpans<'a>,
    ) -> Result<(), BlockReason> {
        if let Some(read) = &spans.read {
            span = span.start + read.base..span.end + read.base;
        }
        // Marker syntax alone does not establish provenance for a block rule.
        // Exempt redact matches confined to a marker to keep redaction stable.
        // A match crossing its edge must remove the whole marker and raw span.
        let mut start = span.start;
        let mut end = span.end;
        if rule.action == PrivacyAction::Redact {
            let placeholders = &spans.placeholders;
            let first = placeholders.partition_point(|marker| marker.end <= span.start);
            let past_last = placeholders.partition_point(|marker| marker.start < span.end);
            if first < past_last {
                if first + 1 == past_last
                    && placeholders[first].start <= start
                    && end <= placeholders[first].end
                {
                    return Ok(());
                }
                start = start.min(placeholders[first].start);
                end = end.max(placeholders[past_last - 1].end);
            }
        }
        if let Some(read) = &mut spans.read
            && !read.seen.insert((&rule.id, span.start, span.end))
        {
            return Ok(());
        }
        self.matched(&rule.id, entity, rule.action)?;
        if rule.action == PrivacyAction::Redact {
            spans.matches.push(Span { start, end, entity });
        }
        Ok(())
    }
}
