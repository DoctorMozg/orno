//! Bounded local privacy evaluation and policy validation.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, LazyLock, OnceLock};

use regex::{Regex, RegexBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::ResolvedMiddleware;
use crate::events::Redactor;
use crate::events::redactor::{REDACTION_MARKER, RedactionSnapshot};

const MAX_RULES_PER_KIND: usize = 64;
const MAX_ID_BYTES: usize = 64;
// Require the actual end of the string, including in validators where `$` can match before a newline.
const ID_PATTERN: &str = r"^[A-Za-z0-9_-]+(?![\s\S])";
const MAX_POINTER_BYTES: usize = 1024;
const MAX_PATTERN_BYTES: usize = 512;
const REGEX_MEMORY_LIMIT: usize = 256 * 1024;

/// How a matching privacy rule handles the protected value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PrivacyAction {
    Redact,
    Block,
}

/// A rule for the value at an RFC 6901 JSON Pointer in a structured payload.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldRule {
    #[schemars(length(min = 1, max = "MAX_ID_BYTES"), regex(pattern = ID_PATTERN))]
    pub id: String,
    /// RFC 6901 JSON Pointer. Runtime validation limits it to 1024 UTF-8 bytes.
    #[schemars(
        length(max = "MAX_POINTER_BYTES"),
        regex(pattern = r"^(?:/(?:[^~/]|~[01])*)*$")
    )]
    pub pointer: String,
    pub action: PrivacyAction,
}

/// Bounded, local text recognizers.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum Recognizer {
    Email {
        #[schemars(length(min = 1, max = "MAX_ID_BYTES"), regex(pattern = ID_PATTERN))]
        id: String,
        action: PrivacyAction,
    },
    Luhn {
        #[schemars(length(min = 1, max = "MAX_ID_BYTES"), regex(pattern = ID_PATTERN))]
        id: String,
        action: PrivacyAction,
    },
    Regex {
        #[schemars(length(min = 1, max = "MAX_ID_BYTES"), regex(pattern = ID_PATTERN))]
        id: String,
        action: PrivacyAction,
        /// Rust regex. Runtime validation limits it to 512 UTF-8 bytes.
        #[schemars(length(min = 1, max = "MAX_PATTERN_BYTES"))]
        pattern: String,
    },
}

impl Recognizer {
    /// Rule ID, unique within the configured plugin.
    #[must_use]
    pub fn id(&self) -> &str {
        match self {
            Self::Email { id, .. } | Self::Luhn { id, .. } | Self::Regex { id, .. } => id,
        }
    }
}

/// Privacy rules for structured fields and text.
#[derive(Default, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PiiSettings {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = "MAX_RULES_PER_KIND"))]
    pub fields: Vec<FieldRule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = "MAX_RULES_PER_KIND"))]
    pub recognizers: Vec<Recognizer>,
    /// Rules compiled from the two lists above. Leave it at its default; it fills on first use.
    #[serde(skip)]
    pub compiled: CompiledRules,
}

/// Recognizers compiled once per policy. Derived from the rules, so it never
/// serializes and never makes two policies with the same rules unequal.
#[derive(Clone, Default)]
pub struct CompiledRules(OnceLock<Arc<RuleSet>>);

impl PartialEq for CompiledRules {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for CompiledRules {}

/// The rules a compilation started from, so a policy edited after it can tell.
struct RuleSet {
    fields: Vec<FieldRule>,
    recognizers: Vec<Recognizer>,
    /// `None` when the rules do not validate.
    rules: Option<Arc<[TextRule]>>,
}

#[expect(
    clippy::missing_fields_in_debug,
    reason = "compiled rules are derived from the counted lists and never shown"
)]
impl fmt::Debug for PiiSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PiiSettings")
            .field("field_count", &self.fields.len())
            .field("recognizer_count", &self.recognizers.len())
            .finish()
    }
}

impl PiiSettings {
    pub(super) fn validate(&self, path: &str, errors: &mut Vec<String>) {
        self.compile_recognizers(path, errors);
    }

    /// Compiles the rules now, so the first payload does not pay for it.
    pub(super) fn precompile(&self) {
        drop(self.rule_set());
    }

    /// The compiled rules, from the cache while it still matches the rules.
    fn rule_set(&self) -> Arc<RuleSet> {
        if let Some(set) = self.compiled.0.get()
            && set.fields == self.fields
            && set.recognizers == self.recognizers
        {
            return Arc::clone(set);
        }
        let mut errors = Vec::new();
        let rules = self.compile_recognizers("pii", &mut errors);
        let set = Arc::new(RuleSet {
            fields: self.fields.clone(),
            recognizers: self.recognizers.clone(),
            rules: errors.is_empty().then(|| rules.into()),
        });
        drop(self.compiled.0.set(Arc::clone(&set)));
        set
    }

    /// This policy with every `/headers/<name>` field pointer's name lowercased, the way header
    /// checks see names; `None` when none changes. It reuses the compiled recognizers, since
    /// lowercasing a name keeps every pointer and id as valid as it was.
    pub(crate) fn with_lowercase_header_fields(&self) -> Option<Self> {
        const PREFIX: &str = "/headers/";
        let mut fields = None;
        for (index, field) in self.fields.iter().enumerate() {
            let Some(suffix) = field.pointer.strip_prefix(PREFIX) else {
                continue;
            };
            let name = suffix.split('/').next().unwrap_or_default();
            if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
                let fields: &mut Vec<FieldRule> = fields.get_or_insert_with(|| self.fields.clone());
                fields[index].pointer[PREFIX.len()..PREFIX.len() + name.len()]
                    .make_ascii_lowercase();
            }
        }
        let fields = fields?;
        let set = self.rule_set();
        let compiled = CompiledRules(OnceLock::from(Arc::new(RuleSet {
            fields: fields.clone(),
            recognizers: set.recognizers.clone(),
            rules: set.rules.clone(),
        })));
        Some(Self {
            fields,
            recognizers: self.recognizers.clone(),
            compiled,
        })
    }

    fn compile_recognizers(&self, path: &str, errors: &mut Vec<String>) -> Vec<TextRule> {
        if self.fields.len() > MAX_RULES_PER_KIND || self.recognizers.len() > MAX_RULES_PER_KIND {
            errors.push(format!(
                "{path} allows at most {MAX_RULES_PER_KIND} rules of each kind"
            ));
            return Vec::new();
        }

        let mut ids = BTreeSet::new();
        for (index, field) in self.fields.iter().enumerate() {
            let site = format!("{path}.fields[{index}]");
            validate_id(&field.id, &site, &mut ids, errors);
            if !valid_pointer(&field.pointer) {
                errors.push(format!(
                    "{site}.pointer must be a bounded RFC 6901 JSON Pointer"
                ));
            }
        }
        let mut compiled = Vec::with_capacity(self.recognizers.len());
        for (index, recognizer) in self.recognizers.iter().enumerate() {
            let site = format!("{path}.recognizers[{index}]");
            validate_id(recognizer.id(), &site, &mut ids, errors);
            let (action, pattern) = match recognizer {
                Recognizer::Email { action, .. } => (*action, TextPattern::Email),
                Recognizer::Luhn { action, .. } => (*action, TextPattern::Luhn),
                Recognizer::Regex {
                    action, pattern, ..
                } => {
                    #[cfg(test)]
                    super::pipeline::counters::record(|c| c.regex_compiles += 1);
                    match compile_regex(pattern) {
                        Ok(regex) => (*action, TextPattern::Custom(regex)),
                        Err(reason) => {
                            errors.push(format!("{site}.pattern {reason}"));
                            continue;
                        },
                    }
                },
            };
            compiled.push(TextRule {
                id: recognizer.id().to_owned(),
                action,
                pattern,
            });
        }
        compiled
    }
}

fn validate_id<'a>(
    id: &'a str,
    site: &str,
    seen: &mut BTreeSet<&'a str>,
    errors: &mut Vec<String>,
) {
    if id.is_empty()
        || id.len() > MAX_ID_BYTES
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        errors.push(format!(
            "{site}.id must contain 1–{MAX_ID_BYTES} ASCII letters, digits, underscores or hyphens"
        ));
    } else if !seen.insert(id) {
        errors.push(format!("{site}.id must be unique within the PII policy"));
    }
}

fn valid_pointer(pointer: &str) -> bool {
    if pointer.len() > MAX_POINTER_BYTES || (!pointer.is_empty() && !pointer.starts_with('/')) {
        return false;
    }
    let mut bytes = pointer.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'~' && !matches!(bytes.next(), Some(b'0' | b'1')) {
            return false;
        }
    }
    true
}

/// Compile a recognizer with the same limits at validation and application.
///
/// Errors are static, because regex parser diagnostics can contain the rule text.
/// Match consumers must ignore zero-length matches at contextual assertions.
fn compile_regex(pattern: &str) -> Result<Regex, &'static str> {
    if pattern.is_empty() || pattern.len() > MAX_PATTERN_BYTES {
        return Err("has an invalid length");
    }
    let regex = RegexBuilder::new(pattern)
        .nest_limit(32)
        .size_limit(REGEX_MEMORY_LIMIT)
        .dfa_size_limit(REGEX_MEMORY_LIMIT)
        .build()
        .map_err(|_| "is not a valid bounded regex")?;
    if regex.is_match("") {
        return Err("must not match empty input");
    }
    Ok(regex)
}

/// Version of privacy evaluation for configured replay identity.
pub const ALGORITHM_VERSION: u32 = 1;

/// Largest text or JSON payload a privacy check accepts; larger ones are blocked as `Limit`.
pub(crate) const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
const MAX_JSON_NODES: usize = 64 * 1024;
const MAX_JSON_DEPTH: usize = 64;
const MAX_MATCHES: usize = 4096;
const MIN_LUHN_DIGITS: usize = 13;
const MAX_LUHN_DIGITS: usize = 19;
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

/// A complete payload, or a source the caller could not safely inspect.
/// Pass structured data as JSON and classify parse failures as `Malformed`.
#[non_exhaustive]
pub enum Payload<'a> {
    Json(&'a mut Value),
    Text(&'a mut String),
    Malformed,
}

/// Constraints at the sink. Use `Identity` for a standalone target, command,
/// protocol identifier or schema. Structured callers can protect subtrees
/// with RFC 6901 pointers and supply a boolean schema check without diagnostics.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Boundary<'a> {
    Content,
    Identity,
    Structured {
        protected: &'a [&'a str],
        is_valid: &'a dyn Fn(&Value) -> bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EntityType {
    Field,
    Email,
    Luhn,
    Regex,
}

impl EntityType {
    fn marker(self) -> &'static str {
        match self {
            Self::Field => "[REDACTED:FIELD]",
            Self::Email => "[REDACTED:EMAIL]",
            Self::Luhn => "[REDACTED:LUHN]",
            Self::Regex => "[REDACTED:REGEX]",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuleCount {
    pub rule_id: String,
    pub entity: EntityType,
    pub count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum BlockReason {
    Rule,
    Identity,
    RequiredType,
    Schema,
    Malformed,
    InvalidPolicy,
    Limit,
    Unstable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Disposition {
    Unchanged,
    Redacted,
    Blocked(BlockReason),
}

/// Safe to log or serialize. Counts are per rule on the original payload,
/// sorted by ID, including overlaps. Limit errors carry no partial counts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Decision {
    pub disposition: Disposition,
    pub rules: Vec<RuleCount>,
}

/// Evaluate locally and commit a replacement only when every check passes.
/// With PII disabled, leave the payload alone so callers can keep their
/// existing secret handling. With PII enabled, pass the optional secret
/// redactor here and use the resulting payload only on an allowed decision.
/// Apply before excerpting or formatting values for a sink.
#[must_use]
pub fn apply(
    payload: Payload<'_>,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    secrets: Option<&Redactor>,
) -> Decision {
    match payload {
        Payload::Json(value) => {
            let (decision, replacement) = evaluate_json(value, boundary, policy, secrets);
            if let Some(replacement) = replacement {
                *value = replacement;
            }
            decision
        },
        Payload::Text(text) => {
            let (decision, replacement) = evaluate_text(text, boundary, policy, secrets);
            if let Some(replacement) = replacement {
                *text = replacement;
            }
            decision
        },
        Payload::Malformed => {
            evaluate(policy, secrets, |_, _| {
                Err::<Option<()>, _>(BlockReason::Malformed)
            })
            .0
        },
    }
}

/// [`apply`] to text it leaves alone: the replacement comes back only on `Redacted`.
pub(crate) fn evaluate_text(
    text: &str,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    secrets: Option<&Redactor>,
) -> (Decision, Option<String>) {
    evaluate(policy, secrets, |_, eval| apply_text(text, boundary, eval))
}

/// [`evaluate_text`] using an already-held redaction snapshot without re-entering [`Redactor`].
pub(crate) fn evaluate_text_with_snapshot(
    text: &str,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    snapshot: &RedactionSnapshot<'_>,
) -> (Decision, Option<String>) {
    evaluate_with_matcher(
        policy,
        Some(SecretMatcher::Snapshot(snapshot)),
        |_, eval| apply_text(text, boundary, eval),
    )
}

/// A configured replacement mapped to bytes in the original Read text.
pub(crate) struct ReadSpan {
    pub(crate) range: Range<usize>,
    pub(crate) marker: &'static str,
}

impl ReadSpan {
    pub(crate) fn credential(range: Range<usize>) -> Self {
        Self {
            range,
            marker: REDACTION_MARKER,
        }
    }
}

/// Observe both logical lines and contiguous content under one decision budget.
pub(crate) fn evaluate_read_text(
    text: &str,
    policy: &ResolvedMiddleware,
    secrets: Option<&RedactionSnapshot<'_>>,
) -> (Decision, Option<Vec<ReadSpan>>) {
    evaluate(policy, None, |_, eval| {
        let matches = eval.read_spans(text)?;
        let mut spans: Vec<_> = merge_spans(matches)
            .into_iter()
            .map(|span| ReadSpan {
                range: span.start..span.end,
                marker: span.entity.marker(),
            })
            .collect();
        if let Some(secrets) = secrets {
            spans.extend(
                secrets
                    .read_spans(text)
                    .into_iter()
                    .map(ReadSpan::credential),
            );
        }
        Ok((!spans.is_empty()).then_some(spans))
    })
}

/// Check the complete replacement under the same line and text semantics.
pub(crate) fn check_read_replacement(
    text: &str,
    policy: &ResolvedMiddleware,
) -> Result<(), BlockReason> {
    let (checked, _) = evaluate_read_text(text, policy, None);
    match checked.disposition {
        Disposition::Unchanged => Ok(()),
        Disposition::Blocked(BlockReason::Limit) => Err(BlockReason::Limit),
        _ => Err(BlockReason::Unstable),
    }
}

/// [`apply`] to JSON it leaves alone: the replacement comes back only on `Redacted`.
pub(crate) fn evaluate_json(
    value: &Value,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    secrets: Option<&Redactor>,
) -> (Decision, Option<Value>) {
    evaluate(policy, secrets, |settings, eval| {
        apply_json(value, boundary, settings, eval)
    })
}

fn evaluate<T>(
    policy: &ResolvedMiddleware,
    secrets: Option<&Redactor>,
    check: impl for<'e> FnOnce(&'e PiiSettings, &mut Evaluation<'e>) -> Result<Option<T>, BlockReason>,
) -> (Decision, Option<T>) {
    evaluate_with_matcher(policy, secrets.map(SecretMatcher::Redactor), check)
}

fn evaluate_with_matcher<T>(
    policy: &ResolvedMiddleware,
    secrets: Option<SecretMatcher<'_>>,
    check: impl for<'e> FnOnce(&'e PiiSettings, &mut Evaluation<'e>) -> Result<Option<T>, BlockReason>,
) -> (Decision, Option<T>) {
    let Some(settings) = &policy.pii else {
        return (decision(Disposition::Unchanged), None);
    };
    let set = settings.rule_set();
    let Some(rules) = &set.rules else {
        return (
            decision(Disposition::Blocked(BlockReason::InvalidPolicy)),
            None,
        );
    };
    let mut eval = Evaluation::new(rules, secrets);
    let outcome = check(settings, &mut eval);
    let rules = if matches!(outcome, Err(BlockReason::Limit)) {
        Vec::new()
    } else {
        eval.counts
            .into_iter()
            .map(|((id, entity), count)| RuleCount {
                rule_id: id.to_owned(),
                entity,
                count,
            })
            .collect()
    };
    let (disposition, replacement) = match outcome {
        Ok(None) => (Disposition::Unchanged, None),
        Ok(Some(replacement)) => (Disposition::Redacted, Some(replacement)),
        Err(reason) => (Disposition::Blocked(reason), None),
    };
    (Decision { disposition, rules }, replacement)
}

fn decision(disposition: Disposition) -> Decision {
    Decision {
        disposition,
        rules: Vec::new(),
    }
}

fn apply_json<'e>(
    original: &Value,
    boundary: Boundary<'_>,
    settings: &'e PiiSettings,
    eval: &mut Evaluation<'e>,
) -> Result<Option<Value>, BlockReason> {
    check_json_size(original)?;
    let mut candidate = original.clone();
    eval.json(&mut candidate)?;
    eval.fields(original, &mut candidate, &settings.fields)?;
    eval.require_allowed()?;

    if candidate == *original {
        return Ok(None);
    }
    match boundary {
        Boundary::Identity => return Err(BlockReason::Identity),
        Boundary::Structured {
            protected,
            is_valid,
        } => {
            if protected.iter().any(|path| !valid_pointer(path)) {
                return Err(BlockReason::Malformed);
            }
            if protected
                .iter()
                .any(|path| original.pointer(path) != candidate.pointer(path))
            {
                return Err(BlockReason::Identity);
            }
            if !is_valid(&candidate) {
                return Err(BlockReason::Schema);
            }
        },
        Boundary::Content => {},
    }

    check_json_size(&candidate)?;
    let mut rescan = Evaluation::new(eval.rules, eval.secrets);
    let mut checked = candidate.clone();
    rescan.json(&mut checked)?;
    rescan.fields(&candidate, &mut checked, &settings.fields)?;
    if rescan.blocked.is_some() || checked != candidate {
        return Err(BlockReason::Unstable);
    }
    Ok(Some(candidate))
}

fn apply_text(
    original: &str,
    boundary: Boundary<'_>,
    eval: &mut Evaluation<'_>,
) -> Result<Option<String>, BlockReason> {
    if matches!(boundary, Boundary::Structured { .. }) {
        return Err(BlockReason::Malformed);
    }
    if original.len() > MAX_PAYLOAD_BYTES {
        return Err(BlockReason::Limit);
    }
    let candidate = eval.text(original)?;
    eval.require_allowed()?;
    let Some(candidate) = candidate else {
        return Ok(None);
    };
    if matches!(boundary, Boundary::Identity) {
        return Err(BlockReason::Identity);
    }
    if candidate.len() > MAX_PAYLOAD_BYTES {
        return Err(BlockReason::Limit);
    }
    let mut rescan = Evaluation::new(eval.rules, eval.secrets);
    if rescan.text(&candidate)?.is_some() || rescan.blocked.is_some() {
        return Err(BlockReason::Unstable);
    }
    Ok(Some(candidate))
}

fn check_json_size(value: &Value) -> Result<(), BlockReason> {
    fn visit(value: &Value, depth: usize, nodes: &mut usize, bytes: &mut usize) -> bool {
        if depth > MAX_JSON_DEPTH || *nodes == 0 {
            return false;
        }
        *nodes -= 1;
        match value {
            Value::String(text) => spend(bytes, text.len()).is_ok(),
            Value::Array(items) => items
                .iter()
                .all(|item| visit(item, depth + 1, nodes, bytes)),
            Value::Object(entries) => entries.iter().all(|(key, item)| {
                spend(bytes, key.len()).is_ok() && visit(item, depth + 1, nodes, bytes)
            }),
            _ => true,
        }
    }

    let mut nodes = MAX_JSON_NODES;
    let mut bytes = MAX_PAYLOAD_BYTES;
    visit(value, 0, &mut nodes, &mut bytes)
        .then_some(())
        .ok_or(BlockReason::Limit)
}

fn spend(remaining: &mut usize, amount: usize) -> Result<(), BlockReason> {
    *remaining = remaining.checked_sub(amount).ok_or(BlockReason::Limit)?;
    Ok(())
}

enum TextPattern {
    Email,
    Luhn,
    Custom(Regex),
}

struct TextRule {
    id: String,
    action: PrivacyAction,
    pattern: TextPattern,
}

struct Span {
    start: usize,
    end: usize,
    entity: EntityType,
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
enum SecretMatcher<'a> {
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

struct Evaluation<'a> {
    rules: &'a [TextRule],
    secrets: Option<SecretMatcher<'a>>,
    counts: BTreeMap<(&'a str, EntityType), usize>,
    blocked: Option<BlockReason>,
    matches_left: usize,
    search_bytes_left: usize,
}

impl<'a> Evaluation<'a> {
    fn new(rules: &'a [TextRule], secrets: Option<SecretMatcher<'a>>) -> Self {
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

    fn require_allowed(&self) -> Result<(), BlockReason> {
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

    fn fields(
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

    fn json(&mut self, value: &mut Value) -> Result<(), BlockReason> {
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

    fn text(&mut self, text: &str) -> Result<Option<String>, BlockReason> {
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

    fn read_spans(&mut self, text: &str) -> Result<Vec<Span>, BlockReason> {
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

fn merge_spans(mut spans: Vec<Span>) -> Vec<Span> {
    // Earliest start, then longest span, then entity order determines the
    // placeholder. The full union is masked, even for a shorter losing span.
    spans.sort_unstable_by_key(|span| (span.start, Reverse(span.end), span.entity));
    let mut merged: Vec<Span> = Vec::new();
    for span in spans {
        if let Some(last) = merged.last_mut()
            && span.start < last.end
        {
            last.end = last.end.max(span.end);
        } else {
            merged.push(span);
        }
    }
    merged
}

fn replace_spans(text: &str, spans: &[Span]) -> String {
    let mut output = String::with_capacity(text.len());
    let mut copied = 0;
    for span in spans {
        output.push_str(&text[copied..span.start]);
        output.push_str(span.entity.marker());
        copied = span.end;
    }
    output.push_str(&text[copied..]);
    output
}

fn bounded_token(text: &str, start: usize, end: usize) -> bool {
    let adjoining = |c: char| c.is_alphanumeric() || matches!(c, '_' | '@');
    !text[..start].chars().next_back().is_some_and(adjoining)
        && !text[end..].chars().next().is_some_and(adjoining)
}

fn valid_email(candidate: &str) -> bool {
    let Some((local, domain)) = candidate.split_once('@') else {
        return false;
    };
    let Some((_, tld)) = domain.rsplit_once('.') else {
        return false;
    };
    candidate.len() <= 254
        && local.len() <= 64
        && local.split('.').all(|part| !part.is_empty())
        && tld.len() >= 2
        && tld.bytes().all(|byte| byte.is_ascii_alphabetic())
        && domain.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label.as_bytes()[0].is_ascii_alphanumeric()
                && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}

fn valid_luhn(candidate: &str) -> bool {
    let mut digits = candidate.bytes().filter(u8::is_ascii_digit).rev();
    let Some(check) = digits.next() else {
        return false;
    };
    let mut count = 1;
    let mut varied = false;
    let mut sum = check - b'0';
    for digit in digits {
        if count == MAX_LUHN_DIGITS {
            return false;
        }
        varied |= check != digit;
        let mut value = digit - b'0';
        if count % 2 == 1 {
            value *= 2;
            value -= if value > 9 { 9 } else { 0 };
        }
        sum += value;
        count += 1;
    }
    count >= MIN_LUHN_DIGITS && varied && sum.is_multiple_of(10)
}

fn valid_luhn_span(text: &str, span: Range<usize>) -> bool {
    bounded_token(text, span.start, span.end) && valid_luhn(&text[span])
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rstest::rstest;
    use serde_json::{Value, json};

    use super::*;
    use crate::events::Redactor;
    use crate::middleware::ResolvedMiddleware;

    const EMAIL: &str = "synthetic@example.test";
    const EMAIL_MARKER: &str = "[REDACTED:EMAIL]";
    const FIELD_MARKER: &str = "[REDACTED:FIELD]";
    const LUHN_MARKER: &str = "[REDACTED:LUHN]";
    const REGEX_MARKER: &str = "[REDACTED:REGEX]";

    fn policy(recognizers: Vec<Recognizer>, fields: Vec<FieldRule>) -> ResolvedMiddleware {
        ResolvedMiddleware {
            pii: Some(PiiSettings {
                fields,
                recognizers,
                ..PiiSettings::default()
            }),
            ..ResolvedMiddleware::default()
        }
    }

    fn email(action: PrivacyAction) -> Recognizer {
        Recognizer::Email {
            id: "email".to_owned(),
            action,
        }
    }

    fn regex(id: &str, pattern: &str, action: PrivacyAction) -> Recognizer {
        Recognizer::Regex {
            id: id.to_owned(),
            action,
            pattern: pattern.to_owned(),
        }
    }

    fn field(id: &str, pointer: &str) -> FieldRule {
        FieldRule {
            id: id.to_owned(),
            pointer: pointer.to_owned(),
            action: PrivacyAction::Redact,
        }
    }

    fn report(id: &str, entity: EntityType, count: usize) -> RuleCount {
        RuleCount {
            rule_id: id.to_owned(),
            entity,
            count,
        }
    }

    fn redact_text(input: &mut String, policy: &ResolvedMiddleware) -> Decision {
        apply(Payload::Text(input), Boundary::Content, policy, None)
    }

    #[rstest]
    #[case::email(EMAIL, EMAIL_MARKER, "email", EntityType::Email)]
    #[case::luhn("4111-1111-1111-1111", LUHN_MARKER, "luhn", EntityType::Luhn)]
    #[case::luhn_at_digit_cap("9111111111111111115", LUHN_MARKER, "luhn", EntityType::Luhn)]
    #[case::unicode_regex("élan42", REGEX_MARKER, "fixture", EntityType::Regex)]
    fn recognizers_replace_only_complete_spans(
        #[case] fixture: &str,
        #[case] marker: &str,
        #[case] rule_id: &str,
        #[case] entity: EntityType,
    ) {
        let policy = policy(
            vec![
                regex("fixture", r"élan[0-9]+", PrivacyAction::Redact),
                Recognizer::Luhn {
                    id: "luhn".to_owned(),
                    action: PrivacyAction::Redact,
                },
                email(PrivacyAction::Redact),
            ],
            vec![],
        );
        let mut text = format!("🧪 ({fixture}), ({fixture}) ✓");
        let decision = redact_text(&mut text, &policy);
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(decision.rules, vec![report(rule_id, entity, 2)]);
        let expected = format!("🧪 ({marker}), ({marker}) ✓");
        assert_eq!(text, expected);
        let second = redact_text(&mut text, &policy);
        assert_eq!(second.disposition, Disposition::Unchanged);
        assert!(second.rules.is_empty());
        assert_eq!(text, expected);
    }

    #[rstest]
    #[case::invalid_local("double..dot@example.test")]
    #[case::missing_tld("synthetic@example")]
    #[case::invalid_label("synthetic@-example.test")]
    #[case::underscore_domain("synthetic@example_test.invalid")]
    #[case::unicode_local("ésynthetic@example.test")]
    #[case::wrong_spaced_checksum("4111 1111 1111 1112")]
    #[case::wrong_hyphenated_checksum("4111-1111-1111-1112")]
    #[case::valid_checksum_overlength("91111111111111111114")]
    #[case::overlength_with_valid_suffix("09111111111111111115")]
    #[case::overlength_hyphenated("1234-4111111111111111")]
    #[case::embedded_checksum("sku4111111111111111")]
    #[case::regex_near_miss("élanx")]
    #[case::zero_width_only("word")]
    fn recognizer_near_misses_are_unchanged(#[case] fixture: &str) {
        let policy = policy(
            vec![
                regex("fixture", r"élan[0-9]+", PrivacyAction::Redact),
                regex("word_boundary", r"\b", PrivacyAction::Block),
                Recognizer::Luhn {
                    id: "luhn".to_owned(),
                    action: PrivacyAction::Redact,
                },
                email(PrivacyAction::Redact),
            ],
            vec![],
        );
        let mut text = fixture.to_owned();
        let decision = redact_text(&mut text, &policy);
        assert_eq!(decision.disposition, Disposition::Unchanged);
        assert!(decision.rules.is_empty());
        assert_eq!(text, fixture);
    }

    #[rstest]
    #[case::leading_field("202406 4111111111111111", "202406 [REDACTED:LUHN]", 1)]
    #[case::trailing_field("4111111111111111 202406", "[REDACTED:LUHN] 202406", 1)]
    #[case::joined_checksum("00 4111111111111111", "[REDACTED:LUHN]", 1)]
    #[case::delimited_fields("00, 4111111111111111", "00, [REDACTED:LUHN]", 1)]
    #[case::two_tokens(
        "4111111111111111 4111111111111111",
        "[REDACTED:LUHN] [REDACTED:LUHN]",
        2
    )]
    #[case::grouped_and_contiguous(
        "4111 1111 1111 1111 4111111111111111",
        "[REDACTED:LUHN] [REDACTED:LUHN]",
        2
    )]
    fn luhn_selects_complete_matches(
        #[case] fixture: &str,
        #[case] expected: &str,
        #[case] count: usize,
    ) {
        let policy = policy(
            vec![Recognizer::Luhn {
                id: "luhn".to_owned(),
                action: PrivacyAction::Redact,
            }],
            vec![],
        );
        let mut text = fixture.to_owned();
        let decision = redact_text(&mut text, &policy);
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(
            decision.rules,
            vec![report("luhn", EntityType::Luhn, count)]
        );
        assert_eq!(text, expected);
        let repeat = redact_text(&mut text, &policy);
        assert_eq!(repeat.disposition, Disposition::Unchanged);
        assert!(repeat.rules.is_empty());
        assert_eq!(text, expected);
    }

    #[test]
    fn structured_rules_use_rfc6901_and_count_original_overlaps() {
        let policy = policy(
            vec![email(PrivacyAction::Redact)],
            vec![
                field("leaf", "/a~1b/~0x/1"),
                field("missing", "/a~1b/~0x/01"),
            ],
        );
        let mut value = json!({"a/b": {"~x": ["control", EMAIL]}, "": "empty key"});
        let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(
            decision.rules,
            vec![
                report("email", EntityType::Email, 1),
                report("leaf", EntityType::Field, 1)
            ]
        );
        let expected = json!({"a/b": {"~x": ["control", FIELD_MARKER]}, "": "empty key"});
        assert_eq!(value, expected);
        let second = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
        assert_eq!(second.disposition, Disposition::Unchanged);
        assert!(second.rules.is_empty());
        assert_eq!(value, expected);
    }

    #[test]
    fn empty_pointer_targets_the_root_and_preserves_required_types() {
        let policy = policy(vec![], vec![field("root", "")]);
        let mut value = json!("root fixture");
        let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(value, json!(FIELD_MARKER));

        for mut value in [json!(4), json!({"message": "fixture"}), json!(null)] {
            let original = value.clone();
            let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
            assert_eq!(
                decision.disposition,
                Disposition::Blocked(BlockReason::RequiredType)
            );
            assert_eq!(decision.rules, vec![report("root", EntityType::Field, 1)]);
            assert_eq!(value, original);
        }
    }

    #[test]
    fn overlapping_matches_remove_the_union_and_block_takes_precedence() {
        let a = regex("a", "éabc", PrivacyAction::Redact);
        let b = regex("b", "bc雪", PrivacyAction::Redact);
        let blocker = regex("z", "abc", PrivacyAction::Block);
        let original = "🧪 éabc雪 ✓";
        for order in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()]] {
            let mut text = original.to_owned();
            let decision = redact_text(&mut text, &policy(order, vec![]));
            assert_eq!(decision.disposition, Disposition::Redacted);
            assert_eq!(
                decision.rules,
                vec![
                    report("a", EntityType::Regex, 1),
                    report("b", EntityType::Regex, 1)
                ]
            );
            assert_eq!(text, format!("🧪 {REGEX_MARKER} ✓"));
        }
        for order in [
            vec![a.clone(), blocker.clone(), b.clone()],
            vec![blocker, b, a],
        ] {
            let mut text = original.to_owned();
            let decision = redact_text(&mut text, &policy(order, vec![]));
            assert_eq!(
                decision.disposition,
                Disposition::Blocked(BlockReason::Rule)
            );
            assert_eq!(
                decision.rules,
                vec![
                    report("a", EntityType::Regex, 1),
                    report("b", EntityType::Regex, 1),
                    report("z", EntityType::Regex, 1)
                ]
            );
            assert_eq!(text, original);
        }
    }

    #[rstest]
    #[case::configured_block(json!("protected value"), PrivacyAction::Block, BlockReason::Rule, "rule")]
    #[case::required_type(json!(42), PrivacyAction::Redact, BlockReason::RequiredType, "required_type")]
    fn blocked_json_leaves_independent_edits_unapplied(
        #[case] protected: Value,
        #[case] action: PrivacyAction,
        #[case] reason: BlockReason,
        #[case] wire_reason: &str,
    ) {
        const SECRET: &str = "fixture-secret-token";
        let policy = policy(
            vec![email(PrivacyAction::Redact)],
            vec![FieldRule {
                action,
                ..field("protected", "/protected")
            }],
        );
        let redactor = Redactor::new(&BTreeMap::from([("fixture".to_owned(), SECRET.to_owned())]));
        let original = json!({"a_contact": EMAIL, "b_secret": SECRET, "protected": protected});
        let mut value = original.clone();
        let decision = apply(
            Payload::Json(&mut value),
            Boundary::Content,
            &policy,
            Some(&redactor),
        );
        assert_eq!(value, original);
        assert_eq!(decision.disposition, Disposition::Blocked(reason));
        assert_eq!(
            serde_json::to_value(&decision).unwrap(),
            json!({
                "disposition": {"blocked": wire_reason},
                "rules": [
                    {"rule_id": "email", "entity": "email", "count": 1},
                    {"rule_id": "protected", "entity": "field", "count": 1},
                ]
            })
        );
        let debug = format!("{decision:?}");
        assert!(!debug.contains(EMAIL));
        assert!(!debug.contains(SECRET));
    }

    #[test]
    fn protected_targets_and_invalid_schema_changes_are_blocked() {
        let policy = policy(vec![email(PrivacyAction::Redact)], vec![]);
        let mut target = format!("https://example.test/request?email={EMAIL}");
        let original = target.clone();
        let decision = apply(
            Payload::Text(&mut target),
            Boundary::Identity,
            &policy,
            None,
        );
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Identity)
        );
        assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
        assert_eq!(target, original);

        let mut args = json!({"tool": {"id": EMAIL}, "body": EMAIL, "control": "safe"});
        let original = args.clone();
        let schema =
            jsonschema::validator_for(&json!({"properties": {"body": {"const": EMAIL}}})).unwrap();
        let accepts = |_: &Value| true;
        let validates = |value: &Value| schema.is_valid(value);
        let boundaries = [
            (
                Boundary::Structured {
                    protected: &["/tool"],
                    is_valid: &accepts,
                },
                BlockReason::Identity,
            ),
            (
                Boundary::Structured {
                    protected: &[],
                    is_valid: &validates,
                },
                BlockReason::Schema,
            ),
        ];
        for (boundary, expected) in boundaries {
            let decision = apply(Payload::Json(&mut args), boundary, &policy, None);
            assert_eq!(decision.disposition, Disposition::Blocked(expected));
            assert_eq!(decision.rules, vec![report("email", EntityType::Email, 2)]);
            assert_eq!(args, original);
        }
        let decision = apply(
            Payload::Json(&mut args),
            Boundary::Structured {
                protected: &["/control"],
                is_valid: &|_: &Value| true,
            },
            &policy,
            None,
        );
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(
            args,
            json!({"tool": {"id": EMAIL_MARKER}, "body": EMAIL_MARKER, "control": "safe"})
        );
    }

    #[test]
    fn object_keys_cannot_be_rewritten() {
        let policy = policy(vec![email(PrivacyAction::Redact)], vec![]);
        let mut keyed = json!({(EMAIL): "control"});
        let original = keyed.clone();
        let decision = apply(Payload::Json(&mut keyed), Boundary::Content, &policy, None);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Identity)
        );
        assert_eq!(keyed, original);
    }

    #[test]
    fn explicit_blocks_include_literal_marker_labels() {
        let policy = policy(
            vec![
                regex("label", "EMAIL", PrivacyAction::Block),
                email(PrivacyAction::Redact),
            ],
            vec![],
        );
        let mut text = EMAIL_MARKER.to_owned();
        let decision = apply(Payload::Text(&mut text), Boundary::Identity, &policy, None);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Rule)
        );
        assert_eq!(decision.rules, vec![report("label", EntityType::Regex, 1)]);
        assert_eq!(text, EMAIL_MARKER);

        let original = json!({(EMAIL_MARKER): [EMAIL_MARKER, EMAIL]});
        let mut value = original.clone();
        let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Rule)
        );
        assert_eq!(
            decision.rules,
            vec![
                report("email", EntityType::Email, 1),
                report("label", EntityType::Regex, 2),
            ]
        );
        assert_eq!(value, original);
    }

    #[test]
    fn candidate_marker_labels_must_pass_block_rules() {
        let policy = policy(
            vec![
                regex("label", "EMAIL", PrivacyAction::Block),
                email(PrivacyAction::Redact),
            ],
            vec![],
        );
        let mut text = EMAIL.to_owned();
        let decision = redact_text(&mut text, &policy);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Unstable)
        );
        assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
        assert_eq!(text, EMAIL);

        let original = json!({"contact": EMAIL});
        let mut value = original.clone();
        let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Unstable)
        );
        assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
        assert_eq!(value, original);
    }

    #[test]
    fn compatible_redact_rules_leave_generated_markers_stable() {
        let policy = policy(
            vec![regex("label", "fixture|REGEX", PrivacyAction::Redact)],
            vec![],
        );
        let mut text = "fixture".to_owned();
        let first = redact_text(&mut text, &policy);
        assert_eq!(first.disposition, Disposition::Redacted);
        assert_eq!(first.rules, vec![report("label", EntityType::Regex, 1)]);
        assert_eq!(text, REGEX_MARKER);
        let repeat = redact_text(&mut text, &policy);
        assert_eq!(repeat.disposition, Disposition::Unchanged);
        assert!(repeat.rules.is_empty());
        assert_eq!(text, REGEX_MARKER);
    }

    #[test]
    fn malformed_sources_are_refused_under_active_policy() {
        let active = policy(vec![email(PrivacyAction::Redact)], vec![]);
        let disabled = ResolvedMiddleware::default();
        for fragment in ["synthetic@exam", "ple.test"] {
            let mut text = fragment.to_owned();
            assert_eq!(
                redact_text(&mut text, &active).disposition,
                Disposition::Unchanged
            );
        }
        let decision = apply(Payload::Malformed, Boundary::Content, &active, None);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Malformed)
        );
        assert!(decision.rules.is_empty());
        let mut text = EMAIL.to_owned();
        assert_eq!(
            redact_text(&mut text, &disabled).disposition,
            Disposition::Unchanged
        );
        assert_eq!(text, EMAIL);
    }

    #[test]
    fn secret_composition_checks_the_original_before_mutating_either_match() {
        let active = policy(vec![email(PrivacyAction::Redact)], vec![]);
        let secrets = Redactor::new(&BTreeMap::from([(
            "secret".to_owned(),
            "example.test extra".to_owned(),
        )]));
        let mut value = json!({"note": format!("before {EMAIL} extra after"), "safe": "control"});
        let decision = apply(
            Payload::Json(&mut value),
            Boundary::Content,
            &active,
            Some(&secrets),
        );
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
        let expected = json!({"note": EMAIL_MARKER, "safe": "control"});
        assert_eq!(value, expected);
        let second = apply(
            Payload::Json(&mut value),
            Boundary::Content,
            &active,
            Some(&secrets),
        );
        assert_eq!(second.disposition, Disposition::Unchanged);
        assert!(second.rules.is_empty());
        assert_eq!(value, expected);

        let secrets = Redactor::new(&BTreeMap::from([(
            "secret".to_owned(),
            "fixture-secret-token".to_owned(),
        )]));
        let mut value = json!([EMAIL, "before fixture-secret-token after"]);
        assert_eq!(
            apply(
                Payload::Json(&mut value),
                Boundary::Content,
                &active,
                Some(&secrets)
            )
            .disposition,
            Disposition::Redacted
        );
        assert_eq!(value, json!([EMAIL_MARKER, "before *** after"]));
        assert_eq!(
            serde_json::to_value(&decision).unwrap(),
            json!({
                "disposition": "redacted",
                "rules": [{"rule_id": "email", "entity": "email", "count": 1}]
            })
        );
        let formatted = format!("{decision:?}");
        assert!(!formatted.contains(EMAIL));
        assert!(!formatted.contains("example.test extra"));
    }

    #[test]
    fn unsafe_rescan_and_evaluation_limits_block_without_mutation() {
        let unstable = policy(
            vec![regex(
                "token",
                r"^token|\[REDACTED:REGEX\]token",
                PrivacyAction::Redact,
            )],
            vec![],
        );
        let mut text = "tokentoken".to_owned();
        assert_eq!(
            redact_text(&mut text, &unstable).disposition,
            Disposition::Blocked(BlockReason::Unstable)
        );
        assert_eq!(text, "tokentoken");

        let broad = policy(vec![regex("many", "x", PrivacyAction::Redact)], vec![]);
        let mut at_limit = "x".repeat(MAX_MATCHES);
        let decision = redact_text(&mut at_limit, &broad);
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(
            decision.rules,
            vec![report("many", EntityType::Regex, MAX_MATCHES)]
        );
        assert_eq!(at_limit, REGEX_MARKER.repeat(MAX_MATCHES));

        let original = "x".repeat(MAX_MATCHES + 1);
        let mut text = original.clone();
        let decision = redact_text(&mut text, &broad);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Limit)
        );
        assert!(decision.rules.is_empty());
        assert_eq!(text, original);

        let invalid = policy(vec![regex("fixture", "[", PrivacyAction::Redact)], vec![]);
        let mut text = EMAIL.to_owned();
        assert_eq!(
            redact_text(&mut text, &invalid).disposition,
            Disposition::Blocked(BlockReason::InvalidPolicy)
        );
        assert_eq!(text, EMAIL);
    }
}
