//! Declarative PII policy settings, validation, and compiled rule caching.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, OnceLock};

use regex::{Regex, RegexBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::engine::{TextPattern, TextRule};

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
pub(super) struct RuleSet {
    fields: Vec<FieldRule>,
    recognizers: Vec<Recognizer>,
    /// `None` when the rules do not validate.
    pub(super) rules: Option<Arc<[TextRule]>>,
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
    pub(crate) fn validate(&self, path: &str, errors: &mut Vec<String>) {
        self.compile_recognizers(path, errors);
    }

    /// Compiles the rules now, so the first payload does not pay for it.
    pub(crate) fn precompile(&self) {
        drop(self.rule_set());
    }

    /// The compiled rules, from the cache while it still matches the rules.
    pub(super) fn rule_set(&self) -> Arc<RuleSet> {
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
                    crate::util::test_counters::record(|c| c.regex_compiles += 1);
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

pub(super) fn valid_pointer(pointer: &str) -> bool {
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
