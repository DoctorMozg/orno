//! Local privacy settings and bounded rule validation.

use std::collections::BTreeSet;
use std::fmt;

use regex::{Regex, RegexBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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
}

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
        if self.fields.len() > MAX_RULES_PER_KIND || self.recognizers.len() > MAX_RULES_PER_KIND {
            errors.push(format!(
                "{path} allows at most {MAX_RULES_PER_KIND} rules of each kind"
            ));
            return;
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
        for (index, recognizer) in self.recognizers.iter().enumerate() {
            let site = format!("{path}.recognizers[{index}]");
            validate_id(recognizer.id(), &site, &mut ids, errors);
            if let Recognizer::Regex { pattern, .. } = recognizer
                && let Err(reason) = compile_regex(pattern)
            {
                errors.push(format!("{site}.pattern {reason}"));
            }
        }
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
pub fn compile_regex(pattern: &str) -> Result<Regex, &'static str> {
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
