//! Shared privacy decision and boundary types carried across layers.

use serde::Serialize;
use serde_json::Value;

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
    pub(crate) fn marker(self) -> &'static str {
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

impl Decision {
    /// Return `Err(self)` when blocked, otherwise `Ok(self)`.
    pub(crate) fn into_result(self) -> Result<Self, Self> {
        if matches!(self.disposition, Disposition::Blocked(_)) {
            Err(self)
        } else {
            Ok(self)
        }
    }
}
