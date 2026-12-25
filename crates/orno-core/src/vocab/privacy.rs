//! Shared privacy decision types carried by error variants and policy results.

use serde::Serialize;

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
