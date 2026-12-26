//! Bounded local privacy evaluation and policy validation.

mod api;
mod engine;
pub(crate) mod git_sink;
pub(crate) mod mcp_json;
pub(crate) mod redactor_glue;
mod settings;
mod validators;

/// Version of privacy evaluation for configured replay identity.
pub const ALGORITHM_VERSION: u32 = 1;

/// Largest text or JSON payload a privacy check accepts; larger ones are blocked as `Limit`.
pub(crate) const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;

pub use crate::vocab::{
    BlockReason, Boundary, Decision, Disposition, EntityType, Payload, RuleCount,
};
pub(crate) use api::{
    ReadSpan, apply_pii, check_identity, check_read_replacement, evaluate_json, evaluate_read_text,
    evaluate_text, evaluate_text_with_snapshot,
};
#[cfg(test)]
use engine::MAX_MATCHES;
pub use settings::{CompiledRules, FieldRule, PiiSettings, PrivacyAction, Recognizer};

#[cfg(test)]
mod mcp_json_tests;
#[cfg(test)]
mod tests;
