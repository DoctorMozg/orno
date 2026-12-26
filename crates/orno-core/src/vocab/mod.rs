//! Shared plain data types used across layers so lower modules do not import higher ones.
//!
//! External callers continue to reach every type here through its existing public module path.

mod failure;
mod llm;
mod privacy;
mod root;
mod tool;

use serde::{Deserialize, Deserializer};

pub(crate) use failure::NOT_LISTED_REASON;
pub use failure::{BudgetKind, ContextBudgetError, ToolDenialCode};
pub use llm::{
    CacheTtl, Effort, EffortResolution, EndpointOverride, PromptCacheSettings, ReportedUsage,
    RetryPolicy, Usage,
};
pub use privacy::{BlockReason, Boundary, Decision, Disposition, EntityType, Payload, RuleCount};
pub use root::{Root, RootMode};
pub(crate) use tool::builtin_descriptor;
pub use tool::{
    BUILTIN_TOOLS, JAILED_BUILTINS, ToolDescriptor, ToolEffect, ToolEffects, builtin_effect,
};

/// Optional fields accept omission but reject an explicit null.
pub(crate) fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests;
