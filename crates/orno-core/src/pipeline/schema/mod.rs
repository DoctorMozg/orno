//! The configuration types a JS pipeline's `plan()` result is made of: agents,
//! their policies and MCP servers. Every variant is explicit; no untagged
//! enums over bool-ish strings (the Norway problem).

mod agent;
mod mcp;
mod policy;
mod price;

pub(crate) use jsonschema::{Draft as SchemaDraft, Registry as SchemaRegistry, Uri as SchemaUri};

pub use crate::vocab::{RetryPolicy, Root, RootMode};
pub use agent::AgentConfig;
pub use mcp::{
    JwtAlgorithm, McpAuthConfig, McpDefaults, McpHttpConfig, McpServerConfig, McpStdioConfig,
};
pub use policy::{
    AgentPolicy, BashEnv, DEFAULT_OUTPUT_CORRECTIONS, DeclaredEffect, DenialRecovery,
    MAX_RECOVERY_RETRIES, OnHistoryOverflow, OnIterationLimit, SearchPolicy,
};
pub use price::Price;

/// Resolve the resource part of a schema URI reference without retrieving it.
/// The fallback base is the same one used by the runtime schema validator.
#[must_use]
pub(crate) fn resolve_schema_resource(base: Option<&str>, reference: &str) -> Option<String> {
    let resolved = match base {
        Some(base) => {
            jsonschema::uri::resolve_against(&jsonschema::Uri::parse(base).ok()?, reference)
        },
        None => jsonschema::uri::from_str(reference),
    }
    .ok()?;
    Some(resolved.borrow().strip_fragment().as_str().to_owned())
}

/// Prepare a document for reference resolution using the validator's default
/// draft and base URI. The registry's default retriever never fetches external resources.
#[must_use]
pub(crate) fn schema_reference_registry(
    schema: &serde_json::Value,
) -> Option<(
    jsonschema::Registry<'_>,
    jsonschema::Uri<String>,
    SchemaDraft,
)> {
    let draft = SchemaDraft::default().detect(schema);
    let resource = draft.create_resource_ref(schema);
    let base = jsonschema::uri::from_str(resource.id().unwrap_or("")).ok()?;
    let registry = jsonschema::Registry::new()
        .draft(draft)
        .skip_ignored_conditionals()
        .add(base.as_str(), resource)
        .ok()?
        .prepare()
        .ok()?;
    Some((registry, base, draft))
}

#[cfg(test)]
mod credential_debug_tests;

#[cfg(test)]
mod unknown_field_tests;

#[cfg(test)]
mod price_tests;
