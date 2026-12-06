//! Context window, completion reserve and tool selection settings.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A per-request context window and the capacity reserved for completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ContextBudgetSettings {
    #[schemars(range(min = 2))]
    pub window_tokens: u32,
    #[schemars(range(min = 1))]
    pub completion_reserve: u32,
    /// Declaration-form names intersected with the authorized tool catalog.
    /// Omission keeps every authorized tool. An empty list selects none.
    #[serde(
        default,
        deserialize_with = "super::deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Vec<String>")]
    pub tools: Option<Vec<String>>,
}

impl ContextBudgetSettings {
    pub(super) fn validate<'a>(
        &self,
        path: &str,
        declared: &(impl Iterator<Item = &'a str> + Clone),
        errors: &mut Vec<String>,
    ) {
        if self.window_tokens < 2 {
            errors.push(format!("{path}.window_tokens must be at least 2"));
        }
        if self.completion_reserve == 0 || self.completion_reserve >= self.window_tokens {
            errors.push(format!(
                "{path}.completion_reserve must be positive and smaller than window_tokens"
            ));
        }
        if let Some(tools) = &self.tools {
            for (index, tool) in tools.iter().enumerate() {
                if !declared.clone().any(|name| selects_tool(name, tool)) {
                    errors.push(format!(
                        "{path}.tools[{index}] is outside the declared tool allowlist"
                    ));
                }
            }
        }
    }
}

/// Match an exact declaration or a concrete MCP tool selected by a server wildcard.
#[must_use]
pub fn selects_tool(selection: &str, tool: &str) -> bool {
    selection == tool
        || (selection.starts_with("mcp.")
            && selection.strip_suffix('*').is_some_and(|prefix| {
                prefix.ends_with('.')
                    && tool.strip_prefix(prefix).is_some_and(|name| {
                        !name.contains('*') && name.split('.').all(|part| !part.is_empty())
                    })
            }))
}
