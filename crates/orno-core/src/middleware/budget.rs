//! Context window, completion reserve and tool selection settings.

use std::collections::BTreeSet;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::pipeline::checks::mcp_tool_parts;

/// A per-request context window and the capacity reserved for completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ContextBudgetSettings {
    #[schemars(range(min = 2, max = "u32::MAX"))]
    pub window_tokens: u32,
    #[schemars(range(min = 1, max = "u32::MAX"))]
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
    /// The intersection visible before MCP discovery. Retain the narrower
    /// declaration when one side is a wildcard.
    pub(super) fn selected_declarations<'a>(&'a self, allowed: &'a [String]) -> Vec<&'a str> {
        let names = self.tools.as_ref().map_or_else(
            || allowed.iter().map(String::as_str).collect(),
            |tools| {
                tools
                    .iter()
                    .flat_map(|selection| {
                        allowed.iter().filter_map(move |name| {
                            if selects_tool(name, selection) {
                                Some(selection.as_str())
                            } else if selects_tool(selection, name) {
                                Some(name.as_str())
                            } else {
                                None
                            }
                        })
                    })
                    .collect::<Vec<_>>()
            },
        );
        let mut seen = BTreeSet::new();
        names
            .into_iter()
            .filter(|name| seen.insert(*name))
            .collect()
    }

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
    if !selection.starts_with("mcp.") {
        return selection == tool;
    }
    matches!(
        (mcp_tool_parts(selection), mcp_tool_parts(tool)),
        (Some((server, selected)), Some((tool_server, name)))
            if server == tool_server && (selected == name || selected == "*")
    )
}
