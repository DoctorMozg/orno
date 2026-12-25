//! Fit provider requests within a context window and completion reserve.

mod fit;

use std::collections::BTreeSet;
use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[cfg(test)]
use crate::error::AgentError;
use crate::llm::output_schema::RESPOND_TOOL;
pub use crate::llm::size::wire_input_bytes;
use crate::llm::wire::wire_name;
use crate::llm::{LlmRequest, OrnoChatTool};
use crate::util::mcp_tool_parts;
pub use crate::vocab::ContextBudgetError;

#[cfg(test)]
pub(crate) use fit::fit;
pub(crate) use fit::{ContextFit, check_capacity, estimate_input_tokens, evictable_history_units};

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
pub(crate) fn selects_tool(selection: &str, tool: &str) -> bool {
    if !selection.starts_with("mcp.") {
        return selection == tool;
    }
    matches!(
        (mcp_tool_parts(selection), mcp_tool_parts(tool)),
        (Some((server, selected)), Some((tool_server, name)))
            if server == tool_server && (selected == name || selected == "*")
    )
}

/// Project provider-visible schemas in request order. `allowed` contains
/// concrete authorized declaration names after MCP expansion. Keep it and the
/// original dispatch mappings for authorization and validation during dispatch.
/// Set `require_respond` on requests that use the synthetic output contract.
pub(crate) fn select_tools(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    allowed: &[String],
    require_respond: bool,
) -> Result<Arc<Vec<OrnoChatTool>>, ContextBudgetError> {
    if require_respond && !request.tools.iter().any(|tool| tool.name == RESPOND_TOOL) {
        return Err(ContextBudgetError::MissingRespondSchema);
    }
    if request.tools.is_empty() {
        return Ok(Arc::clone(&request.tools));
    }
    let selected: BTreeSet<_> = allowed
        .iter()
        .filter(|name| {
            settings.tools.as_ref().is_none_or(|selectors| {
                selectors
                    .iter()
                    .any(|selector| selects_tool(selector, name))
            })
        })
        .map(|name| wire_name(name))
        .collect();
    let keep = |tool: &OrnoChatTool| {
        (require_respond && tool.name == RESPOND_TOOL) || selected.contains(&tool.name)
    };
    if request.tools.iter().all(keep) {
        Ok(Arc::clone(&request.tools))
    } else {
        Ok(Arc::new(
            request
                .tools
                .iter()
                .filter(|tool| keep(tool))
                .cloned()
                .collect(),
        ))
    }
}

#[cfg(test)]
mod tests;
