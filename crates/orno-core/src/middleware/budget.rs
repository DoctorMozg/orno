//! Fit provider requests within a context window and completion reserve.

use std::collections::BTreeSet;
use std::io::{self, Write};
use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::agent::loop_agent::wire_name;
use crate::agent::output_schema::RESPOND_TOOL;
use crate::llm::{LlmRequest, OrnoChatMessage, OrnoChatTool};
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

/// A request that cannot be sent within the configured context budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ContextBudgetError {
    #[error(
        "completion reserve {completion_reserve} must be positive and below context window {window_tokens}"
    )]
    InvalidCompletionReserve {
        window_tokens: u32,
        completion_reserve: u32,
    },
    #[error("the request has no completion capacity")]
    NoCompletionCapacity,
    #[error("the required Respond schema is missing from the request")]
    MissingRespondSchema,
    #[error(
        "protected input is estimated at {estimated_input_tokens} tokens, above the {available_input_tokens}-token input budget"
    )]
    ProtectedInputOverflow {
        estimated_input_tokens: u32,
        available_input_tokens: u32,
    },
}

/// Project provider-visible schemas in request order. `allowed` contains
/// concrete authorized declaration names after MCP expansion. Keep it and the
/// original dispatch mappings for authorization and validation during dispatch.
/// Set `require_respond` on requests that use the synthetic output contract.
pub fn select_tools(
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

/// Fit a request copy while protecting its system prompt, task, selected
/// schemas and newest history unit. Successful requests carry a positive
/// completion cap and fit within the window according to [`estimate_input_tokens`].
pub fn fit(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    allowed: &[String],
    require_respond: bool,
) -> Result<LlmRequest, ContextBudgetError> {
    let ContextBudgetSettings {
        window_tokens,
        completion_reserve,
        ..
    } = *settings;
    if completion_reserve == 0 || completion_reserve >= window_tokens {
        return Err(ContextBudgetError::InvalidCompletionReserve {
            window_tokens,
            completion_reserve,
        });
    }
    if request.max_tokens == Some(0) {
        return Err(ContextBudgetError::NoCompletionCapacity);
    }

    let mut fitted = request.clone();
    fitted.tools = select_tools(request, settings, allowed, require_respond)?;
    let available_input_tokens = window_tokens - completion_reserve;
    let mut remaining_bytes = input_bytes(&fitted);
    let mut evicted = 0;
    let mut units = evictable_history_units(&request.messages);
    while tokens(remaining_bytes) > available_input_tokens
        && let Some(unit) = units.next()
    {
        // Each removed JSON array entry has a following comma, since the
        // iterator always leaves the newest unit in the array.
        remaining_bytes -= unit
            .iter()
            .map(|message| json_bytes(message) + 1)
            .sum::<usize>();
        evicted += unit.len();
    }
    let estimated_input_tokens = tokens(remaining_bytes);
    if estimated_input_tokens > available_input_tokens {
        return Err(ContextBudgetError::ProtectedInputOverflow {
            estimated_input_tokens,
            available_input_tokens,
        });
    }
    if evicted > 0 {
        fitted.messages = Arc::new(request.messages[evicted..].to_vec());
    }
    fitted.max_tokens = Some(
        completion_reserve
            .min(window_tokens - estimated_input_tokens)
            .min(request.max_tokens.unwrap_or(u32::MAX)),
    );
    tracing::debug!(
        estimated_input_tokens,
        evicted_messages = evicted,
        omitted_tool_schemas = request.tools.len() - fitted.tools.len(),
        "fitted provider request to context budget"
    );
    Ok(fitted)
}

/// Estimate input size for the request as supplied, including after a final
/// privacy pass. The estimate rounds up four UTF-8 bytes per token over the
/// serialized Orno model input, including JSON framing and each schema once.
/// Provider tokenization and adapter envelopes can differ from this estimate.
#[must_use]
pub fn estimate_input_tokens(request: &LlmRequest) -> u32 {
    tokens(input_bytes(request))
}

fn tokens(bytes: usize) -> u32 {
    const BYTES_PER_TOKEN: usize = 4;
    u32::try_from(bytes.div_ceil(BYTES_PER_TOKEN)).unwrap_or(u32::MAX)
}

fn input_bytes(request: &LlmRequest) -> usize {
    #[derive(Serialize)]
    struct Input<'a> {
        system: Option<&'a str>,
        prompt: &'a str,
        messages: &'a [OrnoChatMessage],
        tools: &'a [OrnoChatTool],
    }

    json_bytes(&Input {
        system: request.system.as_deref(),
        prompt: &request.prompt,
        messages: &request.messages,
        tools: &request.tools,
    })
}

fn json_bytes(input: &impl Serialize) -> usize {
    #[derive(Default)]
    struct ByteCount(usize);

    impl Write for ByteCount {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut counter = ByteCount::default();
    serde_json::to_writer(&mut counter, input).expect("infallible serialization of model input");
    counter.0
}

/// Oldest-first history units shared with legacy byte-based compaction.
/// Adjacent results stay with their call batch, and the newest unit stays put.
pub(crate) fn evictable_history_units(
    mut messages: &[OrnoChatMessage],
) -> impl Iterator<Item = &[OrnoChatMessage]> {
    std::iter::from_fn(move || {
        let (first, tail) = messages.split_first()?;
        let len = if matches!(first, OrnoChatMessage::ToolCalls { .. }) {
            1 + tail
                .iter()
                .take_while(|m| matches!(m, OrnoChatMessage::ToolResult { .. }))
                .count()
        } else {
            1
        };
        let (unit, rest) = messages.split_at(len);
        messages = rest;
        (!rest.is_empty()).then_some(unit)
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::llm::{LlmRequest, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall};

    fn settings(window_tokens: u32) -> ContextBudgetSettings {
        ContextBudgetSettings {
            window_tokens,
            completion_reserve: 16,
            tools: None,
        }
    }

    fn tool(name: &str, schema: serde_json::Value) -> OrnoChatTool {
        OrnoChatTool {
            name: name.into(),
            description: format!("Definition for {name}"),
            schema,
        }
    }

    fn turn(ids: &[&str], content: &str) -> Vec<OrnoChatMessage> {
        let mut messages = vec![OrnoChatMessage::ToolCalls {
            calls: ids
                .iter()
                .map(|id| OrnoChatToolCall {
                    call_id: (*id).into(),
                    fn_name: "Read".into(),
                    fn_arguments: json!({"path": "a\\b"}),
                })
                .collect(),
        }];
        messages.extend(ids.iter().rev().map(|id| OrnoChatMessage::ToolResult {
            call_id: (*id).into(),
            content: content.into(),
        }));
        messages
    }

    #[test]
    fn estimator_counts_serialized_input_once() {
        let mut request =
            LlmRequest::from_prompt("openai", "fake-model", "Original task\nλ").with_tools(vec![
                tool("Read", json!({"type": "object", "title": "a\"b"})),
            ]);
        request.system = Some(Arc::from("System instruction"));
        request.messages = Arc::new(turn(&["first", "second"], "result \"quoted\""));
        let serialized = json!({
            "system": request.system,
            "prompt": request.prompt,
            "messages": request.messages,
            "tools": request.tools,
        });
        let expected = u32::try_from(serialized.to_string().len().div_ceil(4)).unwrap();
        assert_eq!(estimate_input_tokens(&request), expected);

        request.max_tokens = Some(200);
        assert_eq!(estimate_input_tokens(&request), expected);
        request.messages = Arc::new(turn(&["first", "second"], "[redacted]"));
        assert!(estimate_input_tokens(&request) < expected);
    }

    #[rstest]
    #[case::absent(None, 16)]
    #[case::higher(Some(32), 16)]
    #[case::lower(Some(5), 5)]
    fn exact_fit_keeps_history_and_caps_completion(
        #[case] previous_cap: Option<u32>,
        #[case] expected_cap: u32,
    ) {
        let mut request = LlmRequest::from_prompt("anthropic", "fake-model", "Original task")
            .with_tools(vec![tool("Read", json!({"type": "object"}))]);
        request.system = Some(Arc::from("System instruction"));
        request.messages = Arc::new(turn(&["first", "second"], "small result"));
        request.max_tokens = previous_cap;
        let budget = settings(estimate_input_tokens(&request) + 16);

        let fitted = fit(&request, &budget, &["Read".into()], false).unwrap();

        assert_eq!(fitted.max_tokens, Some(expected_cap));
        assert_eq!(request.max_tokens, previous_cap);
        assert!(Arc::ptr_eq(&request.messages, &fitted.messages));
        assert!(Arc::ptr_eq(&request.tools, &fitted.tools));
        assert_eq!(estimate_input_tokens(&fitted) + 16, budget.window_tokens);
        assert!(estimate_input_tokens(&fitted) + expected_cap <= budget.window_tokens);
    }

    #[test]
    fn evicts_only_the_oldest_complete_units() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
        request.system = Some(Arc::from("System instruction"));
        let kept = [
            turn(&["middle"], "middle"),
            turn(&["new1", "new2"], "newest"),
        ]
        .concat();
        let oldest = [
            vec![OrnoChatMessage::User {
                content: "older summary".into(),
            }],
            turn(&["old1", "old2"], &"old".repeat(100)),
        ]
        .concat();
        request.messages = Arc::new(kept);
        let budget = settings(estimate_input_tokens(&request) + 16);
        let expected_messages = serde_json::to_value(&request.messages).unwrap();
        request.messages = Arc::new([oldest, request.messages.to_vec()].concat());

        let fitted = fit(&request, &budget, &[], false).unwrap();

        assert_eq!(
            serde_json::to_value(&fitted.messages).unwrap(),
            expected_messages
        );
        assert_eq!(request.messages.len(), 9);
        assert_eq!(fitted.prompt, request.prompt);
        assert_eq!(fitted.system, request.system);
        assert_eq!(
            estimate_input_tokens(&fitted) + fitted.max_tokens.unwrap(),
            budget.window_tokens
        );
    }

    #[test]
    fn protected_multi_call_turn_overflow_keeps_the_request_intact() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
        request.messages = Arc::new(turn(&["new1", "new2"], &"large result".repeat(100)));
        let protected_tokens = estimate_input_tokens(&request);
        let budget = settings(protected_tokens + 15);
        Arc::make_mut(&mut request.messages).insert(
            0,
            OrnoChatMessage::Assistant {
                content: "evictable previous reply".into(),
            },
        );

        assert_eq!(
            fit(&request, &budget, &[], false).unwrap_err(),
            ContextBudgetError::ProtectedInputOverflow {
                estimated_input_tokens: protected_tokens,
                available_input_tokens: protected_tokens - 1,
            },
        );
        assert_eq!(request.messages.len(), 4);
    }

    #[test]
    fn schema_projection_uses_expanded_names_and_preserves_wire_order() {
        let request = LlmRequest::from_prompt("openai", "fake-model", "Original task").with_tools(
            [
                "mcp_repo_z",
                "Omit",
                "mcp_repo_a",
                "mcp_other_a",
                "Respond",
                "Unlisted",
            ]
            .into_iter()
            .map(|name| tool(name, json!({"type": "object"})))
            .collect(),
        );
        let allowed = ["mcp.repo.a", "Omit", "mcp.repo.z", "mcp.other.a"].map(String::from);
        let budget = ContextBudgetSettings {
            tools: Some(vec![
                "mcp.repo.a".into(),
                "mcp.repo.*".into(),
                "Unlisted".into(),
            ]),
            ..settings(4096)
        };

        let selected = select_tools(&request, &budget, &allowed, true).unwrap();
        let fitted = fit(&request, &budget, &allowed, true).unwrap();

        assert_eq!(
            selected
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["mcp_repo_z", "mcp_repo_a", "Respond"]
        );
        assert_eq!(
            serde_json::to_value(&fitted.tools).unwrap(),
            serde_json::to_value(&selected).unwrap()
        );
        assert_eq!(request.tools.len(), 6);
        assert!(allowed.iter().any(|name| name == "Omit"));
    }

    #[test]
    fn large_selected_schema_is_protected_even_without_history() {
        let bare = LlmRequest::from_prompt("openai", "fake-model", "");
        let budget = settings(estimate_input_tokens(&bare) + 16);
        let request = bare.with_tools(vec![tool("Read", json!({"title": "x".repeat(8192)}))]);
        let allowed = ["Read".into()];

        assert_eq!(
            fit(&request, &budget, &allowed, false).unwrap_err(),
            ContextBudgetError::ProtectedInputOverflow {
                estimated_input_tokens: estimate_input_tokens(&request),
                available_input_tokens: budget.window_tokens - budget.completion_reserve,
            },
        );
        let budget = ContextBudgetSettings {
            tools: Some(Vec::new()),
            ..budget
        };
        let fitted = fit(&request, &budget, &allowed, false).unwrap();
        assert!(fitted.tools.is_empty());
        assert_eq!(fitted.max_tokens, Some(16));
    }

    #[test]
    fn rejects_zero_completion_capacity() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
        request.max_tokens = Some(0);
        let budget = settings(4096);

        assert_eq!(
            fit(&request, &budget, &[], false).unwrap_err(),
            ContextBudgetError::NoCompletionCapacity
        );
        let invalid = ContextBudgetSettings {
            completion_reserve: 0,
            ..budget
        };
        assert_eq!(
            fit(&request, &invalid, &[], false).unwrap_err(),
            ContextBudgetError::InvalidCompletionReserve {
                window_tokens: 4096,
                completion_reserve: 0
            },
        );
    }
}
