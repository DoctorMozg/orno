mod estimate;
mod fit;
mod kept_cut;

use std::sync::Arc;

use rstest::rstest;
use serde_json::json;

use super::*;
use crate::llm::{
    ImagePart, LlmRequest, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall, RawBlock,
};

fn generic_tokens(request: &LlmRequest) -> u32 {
    estimate_input_tokens(request, &wire_input_bytes)
}

fn generic_fit(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    allowed: &[String],
    require_respond: bool,
) -> Result<LlmRequest, ContextBudgetError> {
    fit(
        request,
        settings,
        allowed,
        require_respond,
        &wire_input_bytes,
    )
}

fn generic_fit_turn(
    fit: &ContextFit,
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    pinned: Option<usize>,
) -> Result<LlmRequest, AgentError> {
    fit.fit_turn(
        request,
        settings,
        &[],
        false,
        (request.messages.len(), pinned),
        &wire_input_bytes,
    )
}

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
    let mut messages = vec![OrnoChatMessage::tool_calls(
        ids.iter()
            .map(|id| OrnoChatToolCall {
                call_id: (*id).into(),
                fn_name: "Read".into(),
                fn_arguments: json!({"path": "a\\b"}),
            })
            .collect(),
        Vec::new(),
    )];
    messages.extend(
        ids.iter()
            .rev()
            .map(|id| OrnoChatMessage::tool_result(*id, content)),
    );
    messages
}

fn history_of(units: usize, content: &str) -> Vec<OrnoChatMessage> {
    (0..units)
        .flat_map(|i| turn(&[&format!("call{i}")], content))
        .collect()
}
