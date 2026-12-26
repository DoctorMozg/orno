//! Anthropic Messages wire-size estimation for context budgeting.

use serde_json::{Value, json};

use crate::llm::size::{
    images_bytes, json_bytes, message_bytes, raw_bytes, reasoning_bytes, text_message_bytes,
};
use crate::llm::{LlmRequest, OrnoChatMessage, OrnoChatTool};

/// Request bytes in the Anthropic Messages shape: a top-level `system`,
/// content blocks for tool use and results, and the reserved `web_search`
/// tool sized as genai sends it, without its custom schema.
pub(in crate::llm::genai) fn anthropic_input_bytes(request: &LlmRequest) -> usize {
    let mut bytes = r#"{"messages":[]}"#.len() + text_message_bytes("user", &request.prompt);
    if let Some(system) = &request.system {
        bytes += r#","system":"#.len() + json_bytes(&**system);
    }
    bytes += request
        .messages
        .iter()
        .map(|message| anthropic_message_bytes(message) + 1)
        .sum::<usize>();
    if !request.tools.is_empty() {
        bytes += r#","tools":[]"#.len() + request.tools.len() - 1;
        bytes += request
            .tools
            .iter()
            .map(anthropic_tool_bytes)
            .sum::<usize>();
    }
    bytes
}

fn anthropic_message_bytes(message: &OrnoChatMessage) -> usize {
    match message {
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            let text = (!content.is_empty()).then(|| json!({"type": "text", "text": content}));
            let blocks: Vec<Value> = text
                .into_iter()
                .chain(calls.iter()
                .map(|call| {
                    let input = if call.fn_arguments.is_null() {
                        json!({})
                    } else {
                        call.fn_arguments.clone()
                    };
                    json!({"type": "tool_use", "id": call.call_id, "name": call.fn_name, "input": input})
                }))
                .collect();
            reasoning_bytes(reasoning)
                + raw_bytes(raw)
                + json_bytes(&json!({"role": "assistant", "content": blocks}))
        },
        OrnoChatMessage::ToolResult {
            call_id,
            content,
            images,
        } => {
            json_bytes(&json!({"role": "user", "content": [{
                "type": "tool_result", "tool_use_id": call_id, "content": content
            }]}))
                + images_bytes(images)
        },
        other => message_bytes(other),
    }
}

fn anthropic_tool_bytes(tool: &OrnoChatTool) -> usize {
    // genai treats this reserved wire name as its built-in tool and omits the custom schema.
    if tool.name == "web_search" {
        return json_bytes(&json!({"name": tool.name, "type": "web_search_20250305"}));
    }
    json_bytes(
        &json!({"name": tool.name, "description": tool.description, "input_schema": tool.schema}),
    )
}
