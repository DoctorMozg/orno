//! Wire-size estimators for provider requests and chat messages.

use serde_json::json;

pub(crate) use crate::util::json_bytes::byte_len as json_bytes;

use super::{ImagePart, LlmRequest, OrnoChatMessage, RawBlock, ReasoningPart};

/// Generic `OpenAI`-compatible wire estimate: the `LlmTransport::estimate_input_bytes`
/// default. Ollama and custom transports are sized with this shape too.
#[must_use]
pub fn wire_input_bytes(request: &LlmRequest) -> usize {
    let mut bytes = r#"{"messages":[]}"#.len() + text_message_bytes("user", &request.prompt);
    if let Some(system) = &request.system {
        bytes += text_message_bytes("system", system) + 1;
    }
    bytes += request
        .messages
        .iter()
        .map(|message| message_bytes(message) + 1)
        .sum::<usize>();
    if !request.tools.is_empty() {
        bytes += r#","tools":[]"#.len() + request.tools.len() - 1;
        bytes += request
            .tools
            .iter()
            .map(|tool| {
                json_bytes(&json!({"type": "function", "function": {
                    "name": tool.name, "description": tool.description, "parameters": tool.schema, "strict": false
                }}))
            })
            .sum::<usize>();
    }
    bytes
}

pub(crate) fn text_message_bytes(role: &str, content: &str) -> usize {
    json_bytes(&json!({"role": role, "content": content}))
}

/// One history message in the generic shape.
pub(crate) fn message_bytes(message: &OrnoChatMessage) -> usize {
    match message {
        OrnoChatMessage::User { content, images } => {
            text_message_bytes("user", content) + images_bytes(images)
        },
        OrnoChatMessage::Assistant {
            content,
            reasoning,
            raw,
        } => text_message_bytes("assistant", content) + reasoning_bytes(reasoning) + raw_bytes(raw),
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            let calls: Vec<_> = calls
                .iter()
                .map(|call| {
                    json!({"type": "function", "id": call.call_id, "function": {
                        "name": call.fn_name, "arguments": call.fn_arguments.to_string()
                    }})
                })
                .collect();
            reasoning_bytes(reasoning)
                + raw_bytes(raw)
                + json_bytes(&json!({"role": "assistant", "content": content, "tool_calls": calls}))
        },
        OrnoChatMessage::ToolResult {
            call_id,
            content,
            images,
        } => {
            json_bytes(&json!({"role": "tool", "tool_call_id": call_id, "content": content}))
                + images_bytes(images)
        },
    }
}

/// Base64 length only: the wrapping JSON is small next to the data it carries.
pub(crate) fn images_bytes(images: &[ImagePart]) -> usize {
    images.iter().map(ImagePart::byte_len).sum()
}

pub(crate) fn raw_bytes(raw: &[RawBlock]) -> usize {
    raw.iter().map(RawBlock::byte_len).sum()
}

pub(crate) fn reasoning_bytes(reasoning: &[ReasoningPart]) -> usize {
    reasoning.iter().map(ReasoningPart::byte_len).sum()
}
