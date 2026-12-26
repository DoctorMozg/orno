//! Message, tool, image, reasoning, and raw-block translation between orno and `genai`.

use genai::chat::{
    Binary, ChatMessage, ChatResponse, ContentPart, MessageContent, Tool,
    ToolCall as GenAiToolCall, ToolName, ToolResponse,
};
use serde_json::{Value, json};

use crate::error::LlmError;
use crate::llm::{
    ImagePart, LlmRequest, OrnoChatMessage, OrnoChatTool, ProviderDescriptor, ProviderProtocol,
    RawBlock, ReasoningPart,
};

use super::client::protocol_of;

/// Reasoning a reply carries, final answer or tool call, in the order the provider sent it.
pub(in crate::llm::genai) fn reasoning_from_genai(response: &ChatResponse) -> Vec<ReasoningPart> {
    let parts = response.content.parts();
    let mut reasoning = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        match part {
            ContentPart::ReasoningContent(text) => {
                reasoning.push(ReasoningPart::Text { text: text.clone() });
            },
            // A signature leading a text part signs that text, which a
            // tool-call turn does not replay.
            ContentPart::ThoughtSignature(signature)
                if !matches!(parts.get(i + 1), Some(ContentPart::Text(_))) =>
            {
                reasoning.push(ReasoningPart::Signature {
                    signature: signature.clone(),
                });
            },
            ContentPart::Custom(custom) if reasoning_format(&custom.data).is_some() => {
                reasoning.push(ReasoningPart::Block {
                    data: custom.data.clone(),
                });
            },
            _ => {},
        }
    }
    // OpenAI-compatible providers return the plaintext beside the content.
    let has_text = reasoning
        .iter()
        .any(|p| matches!(p, ReasoningPart::Text { .. }));
    if let Some(text) = response
        .reasoning_content
        .as_ref()
        .filter(|t| !has_text && !t.is_empty())
    {
        reasoning.push(ReasoningPart::Text { text: text.clone() });
    }
    reasoning
}

/// Provider blocks genai keeps as custom parts that are not reasoning, tagged
/// with the request's provider and model so they only go back to that provider.
pub(in crate::llm::genai) fn raw_from_genai(
    response: &ChatResponse,
    provider: &str,
    model: &str,
) -> Vec<RawBlock> {
    response
        .content
        .parts()
        .iter()
        .filter_map(|part| match part {
            ContentPart::Custom(custom) if reasoning_format(&custom.data).is_none() => {
                Some(RawBlock {
                    provider: provider.to_string(),
                    model: model.to_string(),
                    data: custom.data.clone(),
                })
            },
            _ => None,
        })
        .collect()
}

/// Whose format a piece of opaque reasoning is in. Declared in precedence order:
/// a turn holding both is judged as Anthropic's.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ReasoningFormat {
    /// `reasoning_details` entries, which `OpenRouter` and gateways like it return.
    Details,
    /// Signatures and `thinking` or `redacted_thinking` blocks.
    Anthropic,
}

/// The reasoning format of a block genai keeps in a custom part; `None` for any other block.
pub(super) fn reasoning_format(data: &Value) -> Option<ReasoningFormat> {
    match data.get("type").and_then(Value::as_str)? {
        "thinking" | "redacted_thinking" => Some(ReasoningFormat::Anthropic),
        typ if typ.starts_with("reasoning.") => Some(ReasoningFormat::Details),
        _ => None,
    }
}

fn reasoning_to_genai(part: &ReasoningPart) -> ContentPart {
    match part {
        ReasoningPart::Text { text } => ContentPart::ReasoningContent(text.clone()),
        ReasoningPart::Signature { signature } => ContentPart::ThoughtSignature(signature.clone()),
        ReasoningPart::Block { data } => ContentPart::from_custom(data.clone(), None),
    }
}

/// Reasoning leads, the order providers produced it in, when it may go to
/// `target_provider`; each genai adapter drops what its provider does not accept.
fn reasoning_and_raw_to_genai(
    reasoning: &[ReasoningPart],
    raw: &[RawBlock],
    target_provider: &str,
    custom_endpoint: bool,
) -> Vec<ContentPart> {
    let reasoning = if reasoning_goes_to(reasoning, raw, target_provider, custom_endpoint) {
        reasoning
    } else {
        tracing::event!(
            target: "orno_core::llm::genai::convert",
            tracing::Level::DEBUG,
            llm.provider = %target_provider,
            skipped = reasoning.len(),
            "reasoning from another provider left out of the request",
        );
        &[]
    };
    reasoning
        .iter()
        .map(reasoning_to_genai)
        .chain(raw_to_genai(raw, target_provider))
        .collect()
}

/// Whether a turn's reasoning may go to `target_provider`. Anthropic's format goes to
/// any Anthropic-protocol target. Details go only to `OpenRouter` or to an `OpenAI`-protocol
/// target with its own base URL, since a gateway there returns them too; raw blocks
/// naming another provider keep them back even there.
fn reasoning_goes_to(
    reasoning: &[ReasoningPart],
    raw: &[RawBlock],
    target_provider: &str,
    custom_endpoint: bool,
) -> bool {
    let format = reasoning
        .iter()
        .filter_map(|part| match part {
            ReasoningPart::Signature { .. } => Some(ReasoningFormat::Anthropic),
            ReasoningPart::Block { data } => reasoning_format(data),
            ReasoningPart::Text { .. } => None,
        })
        .max();
    let protocol = protocol_of(target_provider);
    match format {
        // Plain text alone names no provider, so it goes along as it always has.
        None => true,
        Some(ReasoningFormat::Anthropic) => protocol == Some(ProviderProtocol::Anthropic),
        Some(ReasoningFormat::Details) => {
            let accepts_details = ProviderDescriptor::builtin(target_provider)
                .is_some_and(ProviderDescriptor::accepts_reasoning_details)
                || (custom_endpoint && protocol == Some(ProviderProtocol::OpenAi));
            accepts_details
                && (raw.is_empty() || raw.iter().any(|block| block.provider == target_provider))
        },
    }
}

/// Anthropic rejects an empty text block inside a content array, so empty text adds no part.
fn text_to_genai(content: &str) -> Option<ContentPart> {
    (!content.is_empty()).then(|| ContentPart::Text(content.to_owned()))
}

/// The raw blocks `target_provider` produced, as custom parts; blocks from
/// any other provider would be foreign content there, so they stay behind.
fn raw_to_genai(raw: &[RawBlock], target_provider: &str) -> Vec<ContentPart> {
    let parts: Vec<ContentPart> = raw
        .iter()
        .filter(|block| block.provider == target_provider)
        .map(|block| ContentPart::from_custom(block.data.clone(), None))
        .collect();
    let skipped = raw.len() - parts.len();
    if skipped > 0 {
        tracing::event!(
            target: "orno_core::llm::genai::convert",
            tracing::Level::DEBUG,
            llm.provider = %target_provider,
            skipped,
            "raw blocks from another provider left out of the request",
        );
    }
    parts
}

/// Refuses `req` before anything is sent when it holds a tool-result image
/// [`orno_msg_to_genai`] cannot carry to its provider.
///
/// # Errors
///
/// Returns [`LlmError::ConfigError`] naming the provider.
pub(in crate::llm::genai) fn check_tool_result_images(req: &LlmRequest) -> Result<(), LlmError> {
    if carries_tool_result_images(&req.provider) {
        return Ok(());
    }
    let carries_images = req
        .messages
        .iter()
        .any(|msg| matches!(msg, OrnoChatMessage::ToolResult { images, .. } if !images.is_empty()));
    if carries_images {
        return Err(LlmError::ConfigError(format!(
            "provider `{}` does not accept images in tool results",
            req.provider
        )));
    }
    Ok(())
}

/// Whether `provider` takes images inside a tool result.
fn carries_tool_result_images(provider: &str) -> bool {
    ProviderDescriptor::builtin(provider).is_some_and(ProviderDescriptor::tool_result_images)
}

fn image_to_genai(image: &ImagePart) -> ContentPart {
    ContentPart::Binary(Binary::from_base64(
        image.media_type.clone(),
        image.data.as_str(),
        None,
    ))
}

/// The Anthropic `tool_result` block with text and images, which genai's
/// `ToolResponse` cannot hold since its content is a plain string.
fn anthropic_tool_result(call_id: &str, content: &str, images: &[ImagePart]) -> ChatMessage {
    // Anthropic rejects an empty text block inside a content array.
    let text = (!content.is_empty()).then(|| json!({"type": "text", "text": content}));
    let blocks: Vec<Value> = text
        .into_iter()
        .chain(images.iter().map(|image| {
            json!({"type": "image", "source": {
                "type": "base64", "media_type": image.media_type, "data": image.data,
            }})
        }))
        .collect();
    let block = json!({"type": "tool_result", "tool_use_id": call_id, "content": blocks});
    ChatMessage::tool(MessageContent::from_parts(vec![ContentPart::from_custom(
        block, None,
    )]))
}

/// Translate an orno-owned message variant into the genai counterpart for
/// a request to `target_provider`, which `custom_endpoint` says has its own base URL.
/// Kept private so `genai::ChatMessage` never appears in a public signature. An assistant turn carries its reasoning, raw
/// blocks, text, then any calls, in that order; `ToolResult` becomes a
/// `Tool`-role message carrying a `ToolResponse`, or for Anthropic with images
/// the raw `tool_result` block. Other providers' tool-result images are left
/// out here; [`check_tool_result_images`] refuses such a request first.
pub(in crate::llm::genai) fn orno_msg_to_genai(
    msg: &OrnoChatMessage,
    target_provider: &str,
    custom_endpoint: bool,
) -> ChatMessage {
    match msg {
        OrnoChatMessage::User { content, images } => {
            if images.is_empty() {
                return ChatMessage::user(content.clone());
            }
            // Anthropic rejects an empty text block inside a content array.
            let text = (!content.is_empty()).then(|| ContentPart::Text(content.clone()));
            let parts: Vec<ContentPart> = text
                .into_iter()
                .chain(images.iter().map(image_to_genai))
                .collect();
            ChatMessage::user(MessageContent::from_parts(parts))
        },
        OrnoChatMessage::Assistant {
            content,
            reasoning,
            raw,
        } => {
            let mut parts =
                reasoning_and_raw_to_genai(reasoning, raw, target_provider, custom_endpoint);
            if parts.is_empty() {
                return ChatMessage::assistant(content.clone());
            }
            parts.extend(text_to_genai(content));
            ChatMessage::assistant(MessageContent::from_parts(parts))
        },
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            let genai_calls = calls.iter().map(|c| {
                ContentPart::ToolCall(GenAiToolCall {
                    call_id: c.call_id.clone(),
                    fn_name: c.fn_name.clone(),
                    fn_arguments: c.fn_arguments.clone(),
                    thought_signatures: None,
                })
            });
            let mut parts =
                reasoning_and_raw_to_genai(reasoning, raw, target_provider, custom_endpoint);
            parts.extend(text_to_genai(content));
            parts.extend(genai_calls);
            ChatMessage::assistant(MessageContent::from_parts(parts))
        },
        OrnoChatMessage::ToolResult {
            call_id,
            content,
            images,
        } => {
            if !images.is_empty() && carries_tool_result_images(target_provider) {
                return anthropic_tool_result(call_id, content, images);
            }
            ChatMessage::from(ToolResponse::new(call_id.clone(), content.clone()))
        },
    }
}

/// Translate orno's tool metadata into the genai `Tool` shape. Custom tool
/// names always land as `ToolName::Custom`; orno exposes no built-ins on this
/// surface.
pub(in crate::llm::genai) fn orno_tool_to_genai(t: &OrnoChatTool) -> Tool {
    Tool::new(ToolName::Custom(t.name.clone()))
        .with_description(t.description.clone())
        .with_schema(t.schema.clone())
}
