//! Orno-owned chat messages, tool definitions, images, reasoning, and raw blocks.

use serde::{Deserialize, Serialize};

use crate::error::LlmError;

/// A single tool call issued by the model (part of an assistant turn).
/// Orno-owned type — keeps `genai::ToolCall` off the public surface.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrnoChatToolCall {
    /// Provider-issued id that pairs this call with its later `ToolResult`.
    pub call_id: String,
    /// Name of the tool the model is invoking.
    pub fn_name: String,
    /// JSON arguments the model passed to the tool.
    pub fn_arguments: serde_json::Value,
}

/// Provider reasoning that must go back with the tool calls it led to.
///
/// Orno-owned mirror of the provider's reasoning parts, kept in the order
/// the provider sent them. Some providers refuse a tool round trip without
/// the reasoning that led to it; others lose its continuity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReasoningPart {
    /// Plain reasoning text.
    Text {
        /// The reasoning as the provider returned it.
        text: String,
    },
    /// Opaque signature over the reasoning or the call that follows it.
    Signature {
        /// The provider's signature, returned verbatim.
        signature: String,
    },
    /// A provider reasoning block kept verbatim, such as a
    /// `reasoning_details` entry or a `redacted_thinking` block.
    Block {
        /// The block exactly as the provider sent it.
        data: serde_json::Value,
    },
}

impl ReasoningPart {
    /// Bytes this part adds to a request, for context budgeting.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Text { text } => text.len(),
            Self::Signature { signature } => signature.len(),
            Self::Block { data } => crate::util::json_bytes::byte_len(data),
        }
    }
}

/// A provider content block orno does not model, kept verbatim so the
/// provider that produced it gets it back on the next turn.
///
/// Echo order within an assistant turn is reasoning, raw blocks, text, then
/// tool calls; the original interleaving is not preserved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawBlock {
    /// `LlmRequest.provider` of the request that produced the block; only
    /// requests to this provider carry it back.
    pub provider: String,
    /// `LlmRequest.model` of the request that produced the block.
    pub model: String,
    /// The block exactly as the provider sent it.
    pub data: serde_json::Value,
}

impl RawBlock {
    /// Bytes this block adds to a request, for context budgeting.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        crate::util::json_bytes::byte_len(&self.data)
    }
}

/// Image media types every supported provider accepts inline.
const IMAGE_MEDIA_TYPES: &[&str] = &["image/png", "image/jpeg", "image/gif", "image/webp"];

/// An inline image on a `User` or `ToolResult` message, as base64 data.
///
/// There is no URL form: genai's Anthropic adapter drops URL images.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImagePart {
    /// One of `image/png`, `image/jpeg`, `image/gif` or `image/webp`.
    pub media_type: String,
    /// The image bytes, base64-encoded.
    pub data: String,
}

impl ImagePart {
    /// A base64 image of `media_type`.
    ///
    /// # Errors
    ///
    /// Returns [`LlmError::ConfigError`] when `media_type` is not a supported
    /// image type or `data` is empty.
    pub fn base64(
        media_type: impl Into<String>,
        data: impl Into<String>,
    ) -> Result<Self, LlmError> {
        let image = Self {
            media_type: media_type.into(),
            data: data.into(),
        };
        image.validate().map_err(LlmError::ConfigError)?;
        Ok(image)
    }

    /// The checks `base64` runs, for images that arrive deserialized, such as a seeded history.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if !IMAGE_MEDIA_TYPES.contains(&self.media_type.as_str()) {
            return Err(format!(
                "image media type `{}` is not supported; expected one of {}",
                self.media_type,
                IMAGE_MEDIA_TYPES.join(", "),
            ));
        }
        if self.data.is_empty() {
            return Err(format!(
                "image of type `{}` has empty data",
                self.media_type
            ));
        }
        Ok(())
    }

    /// Bytes this image adds to a request, for context budgeting: its base64 length.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        self.data.len()
    }
}

/// A tool available for the model to call on this request.
/// Orno-owned — `genai::Tool` stays behind `GenAiTransport`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrnoChatTool {
    /// Tool name the model will reference in `OrnoChatToolCall::fn_name`.
    pub name: String,
    /// Human-readable description surfaced to the model.
    pub description: String,
    /// JSON Schema describing the tool's argument shape.
    pub schema: serde_json::Value,
}

/// A message in the conversation history.
///
/// Serializes with a `role` discriminator so each variant lands as
/// `{ "role": "user", "content": "..." }` on the wire.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case")]
#[non_exhaustive]
pub enum OrnoChatMessage {
    /// A user turn carrying text and, optionally, images.
    User {
        /// The user's message text.
        content: String,
        /// Images sent after the text.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImagePart>,
    },
    /// An assistant turn carrying plain-text content (no tool calls).
    Assistant {
        /// The assistant's message text.
        content: String,
        /// Reasoning the provider returned with this reply, sent back with it.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reasoning: Vec<ReasoningPart>,
        /// Provider blocks orno does not model that came with this turn.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        raw: Vec<RawBlock>,
    },
    /// An assistant turn that issues tool calls, with any text that came with them.
    ToolCalls {
        /// The tool calls the assistant issued on this turn.
        calls: Vec<OrnoChatToolCall>,
        /// Text the assistant wrote alongside the calls; empty when there was none.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        content: String,
        /// Reasoning the provider returned with these calls, sent back with them.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reasoning: Vec<ReasoningPart>,
        /// Provider blocks orno does not model that came with these calls.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        raw: Vec<RawBlock>,
    },
    /// A tool-execution result sent back to the model.
    ToolResult {
        /// The `call_id` from the originating `OrnoChatToolCall`.
        call_id: String,
        /// The tool's output, serialized as a string.
        content: String,
        /// Images the tool returned, sent after the text.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImagePart>,
    },
}

impl OrnoChatMessage {
    /// A user turn with plain-text `content`.
    #[must_use]
    pub fn user(content: impl Into<String>) -> Self {
        Self::User {
            content: content.into(),
            images: Vec::new(),
        }
    }

    /// An assistant turn with plain-text `content` and no tool calls.
    #[must_use]
    pub fn assistant(content: impl Into<String>) -> Self {
        Self::Assistant {
            content: content.into(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        }
    }

    /// The result of the tool call `call_id`, sent back to the model.
    #[must_use]
    pub fn tool_result(call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self::ToolResult {
            call_id: call_id.into(),
            content: content.into(),
            images: Vec::new(),
        }
    }

    /// An assistant turn made only of tool calls, with the reasoning that came with them.
    #[must_use]
    pub fn tool_calls(calls: Vec<OrnoChatToolCall>, reasoning: Vec<ReasoningPart>) -> Self {
        Self::ToolCalls {
            calls,
            content: String::new(),
            reasoning,
            raw: Vec::new(),
        }
    }
}
