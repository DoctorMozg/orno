//! Conversion layer between orno-owned LLM types and `genai`.
//!
//! Kept in a sibling tree of [`super`] because every `genai::*` import
//! the transport needs lives in one of two places: the message/tool
//! translation helpers below, or the provider-pinning resolver in
//! [`build_client`]. Isolating them here lets `super::mod.rs` contain
//! only the trait impl + struct without a wall of conversion glue.

mod client;
mod errors;
mod messages;
mod size;
mod usage;

pub(super) use client::{build_client, build_override_client, protocol_of, request_headers};
#[cfg(test)]
pub(super) use client::{ollama_endpoint, pinned_client};
pub(super) use errors::{
    is_spend_limit, is_transient_genai_error, is_transient_status, map_genai_error,
    map_genai_error_redacted, retry_after,
};
pub(super) use messages::{
    check_tool_result_images, orno_msg_to_genai, orno_tool_to_genai, raw_from_genai,
    reasoning_from_genai,
};
pub(super) use size::anthropic_input_bytes;
pub(super) use usage::{
    OLLAMA_USAGE_KEYS, WireUsage, convert_reported_usage, convert_usage, convert_usage_snapshot,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod env_key_fallback_tests;
