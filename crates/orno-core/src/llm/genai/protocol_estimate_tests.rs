use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};

use crate::llm::{
    GenAiTransport, ImagePart, LlmRequest, LlmTransport, OrnoChatMessage, OrnoChatTool,
    OrnoChatToolCall, RawBlock,
};
use crate::middleware::budget::{
    ContextBudgetError, ContextBudgetSettings, estimate_input_tokens, fit, wire_input_bytes,
};

fn all_providers() -> GenAiTransport {
    GenAiTransport::from_providers(
        ["openai", "anthropic", "ollama", "openrouter"],
        &BTreeMap::new(),
    )
    .unwrap()
}

fn tool(name: &str, schema: Value) -> OrnoChatTool {
    OrnoChatTool {
        name: name.into(),
        description: format!("Definition for {name}"),
        schema,
    }
}

fn settings(window_tokens: u32) -> ContextBudgetSettings {
    ContextBudgetSettings {
        window_tokens,
        completion_reserve: 16,
        tools: None,
    }
}

fn tokens(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(4)).unwrap()
}

/// A request with a system prompt, a tool, a tool call with null arguments and its result.
fn tool_turn_request(provider: &str, model: &str) -> LlmRequest {
    let mut request = LlmRequest::from_prompt(provider, model, "Task")
        .with_tools(vec![tool("Read", json!({"type": "object"}))]);
    request.system = Some(Arc::from("System"));
    request.messages = Arc::new(vec![
        OrnoChatMessage::tool_calls(
            vec![OrnoChatToolCall {
                call_id: "first".into(),
                fn_name: "Read".into(),
                fn_arguments: Value::Null,
            }],
            Vec::new(),
        ),
        OrnoChatMessage::tool_result("first", "quoted \"λ\""),
    ]);
    request
}

#[test]
fn anthropic_estimate_counts_content_blocks() {
    let transport = all_providers();
    let request = tool_turn_request("anthropic", "fake-model");
    let serialized = json!({
        "system": "System",
        "messages": [
            {"role": "user", "content": "Task"},
            {"role": "assistant", "content": [
                {"type": "tool_use", "id": "first", "name": "Read", "input": {}}
            ]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "first", "content": "quoted \"λ\""}
            ]}
        ],
        "tools": [{"name": "Read", "description": "Definition for Read", "input_schema": {"type": "object"}}]
    });

    let estimate = |r: &LlmRequest| transport.estimate_input_bytes(r);
    assert_eq!(
        estimate_input_tokens(&request, &estimate),
        tokens(serialized.to_string().len())
    );
    assert_ne!(
        transport.estimate_input_bytes(&request),
        wire_input_bytes(&request),
        "the Anthropic shape must not fall back to the generic estimate"
    );
}

#[test]
fn anthropic_web_search_fits_without_the_omitted_custom_schema() {
    let transport = all_providers();
    let estimate = |r: &LlmRequest| transport.estimate_input_bytes(r);
    let request =
        LlmRequest::from_prompt("anthropic", "fake-model", "Task").with_tools(vec![tool(
            "web_search",
            json!({"type": "object", "description": "x".repeat(8192)}),
        )]);
    let provider_input = json!({
        "messages": [{"role": "user", "content": "Task"}],
        "tools": [{"name": "web_search", "type": "web_search_20250305"}],
    });
    let expected = tokens(provider_input.to_string().len());
    let allowed = ["web_search".into()];

    assert_eq!(estimate_input_tokens(&request, &estimate), expected);
    assert!(matches!(
        fit(
            &request,
            &settings(expected + 15),
            &allowed,
            false,
            &estimate
        ),
        Err(ContextBudgetError::ProtectedInputOverflow { .. })
    ));
    let fitted = fit(
        &request,
        &settings(expected + 16),
        &allowed,
        false,
        &estimate,
    )
    .unwrap();
    assert_eq!(fitted.max_tokens, Some(16));
    assert_eq!(fitted.tools.len(), 1);
}

fn png() -> ImagePart {
    ImagePart {
        media_type: "image/png".into(),
        data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ".into(),
    }
}

fn with_messages(provider: &str, messages: Vec<OrnoChatMessage>) -> LlmRequest {
    let mut request = LlmRequest::from_prompt(provider, "fake-model", "Task");
    request.messages = Arc::new(messages);
    request
}

#[rstest]
#[case::user(OrnoChatMessage::user("what is this?"))]
#[case::tool_result(OrnoChatMessage::tool_result("c1", "screenshot"))]
fn anthropic_estimate_counts_image_base64_length(#[case] plain: OrnoChatMessage) {
    let transport = all_providers();
    let mut with_image = plain.clone();
    match &mut with_image {
        OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => {
            images.push(png());
        },
        other => panic!("no images on {other:?}"),
    }

    assert_eq!(
        transport.estimate_input_bytes(&with_messages("anthropic", vec![with_image])),
        transport.estimate_input_bytes(&with_messages("anthropic", vec![plain])) + png().data.len(),
    );
}

#[test]
fn anthropic_estimate_counts_raw_blocks() {
    let transport = all_providers();
    let block = RawBlock {
        provider: "anthropic".into(),
        model: "fake-model".into(),
        data: json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1",
            "content": [{"type": "web_search_result", "url": "https://example.com/q"}]}),
    };
    let plain = OrnoChatMessage::assistant("Found it.");
    let mut with_raw = plain.clone();
    if let OrnoChatMessage::Assistant { raw, .. } = &mut with_raw {
        raw.push(block.clone());
    }

    assert_eq!(
        transport.estimate_input_bytes(&with_messages("anthropic", vec![with_raw])),
        transport.estimate_input_bytes(&with_messages("anthropic", vec![plain]))
            + block.data.to_string().len(),
    );
}

#[rstest]
#[case::openai("openai", "gpt-5")]
#[case::ollama("ollama", "llama3")]
#[case::openrouter("openrouter", "openai/gpt-5")]
#[case::openrouter_claude("openrouter", "anthropic/claude-sonnet-4-6")]
fn openai_protocol_estimate_is_the_generic_wire_estimate(
    #[case] provider: &str,
    #[case] model: &str,
) {
    let transport = all_providers();
    let request = tool_turn_request(provider, model);

    assert_eq!(
        transport.estimate_input_bytes(&request),
        wire_input_bytes(&request)
    );
}
