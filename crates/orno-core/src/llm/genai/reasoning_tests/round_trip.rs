//! Reasoning sent back with the calls it belongs to.

use super::*;
use genai::chat::ChatResponse;

fn anthropic_call() -> Value {
    json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [
            {"type": "thinking", "thinking": "read it first", "signature": "sig"},
            {"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}},
        ],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 5, "output_tokens": 2},
    })
}

/// Runs a tool-call turn and its follow-up; returns the follow-up's assistant message.
async fn replayed_assistant(provider: &str, model: &str, tool_turn: Value) -> Value {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(tool_turn))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(plain(provider)))
        .mount(&server)
        .await;
    let (transport, mut req) = transport_and_request(&server, provider, model);

    let first = transport.complete(req.clone()).await.expect("mock answers");
    req.messages = Arc::new(vec![
        OrnoChatMessage::tool_calls(first.tool_calls, first.reasoning),
        OrnoChatMessage::tool_result("c1", "file a"),
    ]);
    transport.complete(req).await.expect("mock answers");

    assistant_in_request(&server, 1).await
}

#[rstest]
#[case::deepseek_reasoning_content(
    "openai", "deepseek-v4",
    openai_call(&openai_message(&json!({"reasoning_content": "read it first"}))),
    "/reasoning_content", json!("read it first"),
)]
#[case::openrouter_reasoning_details(
    "openrouter", "deepseek/deepseek-v4.1-flash",
    openai_call(&openai_message(&json!({
        "reasoning": "read it first",
        "reasoning_details": [{"type": "reasoning.text", "text": "read it first", "index": 0}],
    }))),
    "/reasoning_details", json!([{"type": "reasoning.text", "text": "read it first", "index": 0}]),
)]
#[case::anthropic_signed_thinking(
    "anthropic", "claude-sonnet-4-6", anthropic_call(),
    "/content/0", json!({"type": "thinking", "thinking": "read it first", "signature": "sig"}),
)]
#[tokio::test]
async fn reasoning_goes_back_with_its_tool_calls(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] tool_turn: Value,
    #[case] pointer: &str,
    #[case] expected: Value,
) {
    let assistant = replayed_assistant(provider, model, tool_turn).await;
    assert_eq!(assistant.pointer(pointer), Some(&expected), "{assistant}");
}

#[tokio::test]
async fn a_turn_without_reasoning_sends_none() {
    let assistant =
        replayed_assistant("openai", "gpt-5", openai_call(&openai_message(&json!({})))).await;
    assert!(assistant.get("reasoning_content").is_none(), "{assistant}");
    assert!(assistant.get("reasoning_details").is_none(), "{assistant}");
}

#[test]
fn a_signature_on_text_is_not_replayed_with_calls() {
    let response = ChatResponse {
        content: genai::chat::MessageContent::from_parts(vec![
            genai::chat::ContentPart::ThoughtSignature("text-sig".into()),
            genai::chat::ContentPart::Text("let me look".into()),
            genai::chat::ContentPart::ThoughtSignature("call-sig".into()),
        ]),
        reasoning_content: None,
        model_iden: genai::ModelIden::new(genai::adapter::AdapterKind::Gemini, "gemini"),
        provider_model_iden: genai::ModelIden::new(genai::adapter::AdapterKind::Gemini, "gemini"),
        stop_reason: None,
        usage: genai::chat::Usage::default(),
        captured_raw_body: None,
        response_id: None,
    };

    assert_eq!(
        reasoning_from_genai(&response),
        vec![ReasoningPart::Signature {
            signature: "call-sig".into()
        }]
    );
}
