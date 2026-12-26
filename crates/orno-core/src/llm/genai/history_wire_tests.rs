use std::sync::Arc;

use rstest::rstest;
use serde_json::Value;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::test_support::{SONNET, answer, request_to, transport_for};
use crate::llm::{LlmTransport, OrnoChatMessage};

/// Text of a wire message, whether its content is a string or a list of blocks.
fn text_of(message: &Value) -> String {
    match &message["content"] {
        Value::String(text) => text.clone(),
        Value::Array(blocks) => blocks
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect(),
        _ => String::new(),
    }
}

#[rstest]
#[case::openai("openai", "gpt-5", "/v1", "/v1/chat/completions")]
#[case::openrouter("openrouter", "openai/gpt-5", "/v1", "/v1/chat/completions")]
#[case::anthropic("anthropic", SONNET, "/v1", "/v1/messages")]
#[case::ollama("ollama", "local", "", "/api/chat")]
#[tokio::test]
async fn empty_prompt_sends_the_new_turn_once(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] base_path: &str,
    #[case] route: &str,
) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(route))
        .respond_with(ResponseTemplate::new(200).set_body_json(answer(provider)))
        .expect(1)
        .mount(&server)
        .await;
    let mut req = request_to(&server, provider, model);
    Arc::make_mut(req.endpoint.as_mut().unwrap()).base_url =
        Some(format!("{}{base_path}", server.uri()));
    req.prompt = Arc::from("");
    req.messages = Arc::new(vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::assistant("b"),
        OrnoChatMessage::user("say hi"),
    ]);

    transport_for(provider)
        .complete(req)
        .await
        .expect("answered");

    let body: Value = server.received_requests().await.unwrap()[0]
        .body_json()
        .unwrap();
    let messages = body["messages"].as_array().expect("a messages array");
    let users: Vec<String> = messages
        .iter()
        .filter(|m| m["role"] == "user")
        .map(text_of)
        .collect();
    assert_eq!(users, ["a", "say hi"], "{body}");
    let last = messages.last().unwrap();
    assert_eq!(
        (last["role"].as_str(), text_of(last).as_str()),
        (Some("user"), "say hi")
    );
}
