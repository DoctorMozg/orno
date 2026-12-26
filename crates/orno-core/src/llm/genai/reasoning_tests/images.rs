//! Images in user messages and tool results.

use super::*;

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

fn png() -> ImagePart {
    ImagePart {
        media_type: "image/png".into(),
        data: PNG.into(),
    }
}

fn anthropic_image() -> Value {
    json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}})
}

fn user_with_image() -> Vec<OrnoChatMessage> {
    vec![OrnoChatMessage::User {
        content: "what is this?".into(),
        images: vec![png()],
    }]
}

fn tool_result_history(images: Vec<ImagePart>) -> Vec<OrnoChatMessage> {
    let mut history = searched_tool_call_history(Vec::new(), Vec::new());
    history[1] = OrnoChatMessage::ToolResult {
        call_id: "c1".into(),
        content: "screenshot of a".into(),
        images,
    };
    history
}

/// Sends `history` to `provider` and returns the request body's last message.
async fn sent_last_message(provider: &str, model: &str, history: Vec<OrnoChatMessage>) -> Value {
    let server = server_answering(plain(provider)).await;
    let (transport, mut req) = transport_and_request(&server, provider, model);
    req.messages = Arc::new(history);
    transport.complete(req).await.expect("mock answers");
    let seen = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&seen[0].body).unwrap();
    body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .cloned()
        .unwrap_or_else(|| panic!("no messages in {body}"))
}

#[tokio::test]
async fn user_image_goes_to_anthropic_as_a_base64_image_block() {
    let message = sent_last_message("anthropic", MODEL, user_with_image()).await;

    assert_eq!(
        message,
        json!({"role": "user", "content": [
            {"type": "text", "text": "what is this?"},
            anthropic_image(),
        ]}),
    );
}

#[tokio::test]
async fn user_image_goes_to_openai_as_a_data_url() {
    let message = sent_last_message("openai", "gpt-5", user_with_image()).await;

    assert_eq!(
        message,
        json!({"role": "user", "content": [
            {"type": "text", "text": "what is this?"},
            {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{PNG}")}},
        ]}),
    );
}

#[tokio::test]
async fn tool_result_image_goes_to_anthropic_inside_the_tool_result_block() {
    let message = sent_last_message("anthropic", MODEL, tool_result_history(vec![png()])).await;

    assert_eq!(
        message,
        json!({"role": "user", "content": [{
            "type": "tool_result",
            "tool_use_id": "c1",
            "content": [{"type": "text", "text": "screenshot of a"}, anthropic_image()],
        }]}),
    );
}

#[tokio::test]
async fn text_only_tool_result_goes_to_anthropic_with_string_content() {
    let message = sent_last_message("anthropic", MODEL, tool_result_history(Vec::new())).await;

    assert_eq!(
        message,
        json!({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "c1", "content": "screenshot of a"},
        ]}),
    );
}

#[rstest]
#[case::openai("openai", "gpt-5")]
#[case::openrouter("openrouter", "deepseek/deepseek-v4.1-flash")]
#[tokio::test]
async fn tool_result_image_is_refused_before_reaching_another_provider(
    #[case] provider: &str,
    #[case] model: &str,
) {
    let server = server_answering(plain(provider)).await;
    let (transport, mut req) = transport_and_request(&server, provider, model);
    req.messages = Arc::new(tool_result_history(vec![png()]));

    let err = transport
        .complete(req)
        .await
        .expect_err("a tool-result image must not reach this provider");

    match err {
        LlmError::ConfigError(message) => {
            assert!(message.contains(&format!("`{provider}`")), "{message}");
            assert!(
                message.contains("does not accept images in tool results"),
                "{message}"
            );
        },
        other => panic!("expected ConfigError, got {other:?}"),
    }
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "no request may reach the provider"
    );
}
