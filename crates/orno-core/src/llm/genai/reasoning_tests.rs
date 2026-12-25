mod images;
mod providers;
mod raw_blocks;
mod round_trip;

use super::convert::reasoning_from_genai;
use super::test_support::{
    block_delta, block_start, block_stop, message_end, message_start, sse, text_block,
    thinking_block,
};
use super::*;
use crate::llm::{
    EndpointOverride, ImagePart, OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart,
};
use rstest::rstest;
use serde_json::{Value, json};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

fn openai_call(message: &Value) -> Value {
    json!({
        "model": "m",
        "choices": [{"index": 0, "message": message, "finish_reason": "tool_calls"}],
        "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
    })
}

fn openai_message(extra: &Value) -> Value {
    let mut message = json!({
        "role": "assistant", "content": null,
        "tool_calls": [{"id": "c1", "type": "function",
            "function": {"name": "Read", "arguments": "{\"path\":\"a\"}"}}],
    });
    message
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    message
}

fn plain(provider: &str) -> Value {
    if provider == "anthropic" {
        json!({
            "id": "msg_2", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "done"}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 2},
        })
    } else {
        openai_call(&json!({"role": "assistant", "content": "done"}))
    }
}

fn transport_and_request(
    server: &MockServer,
    provider: &str,
    model: &str,
) -> (GenAiTransport, LlmRequest) {
    let secrets = provider_api_key_env(provider)
        .map(|key| (key.to_string(), "loopback-key".to_string()))
        .into_iter()
        .collect();
    let transport = GenAiTransport::from_providers([provider], &secrets).unwrap();
    let mut req = LlmRequest::from_prompt(provider, model, "read a");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }));
    (transport, req)
}

/// The first assistant message in the body of the `index`-th request the server saw.
async fn assistant_in_request(server: &MockServer, index: usize) -> Value {
    let seen = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&seen[index].body).unwrap();
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "assistant")
        .cloned()
        .unwrap_or_else(|| panic!("no assistant message in {body}"))
}

const MODEL: &str = "claude-sonnet-4-6";

fn server_tool_use() -> Value {
    json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "q"}})
}

fn search_result() -> Value {
    json!({
        "type": "web_search_tool_result",
        "tool_use_id": "srvtoolu_1",
        "content": [{"type": "web_search_result", "url": "https://example.com/q",
            "title": "Q", "encrypted_content": "EqgfCioIARgB"}],
    })
}

fn read_call_block() -> Value {
    json!({"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}})
}

fn tagged(provider: &str, model: &str, data: Value) -> RawBlock {
    RawBlock {
        provider: provider.into(),
        model: model.into(),
        data,
    }
}

fn raw(data: Value) -> RawBlock {
    tagged("anthropic", MODEL, data)
}

/// Names a dated model, so a tag taken from the reply differs from one taken from the request.
fn anthropic_reply(content: &Value, stop_reason: &str) -> Value {
    json!({
        "id": "msg_1", "type": "message", "role": "assistant",
        "model": "claude-sonnet-4-6-20260101",
        "content": content, "stop_reason": stop_reason,
        "usage": {"input_tokens": 5, "output_tokens": 2},
    })
}

async fn server_answering(reply: Value) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(reply))
        .mount(&server)
        .await;
    server
}

fn searched_tool_call_history(
    reasoning: Vec<ReasoningPart>,
    raw: Vec<RawBlock>,
) -> Vec<OrnoChatMessage> {
    vec![
        OrnoChatMessage::ToolCalls {
            calls: vec![OrnoChatToolCall {
                call_id: "c1".into(),
                fn_name: "Read".into(),
                fn_arguments: json!({"path": "a"}),
            }],
            content: String::new(),
            reasoning,
            raw,
        },
        OrnoChatMessage::tool_result("c1", "file a"),
    ]
}

fn openrouter_details() -> Value {
    json!([
        {"type": "reasoning.text", "text": "read it first", "index": 0},
        {"type": "reasoning.encrypted", "data": "gAAAAB", "index": 1},
    ])
}
