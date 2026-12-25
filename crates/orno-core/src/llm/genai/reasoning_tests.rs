use super::test_support::{
    block_delta, block_start, block_stop, message_end, message_start, sse, text_block,
    thinking_block,
};
use super::*;
use crate::llm::{ImagePart, OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart};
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

async fn anthropic_response(content: &Value, stop_reason: &str) -> LlmResponse {
    let server = server_answering(anthropic_reply(content, stop_reason)).await;
    let (transport, req) = transport_and_request(&server, "anthropic", MODEL);
    transport.complete(req).await.expect("mock answers")
}

/// Sends `history` to `provider` and returns the request body's first assistant message.
async fn sent_assistant(provider: &str, model: &str, history: Vec<OrnoChatMessage>) -> Value {
    let server = server_answering(plain(provider)).await;
    let (transport, mut req) = transport_and_request(&server, provider, model);
    req.messages = Arc::new(history);
    transport.complete(req).await.expect("mock answers");
    assistant_in_request(&server, 0).await
}

fn searched_history(raw: Vec<RawBlock>) -> Vec<OrnoChatMessage> {
    vec![
        OrnoChatMessage::user("search for q"),
        OrnoChatMessage::Assistant {
            content: "Found it.".into(),
            reasoning: Vec::new(),
            raw,
        },
        OrnoChatMessage::user("thanks"),
    ]
}

fn anthropic_search() -> Vec<RawBlock> {
    vec![raw(server_tool_use()), raw(search_result())]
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

#[rstest]
#[case::split(
    json!([{"type": "text", "text": "{\"x\":"}, {"type": "text", "text": "1}"}]),
    "{\"x\":1}"
)]
#[case::empty(json!([]), "")]
#[tokio::test]
async fn anthropic_response_keeps_text_and_usage(#[case] content: Value, #[case] expected: &str) {
    let response = anthropic_response(&content, "end_turn").await;

    assert_eq!(response.content, expected);
    assert_eq!(response.finish_reason.as_deref(), Some("end_turn"));
    assert!(response.tool_calls.is_empty());
    let usage = response.usage.expect("Anthropic reports usage");
    assert_eq!(
        (usage.input_tokens, usage.output_tokens, usage.total_tokens),
        (5, 2, 7)
    );
}

#[tokio::test]
async fn unknown_anthropic_blocks_are_kept_verbatim() {
    let response = anthropic_response(
        &json!([
            {"type": "text", "text": "Found "},
            server_tool_use(),
            search_result(),
            {"type": "text", "text": "it."},
        ]),
        "end_turn",
    )
    .await;

    assert_eq!(response.content, "Found it.");
    assert_eq!(
        response.raw_blocks,
        [raw(server_tool_use()), raw(search_result())]
    );
}

#[tokio::test]
async fn reasoning_blocks_stay_out_of_raw_blocks_on_a_tool_call_turn() {
    let redacted = json!({"type": "redacted_thinking", "data": "EuYBCkQYAiJA"});
    let response = anthropic_response(
        &json!([
            {"type": "thinking", "thinking": "search first", "signature": "sig"},
            redacted.clone(),
            server_tool_use(),
            {"type": "text", "text": "first "},
            {"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}},
            {"type": "text", "text": "second"},
        ]),
        "tool_use",
    )
    .await;

    assert_eq!(response.tool_calls.len(), 1, "{response:?}");
    let call = &response.tool_calls[0];
    assert_eq!(call.call_id, "c1");
    assert_eq!(call.fn_name, "Read");
    assert_eq!(call.fn_arguments, json!({"path": "a"}));
    assert_eq!(response.finish_reason.as_deref(), Some("tool_use"));
    assert_eq!(response.content, "first second");
    assert_eq!(response.raw_blocks, [raw(server_tool_use())]);
    assert!(
        response.reasoning.contains(&ReasoningPart::Text {
            text: "search first".into()
        }),
        "thinking text missing from {:?}",
        response.reasoning,
    );
    assert!(
        response
            .reasoning
            .contains(&ReasoningPart::Block { data: redacted }),
        "redacted block missing from {:?}",
        response.reasoning,
    );
}

// A final answer skips the tool-call reasoning path, so thinking needs its own case here.
#[rstest]
#[case::text_only(json!([{"type": "text", "text": "plain"}]))]
#[case::extended_thinking(json!([
    {"type": "thinking", "thinking": "answer directly", "signature": "sig"},
    {"type": "redacted_thinking", "data": "EuYBCkQYAiJA"},
    {"type": "text", "text": "plain"},
]))]
#[tokio::test]
async fn a_reply_without_unknown_blocks_has_no_raw_blocks(#[case] content: Value) {
    let response = anthropic_response(&content, "end_turn").await;

    assert_eq!(response.content, "plain");
    assert!(response.raw_blocks.is_empty(), "{response:?}");
}

fn openrouter_details() -> Value {
    json!([
        {"type": "reasoning.text", "text": "read it first", "index": 0},
        {"type": "reasoning.encrypted", "data": "gAAAAB", "index": 1},
    ])
}

// Final reply reasoning details test begins.
// genai keeps `reasoning_details` entries as custom parts, the same way it keeps unknown blocks.
#[rstest]
#[case::tool_call_turn(
    openai_message(&json!({"reasoning_details": openrouter_details()})),
    openrouter_details(),
)]
#[case::final_turn(
    json!({"role": "assistant", "content": "plain", "reasoning_details": openrouter_details()}),
    openrouter_details(),
)]
#[tokio::test]
async fn openrouter_reasoning_details_stay_out_of_raw_blocks(
    #[case] message: Value,
    #[case] reasoning_blocks: Value,
) {
    let server = server_answering(openai_call(&message)).await;
    let (transport, req) =
        transport_and_request(&server, "openrouter", "deepseek/deepseek-v4.1-flash");

    let response = transport.complete(req).await.expect("mock answers");

    assert!(response.raw_blocks.is_empty(), "{response:?}");
    let kept: Vec<Value> = response
        .reasoning
        .iter()
        .filter_map(|part| match part {
            ReasoningPart::Block { data } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(Value::Array(kept), reasoning_blocks);
}
// Final reply reasoning details test ends.

#[tokio::test]
async fn raw_blocks_go_back_to_their_own_provider_before_the_text() {
    let assistant = sent_assistant("anthropic", MODEL, searched_history(anthropic_search())).await;

    assert_eq!(
        assistant["content"],
        json!([server_tool_use(), search_result(), {"type": "text", "text": "Found it."}]),
    );
}

// genai's Anthropic wire echoes every custom part, so only Orno's provider filter
// decides here. A lone text part goes out as a plain string.
#[rstest]
#[case::assistant_from_openai(
    searched_history(vec![tagged("openai", "gpt-5", server_tool_use())]),
    json!("Found it."),
)]
#[case::assistant_from_bedrock(
    searched_history(vec![
        tagged("bedrock", "anthropic.claude-sonnet-4-6", server_tool_use()),
        tagged("bedrock", "anthropic.claude-sonnet-4-6", search_result()),
    ]),
    json!("Found it."),
)]
#[case::tool_calls_from_openai(
    searched_tool_call_history(Vec::new(), vec![tagged("openai", "gpt-5", server_tool_use())]),
    json!([read_call_block()]),
)]
#[case::tool_calls_from_bedrock(
    searched_tool_call_history(
        Vec::new(),
        vec![tagged("bedrock", "anthropic.claude-sonnet-4-6", server_tool_use())],
    ),
    json!([read_call_block()]),
)]
#[case::mixed_providers(
    searched_history(vec![
        raw(server_tool_use()),
        tagged("bedrock", "anthropic.claude-sonnet-4-6", search_result()),
    ]),
    json!([server_tool_use(), {"type": "text", "text": "Found it."}]),
)]
#[case::same_provider_other_model(
    searched_history(vec![
        tagged("anthropic", "claude-opus-4-1", server_tool_use()),
        tagged("anthropic", "claude-opus-4-1", search_result()),
    ]),
    json!([server_tool_use(), search_result(), {"type": "text", "text": "Found it."}]),
)]
#[tokio::test]
async fn anthropic_gets_only_blocks_tagged_anthropic(
    #[case] history: Vec<OrnoChatMessage>,
    #[case] content: Value,
) {
    let assistant = sent_assistant("anthropic", MODEL, history).await;

    assert_eq!(assistant["content"], content);
}

// genai's OpenAI wire drops non-reasoning custom parts on its own, so this is a smoke check.
#[rstest]
#[case::assistant(searched_history(anthropic_search()), "Found it.")]
#[case::tool_calls(
    searched_tool_call_history(Vec::new(), vec![raw(server_tool_use())]),
    "Read"
)]
#[tokio::test]
async fn raw_blocks_never_reach_another_provider(
    #[case] history: Vec<OrnoChatMessage>,
    #[case] kept: &str,
) {
    let assistant = sent_assistant("openai", "gpt-5", history).await;

    let sent = assistant.to_string();
    assert!(sent.contains(kept), "{kept} missing from {sent}");
    for trace in ["srvtoolu_1", "server_tool_use", "web_search_tool_result"] {
        assert!(!sent.contains(trace), "{trace} leaked into {sent}");
    }
}

#[tokio::test]
async fn tool_call_turn_sends_reasoning_then_raw_blocks_then_calls() {
    let history = searched_tool_call_history(
        vec![
            ReasoningPart::Signature {
                signature: "sig".into(),
            },
            ReasoningPart::Text {
                text: "search first".into(),
            },
        ],
        vec![raw(server_tool_use())],
    );

    let assistant = sent_assistant("anthropic", MODEL, history).await;

    assert_eq!(
        assistant["content"],
        json!([
            {"type": "thinking", "thinking": "search first", "signature": "sig"},
            server_tool_use(),
            read_call_block(),
        ]),
    );
}

struct AppendWireMarker;

#[async_trait::async_trait]
impl crate::middleware::MiddlewareStage for AppendWireMarker {
    fn name(&self) -> &'static str {
        "append_wire_marker"
    }

    async fn on_request(
        &self,
        stage: crate::middleware::StageRequest<'_>,
    ) -> crate::middleware::StageOutcome {
        Arc::make_mut(&mut stage.request.messages).push(OrnoChatMessage::user("wire marker"));
        crate::middleware::StageOutcome::Continue
    }
}

#[tokio::test]
async fn appended_stage_text_follows_unchanged_signed_seeded_thinking() {
    use crate::agent::loop_agent::tests::helpers;
    use crate::agent::{Agent, LoopAgent};

    let server = server_answering(plain("anthropic")).await;
    let (transport, template) = transport_and_request(&server, "anthropic", MODEL);
    let mut req = helpers::request();
    req.provider = template.provider;
    req.model = template.model;
    req.endpoint = template.endpoint;
    req.history = vec![
        OrnoChatMessage::user("earlier task"),
        OrnoChatMessage::Assistant {
            content: "earlier answer".into(),
            reasoning: vec![
                ReasoningPart::Signature {
                    signature: "original signature".into(),
                },
                ReasoningPart::Text {
                    text: "original thought".into(),
                },
            ],
            raw: Vec::new(),
        },
    ];
    LoopAgent::with_defaults(
        Arc::new(transport),
        Arc::new(crate::events::InMemorySink::new()),
    )
    .with_middleware_stage(Arc::new(AppendWireMarker))
    .run("run_test", "n", req)
    .await
    .result
    .expect("mock answers");

    let seen = server.received_requests().await.unwrap();
    assert_eq!(seen.len(), 1);
    let body: Value = serde_json::from_slice(&seen[0].body).unwrap();
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(
        messages[1]["content"][0],
        json!({
            "type": "thinking", "thinking": "original thought", "signature": "original signature"
        })
    );
    assert_eq!(messages.last().unwrap()["role"], "user");
    assert_eq!(messages.last().unwrap()["content"], "wire marker");
}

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

// Conversation content echo tests begin.
const PROSE: &str = "Let me read the notes.";
const ANSWER: &str = "Checking. Friday.";

// Each turn's text sits on both sides of two native blocks; it comes back joined in wire order.
fn tool_turn_content() -> Value {
    json!([
        {"type": "thinking", "thinking": "read the notes first", "signature": "sig-tool"},
        {"type": "text", "text": "Let me "},
        server_tool_use(),
        search_result(),
        {"type": "text", "text": "read the notes."},
        read_call_block(),
    ])
}

fn final_turn_content() -> Value {
    json!([
        {"type": "thinking", "thinking": "the notes say Friday", "signature": "sig-final"},
        {"type": "text", "text": "Checking. "},
        server_tool_use(),
        search_result(),
        {"type": "text", "text": "Friday."},
    ])
}

/// The SSE frames Anthropic streams for a reply made of `content` blocks.
fn anthropic_sse(content: &Value, stop_reason: &str) -> String {
    let mut frames = vec![message_start(
        json!({"input_tokens": 5, "output_tokens": 1}),
    )];
    for (index, block) in (0..).zip(content.as_array().unwrap()) {
        let text = |key: &str| block[key].as_str().unwrap().to_owned();
        match block["type"].as_str().unwrap() {
            "thinking" => frames.extend(thinking_block(
                index,
                &[&text("thinking")],
                &text("signature"),
            )),
            "text" => frames.extend(text_block(index, &[&text("text")])),
            "tool_use" | "server_tool_use" => {
                let mut start = block.clone();
                start["input"] = json!({});
                let partial = block["input"].to_string();
                frames.push(block_start(index, start));
                frames.push(block_delta(
                    index,
                    json!({"type": "input_json_delta", "partial_json": partial}),
                ));
                frames.push(block_stop(index));
            },
            _ => frames.extend([block_start(index, block.clone()), block_stop(index)]),
        }
    }
    frames.extend(message_end(stop_reason, json!({"output_tokens": 2})));
    sse(&frames)
}

/// One Anthropic reply of `content`, completed or streamed, as the transport returns it.
async fn anthropic_reply_via(streamed: bool, content: &Value, stop_reason: &str) -> LlmResponse {
    let server = MockServer::start().await;
    let template = if streamed {
        ResponseTemplate::new(200)
            .set_body_raw(anthropic_sse(content, stop_reason), "text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(anthropic_reply(content, stop_reason))
    };
    Mock::given(method("POST"))
        .respond_with(template)
        .expect(1)
        .mount(&server)
        .await;
    let (transport, req) = transport_and_request(&server, "anthropic", MODEL);
    let reply = if streamed {
        transport
            .stream(
                req,
                &crate::llm::stream::tests::RecordingObserver::default(),
            )
            .await
    } else {
        transport.complete(req).await
    };
    reply.expect("mock answers")
}

/// The conversation a tool turn and a final answer leave, built from the replies as received.
async fn reasoned_history(streamed: bool) -> Vec<OrnoChatMessage> {
    let tool = anthropic_reply_via(streamed, &tool_turn_content(), "tool_use").await;
    let answer = anthropic_reply_via(streamed, &final_turn_content(), "end_turn").await;
    assert_eq!(tool.content, PROSE, "streamed={streamed}");
    assert_eq!(answer.content, ANSWER, "streamed={streamed}");
    assert_eq!(tool.tool_calls.len(), 1, "streamed={streamed}");
    assert_eq!(answer.tool_calls.len(), 0, "streamed={streamed}");
    vec![
        OrnoChatMessage::user("When do we ship?"),
        OrnoChatMessage::ToolCalls {
            calls: tool.tool_calls,
            content: tool.content,
            reasoning: tool.reasoning,
            raw: tool.raw_blocks,
        },
        OrnoChatMessage::tool_result("c1", "ship on Friday"),
        OrnoChatMessage::Assistant {
            content: answer.content,
            reasoning: answer.reasoning,
            raw: answer.raw_blocks,
        },
        OrnoChatMessage::user("And the week after?"),
    ]
}

/// Every assistant message in the body of the first request `provider` receives for `history`.
async fn sent_assistants(provider: &str, model: &str, history: Vec<OrnoChatMessage>) -> Vec<Value> {
    let server = server_answering(plain(provider)).await;
    let (transport, mut req) = transport_and_request(&server, provider, model);
    req.prompt = "".into();
    req.messages = Arc::new(history);
    transport.complete(req).await.expect("mock answers");
    let seen = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&seen[0].body).unwrap();
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "assistant")
        .cloned()
        .collect()
}

fn thinking_and_rest(content: &Value) -> (Vec<Value>, Vec<Value>) {
    content
        .as_array()
        .unwrap_or_else(|| panic!("content blocks expected, got {content}"))
        .iter()
        .cloned()
        .partition(|block| block["type"] == "thinking")
}

#[rstest]
#[case::completed(false)]
#[case::streamed(true)]
#[tokio::test]
async fn replies_keep_reasoning_prose_and_raw_blocks_tagged_with_the_request_model(
    #[case] streamed: bool,
) {
    let history = reasoned_history(streamed).await;

    let OrnoChatMessage::ToolCalls {
        content,
        reasoning,
        raw: blocks,
        ..
    } = &history[1]
    else {
        panic!("{:?}", history[1]);
    };
    assert_eq!(content, PROSE);
    assert!(
        reasoning.contains(&ReasoningPart::Text {
            text: "read the notes first".into()
        }),
        "{reasoning:?}"
    );
    assert_eq!(
        blocks.as_slice(),
        [raw(server_tool_use()), raw(search_result())]
    );
    let OrnoChatMessage::Assistant {
        reasoning,
        raw: blocks,
        ..
    } = &history[3]
    else {
        panic!("{:?}", history[3]);
    };
    assert!(
        reasoning.contains(&ReasoningPart::Text {
            text: "the notes say Friday".into()
        }) && reasoning.contains(&ReasoningPart::Signature {
            signature: "sig-final".into()
        }),
        "{reasoning:?}"
    );
    assert_eq!(
        blocks.as_slice(),
        [raw(server_tool_use()), raw(search_result())]
    );
}

#[rstest]
#[case::completed(false)]
#[case::streamed(true)]
#[tokio::test]
async fn same_provider_other_model_gets_reasoning_prose_and_raw_blocks_back(
    #[case] streamed: bool,
) {
    let history = reasoned_history(streamed).await;

    let assistants = sent_assistants("anthropic", "claude-opus-4-1", history).await;

    let [tool_turn, answer] = assistants.as_slice() else {
        panic!("two assistant turns expected: {assistants:?}");
    };
    let (thinking, rest) = thinking_and_rest(&tool_turn["content"]);
    assert_eq!(
        thinking,
        [json!({"type": "thinking", "thinking": "read the notes first", "signature": "sig-tool"})]
    );
    assert_eq!(
        rest,
        [
            server_tool_use(),
            search_result(),
            json!({"type": "text", "text": PROSE}),
            read_call_block()
        ]
    );
    let (thinking, rest) = thinking_and_rest(&answer["content"]);
    assert_eq!(
        thinking,
        [json!({"type": "thinking", "thinking": "the notes say Friday", "signature": "sig-final"})]
    );
    assert_eq!(
        rest,
        [
            server_tool_use(),
            search_result(),
            json!({"type": "text", "text": ANSWER})
        ]
    );
}

#[rstest]
#[case::completed(false)]
#[case::streamed(true)]
#[tokio::test]
async fn another_provider_gets_the_prose_without_reasoning_or_raw_blocks(#[case] streamed: bool) {
    let history = reasoned_history(streamed).await;

    let assistants = sent_assistants("openai", "gpt-5", history).await;

    let sent = Value::Array(assistants).to_string();
    for kept in [PROSE, ANSWER, "Read"] {
        assert!(sent.contains(kept), "{kept} missing from {sent}");
    }
    for trace in [
        "srvtoolu_1",
        "server_tool_use",
        "web_search_tool_result",
        "EqgfCioIARgB",
        "reasoning_content",
        "reasoning_details",
        "read the notes first",
        "the notes say Friday",
    ] {
        assert!(!sent.contains(trace), "{trace} leaked into {sent}");
    }
}

// Every request here goes to the mock through a base URL override; a stock
// endpoint is covered by `stock_openai_gets_no_reasoning_details` in `convert`.
#[rstest]
#[case::openai_gateway_same_endpoint(("openai", "gpt-5"), None, ("openai", "gpt-5"), true)]
#[case::openrouter_other_model(
    ("openrouter", "deepseek/deepseek-v4.1-flash"),
    None,
    ("openrouter", "openai/gpt-5"),
    true,
)]
#[case::openrouter_turn_to_an_openai_gateway(
    ("openrouter", "deepseek/deepseek-v4.1-flash"),
    Some(tagged("openrouter", "deepseek/deepseek-v4.1-flash", server_tool_use())),
    ("openai", "gpt-5"),
    false,
)]
#[tokio::test]
async fn reasoning_details_go_back_to_the_provider_that_returned_them(
    #[case] source: (&str, &str),
    #[case] tag: Option<RawBlock>,
    #[case] target: (&str, &str),
    #[case] kept: bool,
) {
    let reply =
        json!({"role": "assistant", "content": "plain", "reasoning_details": openrouter_details()});
    let server = server_answering(openai_call(&reply)).await;
    let (transport, req) = transport_and_request(&server, source.0, source.1);
    let answer = transport.complete(req).await.expect("mock answers");
    let history = vec![
        OrnoChatMessage::user("q"),
        OrnoChatMessage::Assistant {
            content: answer.content,
            reasoning: answer.reasoning,
            raw: answer.raw_blocks.into_iter().chain(tag).collect(),
        },
        OrnoChatMessage::user("next"),
    ];

    let (transport, mut req) = transport_and_request(&server, target.0, target.1);
    req.messages = Arc::new(history);
    transport.complete(req).await.expect("mock answers");
    let assistant = assistant_in_request(&server, 1).await;

    assert_eq!(assistant["content"], "plain", "{assistant}");
    let details = kept.then(openrouter_details);
    assert_eq!(
        assistant.get("reasoning_details"),
        details.as_ref(),
        "{assistant}"
    );
    if !kept {
        assert!(assistant.get("reasoning_content").is_none(), "{assistant}");
    }
}

// Conversation content echo tests end.
