//! Provider blocks kept verbatim and returned only to their provider.

use super::*;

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
    use crate::agent::{Agent, LoopAgent};
    use crate::test_support::agent;

    let server = server_answering(plain("anthropic")).await;
    let (transport, template) = transport_and_request(&server, "anthropic", MODEL);
    let mut req = agent::request();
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
