//! Transcripts continued with another model or provider.

use super::*;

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
                &crate::test_support::observer::RecordingObserver::default(),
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
