//! The token estimate of a request.

use crate::llm::ReasoningPart;

use super::*;

#[test]
fn estimator_counts_serialized_input_once() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task\nλ")
        .with_tools(vec![tool(
            "Read",
            json!({"type": "object", "title": "a\"b"}),
        )]);
    request.system = Some(Arc::from("System instruction"));
    let argument = json!({"path": "\\\"".repeat(32)});
    let mut history = turn(&["first", "second"], "result \"quoted\"");
    if let OrnoChatMessage::ToolCalls { calls, .. } = &mut history[0] {
        for call in calls {
            call.fn_arguments = argument.clone();
        }
    }
    request.messages = Arc::new(history);
    let argument_text = argument.to_string();
    let serialized = json!({
        "messages": [
            {"role": "system", "content": "System instruction"},
            {"role": "user", "content": "Original task\nλ"},
            {"role": "assistant", "content": "", "tool_calls": [
                {"type":"function","id":"first","function":{"name":"Read","arguments":argument_text}},
                {"type":"function","id":"second","function":{"name":"Read","arguments":argument_text}}
            ]},
            {"role": "tool", "tool_call_id": "second", "content": "result \"quoted\""},
            {"role": "tool", "tool_call_id": "first", "content": "result \"quoted\""}
        ],
        "tools": [{"type":"function","function":{
            "name":"Read","description":"Definition for Read",
            "parameters":{"type":"object","title":"a\"b"},"strict":false
        }}],
    });
    let expected = u32::try_from(serialized.to_string().len().div_ceil(4)).unwrap();
    assert_eq!(generic_tokens(&request), expected);
    assert!(matches!(
        generic_fit(&request, &settings(expected + 15), &["Read".into()], false),
        Err(ContextBudgetError::ProtectedInputOverflow { .. })
    ));
    assert_eq!(
        generic_fit(&request, &settings(expected + 16), &["Read".into()], false)
            .unwrap()
            .max_tokens,
        Some(16)
    );

    request.max_tokens = Some(200);
    assert_eq!(generic_tokens(&request), expected);
    request.messages = Arc::new(turn(&["first", "second"], "[redacted]"));
    assert!(generic_tokens(&request) < expected);
}

fn search_block() -> RawBlock {
    RawBlock {
        provider: "anthropic".into(),
        model: "fake-model".into(),
        data: json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1",
            "content": [{"type": "web_search_result", "url": "https://example.com/q"}]}),
    }
}

fn read_calls() -> OrnoChatMessage {
    let call = OrnoChatToolCall {
        call_id: "c1".into(),
        fn_name: "Read".into(),
        fn_arguments: json!({"path": "a"}),
    };
    OrnoChatMessage::tool_calls(vec![call], Vec::new())
}

#[rstest]
#[case::assistant(OrnoChatMessage::assistant("Found it."))]
#[case::tool_calls(read_calls())]
fn estimator_counts_raw_blocks(#[case] plain: OrnoChatMessage) {
    let mut with_raw = plain.clone();
    match &mut with_raw {
        OrnoChatMessage::Assistant { raw, .. } | OrnoChatMessage::ToolCalls { raw, .. } => {
            raw.push(search_block());
        },
        other => panic!("no raw blocks on {other:?}"),
    }

    assert_eq!(
        wire_input_bytes(&with_history(vec![with_raw])),
        wire_input_bytes(&with_history(vec![plain])) + search_block().data.to_string().len(),
    );
}

fn png() -> ImagePart {
    ImagePart {
        media_type: "image/png".into(),
        data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ".into(),
    }
}

#[rstest]
#[case::user(OrnoChatMessage::user("what is this?"))]
#[case::tool_result(OrnoChatMessage::tool_result("c1", "screenshot"))]
fn estimator_counts_image_base64_length(#[case] plain: OrnoChatMessage) {
    let mut with_image = plain.clone();
    match &mut with_image {
        OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => {
            images.push(png());
        },
        other => panic!("no images on {other:?}"),
    }

    assert_eq!(
        wire_input_bytes(&with_history(vec![with_image])),
        wire_input_bytes(&with_history(vec![plain])) + png().data.len(),
    );
}

fn with_history(messages: Vec<OrnoChatMessage>) -> LlmRequest {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
    request.messages = Arc::new(messages);
    request
}

#[test]
fn estimate_input_tokens_uses_the_given_estimator() {
    let request = LlmRequest::from_prompt("openai", "fake-model", "Task");

    assert_eq!(estimate_input_tokens(&request, &|_| 4000), 1000);
    assert_eq!(ContextFit::default().estimate(&request, &|_| 4000), 1000);
}

#[rstest]
#[case::openai("openai")]
#[case::anthropic("anthropic")]
#[case::ollama("ollama")]
#[case::custom("mycorp")]
fn generic_estimate_ignores_the_provider_name(#[case] provider: &str) {
    let mut request = LlmRequest::from_prompt(provider, "fake-model", "Original task")
        .with_tools(vec![tool("Read", json!({"type": "object"}))]);
    request.system = Some(Arc::from("System instruction"));
    request.messages = Arc::new(turn(&["first"], "result"));
    let mut openai = request.clone();
    openai.provider = Arc::from("openai");

    assert_eq!(wire_input_bytes(&request), wire_input_bytes(&openai));
}

const PROSE: &str = "Let me read the notes before answering.";

fn thinking() -> Vec<ReasoningPart> {
    vec![
        ReasoningPart::Text {
            text: "the notes say Friday, so answer Friday".into(),
        },
        ReasoningPart::Signature {
            signature: "sig-final".into(),
        },
    ]
}

fn history_bytes(message: OrnoChatMessage) -> usize {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "");
    request.messages = Arc::new(vec![message]);
    wire_input_bytes(&request)
}

fn prose_calls() -> Vec<OrnoChatToolCall> {
    vec![OrnoChatToolCall {
        call_id: "c1".into(),
        fn_name: "Read".into(),
        fn_arguments: json!({"path": "notes.txt"}),
    }]
}

#[test]
fn assistant_reasoning_counts_toward_the_wire_estimate() {
    let plain = history_bytes(OrnoChatMessage::Assistant {
        content: "Friday.".into(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    });
    let reasoned = history_bytes(OrnoChatMessage::Assistant {
        content: "Friday.".into(),
        reasoning: thinking(),
        raw: Vec::new(),
    });

    let reasoning: usize = thinking().iter().map(ReasoningPart::byte_len).sum();
    assert_eq!(
        reasoned,
        plain + reasoning,
        "{reasoned} must count exactly the {reasoning} reasoning bytes over {plain}"
    );
}

#[test]
fn tool_turn_prose_counts_toward_the_wire_estimate() {
    let silent = history_bytes(OrnoChatMessage::ToolCalls {
        calls: prose_calls(),
        content: String::new(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    });
    let explained = history_bytes(OrnoChatMessage::ToolCalls {
        calls: prose_calls(),
        content: PROSE.into(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    });

    assert_eq!(
        explained,
        silent + PROSE.len(),
        "{explained} must count exactly the {} prose bytes over {silent}",
        PROSE.len()
    );
}
