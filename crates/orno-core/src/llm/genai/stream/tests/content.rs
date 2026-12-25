//! Text, tool calls and reasoning assembled from stream events.

use super::*;

fn tool_calls_json(response: &LlmResponse) -> Value {
    serde_json::to_value(&response.tool_calls).unwrap()
}

#[tokio::test]
async fn text_deltas_reach_the_observer_in_order_and_join_into_the_reply() {
    let mut frames = vec![
        message_start(json!({"input_tokens": 12, "output_tokens": 1})),
        block_start(0, json!({"type": "text", "text": ""})),
        block_delta(0, json!({"type": "text_delta", "text": "Good"})),
        // A heartbeat mid-stream carries no text, so it must not become a delta.
        ("ping", json!({"type": "ping"})),
        block_delta(0, json!({"type": "text_delta", "text": "bye, "})),
        block_delta(0, json!({"type": "text_delta", "text": "world"})),
        block_stop(0),
    ];
    frames.extend(message_end("end_turn", json!({"output_tokens": 5})));

    let (response, texts) = streamed(sse(&frames)).await;

    assert_eq!(texts, ["Good", "bye, ", "world"]);
    assert_eq!(response.content, "Goodbye, world");
    assert_eq!(usage_counts(&response), Some((12, 5, 17, None, None, None)));
    assert_eq!(response.finish_reason.as_deref(), Some("end_turn"));
    assert!(response.tool_calls.is_empty());
}

#[rstest]
#[case::split(&["{\"x\":", "1}"], "{\"x\":1}")]
#[case::empty(&[], "")]
#[tokio::test]
async fn streamed_anthropic_response_keeps_text_and_usage(
    #[case] chunks: &[&str],
    #[case] expected: &str,
) {
    let mut frames = vec![message_start(
        json!({"input_tokens": 12, "output_tokens": 1}),
    )];
    for (index, &chunk) in (0..).zip(chunks) {
        frames.extend(text_block(index, &[chunk]));
    }
    frames.extend(message_end("end_turn", json!({"output_tokens": 5})));

    let (response, texts) = streamed(sse(&frames)).await;

    assert_eq!(texts, chunks);
    assert_eq!(response.content, expected);
    assert_eq!(usage_counts(&response), Some((12, 5, 17, None, None, None)));
    assert_eq!(response.finish_reason.as_deref(), Some("end_turn"));
    assert!(response.tool_calls.is_empty());
}

#[rstest]
#[case::before(&["Let me ", "look."], "Let me look.")]
#[case::around(&["first", " ", "second"], "first second")]
#[tokio::test]
async fn streamed_tool_calls_preserve_prose_and_arguments(
    #[case] chunks: &[&str],
    #[case] expected: &str,
) {
    let mut frames = vec![message_start(
        json!({"input_tokens": 9, "output_tokens": 1}),
    )];
    frames.extend(text_block(0, &chunks[..2]));
    frames.extend(tool_block(
        1,
        "toolu_1",
        "Bash",
        &[
            "",
            "{\"command\": \"ls -la\", ",
            "\"opts\": {\"timeout\": 5}}",
        ],
    ));
    // A call without input deltas still has object arguments, not a string.
    frames.extend(tool_block(2, "toolu_2", "Respond", &[]));
    if !chunks[2..].is_empty() {
        frames.extend(text_block(3, &chunks[2..]));
    }
    frames.extend(message_end("tool_use", json!({"output_tokens": 20})));

    let (response, texts) = streamed(sse(&frames)).await;

    assert_eq!(
        tool_calls_json(&response),
        json!([
            {
                "call_id": "toolu_1",
                "fn_name": "Bash",
                "fn_arguments": {"command": "ls -la", "opts": {"timeout": 5}},
            },
            {"call_id": "toolu_2", "fn_name": "Respond", "fn_arguments": {}},
        ])
    );
    assert_eq!(response.finish_reason.as_deref(), Some("tool_use"));
    assert_eq!(response.content, expected);
    assert_eq!(texts, chunks);
}

#[tokio::test]
async fn tool_only_replies_keep_calls_without_inventing_prose() {
    let mut frames = vec![message_start(
        json!({"input_tokens": 5, "output_tokens": 1}),
    )];
    frames.extend(tool_block(0, "c1", "Read", &[r#"{"path":"a"}"#]));
    frames.extend(message_end("tool_use", json!({"output_tokens": 2})));
    let (stream_reply, texts) = streamed(sse(&frames)).await;
    let complete_reply = completed(json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [{"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}}],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 5, "output_tokens": 2},
    }))
    .await;

    assert!(texts.is_empty());
    for reply in [stream_reply, complete_reply] {
        assert!(reply.content.is_empty());
        assert_eq!(
            tool_calls_json(&reply),
            json!([{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}])
        );
    }
}

#[tokio::test]
async fn streamed_thinking_yields_the_same_reasoning_as_the_complete_path() {
    let mut frames = vec![message_start(
        json!({"input_tokens": 5, "output_tokens": 1}),
    )];
    frames.extend(thinking_block(0, &["read it ", "first"], "sig"));
    frames.push(block_start(
        1,
        json!({"type": "redacted_thinking", "data": "opaque-blob"}),
    ));
    frames.push(block_stop(1));
    frames.extend(text_block(2, &["first "]));
    frames.extend(tool_block(3, "c1", "Read", &["{\"path\":", "\"a\"}"]));
    frames.extend(text_block(4, &["second"]));
    frames.extend(message_end("tool_use", json!({"output_tokens": 2})));
    let equivalent = json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [
            {"type": "thinking", "thinking": "read it first", "signature": "sig"},
            {"type": "redacted_thinking", "data": "opaque-blob"},
            {"type": "text", "text": "first "},
            {"type": "tool_use", "id": "c1", "name": "Read", "input": {"path": "a"}},
            {"type": "text", "text": "second"},
        ],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 5, "output_tokens": 2},
    });

    let (stream_reply, _) = streamed(sse(&frames)).await;
    let complete_reply = completed(equivalent).await;

    // Guards against both paths agreeing on an empty or unsigned reasoning list.
    assert!(
        complete_reply
            .reasoning
            .contains(&ReasoningPart::Signature {
                signature: "sig".into()
            }),
        "{:?}",
        complete_reply.reasoning
    );
    assert_eq!(stream_reply.reasoning, complete_reply.reasoning);
    assert_eq!(stream_reply.content, "first second");
    assert_eq!(complete_reply.content, "first second");
    assert_eq!(
        tool_calls_json(&stream_reply),
        tool_calls_json(&complete_reply)
    );
}
