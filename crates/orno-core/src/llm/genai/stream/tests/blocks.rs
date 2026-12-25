//! Provider blocks assembled from stream events.

use super::*;

fn search_call_block() -> Value {
    json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "q"}})
}

fn tagged(data: Value) -> crate::llm::RawBlock {
    crate::llm::RawBlock {
        provider: "anthropic".into(),
        model: MODEL.into(),
        data,
    }
}

#[tokio::test]
async fn streamed_server_tool_blocks_match_the_complete_reply() {
    let equivalent = json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [
            {"type": "thinking", "thinking": "search first", "signature": "sig"},
            {"type": "text", "text": "Found "},
            search_call_block(),
            search_result_block(),
            {"type": "text", "text": "it."},
        ],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 5, "output_tokens": 4},
    });
    let server = MockServer::start().await;
    mount_stream(&server, searched_answer_stream(), 1).await;

    let (result, observer) = metered_stream(&server, "anthropic", MODEL).await;
    let stream_reply = result.expect("the mock streams a full message");
    let complete_reply = completed(equivalent).await;

    assert_eq!(
        stream_reply.raw_blocks,
        [tagged(search_call_block()), tagged(search_result_block())]
    );
    assert_eq!(stream_reply.raw_blocks, complete_reply.raw_blocks);
    assert!(
        complete_reply.reasoning.contains(&ReasoningPart::Text {
            text: "search first".into()
        }) && complete_reply
            .reasoning
            .contains(&ReasoningPart::Signature {
                signature: "sig".into()
            }),
        "a final reply keeps its signed thinking: {:?}",
        complete_reply.reasoning
    );
    assert_eq!(stream_reply.reasoning, complete_reply.reasoning);
    assert_eq!(stream_reply.content, "Found it.");
    assert_eq!(stream_reply.content, complete_reply.content);
    assert_eq!(observer.deltas.texts(), ["Found ", "it."]);
    assert_eq!(observer.deltas.reasoning().concat(), "search first");
    assert_eq!(observer.last_usage_per_attempt(), [Some((5, 4, 9))]);
    assert_eq!(usage_counts(&stream_reply), usage_counts(&complete_reply));
    server.verify().await;
}

// Block 2 opens and closes while block 1 is still streaming its input, so stop order is 2, 1.
#[tokio::test]
async fn interleaved_streamed_blocks_come_back_in_index_order() {
    let mut frames = vec![message_start(
        json!({"input_tokens": 5, "output_tokens": 1}),
    )];
    frames.extend(text_block(0, &["Found ", "it."]));
    frames.push(block_start(
        1,
        json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {}}),
    ));
    frames.push(block_delta(
        1,
        json!({"type": "input_json_delta", "partial_json": "{\"query\": "}),
    ));
    frames.push(block_start(2, search_result_block()));
    frames.push(block_stop(2));
    frames.push(block_delta(
        1,
        json!({"type": "input_json_delta", "partial_json": "\"q\"}"}),
    ));
    frames.push(block_stop(1));
    frames.extend(message_end("end_turn", json!({"output_tokens": 4})));
    let equivalent = json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [
            {"type": "text", "text": "Found it."},
            search_call_block(),
            search_result_block(),
        ],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 5, "output_tokens": 4},
    });

    let (stream_reply, texts) = streamed(sse(&frames)).await;
    let complete_reply = completed(equivalent).await;

    assert_eq!(texts, ["Found ", "it."]);
    assert_eq!(
        stream_reply.raw_blocks,
        [tagged(search_call_block()), tagged(search_result_block())]
    );
    assert_eq!(stream_reply.raw_blocks, complete_reply.raw_blocks);
}

fn search_call_start(id: &str) -> Value {
    json!({"type": "server_tool_use", "id": id, "name": "web_search", "input": {}})
}

fn query_delta(partial: &str) -> Value {
    json!({"type": "input_json_delta", "partial_json": partial})
}

// Bad or unfinished frames lose only their own block: text, usage and the blocks around
// them come through. A repeated start counts once, as does the open block it drops.
#[rstest]
#[case::input_without_its_stop_frame(
    vec![block_start(1, search_call_start("srvtoolu_2")), block_delta(1, query_delta("{\"query\": \"unfinished"))],
    Vec::new(),
    1,
)]
#[case::start_that_is_not_an_object(
    vec![block_start(1, json!(["server_tool_use"])), block_delta(1, query_delta("{}")), block_stop(1)],
    Vec::new(),
    1,
)]
#[case::start_without_a_type(
    vec![block_start(1, json!({"id": "srvtoolu_2", "input": {}})), block_stop(1)],
    Vec::new(),
    1,
)]
#[case::start_without_a_block(
    vec![("content_block_start", json!({"type": "content_block_start", "index": 1})), block_stop(1)],
    Vec::new(),
    1,
)]
#[case::input_that_is_not_an_object(
    vec![block_start(1, search_call_start("srvtoolu_2")), block_delta(1, query_delta("[\"q\"]")), block_stop(1)],
    Vec::new(),
    1,
)]
#[case::second_start_on_an_open_block(
    vec![block_start(1, search_call_start("srvtoolu_2")), block_start(1, search_call_start("srvtoolu_3")), block_stop(1)],
    Vec::new(),
    2,
)]
#[case::third_start_on_one_index(
    vec![
        block_start(1, search_call_start("srvtoolu_2")), block_start(1, search_call_start("srvtoolu_3")),
        block_start(1, search_call_start("srvtoolu_4")), block_stop(1),
    ],
    Vec::new(),
    3,
)]
#[case::modeled_start_on_an_open_native_block(
    vec![block_start(1, search_call_start("srvtoolu_2")), block_start(1, json!({"type": "text", "text": ""})), block_stop(1)],
    Vec::new(),
    2,
)]
#[case::second_completion_of_a_done_block(
    vec![
        block_start(1, search_call_start("srvtoolu_2")), block_stop(1),
        block_start(1, search_call_start("srvtoolu_3")), block_stop(1),
    ],
    vec![search_call_start("srvtoolu_2")],
    1,
)]
#[tokio::test]
async fn a_malformed_or_unfinished_streamed_block_is_left_out(
    #[case] bad: Vec<(&'static str, Value)>,
    #[case] kept: Vec<Value>,
    #[case] left_out: usize,
) {
    let mut frames = vec![message_start(
        json!({"input_tokens": 5, "output_tokens": 1}),
    )];
    frames.push(block_start(0, search_result_block()));
    frames.push(block_stop(0));
    frames.extend(bad);
    frames.extend(text_block(2, &["Found ", "it."]));
    frames.extend(message_end("end_turn", json!({"output_tokens": 4})));

    let (response, texts) = streamed(sse(&frames)).await;

    assert_eq!(texts, ["Found ", "it."]);
    assert_eq!(response.content, "Found it.");
    let expected: Vec<_> = std::iter::once(search_result_block())
        .chain(kept)
        .map(tagged)
        .collect();
    assert_eq!(response.raw_blocks, expected);
    assert_eq!(usage_counts(&response), Some((5, 4, 9, None, None, None)));
    let mut blocks = NativeBlocks::default();
    for (_, data) in &frames {
        blocks.record(data);
    }
    assert_eq!(blocks.left_out_at_end(), left_out);
}

fn recorded(frames: &[(&str, Value)]) -> (usize, usize) {
    let mut blocks = NativeBlocks::default();
    for (_, data) in frames {
        blocks.record(data);
    }
    (blocks.done.len(), blocks.left_out_at_end())
}

// A start the byte cap refuses closes its index, so a smaller restart there stays out.
#[rstest]
#[case::exact_fit(MAX_STREAMED_BLOCK_BYTES, false, (1, 0))]
#[case::one_byte_over_then_a_smaller_start(MAX_STREAMED_BLOCK_BYTES + 1, true, (0, 2))]
fn the_byte_cap_closes_the_index_it_refuses(
    #[case] size: usize,
    #[case] restart: bool,
    #[case] kept_and_left_out: (usize, usize),
) {
    let empty = json!({"type": "server_tool_use", "pad": ""})
        .to_string()
        .len();
    let big = json!({"type": "server_tool_use", "pad": "x".repeat(size - empty)});
    let mut frames = vec![block_start(1, big)];
    if restart {
        frames.push(block_start(1, search_call_start("srvtoolu_2")));
    }
    frames.push(block_stop(1));
    assert_eq!(recorded(&frames), kept_and_left_out);
}

// Refused indices have their own bound: a bad start costs no valid block its place, and
// once that bound fills no start is admitted, so an unrecorded refusal stays out too.
#[test]
fn refused_indices_are_bounded_apart_from_the_block_cap() {
    let valid = |index| {
        [
            block_start(index, search_call_start("srvtoolu")),
            block_stop(index),
        ]
    };
    let mut frames = vec![block_start(0, json!(["server_tool_use"]))];
    frames.extend((1..=64).flat_map(valid));
    assert_eq!(recorded(&frames), (64, 1));
    frames.extend(valid(65));
    assert_eq!(recorded(&frames), (64, 2));

    let mut frames: Vec<_> = (0..=64)
        .map(|index| block_start(index, json!([])))
        .collect();
    frames.extend(valid(64));
    assert_eq!(recorded(&frames), (0, 66));
}
