use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::vocab::RetryPolicy;

#[test]
fn from_prompt_initializes_tools_to_empty_arc_vec() {
    // Default constructor invariant: a `from_prompt` request carries
    // an empty `Arc<Vec<OrnoChatTool>>`, never a `None` placeholder
    // or a stack-borrowed slice. Subsequent `Arc::clone(&tools)` in
    // the agent loop relies on this shape to cheaply hand the same
    // (empty) definitions to every iteration.
    let req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
    assert!(
        req.tools.is_empty(),
        "from_prompt must yield an empty tools list",
    );
    // A second clone of the request must share the same underlying
    // allocation — proves the field is genuinely `Arc<Vec<...>>` and
    // not, say, an inner `Vec` rebuilt on each clone.
    let cloned = req.clone();
    assert!(
        Arc::ptr_eq(&req.tools, &cloned.tools),
        "from_prompt's empty tools Arc must be shared by Clone",
    );
}

#[test]
fn with_tools_wraps_in_arc_and_replaces_existing() {
    // `with_tools` wraps the owned `Vec` in a fresh `Arc`, replacing
    // any prior tools.
    let tool = OrnoChatTool {
        name: "Bash".into(),
        description: "run a shell command".into(),
        schema: serde_json::json!({"type": "object"}),
    };
    let req = LlmRequest::from_prompt("openai", "gpt-5", "hi").with_tools(vec![tool.clone()]);

    assert_eq!(req.tools.len(), 1);
    assert_eq!(req.tools[0].name, "Bash");

    // Replacement semantics: a second call must drop the prior
    // contents, not append. Without this, a caller that re-uses an
    // `LlmRequest` builder would see stale tool defs leak into the
    // next request.
    let replaced = req.with_tools(vec![]);
    assert!(
        replaced.tools.is_empty(),
        "with_tools must replace the existing list, not append",
    );
}

#[test]
fn with_tools_arc_is_shared_across_clones() {
    // The `Arc` shape is load-bearing for the agent loop's
    // hot-path: every iteration clones the entire `LlmRequest` to
    // hand it to the transport, and a deep `Vec` clone on each
    // iteration would be O(n) over the schema list. `Arc::ptr_eq`
    // proves the bytes are not duplicated on `Clone`.
    let tools = vec![
        OrnoChatTool {
            name: "Bash".into(),
            description: "run".into(),
            schema: serde_json::json!({}),
        },
        OrnoChatTool {
            name: "Read".into(),
            description: "read".into(),
            schema: serde_json::json!({}),
        },
    ];
    let req = LlmRequest::from_prompt("openai", "gpt-5", "hi").with_tools(tools);

    let cloned = req.clone();
    assert!(
        Arc::ptr_eq(&req.tools, &cloned.tools),
        "Clone must share the tools allocation; otherwise every \
             agent-loop iteration deep-clones the schema list",
    );
}

#[test]
fn endpoint_override_hides_destination_and_credentials() {
    let endpoint = Arc::new(EndpointOverride {
        base_url: Some("https://proxy.example".into()),
        headers: BTreeMap::from([("Authorization".into(), "Bearer sk-live-1".into())]),
    });
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
    req.endpoint = Some(endpoint);

    let debug = format!("{req:?}");
    assert!(
        debug.contains("Authorization")
            && !debug.contains("sk-live-1")
            && !debug.contains("proxy.example"),
        "{debug}"
    );
    let wire = serde_json::to_string(&req).expect("serializes");
    assert!(
        !wire.contains("sk-live-1") && !wire.contains("proxy.example"),
        "{wire}"
    );
}

// Tapes key LLM calls by the serialized request, so the retry policy must stay off the wire.
#[test]
fn llm_request_retry_policy_leaves_the_wire_unchanged() {
    let mut req = LlmRequest::from_prompt("anthropic", "claude-sonnet-4-6", "hi");
    req.max_tokens = Some(64);
    let before = serde_json::to_string(&req).expect("serializes");

    req.retry = RetryPolicy {
        max_attempts: 7,
        base_delay_ms: 11,
        max_delay_ms: 1_300,
    };
    let after = serde_json::to_string(&req).expect("serializes");

    assert_eq!(after, before);
    assert!(!after.contains("max_attempts"), "{after}");
    let back: LlmRequest = serde_json::from_str(&after).expect("deserializes");
    assert_eq!(back.retry, RetryPolicy::default());
}

#[test]
fn text_response_leaves_every_other_field_empty() {
    let resp = LlmResponse::text("x");

    assert_eq!(resp.content, "x");
    assert!(resp.tool_calls.is_empty(), "tool_calls");
    assert!(resp.reasoning.is_empty(), "reasoning");
    assert!(resp.usage.is_none(), "usage");
    assert!(resp.finish_reason.is_none(), "finish_reason");
    assert!(resp.reported_usage.is_none(), "reported_usage");
}

#[test]
fn message_constructors_keep_the_wire_shape() {
    // Pin the exact keys so adding optional fields to these variants stays wire-compatible.
    let tool_result =
        serde_json::to_value(OrnoChatMessage::tool_result("c", "r")).expect("serializes");
    assert_eq!(
        tool_result,
        serde_json::json!({"role": "tool_result", "call_id": "c", "content": "r"})
    );
    let user = serde_json::to_value(OrnoChatMessage::user("u")).expect("serializes");
    assert_eq!(user, serde_json::json!({"role": "user", "content": "u"}));
}

fn server_tool_use() -> RawBlock {
    RawBlock {
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        data: serde_json::json!({"type": "server_tool_use", "id": "srvtoolu_1",
            "name": "web_search", "input": {"query": "q"}}),
    }
}

fn read_call() -> OrnoChatToolCall {
    OrnoChatToolCall {
        call_id: "c1".into(),
        fn_name: "Read".into(),
        fn_arguments: serde_json::json!({"path": "a"}),
    }
}

#[test]
fn constructors_without_raw_blocks_keep_the_wire_shape() {
    let assistant = serde_json::to_value(OrnoChatMessage::assistant("x")).expect("serializes");
    assert_eq!(
        assistant,
        serde_json::json!({"role": "assistant", "content": "x"})
    );
    let calls = serde_json::to_value(OrnoChatMessage::tool_calls(vec![read_call()], Vec::new()))
        .expect("serializes");
    assert_eq!(
        calls,
        serde_json::json!({"role": "tool_calls", "calls": [
            {"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}
        ]})
    );
}

#[test]
fn constructors_leave_raw_blocks_empty() {
    assert!(
        matches!(OrnoChatMessage::assistant("x"), OrnoChatMessage::Assistant { raw, .. } if raw.is_empty()),
        "assistant"
    );
    assert!(
        matches!(
            OrnoChatMessage::tool_calls(vec![read_call()], Vec::new()),
            OrnoChatMessage::ToolCalls { raw, .. } if raw.is_empty()
        ),
        "tool_calls"
    );
    assert!(
        LlmResponse::text("x").raw_blocks.is_empty(),
        "LlmResponse::text"
    );
    assert!(
        LlmResponse::tool_calls(vec![read_call()])
            .raw_blocks
            .is_empty(),
        "LlmResponse::tool_calls"
    );
}

#[test]
fn history_json_without_raw_parses_with_no_raw_blocks() {
    let message: OrnoChatMessage =
        serde_json::from_value(serde_json::json!({"role": "assistant", "content": "x"}))
            .expect("deserializes");

    assert!(
        matches!(&message, OrnoChatMessage::Assistant { content, raw, .. } if content == "x" && raw.is_empty()),
        "{message:?}"
    );
}

#[rstest::rstest]
#[case::assistant(serde_json::json!({
    "role": "assistant", "content": "Found it.",
    "raw": [serde_json::to_value(server_tool_use()).unwrap()],
}))]
#[case::tool_calls(serde_json::json!({
    "role": "tool_calls",
    "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}],
    "raw": [serde_json::to_value(server_tool_use()).unwrap()],
}))]
fn raw_blocks_round_trip(#[case] wire: serde_json::Value) {
    let message: OrnoChatMessage = serde_json::from_value(wire.clone()).expect("deserializes");

    let raw = match &message {
        OrnoChatMessage::Assistant { raw, .. } | OrnoChatMessage::ToolCalls { raw, .. } => raw,
        other => panic!("unexpected variant {other:?}"),
    };
    assert_eq!(raw.as_slice(), [server_tool_use()]);
    assert_eq!(serde_json::to_value(&message).expect("serializes"), wire);
}

#[test]
fn raw_block_serializes_its_tag_and_data_verbatim() {
    assert_eq!(
        serde_json::to_value(server_tool_use()).expect("serializes"),
        serde_json::json!({
            "provider": "anthropic",
            "model": "claude-sonnet-4-6",
            "data": {"type": "server_tool_use", "id": "srvtoolu_1",
                "name": "web_search", "input": {"query": "q"}},
        })
    );
}

#[test]
fn response_serializes_raw_blocks_only_when_present() {
    let plain = serde_json::to_value(LlmResponse::text("x")).expect("serializes");
    assert!(plain.get("raw_blocks").is_none(), "{plain}");

    let mut response = LlmResponse::text("x");
    response.raw_blocks = vec![server_tool_use()];
    let wire = serde_json::to_value(&response).expect("serializes");
    assert_eq!(
        wire["raw_blocks"],
        serde_json::json!([serde_json::to_value(server_tool_use()).unwrap()])
    );
    let back: LlmResponse = serde_json::from_value(wire).expect("deserializes");
    assert_eq!(back.raw_blocks, [server_tool_use()]);
}

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

#[rstest::rstest]
#[case::png("image/png")]
#[case::jpeg("image/jpeg")]
#[case::gif("image/gif")]
#[case::webp("image/webp")]
fn image_part_accepts_supported_media_types(#[case] media_type: &str) {
    let image = ImagePart::base64(media_type, PNG).expect("a supported media type");

    assert_eq!(image.media_type, media_type);
    assert_eq!(image.data, PNG);
}

#[rstest::rstest]
#[case::bmp("image/bmp")]
#[case::jpg_alias("image/jpg")]
#[case::svg("image/svg+xml")]
#[case::pdf("application/pdf")]
fn image_part_rejects_other_media_types(#[case] media_type: &str) {
    match ImagePart::base64(media_type, PNG) {
        Err(LlmError::ConfigError(message)) => {
            assert!(message.contains(media_type), "{message}");
        },
        other => panic!("expected ConfigError for {media_type}, got {other:?}"),
    }
}

#[test]
fn image_part_rejects_empty_data() {
    let result = ImagePart::base64("image/png", "");

    assert!(
        matches!(result, Err(LlmError::ConfigError(_))),
        "{result:?}"
    );
}

#[test]
fn text_only_messages_carry_no_images() {
    assert!(
        matches!(OrnoChatMessage::user("x"), OrnoChatMessage::User { images, .. } if images.is_empty()),
        "user"
    );
    assert!(
        matches!(OrnoChatMessage::tool_result("c", "r"), OrnoChatMessage::ToolResult { images, .. } if images.is_empty()),
        "tool_result"
    );
    let old: OrnoChatMessage =
        serde_json::from_value(serde_json::json!({"role": "user", "content": "x"}))
            .expect("deserializes");
    assert!(
        matches!(&old, OrnoChatMessage::User { content, images } if content == "x" && images.is_empty()),
        "{old:?}"
    );
}

#[rstest::rstest]
#[case::user(serde_json::json!({
    "role": "user", "content": "what is this?",
    "images": [{"media_type": "image/png", "data": PNG}],
}))]
#[case::tool_result(serde_json::json!({
    "role": "tool_result", "call_id": "c1", "content": "screenshot",
    "images": [{"media_type": "image/png", "data": PNG}],
}))]
fn images_round_trip(#[case] wire: serde_json::Value) {
    let message: OrnoChatMessage = serde_json::from_value(wire.clone()).expect("deserializes");

    let images = match &message {
        OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => images,
        other => panic!("unexpected variant {other:?}"),
    };
    assert_eq!(images.len(), 1, "{images:?}");
    assert_eq!(images[0].media_type, "image/png");
    assert_eq!(images[0].data, PNG);
    assert_eq!(serde_json::to_value(&message).expect("serializes"), wire);
}

// Conversation content field tests begin.
fn signed_thinking() -> Vec<ReasoningPart> {
    vec![
        ReasoningPart::Text {
            text: "the notes say Friday".into(),
        },
        ReasoningPart::Signature {
            signature: "sig-final".into(),
        },
    ]
}

#[rstest::rstest]
#[case::assistant_reasoning(serde_json::json!({
    "role": "assistant", "content": "Friday.",
    "reasoning": [
        {"type": "text", "text": "the notes say Friday"},
        {"type": "signature", "signature": "sig-final"},
    ],
    "raw": [serde_json::to_value(server_tool_use()).unwrap()],
}))]
#[case::tool_turn_prose(serde_json::json!({
    "role": "tool_calls",
    "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}],
    "content": "Let me read the notes first.",
    "reasoning": [
        {"type": "text", "text": "the notes say Friday"},
        {"type": "signature", "signature": "sig-final"},
    ],
    "raw": [serde_json::to_value(server_tool_use()).unwrap()],
}))]
fn reasoning_and_tool_turn_prose_round_trip(#[case] wire: serde_json::Value) {
    let message: OrnoChatMessage = serde_json::from_value(wire.clone()).expect("deserializes");

    match &message {
        OrnoChatMessage::Assistant {
            content,
            reasoning,
            raw,
        } => {
            assert_eq!(content, "Friday.");
            assert_eq!(reasoning, &signed_thinking());
            assert_eq!(raw.as_slice(), [server_tool_use()]);
        },
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            assert_eq!(calls.len(), 1, "{calls:?}");
            assert_eq!(content, "Let me read the notes first.");
            assert_eq!(reasoning, &signed_thinking());
            assert_eq!(raw.as_slice(), [server_tool_use()]);
        },
        other => panic!("unexpected variant {other:?}"),
    }
    assert_eq!(serde_json::to_value(&message).expect("serializes"), wire);
}

#[test]
fn legacy_messages_without_reasoning_or_prose_deserialize_empty() {
    let assistant: OrnoChatMessage =
        serde_json::from_value(serde_json::json!({"role": "assistant", "content": "x"}))
            .expect("deserializes");
    let calls: OrnoChatMessage = serde_json::from_value(serde_json::json!({
        "role": "tool_calls",
        "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": "a"}}],
        "reasoning": [{"type": "signature", "signature": "sig"}],
    }))
    .expect("deserializes");

    assert!(
        matches!(&assistant, OrnoChatMessage::Assistant { content, reasoning, raw }
            if content == "x" && reasoning.is_empty() && raw.is_empty()),
        "{assistant:?}"
    );
    assert!(
        matches!(&calls, OrnoChatMessage::ToolCalls { content, reasoning, raw, .. }
            if content.is_empty() && reasoning.len() == 1 && raw.is_empty()),
        "{calls:?}"
    );
}

#[test]
fn empty_reasoning_and_prose_keep_the_legacy_wire_shape() {
    let assistant = OrnoChatMessage::Assistant {
        content: "x".into(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    };
    let calls = OrnoChatMessage::ToolCalls {
        calls: vec![read_call()],
        content: String::new(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    };

    assert_eq!(
        serde_json::to_string(&assistant).expect("serializes"),
        r#"{"role":"assistant","content":"x"}"#
    );
    assert_eq!(
        serde_json::to_string(&calls).expect("serializes"),
        r#"{"role":"tool_calls","calls":[{"call_id":"c1","fn_name":"Read","fn_arguments":{"path":"a"}}]}"#
    );
}
// Conversation content field tests end.
