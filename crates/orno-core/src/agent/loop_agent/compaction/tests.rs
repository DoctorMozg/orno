use serde_json::{Value, json};

use super::prompt::summary_prompt;
use crate::llm::{OrnoChatMessage, OrnoChatToolCall, RawBlock};

fn raw(data: Value) -> RawBlock {
    RawBlock {
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        data,
    }
}

#[test]
fn summary_prompt_names_each_raw_block() {
    let evicted = vec![
        OrnoChatMessage::ToolCalls {
            calls: vec![OrnoChatToolCall {
                call_id: "c1".into(),
                fn_name: "Read".into(),
                fn_arguments: json!({"path": "a"}),
            }],
            content: String::new(),
            reasoning: Vec::new(),
            raw: vec![raw(json!({"type": "server_tool_use", "id": "srvtoolu_1"}))],
        },
        OrnoChatMessage::tool_result("c1", "file a"),
        OrnoChatMessage::Assistant {
            content: "Found it.".into(),
            reasoning: Vec::new(),
            raw: vec![raw(
                json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1"}),
            )],
        },
    ];

    let prompt = summary_prompt("search for q", &evicted);

    for line in [
        "RAW BLOCK server_tool_use",
        "RAW BLOCK web_search_tool_result",
        "TOOL CALL c1 Read",
        "ASSISTANT:\nFound it.",
    ] {
        assert!(prompt.contains(line), "missing {line:?} in {prompt}");
    }
}
