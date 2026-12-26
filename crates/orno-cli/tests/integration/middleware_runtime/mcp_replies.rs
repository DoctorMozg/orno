//! MCP replies under privacy rules.

mod feedback;
mod fields;
mod layout;

use super::*;

fn run_mcp_reply_fields(mode: &str, action: Option<&str>) -> Run {
    let policy = action.map(|action| {
        json!({"fields":[{
            "id":"fixture_reply_id","pointer":"/private_id","action":action
        }]})
    });
    let (result, _) = excerpted_mcp_run_with_cap(mode, None, policy, false, 512);
    result
}

fn assert_protected_mcp_reply_fields(
    result: &Run,
    ok: bool,
    json_labels: &[&str],
    expect_plain_neighbor: bool,
) {
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["call_id"], "mcp-call");
    assert_eq!(completed["ok"], ok);
    let excerpt = completed["output_excerpt"].as_str().unwrap();
    let retained = tool_result(&result.requests[1], "mcp-call");
    let history_payload = if ok {
        assert!(!retained.starts_with("error: "), "{retained}");
        retained
    } else {
        retained
            .strip_prefix("error: ")
            .expect("tool failure prefix")
    };
    for text in [excerpt, history_payload] {
        let blocks: Vec<Value> = text
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        for label in json_labels {
            assert!(
                blocks.iter().any(|block| {
                    block["label"] == *label && block["private_id"] == "[REDACTED:FIELD]"
                }),
                "missing protected JSON with label {label}: {text}"
            );
        }
        if expect_plain_neighbor {
            assert!(text.lines().any(|line| line == "plain neighbor"), "{text}");
        }
    }
    result.excludes(&[
        "MCP_SYNTHETIC_STRUCTURED_ID",
        "MCP_SYNTHETIC_DISTINCT_STRUCTURED_ID",
        "MCP_SYNTHETIC_TEXT_ID",
        "MCP_SYNTHETIC_COPY_ID",
    ]);
}
