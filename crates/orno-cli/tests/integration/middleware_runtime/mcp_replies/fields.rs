//! Rules for single JSON fields.

use super::*;

#[test]
fn mcp_reply_fields_protect_structured_content_without_a_text_copy() {
    let result = run_mcp_reply_fields("field_structured_only", Some("redact"));
    assert_protected_mcp_reply_fields(&result, true, &["structured neighbor"], false);
}

#[test]
fn mcp_reply_fields_protect_each_complete_json_block_and_text_copy() {
    let result = run_mcp_reply_fields("field_copies", Some("redact"));
    assert_protected_mcp_reply_fields(
        &result,
        true,
        &[
            "distinct structured neighbor",
            "structured neighbor",
            "distinct text copy neighbor",
            "text neighbor",
        ],
        true,
    );
}

#[test]
fn mcp_reply_fields_protect_an_exact_structured_content_text_copy() {
    let result = run_mcp_reply_fields("field_exact_copy", Some("redact"));
    assert_protected_mcp_reply_fields(
        &result,
        true,
        &["structured neighbor", "text neighbor"],
        true,
    );
}

#[test]
fn mcp_reply_fields_protect_tool_reported_json_errors() {
    let result = run_mcp_reply_fields("field_json_error", Some("redact"));
    assert_protected_mcp_reply_fields(&result, false, &["text neighbor"], true);
}

#[test]
fn mcp_reply_fields_protect_json_split_across_text_blocks() {
    for (mode, ok) in [("field_split", true), ("field_split_error", false)] {
        let result = run_mcp_reply_fields(mode, Some("redact"));
        assert_protected_mcp_reply_fields(&result, ok, &["text neighbor"], false);
        assert_mcp_reply_fields_blocked(mode);
    }
}

#[test]
fn mcp_reply_fields_cover_embedded_json_and_its_copies() {
    for (mode, ok, expected_count) in [
        ("field_embedded", true, 1),
        ("field_embedded_error", false, 1),
        ("field_embedded_duplicate", true, 2),
    ] {
        let pii = json!({
            "fields":[{"id":"fixture_embedded_id","pointer":"/private_id","action":"redact"}],
            "recognizers":[{
                "id":"fixture_multiline","kind":"regex","action":"redact",
                "pattern":r"\Afixture prose start\nfixture prose end"
            }]
        });
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii), false, 512);
        assert_protected_mcp_reply_fields(&result, ok, &["text neighbor"], false);
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
        for output in [
            completed["output_excerpt"].as_str().unwrap(),
            recorded["output_excerpt"].as_str().unwrap(),
            tool_result(&result.requests[1], "mcp-call"),
        ] {
            assert!(output.contains("safe intro") && output.contains("safe outro"));
            assert_eq!(output.matches("[REDACTED:FIELD]").count(), expected_count);
            if mode == "field_embedded_duplicate" {
                assert!(output.starts_with("[REDACTED:REGEX]\nsafe intro"));
            }
        }
        if mode == "field_embedded_duplicate" {
            result.excludes(&["fixture prose start", "fixture prose end"]);
        }
    }
    for mode in ["field_embedded", "field_embedded_error"] {
        assert_mcp_reply_fields_blocked(mode);
    }
}

#[test]
fn mcp_reply_fields_protect_tool_reported_structured_errors() {
    let result = run_mcp_reply_fields("field_structured_error", Some("redact"));
    assert_protected_mcp_reply_fields(&result, false, &["structured neighbor"], false);
}

#[test]
fn mcp_reply_fields_block_on_structured_content_with_safe_text() {
    assert_mcp_reply_fields_blocked("field_block_structured");
}

#[test]
fn mcp_reply_fields_block_on_later_json_block_with_safe_structured_content() {
    assert_mcp_reply_fields_blocked("field_block_later_text");
}

#[test]
fn mcp_reply_fields_block_json_tool_errors_before_any_excerpt_or_history() {
    assert_mcp_reply_fields_blocked("field_json_error");
}

#[test]
fn mcp_reply_fields_block_structured_tool_errors_before_any_excerpt_or_history() {
    assert_mcp_reply_fields_blocked("field_structured_error");
}

fn assert_mcp_reply_fields_blocked(mode: &str) {
    let result = run_mcp_reply_fields(mode, Some("block"));
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1, "{mode}");
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["call_id"], "mcp-call", "{mode}");
    assert_eq!(completed["ok"], false, "{mode}");
    assert_eq!(completed["output_excerpt"], "", "{mode}");
    result.excludes(&[
        "MCP_SYNTHETIC_STRUCTURED_ID",
        "MCP_SYNTHETIC_TEXT_ID",
        "structured neighbor",
        "clean structured neighbor",
        "safe earlier JSON neighbor",
        "text neighbor",
        "plain neighbor",
    ]);
}

#[test]
fn mcp_reply_fields_privacy_off_keeps_joined_text_and_distinct_structured_value() {
    let result = run_mcp_reply_fields("field_copies", None);
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    let expected = concat!(
        "plain neighbor\n",
        r#"{"private_id": "MCP_SYNTHETIC_STRUCTURED_ID", "label": "structured neighbor"}"#,
        "\n",
        r#"{"private_id": "MCP_SYNTHETIC_COPY_ID", "label": "distinct text copy neighbor"}"#,
        "\n",
        r#"{"private_id": "MCP_SYNTHETIC_TEXT_ID", "label": "text neighbor"}"#,
        "\n",
        r#"{"private_id":"MCP_SYNTHETIC_DISTINCT_STRUCTURED_ID","label":"distinct structured neighbor"}"#,
    );
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["ok"], true);
    assert_eq!(completed["output_excerpt"], expected);
    assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
    assert!(result.stderr.lines().any(|line| {
        line.contains(r#""target":"rmcp::service""#) && line.contains("MCP_SYNTHETIC_TEXT_ID")
    }));
}
