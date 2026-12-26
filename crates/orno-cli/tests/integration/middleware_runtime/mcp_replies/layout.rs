//! How replies are laid out and checked as JSON.

use super::*;

#[test]
fn mcp_structured_result_keeps_layout_with_and_without_privacy() {
    for (mode, expected) in [
        (
            "layout_copy",
            "  preserved prose  \n { \"b\": 2, \"a\": 1 }  ",
        ),
        (
            "layout_distinct",
            "  preserved prose  \n { \"b\": 2, \"a\": 1 }  \n{\"a\":3}",
        ),
    ] {
        for private in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let upstream = Upstream::start();
            let mut plan = mcp_plan(&upstream.url, dir.path(), mode);
            if private {
                plan["middleware"] = json!({"pii":{"recognizers":[
                    {"id":"email","kind":"email","action":"redact"}
                ]}});
            }
            let result = run(
                upstream,
                &plan,
                vec![
                    tool("layout", "mcp_fake_echo", &json!({"message":"hi"})),
                    text("done", 4, 2),
                ],
                dir.path(),
            );
            result.require_success();
            assert_eq!(
                result.events("mcp_tool_call_completed")[0]["output_excerpt"],
                expected,
                "{mode}, privacy = {private}"
            );
        }
    }
}

#[test]
fn mcp_reply_regression_ambiguous() {
    assert_mcp_reply_layout(
        "layout_ambiguous",
        false,
        Some("{\"x\":1,\"x\":2}\n{\"a\":1}"),
    );
}

#[test]
fn mcp_reply_regression_ambiguous_private() {
    assert_mcp_reply_layout("layout_ambiguous", true, None);
}

#[test]
fn mcp_reply_regression_precise_plain() {
    assert_mcp_reply_layout(
        "layout_precision",
        false,
        Some("{\"amount\":1.00000000000000001}\n{\"amount\":1.0}"),
    );
}

#[test]
fn mcp_reply_regression_precise_private() {
    assert_mcp_reply_layout(
        "layout_precision",
        true,
        Some("{\"amount\":1.00000000000000001}\n{\"amount\":1.0}"),
    );
}

#[test]
fn mcp_reply_regression_equal_plain() {
    assert_mcp_reply_layout("layout_equal", false, Some(r#"{"amount":1.00}"#));
}

#[test]
fn mcp_reply_regression_equal_private() {
    assert_mcp_reply_layout("layout_equal", true, Some(r#"{"amount":1.00}"#));
}

#[test]
fn mcp_reply_regression_redacted() {
    assert_mcp_reply_layout(
        "layout_redacted",
        true,
        Some("{\"id\":\"[REDACTED:FIELD]\"}\n{\"id\":\"[REDACTED:FIELD]\"}"),
    );
}

#[test]
fn mcp_reply_regression_true_copy() {
    assert_mcp_reply_layout(
        "layout_true_copy",
        true,
        Some(r#"{"id":"[REDACTED:FIELD]"}"#),
    );
}

#[test]
fn mcp_reply_regression_compact() {
    assert_mcp_reply_layout(
        "layout_compact",
        true,
        Some(
            "{\n  \"amount\": 1.00000000000000001,\n  \"nested\" : { \"keep\" : [ 1, 2 ] },\n  \"label\": \"[REDACTED:REGEX]\"\n}\n{\n  \"other\" : 42\n}",
        ),
    );
}

fn assert_mcp_reply_layout(mode: &str, private: bool, expected: Option<&str>) {
    let pii = private.then(|| {
        json!({
            "fields":[{"id":"fixture_id","pointer":"/id","action":"redact"}],
            "recognizers":[{
                "id":"fixture_escape","kind":"regex","action":"redact",
                "pattern":r"\\nMCP_SYNTHETIC_RENDER_MARKER"
            }]
        })
    });
    let (result, _) = excerpted_mcp_run_with_cap(mode, None, pii, false, 512);
    if let Some(expected) = expected {
        result.require_success();
        assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
    } else {
        result.require_privacy_failure();
        assert_eq!(result.requests.len(), 1);
    }
}

#[test]
fn mcp_reply_checks_original_json_layout_before_rendering() {
    for mode in ["field_split", "field_split_error", "field_json_error"] {
        let original = run_mcp_reply_fields(mode, None);
        original.require_success();
        let excerpt = original.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(excerpt.contains(r#""private_id": "MCP_SYNTHETIC_TEXT_ID""#));
        for action in ["block", "redact"] {
            let pii = json!({"recognizers":[{
                "id":"fixture_original_layout","kind":"regex","action":action,
                "pattern": r#"(?m)(^  |\{)"private_id": "MCP_SYNTHETIC_TEXT_ID""#
            }]});
            let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii), false, 512);
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1, "{mode} {action}");
            let [completed]: [&Value; 1] =
                result.events("mcp_tool_call_completed").try_into().unwrap();
            assert_eq!(completed["call_id"], "mcp-call");
            assert_eq!(completed["ok"], false);
            assert_eq!(completed["output_excerpt"], "");
            result.excludes(&["MCP_SYNTHETIC_TEXT_ID", "text neighbor"]);
        }
    }
}

#[test]
fn mcp_reply_keeps_safe_mixed_content_after_text_and_field_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[
            {"id":"fixture_mixed_prose","kind":"regex","action":"redact","pattern":r"\Aplain"},
            {"id":"fixture_absolute_json","kind":"regex","action":"block","pattern":r"\A\{"}
        ]
    });
    for (mode, ok, labels) in [
        (
            "field_mixed_split",
            true,
            &["text neighbor", "structured neighbor"][..],
        ),
        ("field_json_error", false, &["text neighbor"][..]),
    ] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        assert_protected_mcp_reply_fields(&result, ok, labels, false);
        let excerpt = result.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(excerpt.starts_with("[REDACTED:REGEX] neighbor\n"));
        let feedback = tool_result(&result.requests[1], "mcp-call");
        assert_eq!(
            feedback.strip_prefix("error: ").unwrap_or(feedback),
            excerpt
        );
        result.excludes(&["plain neighbor"]);
    }
}

#[test]
fn mcp_reply_keeps_untouched_json_after_multiline_prose_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_multiline","kind":"regex","action":"redact",
            "pattern":r"\Afixture prose start\nfixture prose end"
        }]
    });
    for (mode, ok) in [("field_multiline", true), ("field_multiline_error", false)] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        assert_protected_mcp_reply_fields(&result, ok, &["text neighbor"], false);
        let excerpt = result.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(excerpt.starts_with("[REDACTED:REGEX]\nsafe neighboring line\n"));
        let feedback = tool_result(&result.requests[1], "mcp-call");
        assert_eq!(
            feedback.strip_prefix("error: ").unwrap_or(feedback),
            excerpt
        );
        result.excludes(&["fixture prose start", "fixture prose end"]);
    }
}

#[test]
fn mcp_reply_protects_inline_json_and_multiline_prose_together() {
    let pii = json!({
        "fields":[{"id":"fixture_embedded_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_inline_prose","kind":"regex","action":"redact",
            "pattern":r"\Afixture prose start\nfixture prose end"
        }]
    });
    let (result, _) = excerpted_mcp_run_with_cap("field_inline", None, Some(pii), false, 512);
    result.require_success();
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
    for output in [
        completed["output_excerpt"].as_str().unwrap(),
        recorded["output_excerpt"].as_str().unwrap(),
        tool_result(&result.requests[1], "mcp-call"),
    ] {
        let document = output
            .strip_prefix("[REDACTED:REGEX]\nsafe intro ")
            .and_then(|text| text.strip_suffix(" safe outro"))
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(document).unwrap(),
            json!({"label":"text neighbor","private_id":"[REDACTED:FIELD]"})
        );
    }
    result.excludes(&[
        "MCP_SYNTHETIC_TEXT_ID",
        "fixture prose start",
        "fixture prose end",
    ]);
}

#[test]
fn mcp_reply_refuses_repeated_object_members_before_resolving_pointers() {
    let legacy = run_mcp_reply_fields("field_repeat_key", None);
    legacy.require_success();
    let preserved = tool_result(&legacy.requests[1], "mcp-call");
    assert!(preserved.contains("MCP_SYNTHETIC_REPEATED_KEY_ID"));
    assert!(preserved.contains(r#""par\u0065nt""#));

    let pii = json!({"fields":[{
        "id":"fixture_nested_id","pointer":"/parent/private_id","action":"block"
    }]});
    let (result, _) = excerpted_mcp_run_with_cap("field_repeat_key", None, Some(pii), false, 512);
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1);
    assert!(result.events("tool_call_recorded").is_empty());
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["ok"], false);
    assert_eq!(completed["output_excerpt"], "");
    result.excludes(&["MCP_SYNTHETIC_REPEATED_KEY_ID", "safe replacement"]);
}

#[test]
fn mcp_reply_refuses_json_outside_the_supported_numeric_range() {
    let pii = json!({"fields":[{
        "id":"fixture_large_number","pointer":"/private_id","action":"redact"
    }]});
    for mode in ["field_large_number", "field_large_number_error"] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        result.require_privacy_failure();
        assert_eq!(result.requests.len(), 1);
        assert!(result.events("tool_call_recorded").is_empty());
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        assert_eq!(completed["ok"], false);
        assert_eq!(completed["output_excerpt"], "");
        result.excludes(&["MCP_SYNTHETIC_LARGE_NUMBER_ID"]);
    }
    let (control, _) =
        excerpted_mcp_run_with_cap("field_number_control", None, Some(pii), false, 512);
    control.require_success();
    assert_eq!(
        tool_result(&control.requests[1], "mcp-call"),
        r#"safe intro {"private_id":"[REDACTED:FIELD]","value":1} safe outro"#
    );
    control.excludes(&["MCP_SYNTHETIC_LARGE_NUMBER_ID"]);
}

#[test]
fn mcp_reply_refuses_shape_changing_redaction_after_json_rendering() {
    let pii = json!({"recognizers":[{
        "id":"fixture_compact_key","kind":"regex","action":"redact","pattern":r#""label":"#
    }]});
    for mode in [
        "field_compact_success",
        "field_compact_error",
        "field_compact_structured",
    ] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        result.require_privacy_failure();
        assert_eq!(result.requests.len(), 1, "{mode}");
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        assert_eq!(completed["call_id"], "mcp-call");
        assert_eq!(completed["ok"], false);
        assert_eq!(completed["output_excerpt"], "");
        result.excludes(&[
            "text neighbor",
            "structured neighbor",
            "MCP_SYNTHETIC_TEXT_ID",
            "MCP_SYNTHETIC_STRUCTURED_ID",
            "MCP_SYNTHETIC_RENDER_MARKER",
        ]);
    }
}

#[test]
fn mcp_reply_keeps_valid_json_after_render_only_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_rendered_escape","kind":"regex","action":"redact",
            "pattern":r"\\nMCP_SYNTHETIC_RENDER_MARKER"
        }]
    });
    let (result, _) =
        excerpted_mcp_run_with_cap("field_compact_structured", None, Some(pii), false, 512);
    assert_protected_mcp_reply_fields(
        &result,
        true,
        &["structured neighbor[REDACTED:REGEX]"],
        false,
    );
    result.excludes(&["MCP_SYNTHETIC_RENDER_MARKER"]);
}
