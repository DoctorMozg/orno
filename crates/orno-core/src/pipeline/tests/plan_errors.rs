//! How plan errors are collected, masked and reported.

use super::*;

#[test]
fn plan_masks_oauth_scope_and_preserves_local_schema_pointer() {
    let mut cfg = agent(&[]);
    cfg["output_schema"] = json!({
        "type": "object",
        "properties": { "result": { "type": "string" }, "copy": { "$ref": "#/properties/result" } }
    });
    let plan = spec(
        json!({ "fixture": cfg }),
        json!({
            "fixture": { "transport": "http", "url": "https://mcp.example.invalid/rpc",
                         "auth": { "kind": "oauth_client_secret", "client_id": "fixture-client",
                                   "client_secret": "fixture-secret", "scopes": ["properties"] } }
        }),
    );
    let displayed = check(plan)
        .expect("valid plan")
        .to_plan_display_value()
        .expect("display plan");
    assert_eq!(
        displayed["mcp_servers"]["fixture"]["auth"]["scopes"][0],
        "***"
    );
    let schema = &displayed["agents"]["fixture"]["output_schema"];
    let reference = schema["properties"]["copy"]["$ref"]
        .as_str()
        .expect("reference");
    assert_eq!(reference, "#/properties/result");
    assert_eq!(
        schema.pointer(&reference[1..]),
        Some(&json!({"type": "string"}))
    );
}

#[test]
fn masked_schema_errors_hide_dynamic_instance_keys() {
    let canary = "fixture-sensitive-map-key";
    let mut cfg = agent(&[]);
    cfg["model"] = json!(42);
    let plan = spec(json!({ canary: cfg }), json!({}));
    let error = PipelineSpec::from_plan_value_with(
        plan,
        &[],
        &super::super::ValidationOptions::default().with_masked_schema_errors(),
    )
    .expect_err("invalid model")
    .to_string();
    assert!(!error.contains(canary), "diagnostic exposes the map key");
    assert!(
        error.contains("model") && error.contains("string"),
        "{error}"
    );
}

#[test]
fn every_problem_is_reported_in_one_run() {
    let cfg = agent_with(&["Teleport"], json!({ "max_iterations": 0 }));
    let err = rejection(spec(
        json!({ "a": cfg }),
        json!({ "bad": { "transport": "stdio", "command": [] } }),
    ));
    assert!(err.contains("3 errors:"), "{err}");
}

#[rstest]
#[case::summarize_without_cap("summarize", None, true)]
#[case::summarize_with_cap("summarize", Some(1000), false)]
#[case::truncate_without_cap("truncate", None, false)]
fn summarize_needs_a_history_cap(
    #[case] strategy: &str,
    #[case] cap: Option<u64>,
    #[case] rejected: bool,
) {
    let patch = json!({ "on_history_overflow": strategy, "max_message_history_bytes": cap });
    let result = check(spec(json!({ "a": agent_with(&[], patch) }), json!({})));
    match (result, rejected) {
        (Err(err), true) => assert!(
            err.contains("`a`") && err.contains("max_message_history_bytes"),
            "{err}"
        ),
        (Ok(_), false) => {},
        (other, _) => panic!("unexpected result: {other:?}"),
    }
}

fn schema_agent(policy_patch: Value) -> Value {
    let mut cfg = agent_with(&[], policy_patch);
    cfg["output_schema"] = json!({ "type": "object" });
    cfg
}

#[rstest]
#[case::parse_retries_too_high(agent_with(&[], json!({ "max_parse_retries": 11 })), Some("max_parse_retries must be at most 10"))]
#[case::parse_retries_at_cap(agent_with(&[], json!({ "max_parse_retries": 10 })), None)]
#[case::corrections_too_high(schema_agent(json!({ "max_output_corrections": 11 })), Some("max_output_corrections must be at most 10"))]
#[case::corrections_without_schema(agent_with(&[], json!({ "max_output_corrections": 1 })), Some("max_output_corrections needs an output_schema"))]
#[case::corrections_with_schema(schema_agent(json!({ "max_output_corrections": 0 })), None)]
#[case::wrap_up_with_schema(schema_agent(json!({ "on_iteration_limit": "wrap_up" })), Some("conflicts with output_schema"))]
#[case::wrap_up_single_iteration(agent_with(&[], json!({ "on_iteration_limit": "wrap_up", "max_iterations": 1 })), Some("needs max_iterations >= 2"))]
#[case::wrap_up_plain(agent_with(&[], json!({ "on_iteration_limit": "wrap_up" })), None)]
#[case::feedback_modes(agent_with(&[], json!({ "on_tool_denied": "feedback", "on_unknown_tool": "feedback" })), None)]
#[case::removed_on_parse_error(agent_with(&[], json!({ "on_parse_error": "fail" })), Some("on_parse_error"))]
fn recovery_policies_are_checked(#[case] agent: Value, #[case] rejected_for: Option<&str>) {
    let result = check(spec(json!({ "a": agent }), json!({})));
    match (result, rejected_for) {
        (Err(err), Some(expected)) => assert!(err.contains(expected), "{err}"),
        (Ok(_), None) => {},
        (other, _) => panic!("unexpected result: {other:?}"),
    }
}
