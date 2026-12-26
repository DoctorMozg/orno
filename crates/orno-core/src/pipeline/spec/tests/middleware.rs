//! Middleware settings: inheritance, display and published limits.

use super::*;

#[test]
fn middleware_is_absent_from_legacy_and_empty_canonical_plans() {
    for explicit in [false, true] {
        let mut input = minimal();
        input["agents"] = json!({ "worker": agent() });
        if explicit {
            input["middleware"] = json!({});
            input["agents"]["worker"]["middleware"] = json!({});
        }
        let spec = parse(input).expect("valid");
        assert!(spec.resolved_middleware("worker").unwrap().is_empty());
        let plan = spec.to_plan_value().unwrap();
        assert!(plan.get("middleware").is_none());
        assert!(plan["agents"]["worker"].get("middleware").is_none());
        assert_eq!(spec.to_plan_display_value().unwrap(), plan);
    }
}

#[test]
fn false_only_declarations_are_canonical_but_have_no_effective_display() {
    let mut input = minimal();
    input["middleware"] = json!({ "compression": false });
    input["agents"] = json!({ "worker": agent() });
    input["agents"]["worker"]["middleware"] = json!({ "pii": false });
    let spec = parse(input).unwrap();
    let display = spec.to_plan_display_value().unwrap();
    assert!(display.get("middleware").is_none());
    assert!(display["agents"]["worker"].get("middleware").is_none());
    let canonical = spec.to_plan_value().unwrap();
    assert_eq!(canonical["middleware"]["compression"], false);
    assert_eq!(canonical["agents"]["worker"]["middleware"]["pii"], false);
}

#[test]
fn middleware_inherits_replaces_and_disables_each_plugin() {
    let mut input = minimal();
    input["middleware"] = json!({
        "context_budget": { "window_tokens": 8192, "completion_reserve": 512, "tools": ["subagent.child"] },
        "compression": {}, "cache_telemetry": {}, "command_filter": false,
        "prompt_cache": { "ttl": "1h" }
    });
    let mut parent = agent();
    parent["allowed_tools"] = json!(["subagent.child"]);
    parent["policy"]["max_tool_calls"] = json!(1);
    parent["policy"]["max_subagent_depth"] = json!(1);
    parent["middleware"] = json!({
        "context_budget": { "window_tokens": 4096, "completion_reserve": 256 },
        "compression": false, "command_filter": {}, "prompt_cache": false
    });
    input["agents"] = json!({ "parent": parent, "child": agent() });
    let spec = parse(input).expect("valid");
    let parent = spec.resolved_middleware("parent").unwrap();
    let child = spec.resolved_middleware("child").unwrap();
    assert!(parent.command_filter.is_some() && child.command_filter.is_none());
    assert!(parent.compression.is_none() && child.compression.is_some());
    assert!(parent.cache_telemetry.is_some() && child.cache_telemetry.is_some());
    assert!(parent.prompt_cache.is_none());
    assert_eq!(
        child.prompt_cache.and_then(|cache| cache.ttl),
        Some(crate::middleware::cache::CacheTtl::OneHour)
    );
    assert!(spec.resolved_middleware("missing").is_none());
    let parent_budget = parent.context_budget.unwrap();
    assert_eq!(parent_budget.window_tokens, 4096);
    assert!(parent_budget.tools.is_none(), "replace the whole config");
    assert_eq!(child.context_budget.unwrap().window_tokens, 8192);
    assert_eq!(
        spec.to_plan_value().unwrap(),
        parse(spec.to_plan_value().unwrap())
            .unwrap()
            .to_plan_value()
            .unwrap(),
        "canonical plan retains all declarations needed for resolution"
    );
}

#[rstest::rstest]
#[case(json!({"unknown_plugin": {}}), "middleware")]
#[case(json!({"cache_telemetry": true}), "middleware.cache_telemetry")]
#[case(json!({"compression": null}), "middleware.compression")]
#[case(json!({"prompt_cache": {"ttl": "2h"}}), "middleware.prompt_cache")]
#[case(json!({"prompt_cache": {"ttl": null}}), "middleware.prompt_cache")]
#[case(json!({"command_filter": {"unknown_option": true}}), "middleware.command_filter")]
#[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 0}}), "completion_reserve")]
#[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 1024}}), "completion_reserve")]
#[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 1, "tools": ["Read"]}}), "tools")]
#[case(json!({"pii": {"fields": [{"id": "field", "pointer": "bad/path", "action": "redact"}]}}), "pointer")]
#[case(json!({"pii": {"fields": [{"id": "field", "pointer": "/bad~2path", "action": "block"}]}}), "pointer")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "(raw-secret-canary", "action": "redact"}]}}), "pattern")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "raw-secret-canary|", "action": "block"}]}}), "pattern")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "raw-secret-canary".repeat(40), "action": "redact"}]}}), "middleware.pii")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "email", "pattern": "raw-secret-canary", "action": "redact"}]}}), "recognizers")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "email", "action": "allow"}]}}), "recognizers")]
#[case(json!({"pii": {"fields": vec![json!({"id": "field", "pointer": "/field", "action": "redact"}); 65]}}), "fields")]
#[case(json!({"pii": {"fields": [{"id": "dup", "pointer": "/x", "action": "redact"}], "recognizers": [{"id": "dup", "kind": "email", "action": "block"}]}}), "id")]
fn middleware_rejects_invalid_declarations(#[case] middleware: Value, #[case] path: &str) {
    for scope in ["pipeline", "agent"] {
        let mut input = minimal();
        input["agents"] = json!({ "worker": agent() });
        if scope == "pipeline" {
            input["middleware"] = middleware.clone();
        } else {
            input["agents"]["worker"]["middleware"] = middleware.clone();
        }
        let error = parse(input).unwrap_err();
        assert!(error.contains(path), "{scope}: {error}");
        assert!(!error.contains("raw-secret-canary"), "{scope}: {error}");
    }
}

#[test]
fn middleware_tool_selection_accepts_concrete_tools_from_declared_mcp_wildcards() {
    let mut worker = agent();
    worker["allowed_tools"] = json!(["mcp.repo.*"]);
    worker["policy"]["max_tool_calls"] = json!(1);
    worker["policy"]["allow_network"] = json!(true);
    worker["policy"]["allow_mutations"] = json!(true);
    worker["middleware"] = json!({
        "context_budget": { "window_tokens": 4096, "completion_reserve": 128, "tools": ["mcp.repo.lookup.item"] }
    });
    let mut input = minimal();
    input["agents"] = json!({ "worker": worker });
    input["mcp_servers"] = json!({ "repo": { "transport": "stdio", "command": ["repo"] } });
    let mut spec = parse(input.clone()).unwrap();
    assert_eq!(
        spec.to_plan_display_value().unwrap()["agents"]["worker"]["middleware"]["context_budget"]["tools"],
        json!(["mcp.repo.lookup.item"])
    );
    let allowed_mcp_tools = BTreeMap::from([("repo".into(), vec!["lookup.item".into()])]);
    crate::pipeline::expand_agent_wildcards(&mut spec.agents, &allowed_mcp_tools);
    assert_eq!(
        spec.agents["worker"].allowed_tools,
        ["mcp.repo.lookup.item"]
    );
    for name in [
        "mcp.repo_other.lookup",
        "mcp.repo..lookup",
        "mcp.repo.lookup.*",
    ] {
        input["agents"]["worker"]["middleware"]["context_budget"]["tools"] = json!([name]);
        assert!(parse(input.clone()).unwrap_err().contains("tools[0]"));
    }
    input["agents"]["worker"]["allowed_tools"] = json!(["mcp.repo.lookup.*"]);
    input["agents"]["worker"]["middleware"]["context_budget"]["tools"] =
        json!(["mcp.repo.lookup.item"]);
    let error = parse(input).unwrap_err();
    assert!(error.contains("is not a valid mcp tool reference"));
    assert!(error.contains("tools[0]"));
}

#[rstest::rstest]
#[case(json!({"context_budget": {"window_tokens": 4_294_967_296_u64, "completion_reserve": 1}}))]
#[case(json!({"context_budget": {"window_tokens": 4096, "completion_reserve": 4_294_967_296_u64}}))]
#[case(json!({"pii": {"fields": [{"id": "invalid id", "pointer": "/x", "action": "redact"}]}}))]
#[case(json!({"pii": {"fields": [{"id": "valid-until-newline\n", "pointer": "/x", "action": "redact"}]}}))]
#[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "email", "action": "redact"}]}}))]
#[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "luhn", "action": "redact"}]}}))]
#[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "regex", "pattern": "abc", "action": "redact"}]}}))]
fn published_schema_rejects_invalid_middleware_limits_and_ids(#[case] middleware: Value) {
    let schema: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../schemas/pipeline.schema.json"
    )))
    .unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let mut input = minimal();
    input["middleware"] = json!({
        "context_budget": { "window_tokens": u32::MAX, "completion_reserve": u32::MAX - 1 },
        "pii": { "fields": [{ "id": "a_z-9", "pointer": "/x", "action": "redact" }] }
    });
    assert!(validator.is_valid(&input));
    input["middleware"] = middleware;
    assert!(!validator.is_valid(&input));
}

#[test]
fn published_privacy_limits_document_runtime_utf8_byte_bounds() {
    let schema: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../schemas/pipeline.schema.json"
    )))
    .unwrap();
    let pointer = &schema["$defs"]["FieldRule"]["properties"]["pointer"];
    assert!(
        pointer["description"]
            .as_str()
            .unwrap()
            .contains("1024 UTF-8 bytes")
    );
    let regex = schema["$defs"]["Recognizer"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|variant| variant["properties"].get("pattern"))
        .unwrap();
    assert!(
        regex["description"]
            .as_str()
            .unwrap()
            .contains("512 UTF-8 bytes")
    );

    let mut input = minimal();
    input["middleware"] = json!({ "pii": {
        "fields": [{ "id": "field", "pointer": format!("/a{}", "é".repeat(511)), "action": "redact" }],
        "recognizers": [{ "id": "regex", "kind": "regex", "pattern": "é".repeat(256), "action": "redact" }]
    } });
    let validator = jsonschema::validator_for(&schema).unwrap();
    assert!(validator.is_valid(&input));
    assert!(parse(input.clone()).is_ok());

    let mut oversized_pointer = input.clone();
    oversized_pointer["middleware"]["pii"]["fields"][0]["pointer"] =
        json!(format!("/{}", "é".repeat(512)));
    assert!(validator.is_valid(&oversized_pointer));
    assert!(parse(oversized_pointer).unwrap_err().contains("pointer"));

    input["middleware"]["pii"]["recognizers"][0]["pattern"] =
        json!(format!("{}a", "é".repeat(256)));
    assert!(validator.is_valid(&input));
    assert!(
        parse(input)
            .unwrap_err()
            .contains("pattern has an invalid length")
    );
}
