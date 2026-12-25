//! Middleware settings in printed plans.

use super::*;

#[test]
fn middleware_plan_shows_effective_policy_without_sensitive_rule_values() {
    let mut parent = agent("openai", &strict_policy());
    parent["middleware"] = json!({ "compression": false });
    parent["headers"] = json!({ "Authorization": "private-header-value" });
    let spec = json!({
        "budget": budget(),
        "middleware": {
            "compression": {},
            "context_budget": { "window_tokens": 4096, "completion_reserve": 128 },
            "pii": {
                "fields": [{ "id": "private-field-id", "pointer": "/private-field-pointer", "action": "block" }],
                "recognizers": [{ "id": "private-regex-id", "kind": "regex", "pattern": "private-regex-pattern", "action": "redact" }]
            }
        },
        "agents": { "parent": parent, "sibling": agent("openai", &strict_policy()) }
    });
    let (_dir, path) = write_script(&[], &spec, "");
    let plan = || {
        orno()
            .args(["plan", &path])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone()
    };
    let printed = plan();
    assert_eq!(printed, plan());
    let stdout = String::from_utf8(printed).unwrap();
    assert!(!stdout.contains("private-"));
    let plan: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(
        plan["middleware"]["stage_order"],
        json!([
            "tool_privacy",
            "command_filter",
            "tool_selection",
            "compression",
            "request_privacy",
            "context_budget",
            "final_egress",
            "prompt_cache",
            "cache_telemetry"
        ])
    );
    let parent = &plan["agents"]["parent"]["middleware"];
    assert!(parent.get("compression").is_none());
    assert_eq!(parent["context_budget"]["window_tokens"], 4096);
    assert_eq!(parent["context_budget"]["tools"], json!([]));
    assert_eq!(
        parent["pii"],
        json!({ "field_count": 1, "recognizer_count": 1 })
    );
    assert_eq!(
        plan["agents"]["sibling"]["middleware"]["compression"],
        json!({})
    );
}

#[test]
fn middleware_plan_shows_tool_intersections_and_explicit_disables() {
    let mut wildcard = agent("openai", &strict_policy());
    wildcard["allowed_tools"] = json!(["Read", "mcp.repo.*"]);
    wildcard["policy"]["max_tool_calls"] = json!(2);
    wildcard["policy"]["allow_mutations"] = json!(true);
    wildcard["policy"]["allow_network"] = json!(true);
    wildcard["policy"]["roots"] = json!(["."]);
    let mut concrete = wildcard.clone();
    concrete["allowed_tools"] = json!(["mcp.repo.lookup.item"]);
    let mut disabled = agent("openai", &strict_policy());
    disabled["middleware"] = json!({
        "command_filter": false, "compression": false, "context_budget": false,
        "pii": false, "cache_telemetry": false
    });
    let spec = json!({
        "budget": budget(),
        "mcp_servers": { "repo": { "transport": "stdio", "command": ["unused"] } },
        "middleware": {
            "command_filter": {}, "compression": {}, "cache_telemetry": {}, "pii": {},
            "context_budget": {
                "window_tokens": 4096, "completion_reserve": 128, "tools": ["Read", "mcp.repo.*"]
            }
        },
        "agents": { "wildcard": wildcard, "sibling": agent("openai", &strict_policy()), "concrete": concrete, "disabled": disabled }
    });
    let (_dir, path) = write_script(&[], &spec, "");
    let output = orno().args(["plan", &path]).assert().success();
    let plan: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    let wildcard = &plan["agents"]["wildcard"]["middleware"]["context_budget"];
    assert_eq!(wildcard["tools"], json!(["Read", "mcp.repo.*"]));
    assert_eq!(wildcard["mcp_expansion_pending"], true);
    let sibling = &plan["agents"]["sibling"]["middleware"]["context_budget"];
    assert_eq!(sibling["tools"], json!([]));
    assert!(sibling.get("mcp_expansion_pending").is_none());
    assert_eq!(
        plan["middleware"]["defaults"]["context_budget"]["tools"],
        json!(["Read", "mcp.repo.*"])
    );
    assert_eq!(
        plan["agents"]["concrete"]["middleware"]["context_budget"]["tools"],
        json!(["mcp.repo.lookup.item"])
    );
    assert_eq!(plan["agents"]["disabled"]["middleware"], json!({}));
}

#[test]
fn middleware_plan_stage_metadata_survives_masking() {
    let spec = json!({
        "budget": budget(),
        "middleware": { "compression": {} },
        "agents": { "agent": agent("openai", &strict_policy()) }
    });
    let (_dir, path) = write_script(&[], &spec, "");
    let baseline = orno().args(["plan", &path]).assert().success();
    let baseline: Value = serde_json::from_slice(&baseline.get_output().stdout).unwrap();
    for credential in ["stage_order", "compression", "agent", "openai", "fail"] {
        let printed = orno()
            .env("OPENAI_API_KEY", credential)
            .args(["plan", &path])
            .assert()
            .success();
        let plan: Value = serde_json::from_slice(&printed.get_output().stdout).unwrap();
        assert_eq!(plan, baseline);
    }
}

fn configured_credential_spec() -> Value {
    let mut worker = agent("openai", &strict_policy());
    worker["allowed_tools"] = json!(["mcp.repo.other-tool-canary", "mcp.repo.selector-canary"]);
    worker["policy"]["max_tool_calls"] = json!(2);
    worker["policy"]["allow_mutations"] = json!(true);
    worker["policy"]["allow_network"] = json!(true);
    worker["headers"] = json!({
        "X-selector-canary": { "$secret": "BOUND", "prefix": "Bearer " },
        "X-***": "some-header",
        "X-***#2": "another-header"
    });
    worker["output_schema"] = json!({
        "type": "object",
        "x-selector-canary": { "type": "object", "x-nested": {
            "selector-canary": { "$ref": "#/$defs/%73elector-canary" },
            "plain": {
                "$ref": "#/$defs/selector-canary",
                "properties": { "untouched": { "type": "string" } }
            }
        } },
        "x-***": "existing annotation",
        "properties": {
            "selector-canary": { "$ref": "#/$defs/selector-canary~1item" },
            "***": { "type": "boolean" },
            "***#2": { "type": "integer" },
            "properties": { "type": "string" },
            "indirect": { "$ref": "#/properties/%70roperties" },
            "extension": { "$ref": "#/x-selector-canary/x-nested/%73elector-canary" },
            "extension_plain": { "$ref": "#/x-selector-canary/x-nested/plain" }
        },
        "required": ["selector-canary", "***", "properties"],
        "propertyNames": { "anyOf": [
            { "enum": ["selector-canary", "***", "properties", "***#2", "indirect"] },
            { "const": "selector-canary" },
            { "$ref": "#/$defs/name-choices" },
            { "$ref": "#/$defs/one-name" }
        ] },
        "dependentRequired": { "selector-canary": ["***"], "***": ["selector-canary"] },
        "$defs": {
            "selector-canary": { "type": "boolean" },
            "***": { "type": "integer" },
            "selector-canary/item": { "type": "string" },
            "name-choices": { "enum": ["selector-canary", "***", "extension"] },
            "one-name": { "const": "selector-canary" }
        }
    });
    json!({
        "budget": budget(),
        "agents": { "worker": worker },
        "commands": { "inspect": {
            "argv": ["unused", "properties"],
            "env": { "selector-canary": "visible", "API_TOKEN": "properties", "COOKIE": "other-tool-canary" }
        } },
        "mcp_servers": { "repo": { "transport": "stdio", "command": ["unused"] } },
        "middleware": {
            "context_budget": {
                "window_tokens": 4096, "completion_reserve": 128, "tools": ["mcp.repo.selector-canary"]
            }
        }
    })
}

fn print_configured_credential_plan() -> Value {
    let spec = configured_credential_spec();
    let (_dir, path) = write_script(&["BOUND"], &spec, "");
    let output = orno()
        .env("BOUND", "BOUND")
        .env("OPENAI_API_KEY", "selector-canary")
        .args(["plan", &path])
        .assert()
        .success()
        .stdout(
            contains("selector-canary")
                .not()
                .and(contains("other-tool-canary").not()),
        );
    serde_json::from_slice(&output.get_output().stdout).unwrap()
}

#[test]
fn middleware_plan_masks_dynamic_keys_and_tool_selectors() {
    let plan = print_configured_credential_plan();
    let worker = &plan["agents"]["worker"];
    let allowed = worker["allowed_tools"].as_array().unwrap();
    assert_ne!(allowed[0], allowed[1]);
    for tools in [
        &worker["middleware"]["context_budget"]["tools"],
        &plan["middleware"]["defaults"]["context_budget"]["tools"],
    ] {
        assert_eq!(tools, &json!([allowed[1]]));
    }
    let command = &plan["commands"]["inspect"];
    assert_eq!(command["env"]["***"], "visible");
    assert_eq!(command["argv"], json!(["unused", "***"]));
    let headers = worker["headers"].as_object().unwrap();
    assert_eq!(headers.len(), 3);
    assert_eq!(headers["X-***"], "***");
    assert_eq!(headers["X-***#2"], "***");
    assert_eq!(
        headers["X-***#3"],
        json!({ "$secret": "BOUND", "prefix": "Bearer " })
    );
}

#[test]
fn middleware_plan_preserves_schema_name_relationships() {
    let plan = print_configured_credential_plan();
    let schema = &plan["agents"]["worker"]["output_schema"];
    assert_eq!(schema["x-***"], "existing annotation");
    let required = schema["required"].as_array().unwrap();
    assert_eq!(&required[1], "***");
    assert!(
        required
            .iter()
            .all(|name| schema["properties"].get(name.as_str().unwrap()).is_some())
    );
    let renamed = required[0].as_str().unwrap();
    let names = &schema["propertyNames"]["anyOf"];
    assert_eq!(names[0]["enum"][0], renamed);
    assert_eq!(names[0]["enum"][1], "***");
    assert_eq!(names[1]["const"], renamed);
    assert_eq!(
        schema["$defs"]["name-choices"]["enum"],
        json!([renamed, "***", "extension"])
    );
    assert_eq!(schema["$defs"]["one-name"]["const"], renamed);
    assert_eq!(
        schema["properties"]["extension"]["$ref"],
        format!("#/x-***%232/x-nested/{}", renamed.replace('#', "%23"))
    );
    let definitions = &schema["$defs"];
    assert_eq!(definitions[renamed]["type"], "boolean");
    assert_eq!(definitions["***"]["type"], "integer");
    let nested = &schema["x-***#2"]["x-nested"];
    assert_eq!(
        schema["properties"]["extension_plain"]["$ref"],
        "#/x-***%232/x-nested/plain"
    );
    assert_eq!(nested["plain"]["properties"]["untouched"]["type"], "string");
    for source in [renamed, "plain"] {
        assert_eq!(
            nested[source]["$ref"],
            format!("#/$defs/{}", renamed.replace('#', "%23"))
        );
    }
    let reference = schema["properties"][renamed]["$ref"].as_str().unwrap();
    assert_eq!(
        schema
            .pointer(reference.strip_prefix('#').unwrap())
            .unwrap()["type"],
        "string"
    );
    assert_eq!(schema["properties"]["***"]["type"], "boolean");
    assert_eq!(schema["properties"]["***#2"]["type"], "integer");
    assert_eq!(
        schema["properties"][required[2].as_str().unwrap()]["type"],
        "string"
    );
    assert_eq!(schema["properties"]["indirect"]["$ref"], "***");
    assert_eq!(schema["dependentRequired"][renamed], json!(["***"]));
    assert_eq!(schema["dependentRequired"]["***"], json!([renamed]));
}
