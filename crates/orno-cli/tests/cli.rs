//! Smoke-level CLI integration tests for JS pipelines.

use assert_cmd::Command;
use predicates::prelude::*;
use predicates::str::contains;
use serde_json::{Value, json};

/// Provider key env vars stripped from every child so no test can reach a
/// live, billed LLM with the developer's credentials.
const PROVIDER_KEY_ENVS: [&str; 3] = ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"];

fn orno() -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary should build");
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    cmd
}

/// Without the feature the binary ignores `ORNO_TEST_LLM_TRANSPORT`, so fail
/// with the fix instead of a confusing missing-key error.
#[cfg(not(feature = "test-transport"))]
fn require_test_transport() {
    panic!(
        "this test needs the fake LLM transport: run with `--features test-transport` (or `--all-features`)"
    );
}

#[cfg(feature = "test-transport")]
fn require_test_transport() {}

/// `orno` with the deterministic `DummyTransport`.
fn orno_with_dummy_transport() -> Command {
    require_test_transport();
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "dummy");
    cmd
}

/// `orno` with `ScriptedTransport` answering from the JSON array at `responses`.
fn orno_with_scripted_transport(responses: &std::path::Path) -> Command {
    require_test_transport();
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", responses);
    cmd
}

fn agent(provider: &str, policy: &Value) -> Value {
    json!({
        "model": "m",
        "provider": provider,
        "system": "s",
        "allowed_tools": policy["allowed_tools"].clone(),
        "policy": policy["policy"].clone(),
    })
}

/// An agent that lists every tool of `server`, so `orno run` starts it.
fn mcp_user(server: &str) -> Value {
    json!({
        "model": "m",
        "provider": "openai",
        "allowed_tools": [format!("mcp.{server}.*")],
        "policy": {
            "max_iterations": 1, "max_total_tokens": 10000, "max_tool_calls": 1,
            "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
            "max_parse_retries": 0,
        },
    })
}

fn strict_policy() -> Value {
    json!({
        "allowed_tools": [],
        "policy": {
            "max_iterations": 1, "max_total_tokens": 10000, "max_tool_calls": 0,
            "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
            "max_parse_retries": 0,
        },
    })
}

/// A pipeline file whose `plan()` returns `spec`, with `body` as `run()`.
fn write_script(secrets: &[&str], spec: &Value, body: &str) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().expect("tempdir");
    let source = format!(
        "export const secrets = {};\nexport function plan() {{ return {spec}; }}\nexport async function run(ctx) {{ {body} }}\n",
        json!(secrets)
    );
    let path = dir.path().join("pipeline.js");
    std::fs::write(&path, source).expect("write script");
    (dir, path.to_str().expect("utf8 path").to_string())
}

fn budget() -> Value {
    json!({ "max_agent_calls": 4, "max_cmd_calls": 8, "timeout_secs": 60 })
}

fn stdout_events(assert: &assert_cmd::assert::Assert) -> Vec<Value> {
    String::from_utf8(assert.get_output().stdout.clone())
        .expect("utf8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("every stdout line is one envelope"))
        .collect()
}

#[test]
fn prints_version() {
    orno()
        .arg("--version")
        .assert()
        .success()
        .stdout(contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn every_example_validates() {
    let examples = std::path::Path::new("../../examples");
    let mut checked = 0;
    for entry in std::fs::read_dir(examples).expect("examples dir") {
        let pipeline = entry.expect("entry").path().join("pipeline.js");
        if !pipeline.exists() {
            continue;
        }
        // Placeholders for every name the examples declare in `export const env`.
        orno()
            .args(["validate", pipeline.to_str().expect("utf8 path")])
            .envs([
                ("PR_NUMBER", "1"),
                ("BASE_REF", "origin/main"),
                ("PREV_TAG", "v1"),
                ("CURR_TAG", "v2"),
                ("GITHUB_REPO", "acme/widgets"),
                ("TEST_PATH", "tests/test_x.py"),
                ("CI_LOG_URL", "https://ci.example/log"),
                ("PR_REPO", "/tmp/pr-head"),
                ("PR_BASE_SHA", "abc123"),
                ("PR_BODY_FILE", "/dev/null"),
                ("REVIEW_MODE", "openrouter"),
                ("ANTHROPIC_REVIEW_MAX_COST_USD", "5"),
                ("GH_REPO", "acme/widgets"),
                ("GOAL", "summarize open issues"),
                ("REFERENCE", "docs/reference/pipeline-js.md"),
            ])
            .assert()
            .success()
            .stdout(contains("ok: agents="));
        checked += 1;
    }
    assert!(checked >= 10, "found only {checked} examples");
}

#[test]
fn schema_matches_the_checked_in_copy() {
    let assert = orno().arg("schema").assert().success();
    let printed: Value = serde_json::from_slice(&assert.get_output().stdout).expect("valid JSON");
    let checked_in =
        std::fs::read_to_string("../../schemas/pipeline.schema.json").expect("checked-in schema");
    assert_eq!(
        printed,
        serde_json::from_str::<Value>(&checked_in).expect("valid JSON")
    );
    assert!(printed["properties"]["budget"].is_object());
}

#[test]
fn events_schema_matches_the_checked_in_copy() {
    let assert = orno().args(["schema", "--events"]).assert().success();
    let printed: Value = serde_json::from_slice(&assert.get_output().stdout).expect("valid JSON");
    let checked_in =
        std::fs::read_to_string("../../schemas/events.schema.json").expect("checked-in schema");
    assert_eq!(
        printed,
        serde_json::from_str::<Value>(&checked_in).expect("valid JSON"),
        "regenerate with `cargo run -p orno -- schema --events > schemas/events.schema.json`"
    );
    assert_eq!(printed["title"], "EventEnvelope");
}

#[test]
fn types_prints_the_orno_module_declarations() {
    orno()
        .arg("types")
        .assert()
        .success()
        .stdout(contains("declare module \"orno\"").and(contains("interface PlanSpec")));
}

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

fn legacy_credential_spec() -> Value {
    let mut worker = agent("openai", &strict_policy());
    worker["headers"] = json!({ "Authorization": "policy" });
    worker["price"] = json!({ "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 });
    worker["system"] = json!("keep ordinary text, mask stdio-canary and bearer-canary");
    worker["model"] = json!("model-literal-token-canary");
    worker["allowed_tools"] = json!(["mcp.repo.literal-token-canary", "mcp.repo.stdio-canary"]);
    worker["policy"]["max_tool_calls"] = json!(2);
    worker["policy"]["allow_mutations"] = json!(true);
    worker["policy"]["allow_network"] = json!(true);
    worker["policy"]["roots"] = json!(["/tmp/declared-root"]);
    worker["output_schema"] = json!({ "type": "object", "x-stdio-canary": "stdio-canary" });
    json!({
        "budget": budget(),
        "agents": { "worker": worker },
        "commands": { "inspect": {
            "argv": ["unused", "bound-secret-canary", "literal-token-canary", "declared-key-canary", "http-canary", "password-canary", "second-literal-canary"],
            "env": {
                "MODE": "read-only", "API_TOKEN": "literal-token-canary", "DECLARED": "declared-key-canary",
                "VALUE": "bound-secret-canary", "HANDLE": { "$secret": "BOUND", "prefix": "Bearer " },
                "TOKEN_LIMIT": "4096", "PUBLIC_COPY": "literal-token-canary", "COOKIE": "second-literal-canary",
                "MYAPI_KEY": "ordinary-key-label"
            }
        } },
        "mcp_servers": {
            "repo": { "transport": "stdio", "command": ["unused", "--mode", "local-only"],
                "env": { "AUTH": "stdio-canary", "SERVER_MODE": "local-only" } },
            "remote": { "transport": "http", "url": "https://example.com", "headers": { "X-Key": "http-canary" },
                "auth": { "kind": "basic", "user": "service", "password": "password-canary" }
            },
            "bearer": { "transport": "http", "url": "https://example.com",
                "auth": { "kind": "bearer", "token": "bearer-canary" }
            }
        }
    })
}

#[test]
fn legacy_plan_keeps_configuration_visible_and_masks_credentials() {
    let mut spec = legacy_credential_spec();
    spec["agents"]["worker"]["system"] =
        json!("keep ordinary text, mask stdio-canary and bearer-canary and provider-secret");
    let (_dir, path) = write_script(&["BOUND", "DECLARED"], &spec, "");
    let print = |provider_key: &str| {
        orno()
            .env_remove("DECLARED")
            .env("OPENAI_API_KEY", provider_key)
            .env("BOUND", "bound-secret-canary")
            .args(["plan", &path])
            .assert()
            .success()
            .stdout(contains("canary").not())
    };
    let output = print("provider-secret");
    let changed_provider = print("/tmp/declared-root");
    let changed_plan: Value =
        serde_json::from_slice(&changed_provider.get_output().stdout).unwrap();
    assert_eq!(
        changed_plan["agents"]["worker"]["policy"]["roots"],
        json!(["***"])
    );
    let plan: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert!(plan.get("middleware").is_none());
    let worker = &plan["agents"]["worker"];
    assert!(worker.get("middleware").is_none());
    assert_eq!(worker["price"], spec["agents"]["worker"]["price"]);
    assert_eq!(worker["policy"]["max_parse_retries"], 0);
    assert_eq!(worker["headers"]["Authorization"], "***");
    assert_eq!(
        worker["system"],
        "keep ordinary text, mask *** and *** and ***"
    );
    assert_eq!(worker["model"], "model-***");
    assert_eq!(worker["output_schema"]["x-***"], "***");
    let tools = worker["allowed_tools"].as_array().unwrap();
    assert_ne!(tools[0], tools[1]);
    assert_eq!(worker["policy"]["roots"], json!(["/tmp/declared-root"]));
    assert_eq!(
        plan["commands"]["inspect"]["argv"],
        json!(["unused", "***", "***", "***", "***", "***", "***"])
    );
    assert_eq!(
        plan["commands"]["inspect"]["env"],
        json!({
            "MODE": "read-only", "API_TOKEN": "***", "DECLARED": "***", "VALUE": "***",
            "HANDLE": { "$secret": "BOUND", "prefix": "Bearer " },
            "TOKEN_LIMIT": "4096", "PUBLIC_COPY": "***", "COOKIE": "***",
            "MYAPI_KEY": "ordinary-key-label"
        })
    );
    assert_eq!(plan["mcp_servers"]["remote"]["auth"]["kind"], "basic");
    let repo = &plan["mcp_servers"]["repo"];
    assert_eq!(repo["command"], json!(["unused", "--mode", "local-only"]));
    assert_eq!(
        repo["env"],
        json!({ "AUTH": "***", "SERVER_MODE": "local-only" })
    );
}

fn literal_env_credential_spec() -> Value {
    json!({
        "budget": budget(),
        "agents": { "worker": agent("openai", &strict_policy()) },
        "mcp_servers": { "repo": { "transport": "stdio", "command": ["unused"],
            "env": {
                "GITHUB_TOKEN": "ghp-env-canary", "UPSTREAM_ID": "opaque9canary7value",
                "DEBUG": "1", "REGION": "eu-west-1"
            } } }
    })
}

#[test]
fn plan_masks_the_env_literals_a_run_redacts() {
    // `orno run` builds its redactor from the same `literal_credentials()`.
    let (_dir, path) = write_script(&[], &literal_env_credential_spec(), "");
    let output = orno()
        .args(["plan", &path])
        .assert()
        .success()
        .stdout(contains("canary").not());
    let plan: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert_eq!(
        plan["mcp_servers"]["repo"]["env"],
        json!({ "GITHUB_TOKEN": "***", "UPSTREAM_ID": "***", "DEBUG": "1", "REGION": "eu-west-1" })
    );
}

#[test]
fn validate_warns_about_a_literal_credential_env_value() {
    let (_dir, path) = write_script(&[], &literal_env_credential_spec(), "");
    orno()
        .args(["validate", &path])
        .assert()
        .success()
        .stderr(contains(
            "warning: `mcp_servers.repo.env.GITHUB_TOKEN` holds a literal credential",
        ))
        .stderr(contains(r#"secret("GITHUB_TOKEN")"#))
        .stderr(contains("UPSTREAM_ID").not());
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

fn inspect_schema(schema: &Value, credential: &str, configured: bool) -> Value {
    let mut worker = agent("openai", &strict_policy());
    worker["policy"]["max_tool_calls"] = json!(1);
    worker["headers"] = json!({ "Authorization": credential });
    worker["output_schema"] = schema.clone();
    let mut spec = json!({ "agents": { "worker": worker }, "budget": budget() });
    if configured {
        spec["middleware"] =
            json!({ "context_budget": { "window_tokens": 4096, "completion_reserve": 128 } });
    }
    let (_dir, path) = write_script(&[], &spec, "");
    let output = orno().args(["plan", &path]).assert().success();
    let mut plan: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert_eq!(plan["middleware"].is_object(), configured);
    assert_eq!(plan["agents"]["worker"]["headers"]["Authorization"], "***");
    plan["agents"]["worker"]["output_schema"].take()
}

#[test]
fn plan_schema_masks_credentials_spanning_reference_tokens() {
    let credential = "review-group/nested-entry";
    let schema = json!({
        "type": "object",
        "properties": {
            "plain": { "$ref": "#/x-review-group~1nested-entry" },
            "encoded": { "$ref": "#/x-encoded" }
        },
        "x-review-group/nested-entry": { "$ref": "#/x-container/review-group/nested-entry" },
        "x-***": { "type": "boolean" },
        "x-encoded": { "$ref": "#/x-container/review-group/%6Eested-entry" },
        "x-container": { "review-group": { "nested-entry": { "type": "string" } } }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, credential, configured);
        assert_eq!(plan["properties"]["plain"]["$ref"], "#/x-***%232");
        assert_eq!(plan["x-***"]["type"], "boolean");
        assert_eq!(plan["x-***#2"]["$ref"], "***");
        assert_eq!(plan["x-encoded"]["$ref"], "***");
        assert_eq!(plan["x-container"], schema["x-container"]);
    }
}

#[test]
fn plan_schema_keeps_reference_shaped_literal_data() {
    let schema = json!({
        "type": "object",
        "properties": { "field": {
            "const": { "$ref": "#/asset~2region" },
            "default": { "$ref": "#/x-unreached" },
            "examples": [{ "$recursiveRef": "#/asset~2region", "$dynamicRef": 1 }]
        } },
        "x-unreached": { "type": "credential-canary", "$ref": "#/asset~2region" }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "credential-canary", configured);
        assert_eq!(plan["properties"]["field"], schema["properties"]["field"]);
        assert_eq!(
            plan["x-unreached"],
            json!({ "type": "***", "$ref": "#/asset~2region" })
        );
    }
}

#[test]
fn plan_schema_rewrites_reachable_self_uri_chains() {
    let schema = json!({
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "allOf": [{ "$ref": "#/x-entry/0" }],
        "x-entry": [{
            "if": { "$ref": "root.json#/x-%73ample-credential" },
            "then": { "$ref": "https://example.invalid/root.json#/x-sample-credential" },
            "else": { "$recursiveRef": "https://elsewhere.invalid/root.json#/x-foreign" }
        }],
        "x-***": { "type": "boolean" },
        "x-foreign": { "type": "sample-credential" },
        "x-sample-credential": {
            "type": "string",
            "not": { "$ref": "#/x-entry/0" }
        }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        let entry = &plan["x-entry"][0];
        for (keyword, resource) in [
            ("if", "root.json"),
            ("then", "https://example.invalid/root.json"),
        ] {
            let reference = entry[keyword]["$ref"].as_str().unwrap();
            assert_eq!(reference, format!("{resource}#/x-***%232"));
            let (_, pointer) = reference.split_once('#').unwrap();
            let pointer = pointer.replace("%23", "#");
            let target = plan.pointer(&pointer).unwrap();
            assert_eq!(target["type"], "string");
            assert_eq!(target["not"]["$ref"], "#/x-entry/0");
        }
        assert_eq!(entry["else"], schema["x-entry"][0]["else"]);
        assert_eq!(plan["x-foreign"]["type"], "***");
        assert_eq!(plan["x-***"]["type"], "boolean");
    }
}

#[test]
fn plan_schema_rewrites_references_into_embedded_resources() {
    let schema = json!({
        "$id": "https://example.invalid/schema/root.json",
        "type": "object",
        "properties": {
            "relative": { "$ref": "child.json#/$defs/x-%73ample-credential" },
            "absolute": { "$ref": "https://example.invalid/schema/child.json#/$defs/x-sample-credential" }
        },
        "$defs": { "child": {
            "$id": "child.json",
            "allOf": [{ "$ref": "/schema/child.json#/$defs/x-sample-credential" }],
            "$defs": {
                "x-***": { "type": "boolean" },
                "x-sample-credential": { "type": "string" },
                "same-resource": { "$id": "", "$ref": "#/$defs/x-%73ample-credential" }
            }
        } }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        assert_eq!(
            plan["properties"]["relative"]["$ref"],
            "child.json#/$defs/x-***%232"
        );
        assert_eq!(
            plan["properties"]["absolute"]["$ref"],
            "https://example.invalid/schema/child.json#/$defs/x-***%232"
        );
        let child = &plan["$defs"]["child"];
        assert_eq!(
            child["allOf"][0]["$ref"],
            "/schema/child.json#/$defs/x-***%232"
        );
        assert_eq!(child["$defs"]["x-***"]["type"], "boolean");
        assert_eq!(child["$defs"]["x-***#2"]["type"], "string");
        assert_eq!(child["$defs"]["same-resource"]["$ref"], "#/$defs/x-***%232");
    }
}

#[test]
fn plan_schema_masks_data_behind_inactive_keywords() {
    let schema = json!({
        "$id": "https://example.invalid/schema/root.json",
        "type": "object",
        "then": { "$ref": "child.json#/x-literal" },
        "$defs": { "child": { "$id": "child.json", "x-literal": { "type": "sample-credential" } } }
    });
    let draft7 = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "$dynamicRef": "#/x-literal",
        "x-literal": { "type": "sample-credential" }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        assert_eq!(plan["$defs"]["child"]["x-literal"]["type"], "***");
        let plan = inspect_schema(&draft7, "sample-credential", configured);
        assert_eq!(plan["x-literal"]["type"], "***");
        let mut inactive = schema.clone();
        inactive["$defs"]["child"]["x-literal"]["type"] = json!("string");
        let plan = inspect_schema(&inactive, "string", configured);
        assert_eq!(plan["$defs"]["child"]["x-literal"]["type"], "***");
    }
}

#[test]
fn plan_schema_masks_content_annotations_until_referenced() {
    for draft in ["2019-09", "2020-12"] {
        let mut schema = json!({
            "$schema": format!("https://json-schema.org/draft/{draft}/schema"),
            "type": "object",
            "contentMediaType": "application/json",
            "contentSchema": { "type": "string", "allOf": [{ "$ref": "#/x-extra" }] },
            "x-extra": { "type": "string" }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["contentSchema"]["type"], "***");
            assert_eq!(plan["x-extra"]["type"], "***");
        }
        schema["properties"] = json!({ "active": { "$ref": "#/contentSchema" } });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["contentSchema"], schema["contentSchema"]);
            assert_eq!(plan["x-extra"], schema["x-extra"]);
        }
    }
}

#[test]
fn plan_schema_respects_legacy_ref_siblings_and_tuple_items() {
    let schema = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "properties": {
            "reference": {
                "$ref": "#/definitions/actual",
                "type": "string",
                "allOf": [{ "$ref": "#/x-ignored" }],
                "if": true,
                "then": { "$ref": "#/x-conditional" }
            },
            "array": { "additionalItems": { "$ref": "#/x-no-tuple" } },
            "tuple": { "items": [{ "type": "integer" }], "additionalItems": { "$ref": "#/x-active" } }
        },
        "definitions": {
            "actual": { "type": "number" },
            "unused": { "$ref": "#/x-unused" }
        },
        "x-ignored": { "type": "string" },
        "x-conditional": { "type": "string" },
        "x-no-tuple": { "type": "string" },
        "x-unused": { "type": "string" },
        "x-active": { "type": "string" }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "string", configured);
        assert_eq!(
            plan["properties"]["reference"]["$ref"],
            "#/definitions/actual"
        );
        assert_eq!(plan["properties"]["reference"]["type"], "***");
        for key in ["x-ignored", "x-conditional", "x-no-tuple", "x-unused"] {
            assert_eq!(plan[key]["type"], "***", "inactive extension {key}");
        }
        assert_eq!(plan["x-active"]["type"], "string");
    }
}

#[test]
fn plan_schema_indexes_resources_in_ignored_branches() {
    for draft in ["04", "06", "07"] {
        let id = if draft == "04" { "id" } else { "$id" };
        let schema = json!({
            "$schema": format!("http://json-schema.org/draft-{draft}/schema#"),
            (id): "https://example.invalid/schema/root.json",
            "type": "object",
            "properties": {
                "reference": {
                    "$ref": "child.json#/definitions/entry-%72eview-canary",
                    "allOf": [{ (id): "child.json", "definitions": {
                        "entry-review-canary": { "type": "number" },
                        "entry-***": { "type": "boolean" }
                    } }]
                },
                "inactive": { "additionalItems": { (id): "other.json", "definitions": {
                    "entry-review-canary": { "type": "number" }
                } } },
                "other": { "$ref": "other.json#/definitions/entry-review-canary" }
            }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "review-canary", configured);
            let reference = &plan["properties"]["reference"];
            assert_eq!(reference["$ref"], "child.json#/definitions/entry-***%232");
            assert_eq!(
                reference["allOf"][0]["definitions"]["entry-***#2"]["type"],
                "number"
            );
            assert_eq!(
                reference["allOf"][0]["definitions"]["entry-***"]["type"],
                "boolean"
            );
            assert_eq!(
                plan["properties"]["other"]["$ref"],
                "other.json#/definitions/entry-***%232"
            );
        }
    }
}

#[test]
fn plan_schema_preserves_referenced_resource_and_anchor_types() {
    for draft in ["04", "06", "07"] {
        let id = if draft == "04" { "id" } else { "$id" };
        let schema = json!({
            "$schema": format!("http://json-schema.org/draft-{draft}/schema#"),
            (id): "https://example.invalid/root.json",
            "type": "object",
            "properties": {
                "whole": { "$ref": "types.json" },
                "empty_fragment": { "$ref": "other.json#" },
                "named": { "$ref": "#text" }
            },
            "definitions": {
                "whole": { (id): "types.json", "type": "string" },
                "empty_fragment": { (id): "other.json", "type": "string" },
                "named": { (id): "#text", "type": "string" },
                "unused": { "type": "string" }
            }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["properties"], schema["properties"]);
            for target in ["whole", "empty_fragment", "named"] {
                assert_eq!(plan["definitions"][target], schema["definitions"][target]);
            }
            assert_eq!(plan["definitions"]["unused"]["type"], "***");
        }
    }

    let schema = json!({
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "properties": {
            "named": { "$ref": "#text" },
            "embedded": { "$dynamicRef": "types.json#text" }
        },
        "$defs": {
            "named": { "$anchor": "text", "type": "string" },
            "embedded": { "$id": "types.json", "$dynamicAnchor": "text", "type": "string" }
        }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "string", configured);
        assert_eq!(plan, schema);
    }
}

#[test]
fn plan_schema_preserves_dynamically_scoped_anchor_types() {
    for chained in [false, true] {
        for keyword in ["$dynamicRef", "$ref"] {
            let reference = json!({ (keyword): "child.json#tag" });
            let mut schema = json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://example.invalid/root.json",
                "type": "object",
                "properties": { "field": reference },
                "$defs": {
                    "outer": { "$dynamicAnchor": "tag", "type": "string" },
                    "child": { "$id": "child.json", "$dynamicAnchor": "tag", "type": "number" },
                    "unrelated": { "$id": "other.json", "$dynamicAnchor": "tag", "type": "string" }
                }
            });
            if chained {
                schema["properties"]["field"] = json!({ "$ref": "delegate.json" });
                schema["$defs"]["delegate"] =
                    json!({ "$id": "delegate.json", "allOf": [reference] });
            }
            let outer = if keyword == "$dynamicRef" {
                "string"
            } else {
                "***"
            };
            for configured in [false, true] {
                let plan = inspect_schema(&schema, "string", configured);
                assert_eq!(
                    plan["$defs"]["outer"]["type"], outer,
                    "{keyword}, chained={chained}"
                );
                assert_eq!(plan["$defs"]["child"]["type"], "number");
                assert_eq!(plan["$defs"]["unrelated"]["type"], "***");
            }
        }
    }
}

#[test]
fn plan_schema_ignores_unregistered_dynamic_anchors_in_extensions() {
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "properties": { "field": { "$ref": "#/x-hidden" } },
        "x-hidden": {
            "$defs": { "outer": { "$dynamicAnchor": "tag", "type": "string" } },
            "$dynamicRef": "child.json#tag"
        },
        "$defs": {
            "child": { "$id": "child.json", "$dynamicAnchor": "tag", "type": "number" }
        }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "string", configured);
        assert_eq!(plan["x-hidden"]["$defs"]["outer"]["type"], "***");
        let plan = inspect_schema(&schema, "number", configured);
        assert_eq!(plan["$defs"]["child"]["type"], "number");
        assert_eq!(plan["x-hidden"]["$dynamicRef"], "child.json#tag");
    }
}

#[test]
fn plan_schema_masks_unused_recursive_resource_types() {
    for (keyword, outer_anchor, inner_anchor, displayed_type) in [
        ("$recursiveRef", true, true, "***"),
        ("$ref", true, true, "string"),
        ("$recursiveRef", false, true, "string"),
        ("$recursiveRef", true, false, "string"),
    ] {
        let schema = json!({
            "$schema": "https://json-schema.org/draft/2019-09/schema",
            "$id": "https://example.invalid/root.json",
            "$recursiveAnchor": outer_anchor,
            "type": "object",
            "description": "string",
            "properties": { "field": { "$ref": "child.json#/$defs/use" } },
            "$defs": { "child": {
                "$id": "child.json",
                "$recursiveAnchor": inner_anchor,
                "type": "string",
                "$defs": { "use": { (keyword): "#" } }
            } }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["$defs"]["child"]["type"], displayed_type);
            assert_eq!(plan["description"], "***");
            assert_eq!(plan["$defs"]["child"]["$defs"]["use"][keyword], "#");
        }
    }
}

#[test]
fn plan_schema_uses_validator_scope_across_drafts() {
    let mut schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "properties": { "field": { "$ref": "middle.json#/$defs/use" } },
        "$defs": {
            "middle": {
                "$id": "middle.json",
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "$recursiveAnchor": true,
                "type": "array",
                "$defs": { "use": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "$dynamicRef": "delegate.json#tag"
                } }
            },
            "delegate": { "$id": "delegate.json", "$dynamicAnchor": "tag", "$ref": "inner.json#/$defs/use" },
            "inner": {
                "$id": "inner.json",
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "$recursiveAnchor": true,
                "type": "string",
                "$defs": { "use": { "$recursiveRef": "#" } }
            }
        }
    });
    for (keyword, inner_type, middle_type) in
        [("$dynamicRef", "string", "***"), ("$ref", "***", "array")]
    {
        schema["$defs"]["middle"]["$defs"]["use"] = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            (keyword): "delegate.json#tag"
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["$defs"]["inner"]["type"], inner_type, "{keyword}");
            let plan = inspect_schema(&schema, "array", configured);
            assert_eq!(plan["$defs"]["middle"]["type"], middle_type, "{keyword}");
        }
    }
}

#[test]
fn plan_schema_skips_empty_static_and_dynamic_references() {
    for keyword in ["$ref", "$dynamicRef"] {
        for (reference, expected_type) in [("", "***"), ("#", "string")] {
            let schema = json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://example.invalid/root.json",
                "type": "object",
                "properties": { "field": { "$ref": "child.json#/$defs/use" } },
                "$defs": { "child": {
                    "$id": "child.json",
                    "type": "string",
                    "$defs": { "use": { (keyword): reference } }
                } }
            });
            for configured in [false, true] {
                let plan = inspect_schema(&schema, "string", configured);
                assert_eq!(
                    plan["$defs"]["child"]["type"], expected_type,
                    "{keyword} {reference:?}"
                );
            }
        }
    }
}

#[test]
fn plan_schema_rewrites_draft_four_resource_ids() {
    let schema = json!({
        "$schema": "http://json-schema.org/draft-04/schema#",
        "id": "https://example.invalid/schema/root.json",
        "type": "object",
        "properties": { "field": { "$ref": "child.json#/definitions/x-%73ample-credential" } },
        "definitions": { "child": {
            "id": "child.json",
            "definitions": {
                "x-***": { "type": "boolean" },
                "x-sample-credential": { "type": "string" }
            }
        } }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        assert_eq!(
            plan["properties"]["field"]["$ref"],
            "child.json#/definitions/x-***%232"
        );
        assert_eq!(
            plan["definitions"]["child"]["definitions"]["x-***#2"]["type"],
            "string"
        );
    }
}

#[test]
fn plan_rejects_unrepresentable_budget_limits_and_invalid_rule_ids() {
    for (middleware, path) in [
        (
            json!({ "context_budget": { "window_tokens": 4_294_967_296_u64, "completion_reserve": 1 } }),
            "middleware.context_budget.window_tokens",
        ),
        (
            json!({ "context_budget": { "window_tokens": 4096, "completion_reserve": 4_294_967_296_u64 } }),
            "middleware.context_budget.completion_reserve",
        ),
        (
            json!({ "pii": { "fields": [{ "id": "private invalid id", "pointer": "/x", "action": "redact" }] } }),
            "middleware.pii.fields.0.id",
        ),
        (
            json!({ "pii": { "recognizers": [{ "id": "private invalid id", "kind": "email", "action": "block" }] } }),
            "middleware.pii.recognizers.0.id",
        ),
    ] {
        let spec = json!({ "budget": budget(), "middleware": middleware });
        let (_dir, file) = write_script(&[], &spec, "");
        orno()
            .args(["plan", &file])
            .assert()
            .failure()
            .stderr(contains("pipeline plan validation failed"))
            .stderr(contains("orno schema"))
            .stderr(contains(path).not())
            .stderr(contains("private invalid id").not());
    }
}

#[test]
fn middleware_declarations_are_published_in_schema_and_types() {
    let schema = orno().arg("schema").assert().success();
    let schema: Value = serde_json::from_slice(&schema.get_output().stdout).unwrap();
    assert_eq!(
        schema["properties"]["middleware"]["$ref"],
        schema["$defs"]["AgentConfig"]["properties"]["middleware"]["$ref"]
    );
    assert!(schema["properties"]["middleware"]["$ref"].is_string());
    assert_eq!(schema["$defs"]["DisabledMiddleware"]["const"], false);
    let types = orno().arg("types").assert().success();
    let types = std::str::from_utf8(&types.get_output().stdout).unwrap();
    assert_eq!(types, include_str!("../src/orno.d.ts"));
    assert_eq!(types.matches("middleware?: MiddlewareConfig").count(), 2);
    for consumer in ["AgentConfig", "PlanSpec"] {
        assert!(interface_body(types, consumer).contains("middleware?: MiddlewareConfig;"));
    }
    let defs = &schema["$defs"];
    let plugins = defs["MiddlewareConfig"]["properties"].as_object().unwrap();
    let middleware = interface_body(types, "MiddlewareConfig");
    assert_eq!(middleware.matches(';').count(), plugins.len());

    for (plugin, settings) in [
        ("cache_telemetry", "CacheTelemetrySettings"),
        ("command_filter", "CommandFilterSettings"),
        ("compression", "CompressionSettings"),
        ("context_budget", "ContextBudgetSettings"),
        ("pii", "PiiSettings"),
        ("prompt_cache", "PromptCacheSettings"),
    ] {
        let reference = plugins[plugin]["$ref"].as_str().unwrap();
        let name = reference.strip_prefix("#/$defs/").unwrap();
        assert!(middleware.contains(&format!("{plugin}?: {name};")));
        assert_eq!(
            defs[name]["anyOf"],
            json!([
                { "$ref": format!("#/$defs/{settings}") },
                { "$ref": "#/$defs/DisabledMiddleware" }
            ])
        );
        assert_eq!(
            type_alias(types, name),
            format!("{settings} | DisabledMiddleware")
        );
    }
    assert_eq!(plugins.len(), 6);
    assert_eq!(type_alias(types, "DisabledMiddleware"), "false");
    assert_middleware_settings(types);
}

fn interface_body(types: &str, name: &str) -> String {
    let (_, body) = types.split_once(&format!("interface {name} {{\n")).unwrap();
    let (body, _) = body.split_once("\n}").unwrap();
    let mut source = String::new();
    let mut rest = body;
    while let Some((before, comment)) = rest.split_once("/*") {
        source.push_str(before);
        rest = comment.split_once("*/").unwrap().1;
    }
    source.push_str(rest);
    source
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn type_alias<'a>(types: &'a str, name: &str) -> &'a str {
    let (_, body) = types.split_once(&format!("type {name} = ")).unwrap();
    body.split_once(';').unwrap().0
}

fn assert_middleware_settings(types: &str) {
    for name in [
        "CacheTelemetrySettings",
        "CommandFilterSettings",
        "CompressionSettings",
    ] {
        assert_eq!(type_alias(types, name), "Record<string, never>");
    }
    assert_eq!(
        interface_body(types, "ContextBudgetSettings"),
        "completion_reserve: number; tools?: string[]; window_tokens: number;"
    );
    assert_eq!(
        interface_body(types, "PiiSettings"),
        "fields?: PiiFieldRule[]; recognizers?: PiiRecognizer[];"
    );
    assert_eq!(
        interface_body(types, "PiiFieldRule"),
        "action: PrivacyAction; id: string; pointer: string;"
    );
    assert_eq!(
        type_alias(types, "PiiRecognizer"),
        "BuiltinPiiRecognizer | RegexPiiRecognizer"
    );
    assert_eq!(
        type_alias(types, "BuiltinPiiRecognizer"),
        "EmailPiiRecognizer | LuhnPiiRecognizer"
    );
    for (name, kind) in [
        ("EmailPiiRecognizer", "email"),
        ("LuhnPiiRecognizer", "luhn"),
    ] {
        assert_eq!(
            interface_body(types, name),
            format!("kind: \"{kind}\"; action: PrivacyAction; id: string;")
        );
    }
    assert_eq!(
        interface_body(types, "RegexPiiRecognizer"),
        r#"kind: "regex"; action: PrivacyAction; id: string; pattern: string;"#
    );
    assert_eq!(type_alias(types, "PrivacyAction"), r#""redact" | "block""#);
    assert_eq!(
        interface_body(types, "PromptCacheSettings"),
        "ttl?: CacheTtl;"
    );
    assert_eq!(type_alias(types, "CacheTtl"), r#""5m" | "1h""#);
}

#[test]
fn run_emits_lifecycle_events() {
    let assert = orno_with_dummy_transport()
        .args(["run", "../../examples/hello/pipeline.js"])
        .assert()
        .success();
    let events = stdout_events(&assert);

    let types: Vec<_> = events
        .iter()
        .map(|e| e["event"]["type"].as_str().expect("type").to_string())
        .collect();
    assert_eq!(types.first().map(String::as_str), Some("run_started"));
    assert_eq!(types.last().map(String::as_str), Some("run_finished"));
    let seqs: Vec<_> = events
        .iter()
        .map(|e| e["seq"].as_u64().expect("seq"))
        .collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "{seqs:?}");
    assert_eq!(
        events[0]["schema_version"], 10,
        "run_started is a schema 10 shape"
    );
}

#[test]
fn a_failing_command_resolves_with_ok_false_and_the_run_continues() {
    let spec = json!({
        "budget": budget(),
        "commands": { "fail": { "argv": ["sh", "-c", "echo boom >&2; exit 3"] } },
    });
    let (_dir, path) = write_script(
        &[],
        &spec,
        "const r = await ctx.cmd.fail(); return { ok: r.ok, code: r.exit_code, err: r.stderr.trim() };",
    );

    let assert = orno_with_dummy_transport()
        .args(["run", &path])
        .assert()
        .success();
    let events = stdout_events(&assert);
    let end = &events.last().expect("events")["event"];
    assert_eq!(
        end["output"],
        json!({ "ok": false, "code": 3, "err": "boom" })
    );
    let finished = events
        .iter()
        .find(|e| e["event"]["type"] == "node_finished")
        .expect("node_finished");
    assert_eq!(finished["event"]["ok"], false);
    assert_eq!(finished["event"]["failure"]["kind"], "node_payload_failure");
}

#[test]
fn agent_iteration_limit_reports_a_typed_failure() {
    // A strictness termination must reach the wire as its typed failure,
    // not the generic `executor_error` fallback.
    let mut policy = strict_policy();
    policy["allowed_tools"] = json!(["SetState"]);
    policy["policy"]["max_tool_calls"] = json!(5);
    policy["policy"]["allow_context_writes"] = json!(true);
    let spec = json!({ "budget": budget(), "agents": { "a": agent("openrouter", &policy) } });
    let (dir, path) = write_script(&[], &spec, "return (await ctx.agent.a(\"loop\")).text;");
    let responses = dir.path().join("responses.json");
    std::fs::write(
        &responses,
        json!([{
            "content": "",
            "finish_reason": "tool_calls",
            "usage": null,
            "tool_calls": [{"call_id": "c1", "fn_name": "SetState",
                "fn_arguments": {"key": "a", "value": 1}}]
        }])
        .to_string(),
    )
    .expect("write responses");

    let assert = orno_with_scripted_transport(&responses)
        .args(["run", &path])
        .assert()
        .failure();
    let events = stdout_events(&assert);
    let failure = events
        .iter()
        .find(|e| e["event"]["type"] == "node_finished")
        .map(|e| e["event"]["failure"].clone())
        .expect("node_finished");
    assert_eq!(failure["kind"], "iteration_limit_exceeded", "{failure}");
    assert_eq!(failure["max_iterations"], 1, "{failure}");
}

#[test]
fn provider_key_from_env_is_redacted_in_events() {
    // The key is never declared in `secrets`; the CLI must still redact it
    // because the pipeline uses the `openai` provider.
    let key = "sk-live-provider-key-0123456789";
    let spec = json!({ "budget": budget(), "agents": { "a": agent("openai", &strict_policy()) } });
    let (dir, path) = write_script(&[], &spec, "return (await ctx.agent.a(\"hi\")).text;");
    let responses = dir.path().join("responses.json");
    std::fs::write(
        &responses,
        format!(r#"[{{"content": "the key is {key}", "finish_reason": "stop"}}]"#),
    )
    .expect("write responses");

    let assert = orno_with_scripted_transport(&responses)
        .env("OPENAI_API_KEY", key)
        .args(["run", &path])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8");
    assert!(!stdout.contains(key), "provider key leaked: {stdout}");
    assert!(stdout.contains("the key is ***"), "stdout: {stdout}");
}

#[test]
fn mcp_init_crash_emits_run_started_and_run_finished() {
    // When MCP init fails the CLI owns the lifecycle pair, so a stream
    // consumer still sees a well-bracketed run even when nothing executed.
    let spec = json!({
        "budget": budget(),
        "agents": { "user": mcp_user("broken") },
        "mcp_servers": { "broken": {
            "transport": "stdio", "command": ["/nonexistent-mcp-server-xyz-12345"],
        } },
    });
    let (_dir, path) = write_script(&[], &spec, "return 1;");

    let assert = orno_with_dummy_transport()
        .args(["run", &path])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8");
    assert!(stdout.contains(r#""type":"run_started""#), "{stdout}");
    assert!(
        stdout.contains(r#""type":"mcp_server_crashed""#),
        "{stdout}"
    );
    assert!(
        stdout.contains(r#""type":"run_finished""#) && stdout.contains(r#""ok":false"#),
        "{stdout}"
    );
    assert!(
        stdout.contains(r#""error":{"kind":"mcp_server_failed","server":"broken""#),
        "run_finished must name the server that failed: {stdout}"
    );
}

#[test]
fn credentials_in_an_mcp_url_are_refused_without_echoing_them() {
    let spec = json!({
        "budget": budget(),
        "mcp_servers": { "remote": {
            "transport": "http",
            "url": "https://user:s3cr3tv@mcp.invalid/",
        } },
    });
    let (_dir, path) = write_script(&[], &spec, "return 1;");

    let assert = orno().args(["run", &path]).assert().failure();
    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).expect("utf8");
    let stderr = String::from_utf8(output.stderr.clone()).expect("utf8");
    assert!(
        stderr.contains("pipeline plan validation failed"),
        "stderr: {stderr}"
    );
    assert!(!stdout.contains("s3cr3tv"), "stdout: {stdout}");
    assert!(!stderr.contains("s3cr3tv"), "stderr: {stderr}");
}

/// Minimal stdio MCP server that records the `TOKEN` env var it was
/// spawned with, then answers the handshake.
#[cfg(unix)]
const ENV_RECORDING_MCP: &str = r#"
import sys, json, os
with open(sys.argv[1], "w") as f:
    f.write(os.environ.get("TOKEN", "<unset>"))
for raw in sys.stdin:
    msg = json.loads(raw)
    m, mid = msg.get("method", ""), msg.get("id")
    if m == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {}, "serverInfo": {"name": "f", "version": "0"}}
    elif m == "tools/list":
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#;

#[cfg(unix)]
#[test]
fn mcp_stdio_env_secret_reaches_the_server() {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("server.py");
    let out = dir.path().join("token.txt");
    std::fs::write(&script, ENV_RECORDING_MCP).expect("write script");
    let spec = json!({
        "budget": budget(),
        "agents": { "user": mcp_user("fake") },
        "mcp_servers": { "fake": {
            "transport": "stdio",
            "command": ["python3", script, out],
            "env": { "TOKEN": { "$secret": "MCP_TOKEN" } },
        } },
    });
    let (_script_dir, path) = write_script(&["MCP_TOKEN"], &spec, "return 1;");

    let assert = orno()
        .env("MCP_TOKEN", "real-mcp-token-value")
        .args(["run", &path])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8");
    assert!(!stdout.contains("real-mcp-token-value"), "stdout: {stdout}");
    assert_eq!(
        std::fs::read_to_string(&out).expect("server recorded its env"),
        "real-mcp-token-value",
        "the server must receive the resolved secret, not the handle",
    );
}

#[test]
fn an_unreferenced_mcp_server_is_never_started() {
    let spec = json!({
        "budget": budget(),
        "mcp_servers": { "idle": {
            "transport": "stdio", "command": ["/nonexistent-mcp-server-xyz-12345"],
        } },
    });
    let (_dir, path) = write_script(&[], &spec, "return 1;");

    let assert = orno().args(["run", &path]).assert().success();

    let events = stdout_events(&assert);
    assert!(
        events.iter().all(|e| e["event"]["server"] != "idle"),
        "{events:?}"
    );
    let finished = events.last().expect("events");
    assert_eq!(finished["event"]["type"], "run_finished");
    assert_eq!(finished["event"]["ok"], true);
}

#[test]
fn validate_warns_about_an_unreferenced_mcp_server() {
    let spec = json!({
        "budget": budget(),
        "agents": { "user": mcp_user("used") },
        "mcp_servers": {
            "used": { "transport": "stdio", "command": ["srv"] },
            "idle": { "transport": "stdio", "command": ["srv"] },
        },
    });
    let (_dir, path) = write_script(&[], &spec, "");
    orno()
        .args(["validate", &path])
        .assert()
        .success()
        .stderr(contains(
            "warning: MCP server `idle` is not in any agent's allowed_tools",
        ))
        .stderr(contains("`used`").not());
}

/// Stdio MCP server that never answers the handshake.
#[cfg(unix)]
const SILENT_MCP: &str = "import time\ntime.sleep(60)\n";

/// Runs a pipeline whose one MCP server never handshakes and returns the
/// `run_finished` error and how long the run took.
#[cfg(unix)]
fn run_with_a_silent_server(
    timeout_secs: u64,
    startup_timeout_secs: Option<u64>,
) -> (Value, std::time::Duration) {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("silent.py");
    std::fs::write(&script, SILENT_MCP).expect("write script");
    let mut server = json!({ "transport": "stdio", "command": ["python3", script] });
    if let Some(secs) = startup_timeout_secs {
        server["startup_timeout_secs"] = json!(secs);
    }
    let spec = json!({
        "budget": { "max_agent_calls": 1, "timeout_secs": timeout_secs },
        "agents": { "user": mcp_user("silent") },
        "mcp_servers": { "silent": server },
    });
    let (_script_dir, path) = write_script(&[], &spec, "return 1;");

    let started = std::time::Instant::now();
    let assert = orno().args(["run", &path]).assert().failure();
    let elapsed = started.elapsed();
    let finished = stdout_events(&assert)
        .into_iter()
        .find(|e| e["event"]["type"] == "run_finished")
        .expect("run_finished");
    (finished["event"]["error"].clone(), elapsed)
}

#[cfg(unix)]
#[test]
fn a_server_that_misses_its_startup_timeout_fails_the_run() {
    let (error, elapsed) = run_with_a_silent_server(60, Some(1));

    assert!(elapsed < std::time::Duration::from_secs(10), "{elapsed:?}");
    assert_eq!(error["kind"], "mcp_server_failed");
    assert_eq!(error["server"], "silent");
    assert_eq!(
        error["reason"],
        "MCP server `silent` did not start within 1s (`startup_timeout_secs`)"
    );
}

#[cfg(unix)]
#[test]
fn the_run_deadline_clamps_a_longer_startup_timeout() {
    let (error, elapsed) = run_with_a_silent_server(1, None);

    assert!(elapsed < std::time::Duration::from_secs(10), "{elapsed:?}");
    assert_eq!(error["kind"], "mcp_server_failed");
    assert_eq!(
        error["reason"],
        "MCP server `silent` did not start within 1s (`budget.timeout_secs`)"
    );
}

/// Spawns `orno <args>` and blocks until a stdout line contains
/// `"type":"<event_type>"`. Returns the child, the stdout read so far (the
/// matching line included), and a reader thread that yields the whole of
/// stdout once the child closes it. Kills the child and panics after `limit`
/// or when stdout ends without the event.
#[cfg(unix)]
fn spawn_until_event(
    args: &[&str],
    event_type: &str,
    limit: std::time::Duration,
) -> (std::process::Child, String, std::thread::JoinHandle<String>) {
    use std::io::BufRead as _;
    use std::process::{Command as StdCommand, Stdio};

    let mut cmd = StdCommand::new(assert_cmd::cargo::cargo_bin("orno"));
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    let mut child = cmd
        .args(args)
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn orno");
    let stdout = child.stdout.take().expect("piped stdout");
    let needle = format!(r#""type":"{event_type}""#);
    let (seen_tx, seen_rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut lines = std::io::BufReader::new(stdout).lines();
        let mut head = String::new();
        for line in lines.by_ref() {
            let line = line.expect("read orno stdout");
            head.push_str(&line);
            head.push('\n');
            if line.contains(&needle) {
                drop(seen_tx.send(head.clone()));
                break;
            }
        }
        let rest: String = lines
            .map(|line| line.expect("read orno stdout") + "\n")
            .collect();
        head + &rest
    });

    match seen_rx.recv_timeout(limit) {
        Ok(head) => (child, head, reader),
        Err(err) => {
            drop(child.kill());
            drop(child.wait());
            let stdout = reader.join().unwrap_or_default();
            panic!("orno never emitted `{event_type}` within {limit:?} ({err}): stdout=\n{stdout}");
        },
    }
}

/// Delivers `signal` (e.g. `-INT`) via the platform `kill` binary, avoiding
/// a `nix` / `libc` dev-dep.
#[cfg(unix)]
fn send_signal(child: &std::process::Child, signal: &str) {
    let status = std::process::Command::new("kill")
        .args([signal, &child.id().to_string()])
        .status()
        .expect("invoke kill");
    assert!(status.success(), "kill {signal} must succeed");
}

/// Polls `child` until it exits; kills it and panics after `limit`.
#[cfg(unix)]
fn wait_for_exit(
    child: &mut std::process::Child,
    limit: std::time::Duration,
) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        if std::time::Instant::now() >= deadline {
            drop(child.kill());
            panic!("orno did not exit within {limit:?} of the signal");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Pid file written by a command or a test MCP server. Dropping it
/// SIGKILLs that pid, so nothing outlives the test if orno leaked it.
#[cfg(unix)]
struct PidFile(std::path::PathBuf);

#[cfg(unix)]
impl PidFile {
    /// Waits until the process has written its pid; kills `orno` and panics
    /// after `limit`.
    fn wait_written(&self, orno: &mut std::process::Child, limit: std::time::Duration) {
        let deadline = std::time::Instant::now() + limit;
        while !std::fs::read_to_string(&self.0).is_ok_and(|pid| pid.ends_with('\n')) {
            if std::time::Instant::now() >= deadline {
                drop(orno.kill());
                panic!("process never wrote its pid to {}", self.0.display());
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

#[cfg(unix)]
impl Drop for PidFile {
    fn drop(&mut self) {
        if let Ok(pid) = std::fs::read_to_string(&self.0) {
            drop(
                std::process::Command::new("kill")
                    .args(["-KILL", pid.trim()])
                    .stderr(std::process::Stdio::null())
                    .status(),
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn run_sigterm_exits_143_and_emits_run_finished() {
    // CI runners and container runtimes stop jobs with SIGTERM, so it must
    // take the same drain path as SIGINT and exit 128 + 15.
    use std::time::Duration;

    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = PidFile(dir.path().join("sleep.pid"));
    let spec = json!({
        "budget": budget(),
        "commands": { "nap": { "argv": [
            "sh", "-c", format!("echo $$ > '{}'; exec sleep 30", pid_file.0.display())
        ] } },
    });
    let (_script_dir, path) = write_script(&[], &spec, "await ctx.cmd.nap(); return 1;");
    let (mut child, head, rest) =
        spawn_until_event(&["run", &path], "node_started", Duration::from_secs(10));
    // `node_started` precedes the spawn; the pid proves the command is running.
    pid_file.wait_written(&mut child, Duration::from_secs(5));

    send_signal(&child, "-TERM");

    let exit_status = wait_for_exit(&mut child, Duration::from_secs(10));
    let stdout = rest.join().expect("stdout reader thread");

    assert_eq!(
        exit_status.code(),
        Some(143),
        "expected exit 143 on SIGTERM, got {exit_status:?}: head=\n{head}\nstdout=\n{stdout}",
    );
    let last = stdout.lines().last().expect("events after the signal");
    let end: Value = serde_json::from_str(last).expect("event envelope");
    assert_eq!(end["event"]["type"], "run_finished", "{end}");
    assert_eq!(end["event"]["ok"], false, "{end}");
    assert_eq!(
        end["event"]["failed_nodes"],
        json!(["nap#1", "<interrupted>"]),
        "{end}"
    );
}

/// Stdio MCP server that writes its pid to `argv[1]`, ignores SIGTERM, and
/// lingers for 60s after stdin closes, so a graceful MCP drain always stalls.
#[cfg(unix)]
const STUBBORN_MCP: &str = r#"
import sys, json, os, signal, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
with open(sys.argv[1], "w") as f:
    f.write(f"{os.getpid()}\n")
for raw in sys.stdin:
    msg = json.loads(raw)
    m, mid = msg.get("method", ""), msg.get("id")
    if m == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {}, "serverInfo": {"name": "f", "version": "0"}}
    elif m == "tools/list":
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
time.sleep(60)
"#;

/// Waits until the file `orno` writes to contains `needle`; kills `orno` and panics after 10 s.
#[cfg(unix)]
fn wait_for_output(orno: &mut std::process::Child, path: &std::path::Path, needle: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let output = std::fs::read_to_string(path).expect("read orno output");
        if output.contains(needle) {
            return;
        }
        if std::time::Instant::now() >= deadline {
            drop(orno.kill());
            panic!("orno never wrote `{needle}`: {output}");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[cfg(unix)]
#[test]
fn second_signal_skips_graceful_drain() {
    use std::time::Duration;

    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("stubborn.py");
    std::fs::write(&script, STUBBORN_MCP).expect("write script");
    let mcp_pid = PidFile(dir.path().join("mcp.pid"));
    let sleep_pid = PidFile(dir.path().join("sleep.pid"));
    let spec = json!({
        "budget": budget(),
        "agents": { "user": mcp_user("stubborn") },
        "mcp_servers": { "stubborn": {
            "transport": "stdio", "command": ["python3", script, mcp_pid.0],
        } },
        "commands": { "nap": { "argv": [
            "sh", "-c", format!("echo $$ > '{}'; exec sleep 30", sleep_pid.0.display())
        ] } },
    });
    let (_script_dir, path) = write_script(&[], &spec, "await ctx.cmd.nap(); return 1;");
    let stdout_path = dir.path().join("stdout.ndjson");
    let stderr_path = dir.path().join("stderr.ndjson");
    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("orno"))
        .args(["run", &path])
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .env("RUST_LOG", "warn")
        .stdout(std::fs::File::create(&stdout_path).expect("stdout file"))
        .stderr(std::fs::File::create(&stderr_path).expect("stderr file"))
        .spawn()
        .expect("spawn orno");
    mcp_pid.wait_written(&mut child, Duration::from_secs(5));
    sleep_pid.wait_written(&mut child, Duration::from_secs(5));

    send_signal(&child, "-INT");
    wait_for_output(&mut child, &stdout_path, "mcp_server_shutting_down");
    send_signal(&child, "-INT");
    let exit_status = wait_for_exit(&mut child, Duration::from_secs(15));
    let stdout = std::fs::read_to_string(&stdout_path).expect("read stdout");
    let stderr = std::fs::read_to_string(&stderr_path).expect("read stderr");

    assert_eq!(
        exit_status.code(),
        Some(130),
        "expected exit 130, got {exit_status:?}: {stdout}\n{stderr}",
    );
    assert!(stderr.contains("second signal"), "{stderr}");
    assert!(
        !stdout.contains("mcp_server_exited"),
        "the second SIGINT must skip the MCP drain: {stdout}"
    );
}

/// A plan whose agent may call `callback.lookup`, a tool only an SDK host can serve.
fn callback_tools_spec() -> Value {
    let mut user = agent("openai", &strict_policy());
    user["allowed_tools"] = json!(["callback.lookup"]);
    user["policy"]["max_tool_calls"] = json!(1);
    json!({
        "budget": budget(),
        "agents": { "user": user },
        "callback_tools": { "lookup": {
            "description": "Look a user up by name.",
            "input_schema": { "type": "object", "properties": { "q": { "type": "string" } } },
            "effect": "read_only",
        } },
    })
}

#[test]
fn run_refuses_callback_tools_naming_the_sdk() {
    let (_dir, path) = write_script(&[], &callback_tools_spec(), "return 1;");
    orno()
        .args(["run", &path])
        .assert()
        .failure()
        .stderr(contains("callback_tools"))
        .stderr(contains("SDK"));
}

#[test]
fn validate_refuses_callback_tools_naming_the_sdk() {
    let (_dir, path) = write_script(&[], &callback_tools_spec(), "return 1;");
    orno()
        .args(["validate", &path])
        .assert()
        .failure()
        .stderr(contains("callback_tools"))
        .stderr(contains("SDK"));
}

mod dotenv_tests {
    use super::*;
    use assert_cmd::assert::Assert;
    use std::io::Write;
    use std::path::{Path, PathBuf};

    const DOTENV_LIMIT: usize = 1024 * 1024;

    fn dotenv(body: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().expect("create dotenv fixture");
        file.write_all(body.as_bytes())
            .expect("write dotenv fixture");
        file
    }

    fn dotenv_pipeline() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = dir.path().join("dotenv.js");
        std::fs::write(
            &script,
            r#"
export const env = ["ORNO_DOTENV_VALUE"];
export const secrets = ["ORNO_DOTENV_TOKEN"];
export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 10 } }; }
export async function run(ctx) { return ctx.env.ORNO_DOTENV_VALUE; }
"#,
        )
        .expect("write pipeline");
        (dir, script)
    }

    fn run_dotenv(script: &Path) -> Command {
        let mut cmd = orno();
        cmd.arg("run")
            .arg(script)
            .env_remove("ORNO_DOTENV_VALUE")
            .env_remove("ORNO_DOTENV_TOKEN");
        cmd
    }

    fn assert_dotenv_output(file: &Path, expected: &str) {
        let (_dir, script) = dotenv_pipeline();
        let output = run_dotenv(&script)
            .arg("--env-file")
            .arg(file)
            .assert()
            .success();
        assert_run_output(&output, expected);
    }

    fn assert_run_output(output: &Assert, expected: &str) {
        let events = stdout_events(output);
        let finished = &events.last().expect("run events")["event"];
        assert_eq!(finished["type"], "run_finished");
        assert_eq!(finished["output"], expected);
    }

    fn warning_for(output: &Assert, field: &str, value: &str) -> Value {
        let stderr = String::from_utf8_lossy(&output.get_output().stderr);
        stderr
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|record| record["level"] == "WARN" && record["fields"][field] == value)
            .unwrap_or_else(|| panic!("expected warning with {field}={value} in stderr: {stderr}"))
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;

        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("set mode");
    }

    #[cfg(unix)]
    #[test]
    fn public_env_file_supplies_declared_env() {
        let file = dotenv("ORNO_DOTENV_VALUE=from-public-env-file\n");
        set_mode(file.path(), 0o644);

        assert_dotenv_output(file.path(), "from-public-env-file");
    }

    #[cfg(unix)]
    #[test]
    fn public_env_file_rejects_declared_secret_even_with_private_override() {
        let (_dir, script) = dotenv_pipeline();
        let public_file = dotenv(
            "ORNO_DOTENV_VALUE=public-value\nORNO_DOTENV_TOKEN=dummy-public-binding-canary\n",
        );
        let private_file = dotenv("ORNO_DOTENV_TOKEN=dummy-private-override-canary\n");
        set_mode(public_file.path(), 0o644);
        set_mode(private_file.path(), 0o600);

        run_dotenv(&script)
            .arg("--env-file")
            .arg(public_file.path())
            .arg("--secrets-file")
            .arg(private_file.path())
            .assert()
            .failure()
            .stderr(contains(public_file.path().display().to_string()))
            .stderr(contains("ORNO_DOTENV_TOKEN"))
            .stderr(
                contains("0644")
                    .or(contains("permissions"))
                    .or(contains("readable")),
            )
            .stderr(contains("dummy-public-binding-canary").not())
            .stderr(contains("dummy-private-override-canary").not())
            .stdout(contains("dummy-public-binding-canary").not())
            .stdout(contains("dummy-private-override-canary").not());
    }

    #[cfg(unix)]
    fn assert_private_binding(flag: &str, binding: &str, expected: &str, canary: &str) {
        let expected_file = dotenv(expected);
        let spec = json!({
            "budget": budget(),
            "commands": { "check": {
                "argv": ["sh", "-c", r#"printf %s "$TOKEN" | cmp -s - "$1" && printf match"#,
                         "check", expected_file.path()],
                "env": { "TOKEN": { "$secret": "ORNO_DOTENV_TOKEN" } }
            } }
        });
        let (_dir, script) = write_script(
            &["ORNO_DOTENV_TOKEN"],
            &spec,
            "return (await ctx.cmd.check()).stdout;",
        );
        let file = dotenv(binding);
        set_mode(file.path(), 0o600);

        let output = run_dotenv(Path::new(&script))
            .env_remove("TOKEN")
            .arg(flag)
            .arg(file.path())
            .output()
            .expect("run credential comparison");
        assert!(!String::from_utf8_lossy(&output.stdout).contains(canary));
        assert!(!String::from_utf8_lossy(&output.stderr).contains(canary));
        assert!(
            output.status.success(),
            "{flag} credential byte comparison failed"
        );
        let stdout = std::str::from_utf8(&output.stdout).expect("valid UTF-8 in events");
        let finished: Value =
            serde_json::from_str(stdout.lines().last().expect("run events")).expect("valid event");
        assert_eq!(finished["event"]["type"], "run_finished");
        assert_eq!(finished["event"]["output"], "match");
    }

    #[cfg(unix)]
    #[test]
    fn private_env_file_supplies_declared_secret() {
        assert_private_binding(
            "--env-file",
            "ORNO_DOTENV_TOKEN=dummy-private-binding\n",
            "dummy-private-binding",
            "dummy-private-binding",
        );
    }

    #[cfg(unix)]
    #[test]
    fn secrets_file_checks_permissions_before_decoding() {
        let (_dir, script) = dotenv_pipeline();
        let mut file = dotenv("ORNO_DOTENV_TOKEN=dummy-invalid-binding-canary");
        file.write_all(b"\xff\n").expect("write invalid UTF-8 byte");

        for mode in [0o644, 0o640, 0o620, 0o610, 0o604, 0o602, 0o601] {
            set_mode(file.path(), mode);
            run_dotenv(&script)
                .arg("--secrets-file")
                .arg(file.path())
                .assert()
                .failure()
                .stderr(contains(file.path().display().to_string()))
                .stderr(contains("0600").or(contains("permission")))
                .stderr(contains("UTF-8").or(contains("utf-8")).not())
                .stderr(contains("dummy-invalid-binding-canary").not())
                .stdout(contains("dummy-invalid-binding-canary").not());
        }

        set_mode(file.path(), 0o600);
        run_dotenv(&script)
            .arg("--secrets-file")
            .arg(file.path())
            .assert()
            .failure()
            .stderr(contains(file.path().display().to_string()))
            .stderr(contains("UTF-8").or(contains("utf-8")))
            .stderr(contains("dummy-invalid-binding-canary").not())
            .stdout(contains("dummy-invalid-binding-canary").not());
    }

    const DUMMY_PEM: &str = "-----BEGIN TEST KEY-----\nZHVtbXk=\n-----END TEST KEY-----\n";

    #[test]
    fn dotenv_reads_physical_newlines_in_double_quotes() {
        let file = dotenv(&format!("ORNO_DOTENV_VALUE=\"{DUMMY_PEM}\" # comment\n"));

        assert_dotenv_output(file.path(), DUMMY_PEM);
    }

    #[test]
    fn dotenv_decodes_newline_escapes_in_double_quotes() {
        let escaped = DUMMY_PEM.replace('\n', "\\n");
        let file = dotenv(&format!("ORNO_DOTENV_VALUE=\"{escaped}\"\n"));

        assert_dotenv_output(file.path(), DUMMY_PEM);
    }

    #[cfg(unix)]
    #[test]
    fn private_secrets_file_reads_physical_pem_newlines() {
        assert_private_pem(DUMMY_PEM);
    }

    #[cfg(unix)]
    #[test]
    fn private_secrets_file_normalizes_physical_pem_crlf() {
        assert_private_pem(&DUMMY_PEM.replace('\n', "\r\n"));
    }

    #[cfg(unix)]
    #[test]
    fn private_secrets_file_decodes_escaped_pem_newlines() {
        assert_private_pem(&DUMMY_PEM.replace('\n', "\\n"));
    }

    #[cfg(unix)]
    fn assert_private_pem(pem: &str) {
        assert_private_binding(
            "--secrets-file",
            &format!("ORNO_DOTENV_TOKEN=\"{pem}\"\n"),
            DUMMY_PEM,
            "ZHVtbXk=",
        );
    }

    #[test]
    fn dotenv_keeps_backslash_and_dollar_literal_in_multiline_single_quotes() {
        for line_ending in ["\n", "\r\n"] {
            let literal = format!("first\\n$ORNO_DOTENV_VALUE{line_ending}second");
            let file = dotenv(&format!("ORNO_DOTENV_VALUE='{literal}'\n"));

            assert_dotenv_output(file.path(), &literal);
        }
    }

    #[test]
    fn dotenv_keeps_variable_references_literal_in_double_quotes_and_unquoted_values() {
        let (_dir, script) = dotenv_pipeline();
        let literal = "$ORNO_DOTENV_OTHER/${ORNO_DOTENV_OTHER}";
        for value in [format!("\"{literal}\""), literal.to_string()] {
            let file = dotenv(&format!("ORNO_DOTENV_VALUE={value}\n"));
            let output = run_dotenv(&script)
                .env("ORNO_DOTENV_OTHER", "should-not-expand")
                .arg("--env-file")
                .arg(file.path())
                .assert()
                .success();
            assert_run_output(&output, literal);
        }
    }

    #[test]
    fn dotenv_applies_last_binding_at_each_precedence_level() {
        let (_dir, script) = dotenv_pipeline();
        let first = dotenv("ORNO_DOTENV_VALUE=first-entry\nORNO_DOTENV_VALUE=last-entry\n");
        let second = dotenv("ORNO_DOTENV_VALUE=last-file\n");
        let with_first_file = || {
            let mut cmd = run_dotenv(&script);
            cmd.env("ORNO_DOTENV_VALUE", "from-process")
                .arg("--env-file")
                .arg(first.path());
            cmd
        };

        assert_run_output(&with_first_file().assert().success(), "last-entry");
        assert_run_output(
            &with_first_file()
                .arg("--env-file")
                .arg(second.path())
                .assert()
                .success(),
            "last-file",
        );
        assert_run_output(
            &with_first_file()
                .args([
                    "-e",
                    "ORNO_DOTENV_VALUE=first-inline",
                    "-e",
                    "ORNO_DOTENV_VALUE=last-inline",
                ])
                .arg("--env-file")
                .arg(second.path())
                .assert()
                .success(),
            "last-inline",
        );
    }

    #[test]
    fn dotenv_warns_about_unlisted_env_file_keys_without_values() {
        let (_dir, script) = dotenv_pipeline();
        let file = dotenv(
            "ORNO_DOTENV_VALUE=listed-value\nORNO_DOTENV_UNLISTED=dummy-unlisted-value-canary\n",
        );
        let output = run_dotenv(&script)
            .env("RUST_LOG", "warn")
            .arg("--env-file")
            .arg(file.path())
            .assert()
            .success()
            .stderr(contains("dummy-unlisted-value-canary").not())
            .stdout(contains("dummy-unlisted-value-canary").not());

        assert_run_output(&output, "listed-value");
        let warning = warning_for(&output, "env.name", "ORNO_DOTENV_UNLISTED");
        assert_eq!(
            warning["fields"]["env.file"],
            file.path().display().to_string()
        );
        let message = warning["fields"]["message"].as_str().expect("message");
        assert!(message.contains("not declared"), "{warning}");
    }

    #[test]
    fn dotenv_warns_about_an_empty_inline_value_with_a_structured_key() {
        let (_dir, script) = dotenv_pipeline();
        let output = run_dotenv(&script)
            .env("RUST_LOG", "warn")
            .args(["-e", "ORNO_DOTENV_VALUE="])
            .assert()
            .success();

        assert_run_output(&output, "");
        let warning = warning_for(&output, "key", "ORNO_DOTENV_VALUE");
        let message = warning["fields"]["message"].as_str().expect("message");
        assert!(message.contains("empty value"), "{warning}");
        assert!(!message.contains("ORNO_DOTENV_VALUE"), "{warning}");
    }

    fn dotenv_at_size(size: usize) -> tempfile::NamedTempFile {
        let mut body = String::from("#dotenv-content-canary ");
        let binding = "\nORNO_DOTENV_VALUE=at-limit";
        body.extend(std::iter::repeat_n(' ', size - body.len() - binding.len()));
        body.push_str(binding);
        dotenv(&body)
    }

    #[test]
    fn dotenv_accepts_exact_byte_limit() {
        let file = dotenv_at_size(DOTENV_LIMIT);

        assert_dotenv_output(file.path(), "at-limit");
    }

    #[test]
    fn dotenv_rejects_one_byte_over_limit() {
        let (_dir, script) = dotenv_pipeline();
        let file = dotenv_at_size(DOTENV_LIMIT + 1);

        run_dotenv(&script)
            .arg("--env-file")
            .arg(file.path())
            .assert()
            .failure()
            .stderr(contains(file.path().display().to_string()))
            .stderr(
                contains("limit")
                    .or(contains("too large"))
                    .or(contains("exceeds")),
            )
            .stderr(contains("dotenv-content-canary").not())
            .stdout(contains("dotenv-content-canary").not());
    }

    #[test]
    fn dotenv_reports_physical_line_without_values_after_multiline_binding() {
        let (_dir, script) = dotenv_pipeline();
        let file = dotenv(
            "# a comment\nORNO_DOTENV_VALUE=\"dummy-multiline-canary\ncontinued\n\"\n\
             ORNO_DOTENV_VALUE=\"dummy-quoted-canary\" dummy-trailing-canary\n",
        );

        run_dotenv(&script)
            .arg("--env-file")
            .arg(file.path())
            .assert()
            .failure()
            .stderr(contains(file.path().display().to_string()))
            .stderr(contains("line 5"))
            .stderr(contains("ORNO_DOTENV_VALUE"))
            .stderr(contains("dummy-multiline-canary").not())
            .stderr(contains("dummy-quoted-canary").not())
            .stderr(contains("dummy-trailing-canary").not())
            .stdout(contains("dummy-multiline-canary").not())
            .stdout(contains("dummy-quoted-canary").not())
            .stdout(contains("dummy-trailing-canary").not());
    }
}
