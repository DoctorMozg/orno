//! Plans accepted or refused before they run.

use super::*;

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
