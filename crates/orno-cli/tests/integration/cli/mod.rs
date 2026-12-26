//! Smoke-level CLI integration tests for JS pipelines.

mod dotenv;
mod mcp;
mod plan_credentials;
mod plan_middleware;
mod plan_schema;
mod published;
mod run;
#[cfg(unix)]
mod signals;
mod validate;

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
