//! Cross-field validation of a `plan()` result, driven through
//! `PipelineSpec::from_plan_value` so each case reads like a pipeline.

#![allow(clippy::needless_pass_by_value)] // json! literals are cheapest to pass by value

mod agent_policy;
mod bash_env;
mod callback_tool;
mod command_mounts;
mod command_tool;
mod cost;
mod credential_env_warnings;
mod custom_providers;
mod declared_effect;
mod delegation;
mod endpoints;
mod literal_credentials;
mod max_output_tokens;
mod mcp_defaults;
mod mcp_effect;
mod mcp_references;
mod mcp_servers;
mod output_schema;
mod plan_errors;
mod price_cache_write;
mod retry;
mod root_modes;
mod search_policy;
mod warnings;
mod workflow;

use rstest::rstest;
use serde_json::{Value, json};

use super::{PipelineSpec, checks};

fn policy() -> Value {
    json!({
        "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 5,
        "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false
    })
}

fn agent(tools: &[&str]) -> Value {
    json!({ "model": "m", "provider": "openai", "allowed_tools": tools, "policy": policy() })
}

fn agent_with(tools: &[&str], policy_patch: Value) -> Value {
    let mut cfg = agent(tools);
    for (key, value) in policy_patch.as_object().expect("patch is an object") {
        cfg["policy"][key] = value.clone();
    }
    cfg
}

fn spec(agents: Value, mcp_servers: Value) -> Value {
    json!({
        "budget": { "max_agent_calls": 2, "timeout_secs": 60 },
        "agents": agents,
        "mcp_servers": mcp_servers,
    })
}

fn stdio() -> Value {
    json!({ "transport": "stdio", "command": ["srv"] })
}

fn check(value: Value) -> Result<PipelineSpec, String> {
    PipelineSpec::from_plan_value(value, &[]).map_err(|e| e.to_string())
}

fn rejection(value: Value) -> String {
    check(value).expect_err("spec must be rejected")
}

/// Accepted when `rejected_for` is empty, otherwise rejected with every needle in the error.
fn assert_outcome(result: Result<PipelineSpec, String>, rejected_for: &[&str]) {
    match result {
        Ok(_) => assert!(
            rejected_for.is_empty(),
            "accepted, expected a rejection naming {rejected_for:?}"
        ),
        Err(err) => {
            assert!(!rejected_for.is_empty(), "expected acceptance: {err}");
            for needle in rejected_for {
                assert!(err.contains(needle), "missing `{needle}` in {err}");
            }
        },
    }
}

fn ro_root(path: &str) -> Value {
    json!({ "path": path, "mode": "ro" })
}

fn rw_root(path: &str) -> Value {
    json!({ "path": path, "mode": "rw" })
}

const NEEDS_MUTATIONS: &str = "requires mutations but allow_mutations is false";
const NEEDS_NETWORK: &str = "requires network but allow_network is false";

/// Accepted when `expected` is empty, otherwise rejected naming `tool` for exactly those gates.
fn assert_effect_gates(result: Result<PipelineSpec, String>, tool: &str, expected: &[&str]) {
    if expected.is_empty() {
        result.expect("the declared effect is granted");
        return;
    }
    let err = result.expect_err("the declared effect is not granted");
    for needle in [NEEDS_MUTATIONS, NEEDS_NETWORK] {
        assert_eq!(
            err.contains(&format!("`{tool}` {needle}")),
            expected.contains(&needle),
            "{needle}: {err}"
        );
    }
}
