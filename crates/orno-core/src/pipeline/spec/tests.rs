mod bash_env_secrets;
mod effort;
mod git;
mod middleware;
mod round_trip;
mod sandbox;
mod secrets;
mod validation;

use serde_json::json;

use super::*;

fn policy() -> Value {
    json!({
        "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 0,
        "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
        "max_parse_retries": 0
    })
}

fn agent() -> Value {
    json!({ "model": "m", "provider": "openai", "policy": policy() })
}

fn minimal() -> Value {
    json!({ "budget": { "max_agent_calls": 2, "timeout_secs": 60 } })
}

fn parse(value: Value) -> Result<PipelineSpec, String> {
    PipelineSpec::from_plan_value(value, &["TOKEN".to_string()]).map_err(|e| e.to_string())
}

/// An agent that lists `Bash` with the given confinement and sandbox.
fn bash_agent(roots: &[&str], domains: &[&str], sandbox: Option<Value>) -> Value {
    let mut cfg = agent();
    cfg["allowed_tools"] = json!(["Bash"]);
    cfg["policy"]["max_tool_calls"] = json!(5);
    cfg["policy"]["allow_mutations"] = json!(true);
    cfg["policy"]["allow_network"] = json!(true);
    cfg["policy"]["roots"] = json!(roots);
    cfg["policy"]["allowed_domains"] = json!(domains);
    if let Some(sandbox) = sandbox {
        cfg["policy"]["sandbox"] = sandbox;
    }
    json!({ "a": cfg })
}

fn with_agents(agents: Value) -> Value {
    let mut value = minimal();
    value["agents"] = agents;
    value
}
