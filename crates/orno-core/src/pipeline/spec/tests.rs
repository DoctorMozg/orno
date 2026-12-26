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

#[test]
fn spec_constructors_and_workflow_validation() {
    let budget = SpecBudget::new(4, 120);
    assert_eq!((budget.max_agent_calls, budget.timeout_secs), (4, 120));
    assert!(budget.max_cmd_calls.is_none());
    assert!(budget.max_total_tokens.is_none());
    assert!(budget.max_cost_usd.is_none());

    let spec = PipelineSpec::new(budget);
    assert!(spec.agents.is_empty());
    assert!(spec.mcp_servers.is_empty());
    assert!(spec.commands.is_empty());
    assert!(spec.callback_tools.is_empty());
    assert!(spec.git.is_none());
    assert!(spec.middleware.is_empty());
    assert!(spec.retry.is_none());
    assert!(spec.mcp_defaults.is_none());
    assert!(spec.workflow.is_none());

    let cmd = CommandSpec::new(vec!["echo".into()]);
    assert_eq!(cmd.argv, vec!["echo"]);
    assert!(cmd.env.is_empty() && cmd.timeout_secs.is_none() && cmd.sandbox.is_none());
    assert!(cmd.tool.is_none());

    let cmd_tool = CommandTool::new("print");
    assert_eq!(cmd_tool.description, "print");
    assert_eq!(cmd_tool.effect, DeclaredEffect::default());
    assert!(!cmd_tool.allow_args);

    let cb = CallbackToolSpec::new(
        "lookup",
        json!({"type": "object"}),
        DeclaredEffect::ReadOnly,
    );
    assert_eq!(cb.description, "lookup");
    assert_eq!(cb.effect, DeclaredEffect::ReadOnly);
    assert!(cb.timeout_secs.is_none());

    assert!(is_valid_workflow("team/ci:build_1.0-rc"));
    assert!(!is_valid_workflow(""));
    assert!(!is_valid_workflow("bad name"));
    assert!(!is_valid_workflow(&"a".repeat(129)));
}
