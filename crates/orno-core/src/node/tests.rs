use serde_json::json;

use super::*;

fn agent_request() -> AgentNodeRequest {
    let cfg: AgentConfig = serde_json::from_value(json!({
        "model": "gpt-5",
        "provider": "openai",
        "policy": {
            "max_iterations": 1,
            "max_total_tokens": 1000,
            "max_tool_calls": 0,
            "max_subagent_depth": 0,
            "allow_mutations": false,
            "allow_network": false,
            "max_parse_retries": 0,
        },
    }))
    .expect("a minimal agent config deserializes");
    AgentNodeRequest::for_call("coder", "go".into(), &cfg, None).expect("no secret headers")
}

#[test]
fn agent_request_for_call_is_not_bound_to_a_workspace() {
    assert_eq!(agent_request().workspace, None);
}

#[test]
fn bind_workspace_records_the_worktree_on_the_agent_request() {
    let mut request = agent_request();

    request.bind_workspace(Path::new("/wt/a"));

    assert_eq!(request.workspace, Some(PathBuf::from("/wt/a")));
}

// Request hashes and recordings are built from the serialized request.
#[test]
fn bound_workspace_stays_out_of_the_serialized_agent_request() {
    let mut request = agent_request();

    request.bind_workspace(Path::new("/wt/a"));

    let value = serde_json::to_value(&request).expect("request serializes");
    assert!(value.get("workspace").is_none(), "{value}");
}
