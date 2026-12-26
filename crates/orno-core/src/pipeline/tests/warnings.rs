//! Settings that are accepted with a warning.

use std::collections::BTreeMap;

use super::*;

fn agents_of(value: &Value) -> BTreeMap<String, super::super::AgentConfig> {
    serde_json::from_value(value.clone()).expect("agents parse")
}

#[test]
fn a_domain_list_without_network_warns_without_failing() {
    let cfg = agent_with(&[], json!({ "allowed_domains": ["api.test"] }));
    let agents = json!({ "a": cfg });
    check(spec(agents.clone(), json!({}))).expect("only a warning");
    let warnings = checks::warnings(&agents_of(&agents));
    assert!(
        warnings.iter().any(|w| w.contains("will never apply")),
        "{warnings:?}"
    );
}

#[rstest]
#[case::roots(json!({ "roots": ["/w"] }))]
#[case::domains(json!({ "allowed_domains": ["x.test"], "allow_network": true }))]
fn mcp_next_to_roots_or_domains_warns(#[case] patch: Value) {
    let mut patch = patch;
    patch["allow_mutations"] = json!(true);
    patch["allow_network"] = json!(true);
    let agents = json!({ "a": agent_with(&["mcp.srv.x"], patch) });
    let warnings = checks::warnings(&agents_of(&agents));
    assert!(
        warnings.iter().any(|w| w.contains("lists MCP tools")),
        "{warnings:?}"
    );
}
