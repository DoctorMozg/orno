use std::collections::BTreeSet;

use super::*;

fn agent(pass: &[&str]) -> Value {
    serde_json::json!({
        "model": "m", "provider": "openai",
        "policy": {
            "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
            "max_subagent_depth": 0, "allow_mutations": false,
            "allow_network": false, "max_parse_retries": 0,
            "bash_env": { "pass": pass }
        }
    })
}

/// Two agents so the result must merge every agent's `pass` list.
fn spec_passing(first: &[&str], second: &[&str]) -> PipelineSpec {
    let value = serde_json::json!({
        "budget": { "max_agent_calls": 1, "timeout_secs": 60 },
        "agents": { "a": agent(first), "b": agent(second) }
    });
    PipelineSpec::from_plan_value(value, &[]).expect("spec is valid")
}

fn host_env(name: &str) -> Option<String> {
    match name {
        "GITHUB_TOKEN" => Some("ghp_abc123".to_string()),
        "SHORT_TOKEN" => Some("x".to_string()),
        "MY_VAR" => Some("a1b2c3d4e5f6g7h8i9".to_string()),
        "DEBUG" => Some("1".to_string()),
        "WORK_DIR" => Some("/home/user/project".to_string()),
        "NOT_PASSED_TOKEN" => Some("ghp_never_passed_99".to_string()),
        _ => None,
    }
}

#[test]
fn a_passed_credential_named_variable_joins_the_redaction_set() {
    let spec = spec_passing(&["GITHUB_TOKEN"], &[]);

    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), host_env);
    assert_ne!(redactor.redact("ghp_abc123"), "ghp_abc123");
}

#[test]
fn a_credential_name_is_redacted_whatever_its_value_looks_like() {
    let spec = spec_passing(&["SHORT_TOKEN"], &[]);
    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), host_env);
    assert_ne!(redactor.redact("x"), "x");
}

#[test]
fn an_opaque_value_under_an_ordinary_name_joins_the_redaction_set() {
    let spec = spec_passing(&[], &["MY_VAR"]);
    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), host_env);
    assert_ne!(redactor.redact("a1b2c3d4e5f6g7h8i9"), "a1b2c3d4e5f6g7h8i9");
}

#[test]
fn ordinary_values_under_ordinary_names_are_not_redacted() {
    let spec = spec_passing(&["DEBUG"], &["WORK_DIR"]);
    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), host_env);
    assert!(redactor.is_noop());
}

#[test]
fn an_unset_passed_name_adds_nothing() {
    let spec = spec_passing(&["UNSET_TOKEN"], &[]);
    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), host_env);
    assert!(redactor.is_noop());
}

#[test]
fn only_provider_keys_and_names_listed_in_pass_are_read() {
    let spec = spec_passing(&["GITHUB_TOKEN"], &["MY_VAR", "DEBUG"]);
    let queried = std::cell::RefCell::new(BTreeSet::new());
    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), |name| {
        queried.borrow_mut().insert(name.to_owned());
        host_env(name)
    });
    assert_eq!(
        queried.into_inner(),
        BTreeSet::from(["DEBUG", "GITHUB_TOKEN", "MY_VAR", "OPENAI_API_KEY"].map(String::from))
    );
    assert_ne!(redactor.redact("ghp_abc123"), "ghp_abc123");
    assert_ne!(redactor.redact("a1b2c3d4e5f6g7h8i9"), "a1b2c3d4e5f6g7h8i9");
}

#[test]
fn declared_secrets_and_host_credentials_with_the_same_name_are_all_protected() {
    let spec = spec_passing(&["GITHUB_TOKEN"], &[]);
    let declared = BTreeMap::from([
        (
            "GITHUB_TOKEN".to_owned(),
            "declared-github-value".to_owned(),
        ),
        (
            "OPENAI_API_KEY".to_owned(),
            "declared-openai-value".to_owned(),
        ),
    ]);
    let redactor = Redactor::for_pipeline(&spec, &declared, |name| {
        if name == "OPENAI_API_KEY" {
            Some("host-openai-value".to_owned())
        } else {
            host_env(name)
        }
    });
    for credential in [
        "declared-github-value",
        "ghp_abc123",
        "declared-openai-value",
        "host-openai-value",
    ] {
        assert_ne!(redactor.redact(credential), credential);
    }
}
