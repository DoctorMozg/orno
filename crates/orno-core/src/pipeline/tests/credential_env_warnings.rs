//! Warnings for credentials written into an environment block.

use super::*;

const TOKEN_CANARY: &str = "bash-env-warn-canary-8m4v";

#[test]
fn a_bash_env_literal_under_a_credential_key_suggests_a_secret() {
    let cfg = agent_with(
        &["Bash"],
        json!({ "allow_mutations": true, "allow_network": true,
                "bash_env": { "set": { "API_TOKEN": TOKEN_CANARY, "DEBUG": "1" } } }),
    );
    let warnings: Vec<String> = check(spec(json!({ "a": cfg }), json!({})))
        .expect("only a warning")
        .warnings()
        .into_iter()
        .filter(|w| w.contains("bash_env"))
        .map(|w| w.replace(TOKEN_CANARY, "<value>"))
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].contains("agents.a.policy.bash_env.set.API_TOKEN")
            && warnings[0].contains(r#"secret("API_TOKEN")"#),
        "{warnings:?}"
    );
    assert!(
        !warnings[0].contains("<value>"),
        "the warning echoes the value"
    );
}

#[test]
fn a_literal_under_a_credential_key_suggests_a_secret() {
    let reaches_s = agent_with(
        &["mcp.s.*"],
        json!({ "allow_mutations": true, "allow_network": true }),
    );
    let mut value = spec(
        json!({ "a": reaches_s }),
        json!({ "s": { "transport": "stdio", "command": ["srv"],
                       "env": { "GITHUB_TOKEN": "ghp_x", "DEBUG": "1" } } }),
    );
    value["commands"] =
        json!({ "c": { "argv": ["true"], "env": { "API_KEY": { "$secret": "K" } } } });
    let warnings = PipelineSpec::from_plan_value(value, &["K".to_string()])
        .expect("only a warning")
        .warnings();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].contains("mcp_servers.s.env.GITHUB_TOKEN"),
        "{warnings:?}"
    );
    assert!(
        warnings[0].contains(r#"secret("GITHUB_TOKEN")"#),
        "{warnings:?}"
    );
}
