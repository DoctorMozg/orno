//! Secrets in the environment of the `Bash` tool.

use super::*;

// Credential canaries: assertions on them use `assert!` with fixed messages, never
// `assert_eq!`, and errors pass through `scrubbed`, so no failure prints a canary.
const BASH_ENV_LITERAL: &str = "bash-env-literal-canary-7f3k";
const BASH_ENV_SECRET: &str = "bash-env-secret-canary-9q2m";

fn bash_env_agents(set: Value) -> Value {
    let mut agents = bash_agent(&[], &[], None);
    agents["a"]["policy"]["bash_env"]["set"] = set;
    agents
}

fn scrubbed(err: &str) -> String {
    err.replace(BASH_ENV_LITERAL, "<literal>")
        .replace(BASH_ENV_SECRET, "<secret>")
}

fn parse_bash_env(set: Value) -> PipelineSpec {
    parse(with_agents(bash_env_agents(set)))
        .unwrap_or_else(|err| panic!("valid bash_env: {}", scrubbed(&err)))
}

#[test]
fn bash_env_set_accepts_a_declared_secret_handle() {
    let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" } }));

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(
        plan["agents"]["a"]["policy"]["bash_env"]["set"]["API_KEY"],
        json!({ "$secret": "TOKEN" })
    );
}

#[test]
fn bash_env_set_rejects_an_undeclared_secret_handle() {
    let err = parse(with_agents(bash_env_agents(
        json!({ "API_KEY": { "$secret": "OTHER" } }),
    )))
    .expect_err("OTHER is not declared");

    assert!(
        err.contains("agents.a.policy.bash_env.set.API_KEY") && err.contains("`OTHER`"),
        "{err}"
    );
}

#[test]
fn bash_env_set_secret_handle_is_resolved() {
    let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" }, "MODE": "fast" }));

    let resolved = spec
        .resolve_secrets(&BTreeMap::from([(
            "TOKEN".to_string(),
            BASH_ENV_SECRET.to_string(),
        )]))
        .unwrap_or_else(|err| panic!("TOKEN has a value: {}", scrubbed(&err.to_string())));

    let plan = resolved.to_plan_value().expect("serializes");
    let set = &plan["agents"]["a"]["policy"]["bash_env"]["set"];
    assert!(
        set["API_KEY"] == json!(BASH_ENV_SECRET),
        "the handle must resolve to the secret value"
    );
    assert_eq!(set["MODE"], json!("fast"));
}

#[test]
fn bash_env_set_secret_without_a_value_is_named() {
    let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" } }));

    let err = spec
        .resolve_secrets(&BTreeMap::new())
        .expect_err("no value for TOKEN")
        .to_string();

    assert!(err.contains("`TOKEN`"), "{err}");
}

#[test]
fn bash_env_set_literal_feeds_literal_credentials() {
    let spec =
        parse_bash_env(json!({ "MODE": BASH_ENV_LITERAL, "API_KEY": { "$secret": "TOKEN" } }));

    let credentials = spec.literal_credentials();

    assert!(
        credentials
            .get("agents.a.policy.bash_env.set.MODE")
            .map(String::as_str)
            == Some(BASH_ENV_LITERAL),
        "the literal `bash_env.set` value must be a credential under its path"
    );
    assert!(
        !credentials.contains_key("agents.a.policy.bash_env.set.API_KEY"),
        "a handle contributes no literal"
    );
}

#[test]
fn bash_env_set_literal_is_masked_in_the_plan_display() {
    let spec =
        parse_bash_env(json!({ "MODE": BASH_ENV_LITERAL, "API_KEY": { "$secret": "TOKEN" } }));

    let display = spec.to_plan_display_value().expect("serializes");

    assert!(
        !display.to_string().contains(BASH_ENV_LITERAL),
        "the plan display must not carry the literal"
    );
    let set = &display["agents"]["a"]["policy"]["bash_env"]["set"];
    assert!(set["MODE"] == json!("***"), "the literal shows as `***`");
    assert_eq!(set["API_KEY"], json!({ "$secret": "TOKEN" }));
}

#[test]
fn bash_env_set_is_listed_in_the_secret_handle_hint() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["system"] = json!({ "$secret": "TOKEN" });
    value["agents"] = json!({ "a": cfg });

    let err = parse(value).expect_err("a system prompt takes no handle");

    assert!(
        err.contains("secret handles go in") && err.contains("bash_env.set"),
        "{err}"
    );
}
