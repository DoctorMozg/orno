//! The plan a script returns, and the secrets in it.

use super::*;

fn plan_spec(body: &str) -> Result<PipelineSpec, String> {
    let dir = TempDir::new().expect("tempdir");
    let vm = load_in(&dir, &pipeline_js(body)).map_err(|e| e.to_string())?;
    let value = vm.plan(env()).map_err(|e| e.to_string())?;
    PipelineSpec::from_plan_value(value, &vm.declared().secrets).map_err(|e| e.to_string())
}

#[test]
fn full_spec_loads_and_prints_secrets_as_handles() {
    let body = format!(
        "return {{ {BUDGET}, agents: {{ triage: {AGENT} }}, \
         mcp_servers: {{ git: {{ transport: \"stdio\", command: [\"git-mcp\"], \
         env: {{ TOKEN: secret(\"TOKEN\") }} }} }}, \
         commands: {{ build: {{ argv: [\"make\", ctx.env.E1], timeout_secs: 30, \
         env: {{ K: secret(\"TOKEN\") }} }} }} }};"
    );
    let spec = plan_spec(&body).expect("valid spec");
    assert_eq!(spec.commands["build"].argv, ["make", "one"]);
    let printed = spec.to_plan_value().expect("prints");
    assert_eq!(
        printed["commands"]["build"]["env"]["K"],
        json!({ "$secret": "TOKEN" })
    );
    assert_eq!(
        printed["mcp_servers"]["git"]["env"]["TOKEN"],
        json!({ "$secret": "TOKEN" })
    );
    assert!(!printed.to_string().contains("secrets."), "{printed}");
}

#[rstest]
#[case::zero_budget(
    "return { budget: { max_agent_calls: 0, timeout_secs: 60 } };",
    "budget.max_agent_calls"
)]
#[case::missing_budget("return {};", "budget")]
#[case::unknown_field(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, nodes: [] };",
    "nodes"
)]
#[case::wrong_type(
    "return { budget: { max_agent_calls: \"1\", timeout_secs: 1 } };",
    "budget.max_agent_calls"
)]
#[case::empty_argv(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, commands: { c: { argv: [] } } };",
    "commands.c.argv"
)]
#[case::secret_as_argv(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, commands: { c: { argv: [secret(\"TOKEN\")] } } };",
    "commands.c.argv"
)]
#[case::secret_in_system_prompt(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, \
     agents: { a: { ...AGENT_BASE, system: secret(\"TOKEN\") } } };",
    "agents.a.system"
)]
#[case::subagent_unknown(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, \
     agents: { a: { ...AGENT_BASE, allowed_tools: [\"subagent.ghost\"], \
     policy: { ...AGENT_BASE.policy, max_tool_calls: 1, max_subagent_depth: 1 } } } };",
    "undeclared agent `ghost`"
)]
#[case::mcp_name_collision(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, mcp_servers: { \
     foo: { transport: \"stdio\", command: [\"a\"] }, \
     foo_bar: { transport: \"stdio\", command: [\"b\"] } } };",
    "underscore-prefix"
)]
#[case::cost_cap_without_price(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1, max_cost_usd: 2 }, \
     agents: { a: AGENT_BASE } };",
    "agents.a has no `price`"
)]
#[case::compose_down(
    "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, agents: { \
     parent: { ...AGENT_BASE, allowed_tools: [\"subagent.child\"], \
       policy: { ...AGENT_BASE.policy, max_tool_calls: 1, max_subagent_depth: 2 } }, \
     child: { ...AGENT_BASE, policy: { ...AGENT_BASE.policy, allow_network: true } } } };",
    "cannot delegate to `child`"
)]
fn invalid_spec_is_rejected_with_its_location(#[case] body: &str, #[case] needle: &str) {
    let body = format!("const AGENT_BASE = {AGENT}; {body}");
    let err = plan_spec(&body).expect_err("spec must be rejected");
    assert!(err.contains(needle), "expected `{needle}` in:\n{err}");
}

#[test]
fn a_secret_prefix_survives_into_the_spec() {
    let body = format!(
        "return {{ {BUDGET}, commands: {{ c: {{ argv: [\"true\"], \
         env: {{ AUTH: secret(\"TOKEN\", {{ prefix: \"Bearer \" }}) }} }} }} }};"
    );
    let printed = plan_spec(&body)
        .expect("valid")
        .to_plan_value()
        .expect("prints");
    assert_eq!(
        printed["commands"]["c"]["env"]["AUTH"],
        json!({ "$secret": "TOKEN", "prefix": "Bearer " })
    );
}

#[rstest]
#[case::not_a_string("{ prefix: 1 }", "prefix")]
#[case::unknown_option("{ suffix: \"x\" }", "suffix")]
fn bad_secret_options_fail_inside_plan(#[case] opts: &str, #[case] needle: &str) {
    let err =
        plan_spec(&format!("secret(\"TOKEN\", {opts}); return {{}};")).expect_err("bad options");
    assert!(err.contains(needle), "{err}");
}

#[test]
fn undeclared_secret_fails_inside_plan() {
    let err = plan_spec("secret(\"NOPE\"); return {};").expect_err("undeclared");
    assert!(
        err.contains("NOPE") && err.contains("not declared"),
        "{err}"
    );
}

#[test]
fn forged_handle_for_an_undeclared_secret_is_caught_by_the_spec() {
    let err = plan_spec(&format!(
        "return {{ {BUDGET}, commands: {{ c: {{ argv: [\"x\"], env: {{ A: {{ $secret: \"NOPE\" }} }} }} }} }};"
    ))
    .expect_err("forged handle");
    assert!(
        err.contains("commands.c.env.A") && err.contains("NOPE"),
        "{err}"
    );
}

#[test]
fn printed_spec_is_deterministic() {
    let body = format!("return {{ {BUDGET}, agents: {{ b: {AGENT}, a: {AGENT} }} }};");
    let first = plan_spec(&body)
        .expect("valid")
        .to_plan_value()
        .expect("prints");
    let second = plan_spec(&body)
        .expect("valid")
        .to_plan_value()
        .expect("prints");
    assert_eq!(first.to_string(), second.to_string());
    let keys: Vec<&String> = first["agents"]
        .as_object()
        .expect("object")
        .keys()
        .collect();
    assert_eq!(keys, ["a", "b"]);
}
