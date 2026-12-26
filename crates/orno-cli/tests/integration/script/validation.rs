//! Scripts accepted or refused before they run.

use super::*;

#[test]
fn validate_accepts_a_valid_script() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js"), "-e", "TICKET=1"])
        .assert()
        .success()
        .stdout(contains("ok: agents=1 mcp_servers=1 commands=1"));
}

#[test]
fn secret_on_argv_is_refused() {
    orno()
        .args([
            "validate",
            &fixture("valid/pipeline.js"),
            "-e",
            "TICKET=1",
            "-e",
            "GATEWAY_TOKEN=x",
        ])
        .assert()
        .failure()
        .stderr(contains("GATEWAY_TOKEN"));
}

#[test]
fn zero_budget_is_rejected_with_a_schema_hint() {
    orno()
        .args(["validate", &fixture("invalid/bad_budget.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("budget.max_agent_calls").not());
}

#[test]
fn import_outside_the_pipeline_directory_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/import_escape.js")])
        .assert()
        .failure()
        .stderr(contains("module import rejected"))
        .stderr(contains("check allowed imports and the pipeline directory"))
        .stderr(contains("../valid/lib/policy.js").not());
}

#[test]
fn secret_handle_in_a_prompt_is_rejected_without_a_dynamic_path() {
    orno()
        .args(["validate", &fixture("invalid/secret_in_prompt.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("agents.a.system").not());
}

#[test]
fn undeclared_secret_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/undeclared_secret.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan() failed (JavaScript exception)"))
        .stderr(contains("MISSING").not());
}

#[test]
fn a_pipeline_without_run_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/no_run.js")])
        .assert()
        .failure()
        .stderr(contains("`run`"));
}

#[test]
fn unknown_provider_is_rejected_without_naming_it() {
    orno()
        .args(["validate", &fixture("invalid/unknown_provider.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("opneai").not());
}

#[test]
fn file_tool_without_roots_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/read_without_roots.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("agent `a`").not());
}

#[test]
fn a_throwing_plan_reports_its_phase_and_category() {
    orno()
        .args(["plan", &fixture("invalid/throws.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan() failed (JavaScript exception)"))
        .stderr(contains("plan blew up").not());
}
