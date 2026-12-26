//! The spec printed by `orno plan`.

use super::*;

fn plan_valid() -> Command {
    let mut cmd = orno();
    cmd.args(["plan", &fixture("valid/pipeline.js"), "-e", "TICKET=TCK-42"]);
    cmd
}

#[test]
fn plan_prints_the_resolved_spec_with_secrets_as_handles() {
    let out = plan_valid().assert().success().get_output().stdout.clone();
    let stdout = String::from_utf8(out).expect("utf8");
    insta::assert_snapshot!(stdout);
}

#[test]
fn plan_output_is_byte_identical_across_runs() {
    let first = plan_valid().output().expect("run").stdout;
    let second = plan_valid().output().expect("run").stdout;
    assert_eq!(first, second);
}

#[test]
fn plan_never_prints_secret_values_and_keeps_stdout_pure_json() {
    let output = plan_valid()
        .env("GATEWAY_TOKEN", "super-secret-gateway")
        .env("REPO_TOKEN", "super-secret-repo")
        .output()
        .expect("run");
    let stdout = String::from_utf8(output.stdout).expect("utf8");
    let stderr = String::from_utf8(output.stderr).expect("utf8");
    for leaked in ["super-secret-gateway", "super-secret-repo"] {
        assert!(!stdout.contains(leaked) && !stderr.contains(leaked));
    }
    serde_json::from_str::<Value>(&stdout).expect("stdout is exactly one JSON document");
    // console.info in plan() goes to the stderr tracing stream.
    assert!(stderr.contains("planning ticket"), "{stderr}");
    assert!(stderr.contains("\"js.level\":\"info\""), "{stderr}");
}

#[test]
fn plan_prints_the_git_block() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("pipeline.js");
    std::fs::write(
        &path,
        "export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 60 }, \
         git: { repo: '.', max_worktrees: 4, merge_into: ['orno/*'] } }; }\n\
         export async function run() {}\n",
    )
    .expect("write script");
    orno()
        .arg("plan")
        .arg(&path)
        .assert()
        .success()
        .stdout(contains("\"max_worktrees\": 4").and(contains("orno/*")));
}

#[test]
fn minimal_script_plans_without_any_env() {
    orno()
        .args(["plan", &fixture("minimal.js")])
        .assert()
        .success()
        .stdout(contains("\"max_agent_calls\": 1"));
}
