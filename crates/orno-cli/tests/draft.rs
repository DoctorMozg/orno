#![cfg(feature = "test-transport")]

use std::fs;
use std::path::Path;

use assert_cmd::Command;
use serde_json::{Value, json};

const VALID_SOURCE: &str = r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    commands: { sentinel: { argv: ["touch", "executed"], timeout_secs: 5 } },
  };
}

export async function run(ctx) {
  await ctx.cmd.sentinel();
}
"#;

fn draft(root: &Path, responses: &[&str]) -> Command {
    let tape = root.join("response.json");
    let responses: Vec<_> = responses
        .iter()
        .map(|text| json!({"content": text}))
        .collect();
    fs::write(&tape, serde_json::to_vec(&responses).expect("serialize")).expect("write tape");
    let mut cmd = Command::cargo_bin("orno").expect("orno binary");
    cmd.current_dir(root)
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape)
        .args([
            "draft",
            "Write a test workflow",
            "--provider",
            "openai",
            "--model",
            "test-model",
            "--output",
            "review.js",
        ]);
    cmd
}

#[test]
fn repairs_a_draft_and_publishes_without_executing_it() {
    let root = tempfile::tempdir().expect("tempdir");
    let assert = draft(root.path(), &["export function plan( {", VALID_SOURCE])
        .assert()
        .success();
    let result: Value = serde_json::from_slice(&assert.get_output().stdout).expect("draft JSON");
    assert_eq!(result["rounds"], 2);
    assert_eq!(result["path"], "review.js");
    assert_eq!(
        fs::read_to_string(root.path().join("review.js")).expect("draft file"),
        VALID_SOURCE
    );
    assert!(!root.path().join("executed").exists());

    let plan = Command::cargo_bin("orno")
        .expect("orno binary")
        .current_dir(root.path())
        .args(["plan", "review.js"])
        .output()
        .expect("plan");
    assert!(plan.status.success(), "{plan:?}");
    assert_eq!(
        result["plan"],
        serde_json::from_slice::<Value>(&plan.stdout).expect("plan JSON")
    );
}

#[test]
fn accepts_a_fenced_draft_with_trailing_commentary() {
    let root = tempfile::tempdir().expect("tempdir");
    let response = format!("```javascript\n{VALID_SOURCE}```  \nThis drafts the workflow.");
    draft(root.path(), &[&response]).assert().success();
    let written = fs::read_to_string(root.path().join("review.js")).expect("draft file");
    assert_eq!(written.trim(), VALID_SOURCE.trim());
}

#[test]
fn leaves_no_destination_when_repair_rounds_are_exhausted() {
    let root = tempfile::tempdir().expect("tempdir");
    draft(root.path(), &["broken", "broken", "broken", VALID_SOURCE])
        .assert()
        .code(1)
        .stdout("")
        .stderr(predicates::str::contains("3 attempts"));
    assert!(!root.path().join("review.js").exists());
}

#[test]
fn leaves_existing_destination_untouched() {
    let root = tempfile::tempdir().expect("tempdir");
    let original = root.path().join("review.js");
    fs::write(&original, "keep me").expect("existing file");
    draft(root.path(), &[])
        .assert()
        .code(1)
        .stdout("")
        .stderr(predicates::str::contains("already exists"));
    assert_eq!(
        fs::read_to_string(original).expect("existing file"),
        "keep me"
    );
}

#[test]
fn reports_missing_provider_credentials() {
    let root = tempfile::tempdir().expect("tempdir");
    draft(root.path(), &[])
        .env_remove("OPENAI_API_KEY")
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .assert()
        .code(1)
        .stdout("")
        .stderr(predicates::str::contains("OPENAI_API_KEY"));
    assert!(!root.path().join("review.js").exists());
}

#[test]
fn discards_a_draft_containing_the_drafting_credential() {
    let root = tempfile::tempdir().expect("tempdir");
    let key = "test-drafting-credential";
    let source = format!("// {key}\n{VALID_SOURCE}");
    let assert = draft(root.path(), &[&source])
        .env("OPENAI_API_KEY", key)
        .assert()
        .code(1)
        .stdout("")
        .stderr(predicates::str::contains("provider credential"));
    assert!(!String::from_utf8_lossy(&assert.get_output().stderr).contains(key));
    assert!(!root.path().join("review.js").exists());
}

#[test]
fn rejects_env_declarations_before_running_the_generated_plan() {
    let root = tempfile::tempdir().expect("tempdir");
    let source = r#"
export const env = ["DRAFT_TEST_CANARY"];
export function plan(ctx) {
  throw new Error(ctx.env.DRAFT_TEST_CANARY);
}
export async function run() {}
"#;
    let canary = "synthetic-process-value";
    let result = draft(root.path(), &[source; 3])
        .env("DRAFT_TEST_CANARY", canary)
        .assert()
        .code(1)
        .stdout("");
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    assert!(!stderr.contains(canary), "{stderr}");
    assert!(
        stderr.contains("add environment and secret declarations after reviewing"),
        "{stderr}"
    );
}
