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

fn draft_command(root: &Path, responses: &[&str]) -> std::process::Command {
    let tape = root.join("response.json");
    let responses: Vec<_> = responses
        .iter()
        .map(|text| json!({"content": text}))
        .collect();
    fs::write(&tape, serde_json::to_vec(&responses).expect("serialize")).expect("write tape");
    let mut cmd = std::process::Command::new(assert_cmd::cargo::cargo_bin!("orno"));
    cmd.current_dir(root)
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape)
        .env_remove("ORNO_TEST_SCRIPTED_REQUESTS")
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

fn draft(root: &Path, responses: &[&str]) -> Command {
    Command::from_std(draft_command(root, responses))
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
fn repair_prompts_keep_safe_exception_and_validation_details() {
    let root = tempfile::tempdir().expect("tempdir");
    let requests = root.path().join("requests.ndjson");
    let canary = "fixture-draft-credential";
    let throws = r#"
export function plan() {
    throw new Error("repair marker: missing a test budget for " + "fixture-draft-" + "credential before returning");
}
export async function run() {}
"#;
    let invalid = r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, mcp_servers: {
        fixture: { transport: "http", url: "fixture-draft-" + "credential://example.invalid" },
    } };
}
export async function run() {}
"#;
    let result = draft(root.path(), &[throws, invalid, VALID_SOURCE])
        .env("OPENAI_API_KEY", canary)
        .env("ORNO_TEST_SCRIPTED_REQUESTS", &requests)
        .assert()
        .success();
    let recorded = fs::read_to_string(requests).expect("scripted transport request log");
    assert!(
        !recorded.contains(canary),
        "the repair request exposes a fixture credential"
    );
    for stream in [&result.get_output().stdout, &result.get_output().stderr] {
        assert!(
            !String::from_utf8_lossy(stream).contains(canary),
            "draft exposes a fixture credential"
        );
    }
    let requests: Vec<Value> = recorded
        .lines()
        .map(|line| serde_json::from_str(line).expect("request frame"))
        .collect();
    assert_eq!(requests.len(), 3);
    let repair_errors: Vec<String> = requests[1..]
        .iter()
        .map(|request| {
            let prompt = request["prompt"].as_str().expect("prompt text");
            let repair: Value = serde_json::from_str(prompt).expect("repair prompt");
            repair["validation_error"]
                .as_str()
                .expect("validation detail")
                .to_owned()
        })
        .collect();
    assert!(
        repair_errors[0].contains("repair marker: missing a test budget for *** before returning")
    );
    assert!(repair_errors[1].contains("url scheme"));
    assert!(repair_errors[1].contains("use https or http://localhost"));
}

#[test]
fn draft_repair_keeps_plain_exceptions_and_masks_unknown_credentials() {
    let root = tempfile::tempdir().expect("tempdir");
    let requests = root.path().join("requests.ndjson");
    let ordinary = r#"
export function plan() {
    throw new Error("Missing the retry limit for the summarize step");
}
export async function run() {}
"#;
    let credential = r#"
export function plan() {
    throw new Error("Could not authenticate: client_secret=fixture-unclassified-credential while loading the plan with z7Ax8Ql2Gv9Rm4Ps1Wn and password: plumbrown");
}
export async function run() {}
"#;
    draft(root.path(), &[ordinary, credential, VALID_SOURCE])
        .env("ORNO_TEST_SCRIPTED_REQUESTS", &requests)
        .assert()
        .success();

    let recorded = fs::read_to_string(requests).expect("scripted request log");
    for credential in [
        "fixture-unclassified-credential",
        "z7Ax8Ql2Gv9Rm4Ps1Wn",
        "plumbrown",
    ] {
        assert!(!recorded.contains(credential), "draft emits {credential}");
    }
    let prompts: Vec<Value> = recorded
        .lines()
        .skip(1)
        .map(|line| {
            let request: Value = serde_json::from_str(line).expect("request frame");
            serde_json::from_str(request["prompt"].as_str().expect("prompt text"))
                .expect("repair prompt")
        })
        .collect();
    assert_eq!(prompts.len(), 2);
    let diagnostic = |index: usize| {
        prompts[index]["validation_error"]
            .as_str()
            .expect("validation detail")
    };
    assert!(diagnostic(0).contains("Missing the retry limit for the summarize step"));
    assert!(
        diagnostic(1)
            .contains("Could not authenticate: *** while loading the plan with *** and *** ***")
    );
}

#[test]
fn draft_masks_auth_credentials_in_repair_prompts_for_invalid_shapes() {
    let root = tempfile::tempdir().expect("tempdir");
    let requests = root.path().join("requests.ndjson");
    let invalid = r#"
export function plan() {
    return { mcp_servers: { fixture: {
        transport: "http", url: "https://mcp.example.invalid/rpc",
        auth: { kind: "oauth_client_secret", client_id: "fixture-shape-client",
                client_secret: "fixture-shape-secret" },
    } } };
}
export async function run() {}
"#;
    let result = draft(root.path(), &[invalid, invalid, invalid])
        .env("ORNO_TEST_SCRIPTED_REQUESTS", &requests)
        .assert()
        .failure();
    let recorded = fs::read_to_string(requests).expect("scripted request log");
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    assert!(stderr.contains("budget"), "{stderr}");
    let repair: Value = serde_json::from_str(
        serde_json::from_str::<Value>(recorded.lines().nth(1).expect("repair request"))
            .expect("request frame")["prompt"]
            .as_str()
            .expect("prompt text"),
    )
    .expect("repair prompt");
    assert!(
        repair["validation_error"]
            .as_str()
            .expect("validation detail")
            .contains("budget")
    );
    assert!(
        repair["previous_source"]
            .as_str()
            .expect("previous source")
            .contains("export function plan")
    );
    for marker in ["fixture-shape-client", "fixture-shape-secret"] {
        assert!(
            !recorded.contains(marker) && !stderr.contains(marker),
            "draft emits {marker}"
        );
    }
}

#[test]
fn draft_omits_unclassified_source_and_errors_before_a_plan_is_returned() {
    let root = tempfile::tempdir().expect("tempdir");
    let requests = root.path().join("requests.ndjson");
    let module_error = r#"
const auth = { client_secret: "fixture-module-credential" };
throw new Error(JSON.stringify(auth));
export function plan() {}
export async function run() {}
"#;
    let plan_error = r#"
export function plan() {
    const auth = { client_secret: "fixture-plan-credential" };
    throw new Error(JSON.stringify(auth));
}
export async function run() {}
"#;
    let result = draft(root.path(), &[module_error, plan_error, plan_error])
        .env("ORNO_TEST_SCRIPTED_REQUESTS", &requests)
        .assert()
        .failure();
    let recorded = fs::read_to_string(requests).expect("scripted request log");
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    for marker in ["fixture-module-credential", "fixture-plan-credential"] {
        assert!(
            !recorded.contains(marker) && !stderr.contains(marker),
            "draft emits {marker}"
        );
    }
    assert!(recorded.contains("module load failed"));
    assert!(recorded.contains("plan() failed"));
    assert!(stderr.contains("JavaScript exception"));
}

#[cfg(unix)]
#[tokio::test]
async fn draft_ctrl_c_cleans_staging_and_exits_130() {
    use std::process::Stdio;
    use std::time::Duration;

    use rustix::process::{Pid, Signal, kill_process};
    use tokio::time::{sleep, timeout};

    const SPIN: &str = "export function plan() { while (true) {} } export async function run() {}";
    let root = tempfile::tempdir().expect("tempdir");
    let staged_dirs = || {
        fs::read_dir(root.path())
            .expect("list draft directory")
            .map(|entry| entry.expect("read draft directory entry"))
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".orno-draft-")
            })
    };
    let mut child = tokio::process::Command::from(draft_command(root.path(), &[SPIN]))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("start draft");
    timeout(Duration::from_secs(5), async {
        loop {
            if staged_dirs().any(|dir| {
                fs::read_dir(dir.path()).is_ok_and(|mut files| {
                    files.any(|file| {
                        file.is_ok_and(|file| {
                            fs::read_to_string(file.path()).is_ok_and(|text| text == SPIN)
                        })
                    })
                })
            }) {
                break;
            }
            assert!(child.try_wait().expect("check draft child").is_none());
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("draft staged the scripted response");
    let id = i32::try_from(child.id().expect("draft is running")).expect("child PID fits i32");
    kill_process(Pid::from_raw(id).expect("nonzero child PID"), Signal::INT)
        .expect("interrupt draft");
    let output = timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .expect("draft shuts down")
        .expect("collect draft output");

    assert!(!root.path().join("review.js").exists());
    assert_eq!(
        staged_dirs().count(),
        0,
        "interrupt left a draft staging directory"
    );
    assert_eq!(output.status.code(), Some(130), "{output:?}");
    assert!(output.stdout.is_empty());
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
