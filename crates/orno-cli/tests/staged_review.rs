//! Behavior checks for the staged review example as a pipeline module.

use std::fs;
use std::path::{Path, PathBuf};

use assert_cmd::Command;
use serde_json::{Value, json};

fn example() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/staged-review/pipeline.js")
}

fn orno() -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary");
    for key in [
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "OPENROUTER_API_KEY",
        "ORNO_TEST_LLM_TRANSPORT",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

fn run_mock(body: &str) -> std::process::Output {
    let dir = tempfile::tempdir().expect("scratch directory");
    fs::copy(example(), dir.path().join("pipeline.js")).expect("staged review example");
    let wrapper = [
        r#"
import { run as review } from "./pipeline.js";

export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 5 } };
}

export async function run() {
"#,
        body,
        "\n}",
    ]
    .concat();
    fs::write(dir.path().join("mock.js"), wrapper).expect("write mock wrapper");
    orno()
        .current_dir(dir.path())
        .args(["run", "mock.js"])
        .output()
        .expect("run wrapper")
}

fn final_event(output: &std::process::Output) -> Value {
    let stdout = std::str::from_utf8(&output.stdout).expect("NDJSON UTF-8");
    let envelope: Value = serde_json::from_str(stdout.lines().last().expect("run event"))
        .expect("last envelope is JSON");
    let event = &envelope["event"];
    assert_eq!(event["type"], "run_finished", "{stdout}");
    event.clone()
}

const OVERLAPPING_REVIEW: &str = r#"
  let startBeta;
  let startAlphaVerification;
  let startThirdReview;
  const betaStarted = new Promise(resolve => { startBeta = resolve; });
  const alphaVerification = new Promise(resolve => { startAlphaVerification = resolve; });
  const thirdReview = new Promise(resolve => { startThirdReview = resolve; });
  const paths = ["alpha.txt", "beta.txt", "no-findings\nfile.txt"];
  let active = 0;
  let peak = 0;

  async function observe(call) {
    active++;
    peak = Math.max(peak, active);
    try {
      return { json: { findings: await call() } };
    } finally {
      active--;
    }
  }

  const results = await review({
    cmd: { changed_files: async () => ({ ok: true, stdout: paths.join("\0") + "\0\0" }) },
    agent: {
      reviewer: prompt => observe(async () => {
        if (prompt.includes("alpha.txt")) {
          await betaStarted;
          return ["alpha candidate"];
        }
        if (prompt.includes("beta.txt")) {
          startBeta();
          await alphaVerification;
          return ["beta candidate"];
        }
        startThirdReview();
        return [];
      }),
      verifier: prompt => observe(async () => {
        if (prompt.includes("alpha candidate")) {
          startAlphaVerification();
          await thirdReview;
          return ["alpha confirmed"];
        }
        if (prompt.includes("beta candidate")) {
          return ["beta confirmed"];
        }
        throw new Error("verifier called without findings");
      }),
    },
  });
  return { results, peak };
"#;

#[test]
fn verifies_a_ready_file_while_another_review_is_pending() {
    let output = run_mock(OVERLAPPING_REVIEW);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        final_event(&output)["output"],
        json!({
            "results": [
                {"path": "alpha.txt", "findings": ["alpha confirmed"]},
                {"path": "beta.txt", "findings": ["beta confirmed"]},
                {"path": "no-findings\nfile.txt", "findings": []},
            ],
            "peak": 2,
        })
    );
}

#[test]
fn returns_no_results_for_an_empty_diff() {
    let output = run_mock(
        r#"
  return review({
    cmd: { changed_files: async () => ({ ok: true, stdout: "\0" }) },
    agent: {},
  });
"#,
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(final_event(&output)["output"], json!([]));
}

#[test]
fn surfaces_a_worker_error_as_a_run_failure() {
    let output = run_mock(
        r#"
  return review({
    cmd: { changed_files: async () => ({ ok: true, stdout: "alpha.txt\0\0" }) },
    agent: {
      reviewer: async () => ({ json: { findings: ["alpha candidate"] } }),
      verifier: async () => { throw new Error("verification unavailable"); },
    },
  });
"#,
    );
    assert!(!output.status.success());
    let event = final_event(&output);
    assert_eq!(event["ok"], false);
    assert!(
        event["error"]
            .to_string()
            .contains("verification unavailable"),
        "{event}"
    );
}

#[cfg(feature = "test-transport")]
fn git(root: &Path, args: &[&str]) {
    let output = std::process::Command::new("git")
        .current_dir(root)
        .args(args)
        .output()
        .expect("git command");
    assert!(output.status.success(), "{output:?}");
}

#[cfg(feature = "test-transport")]
fn repo_with_change(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    fs::create_dir(&repo).expect("git directory");
    git(&repo, &["init", "-q"]);
    fs::write(repo.join("alpha.txt"), "initial").expect("tracked file");
    git(&repo, &["add", "alpha.txt"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=orno",
            "-c",
            "user.email=orno@example.test",
            "-c",
            "commit.gpgSign=false",
            "commit",
            "-qm",
            "Initial",
        ],
    );
    fs::write(repo.join("alpha.txt"), "updated").expect("edit tracked file");
    repo
}

#[cfg(feature = "test-transport")]
#[test]
fn records_the_example_and_replays_away_from_the_git_checkout() {
    let dir = tempfile::tempdir().expect("scratch directory");
    let repo = repo_with_change(dir.path());
    let responses = ["candidate", "confirmed"]
        .map(|finding| json!({
            "content": "",
            "tool_calls": [{"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"findings": [finding]}}],
        }));
    let fake = dir.path().join("responses.json");
    fs::write(&fake, serde_json::to_vec(&responses).expect("fixture JSON"))
        .expect("fake responses");

    let truncated = orno()
        .current_dir(&repo)
        .arg("run")
        .arg(example())
        .args(["--max-node-output-bytes", "10"])
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &fake)
        .output()
        .expect("run with a cap ending after alpha.txt and its NUL");
    assert!(!truncated.status.success(), "{truncated:?}");
    assert!(
        final_event(&truncated)["error"]
            .to_string()
            .contains("incomplete changed-file list")
    );

    let recording = dir.path().join("run.ndjson");
    let live = orno()
        .current_dir(&repo)
        .arg("run")
        .arg(example())
        .arg("--record")
        .arg(&recording)
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", fake)
        .output()
        .expect("record example");
    assert!(live.status.success(), "{live:?}");
    let results = json!([{"path": "alpha.txt", "findings": ["confirmed"]}]);
    assert_eq!(final_event(&live)["output"], results);

    let replay = orno()
        .current_dir(dir.path())
        .arg("replay")
        .arg(recording)
        .output()
        .expect("replay example");
    assert!(replay.status.success(), "{replay:?}");
    assert_eq!(final_event(&replay)["output"], results);
}
