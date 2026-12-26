use std::fs;
use std::path::Path;

use assert_cmd::Command;
use serde_json::Value;

const PIPELINE: &str = r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 30 },
    commands: {
      first: { argv: ["touch", "marker"], timeout_secs: 5 },
      second: { argv: ["true"], timeout_secs: 5 },
    },
  };
}
export async function run(ctx) {
  await Promise.all([
    ctx.cmd.first([], { phase: "Review", label: "alpha.txt" }),
    ctx.cmd.second([], { phase: "Verify", label: "beta.txt" }),
  ]);
}
"#;

fn orno(root: &Path) -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary");
    cmd.current_dir(root);
    cmd
}

fn json_lines(bytes: &[u8]) -> Vec<Value> {
    std::str::from_utf8(bytes)
        .expect("UTF-8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("NDJSON line"))
        .collect()
}

fn events(bytes: &[u8]) -> Vec<Value> {
    json_lines(bytes)
        .into_iter()
        .map(|line| line["event"].clone())
        .collect()
}

fn check_lifecycle(events: &[Value], node: &str, phase: &str, label: &str) {
    for kind in ["node_started", "node_finished"] {
        let event = events
            .iter()
            .find(|event| event["type"] == kind && event["node_id"] == node)
            .expect("node lifecycle event");
        assert_eq!(event["phase"], phase, "{event}");
        assert_eq!(event["label"], label, "{event}");
    }
}

#[test]
fn progress_round_trips_in_events_tape_and_terminal() {
    let root = tempfile::tempdir().expect("tempdir");
    fs::write(root.path().join("pipeline.js"), PIPELINE).expect("write pipeline");
    let live = orno(root.path())
        .args([
            "run",
            "pipeline.js",
            "--record",
            "tape.ndjson",
            "--progress",
        ])
        .assert()
        .success();
    let live_events = events(&live.get_output().stdout);
    check_lifecycle(&live_events, "first#1", "Review", "alpha.txt");
    check_lifecycle(&live_events, "second#1", "Verify", "beta.txt");
    let stderr = String::from_utf8_lossy(&live.get_output().stderr);
    assert!(
        stderr.contains("Review")
            && stderr.contains("alpha.txt")
            && stderr.contains("Verify")
            && stderr.contains("beta.txt"),
        "{stderr}"
    );

    let tape = fs::read(root.path().join("tape.ndjson")).expect("read tape");
    let lines = json_lines(&tape);
    let entry = lines
        .iter()
        .find(|line| line["node_id"] == "first#1")
        .expect("taped call");
    assert_eq!(entry["phase"], "Review");
    assert_eq!(entry["label"], "alpha.txt");

    let replay = orno(root.path())
        .args(["replay", "tape.ndjson", "--progress"])
        .assert()
        .success();
    let replay_events = events(&replay.get_output().stdout);
    check_lifecycle(&replay_events, "first#1", "Review", "alpha.txt");
    check_lifecycle(&replay_events, "second#1", "Verify", "beta.txt");
    assert!(String::from_utf8_lossy(&replay.get_output().stderr).contains("alpha.txt"));
    let plain = orno(root.path())
        .args(["replay", "tape.ndjson"])
        .assert()
        .success();
    assert_eq!(replay_events, events(&plain.get_output().stdout));
    assert!(!String::from_utf8_lossy(&plain.get_output().stderr).contains("alpha.txt"));
}

#[test]
fn resumes_from_old_tape_and_uses_new_labels_after_a_label_only_edit() {
    let root = tempfile::tempdir().expect("tempdir");
    let path = root.path().join("pipeline.js");
    fs::write(&path, PIPELINE).expect("write pipeline");
    orno(root.path())
        .args(["run", "pipeline.js", "--record", "tape.ndjson"])
        .assert()
        .success();
    let tape_path = root.path().join("tape.ndjson");
    let mut lines = json_lines(&fs::read(&tape_path).expect("tape"));
    for entry in lines.iter_mut().filter(|line| line["type"] == "call") {
        entry.as_object_mut().expect("tape object").remove("phase");
        entry.as_object_mut().expect("tape object").remove("label");
    }
    let mut contents = Vec::new();
    for line in lines {
        serde_json::to_writer(&mut contents, &line).expect("serialize tape line");
        contents.push(b'\n');
    }
    fs::write(&tape_path, contents).expect("write legacy-shaped tape");
    let marker = root.path().join("marker");
    fs::remove_file(&marker).expect("first command ran");
    let replay = orno(root.path())
        .args(["replay", "tape.ndjson", "--progress"])
        .assert()
        .success();
    assert!(!marker.exists());
    assert!(String::from_utf8_lossy(&replay.get_output().stderr).contains("first#1"));

    fs::write(path, PIPELINE.replace("alpha.txt", "renamed.txt")).expect("edit label");
    let resumed = orno(root.path())
        .args(["run", "pipeline.js", "--resume", "tape.ndjson"])
        .assert()
        .success();
    assert!(
        !marker.exists(),
        "label-only changes must reuse the recorded command"
    );
    check_lifecycle(
        &events(&resumed.get_output().stdout),
        "first#1",
        "Review",
        "renamed.txt",
    );
}

#[test]
fn redacts_metadata_before_writing_any_output() {
    let root = tempfile::tempdir().expect("tempdir");
    let source = r#"
import { secret } from "orno";
export const env = ["DISPLAY_PREFIX"];
export const secrets = ["TOKEN"];
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    commands: { step: { argv: ["true"], timeout_secs: 5, env: { TOKEN: secret("TOKEN") } } },
  };
}
export async function run(ctx) {
  // Assemble the full marker after recording admits the safe header environment.
  const displayName = ctx.env.DISPLAY_PREFIX + "secret-1234";
  await ctx.cmd.step([], { phase: displayName, label: displayName + "\n\x1b[31m" });
}
"#;
    fs::write(root.path().join("pipeline.js"), source).expect("write pipeline");
    let sensitive = "sample-secret-1234";
    let result = orno(root.path())
        .args([
            "run",
            "pipeline.js",
            "--record",
            "tape.ndjson",
            "--progress",
        ])
        .env("TOKEN", sensitive)
        .env("DISPLAY_PREFIX", "sample-")
        .assert()
        .success();
    for stream in [&result.get_output().stdout, &result.get_output().stderr] {
        let text = String::from_utf8_lossy(stream);
        assert!(
            !text.contains(sensitive) && !text.contains('\u{1b}'),
            "{text}"
        );
        assert!(text.contains("***"), "{text}");
    }
    let tape = fs::read_to_string(root.path().join("tape.ndjson")).expect("read tape");
    assert!(!tape.contains(sensitive));
    assert!(tape.contains("***"));
}
