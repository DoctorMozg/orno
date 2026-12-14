//! Sandboxed commands through the real `orno` binary. Requires `bwrap`.
#![cfg(target_os = "linux")]

use assert_cmd::Command;
use predicates::prelude::*;
use predicates::str::contains;
use serde_json::Value;

/// A script with one sandboxed command that writes `made.txt` into its `rw`
/// directory. Paths are relative: they resolve against the working directory.
fn pipeline(dir: &std::path::Path) -> std::path::PathBuf {
    std::fs::create_dir(dir.join("out")).expect("mkdir");
    script_in(dir)
}

fn script_in(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("pipeline.js");
    std::fs::write(
        &path,
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 30 },
    commands: {
      write: {
        argv: ["sh", "-c", "echo hello > out/made.txt"],
        sandbox: { ro: ["."], rw: ["out"], network: false },
      },
    },
  };
}
export async function run(ctx) {
  const r = await ctx.cmd.write();
  return r.exit_code;
}
"#,
    )
    .expect("write script");
    path
}

fn orno() -> Command {
    Command::cargo_bin("orno").expect("orno binary should build")
}

#[test]
fn validate_does_not_need_bwrap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = pipeline(dir.path());

    orno()
        .arg("validate")
        .arg(&script)
        .env("PATH", "")
        .assert()
        .success()
        .stdout(contains("commands=1"));
}

#[test]
fn run_refuses_to_start_when_bwrap_is_missing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = pipeline(dir.path());

    orno()
        .arg("run")
        .arg(&script)
        .current_dir(dir.path())
        .env("PATH", "")
        .assert()
        .failure()
        .stdout(predicate::str::is_empty())
        .stderr(contains("bwrap"));

    assert!(!dir.path().join("out/made.txt").exists());
}

#[test]
fn run_executes_the_command_inside_its_sandbox() {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = pipeline(dir.path());

    let output = orno()
        .arg("run")
        .arg(&script)
        .current_dir(dir.path())
        .output()
        .expect("run");

    let stdout = String::from_utf8(output.stdout).expect("utf8");
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let last: Value = serde_json::from_str(stdout.lines().last().expect("events")).expect("json");
    assert_eq!(last["event"]["type"], "run_finished");
    assert_eq!(last["event"]["ok"], true);
    assert_eq!(last["event"]["output"], 0);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("out/made.txt")).expect("written"),
        "hello\n"
    );
}

#[test]
fn sandbox_paths_resolve_against_the_working_directory() {
    let scripts = tempfile::tempdir().expect("tempdir");
    let workspace = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(workspace.path().join("out")).expect("mkdir");
    let script = script_in(scripts.path());

    let output = orno()
        .arg("run")
        .arg(&script)
        .current_dir(workspace.path())
        .output()
        .expect("run");

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("out/made.txt")).expect("written"),
        "hello\n"
    );
}

#[test]
fn sandboxed_command_uses_a_private_tmpdir_instead_of_the_host_setting() {
    check_sandboxed_tmpdir(None, "/tmp");
}

#[test]
fn sandboxed_command_honors_an_explicit_tmpdir() {
    check_sandboxed_tmpdir(Some("/tmp/configured"), "/tmp/configured");
}

fn check_sandboxed_tmpdir(configured: Option<&str>, expected: &str) {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("pipeline.js");
    let spec = serde_json::json!({
        "budget": { "max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 30 },
        "commands": { "probe": {
            "argv": ["sh", "-c", "printf '<%s>' \"$TMPDIR\""],
            "sandbox": { "ro": ["."], "rw": [], "network": false },
            "env": configured.map_or_else(|| serde_json::json!({}), |value| serde_json::json!({"TMPDIR": value})),
        }},
    });
    std::fs::write(
        &script,
        format!(
            "export function plan() {{ return {spec}; }}\n\
             export async function run(ctx) {{ return (await ctx.cmd.probe()).stdout; }}"
        ),
    )
    .expect("write script");

    let output = orno()
        .args(["run", "pipeline.js"])
        .current_dir(dir.path())
        .env("TMPDIR", dir.path())
        .output()
        .expect("run");
    let stdout = String::from_utf8(output.stdout).expect("utf8");
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let last: Value = serde_json::from_str(stdout.lines().last().expect("event")).expect("json");
    assert_eq!(last["event"]["output"], format!("<{expected}>"));
}
