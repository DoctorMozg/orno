//! CLI commands on JS pipeline files.

mod console;
mod env;
#[cfg(unix)]
mod interrupts;
mod plan;
mod plan_masking;
mod replay;
mod run;
mod serialization;
mod startup;
mod terminal;
mod validation;

use assert_cmd::Command;
use predicates::prelude::*;
use predicates::str::contains;
use serde_json::Value;

const FIXTURES: &str = "tests/fixtures/js";

/// Provider key env vars stripped from every child, as in `cli/main.rs`.
const PROVIDER_KEY_ENVS: [&str; 3] = ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"];

fn orno() -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary should build");
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    cmd.env_remove("TICKET").env_remove("GATEWAY_TOKEN");
    cmd
}

fn fixture(name: &str) -> String {
    format!("{FIXTURES}/{name}")
}

/// Without the feature the binary ignores `ORNO_TEST_LLM_TRANSPORT`.
#[cfg(not(feature = "test-transport"))]
fn require_test_transport() {
    panic!("this test needs the fake LLM transport: run with `--features test-transport`");
}

#[cfg(feature = "test-transport")]
fn require_test_transport() {}

fn orno_with_dummy_transport() -> Command {
    require_test_transport();
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "dummy");
    cmd
}

fn write_script(name: &str, source: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(name);
    std::fs::write(&path, source).expect("write script");
    (dir, path)
}

fn envelopes(stdout: &[u8]) -> Vec<Value> {
    String::from_utf8(stdout.to_vec())
        .expect("utf8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("every stdout line is one envelope"))
        .collect()
}

fn last_event(envelopes: &[Value]) -> &Value {
    &envelopes.last().expect("some events")["event"]
}

fn run_fixture(path: &std::path::Path) -> Command {
    let mut cmd = orno();
    cmd.arg("run")
        .arg(path)
        .timeout(std::time::Duration::from_secs(5));
    cmd
}

fn record_fixture(dir: &std::path::Path, path: &std::path::Path) -> assert_cmd::assert::Assert {
    run_fixture(path)
        .arg("--record")
        .arg(dir.join("recording.ndjson"))
        .assert()
        .success()
}

const CONSOLE_FIELD_RULE: &str =
    r#"{ fields: [{ id: "private-field", pointer: "/private_value", action: "redact" }] }"#;

fn traced_script(subcommand: &str, path: &std::path::Path) -> Command {
    let mut command = orno();
    command
        .env("RUST_LOG", "debug")
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .arg(subcommand)
        .arg(path);
    command
}

fn console_rows(stderr: &str) -> Vec<Value> {
    stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|row| row["fields"]["js.level"].is_string())
        .collect()
}
