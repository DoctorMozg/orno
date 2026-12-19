//! `orno run --secrets-file /dev/fd/N`: a dotenv fed through a pipe.
#![cfg(unix)]

use std::io::Write;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

const SECRET: &str = "piped-secret-value-91c4";

/// Declares `TOKEN`, measures it in one command and echoes it in another.
const PIPELINE: &str = r#"
export const secrets = ["TOKEN"];
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 20 },
    commands: {
      measure: { argv: ["sh", "-c", "printf %s \"$TOKEN\" | wc -c"], env: { TOKEN: { $secret: "TOKEN" } } },
      echo: { argv: ["sh", "-c", "printf %s \"$TOKEN\""], env: { TOKEN: { $secret: "TOKEN" } } },
    },
  };
}
export async function run(ctx) {
  const measured = await ctx.cmd.measure();
  const echoed = await ctx.cmd.echo();
  return { length: measured.stdout.trim(), echoed: echoed.stdout };
}
"#;

const DOTENV_LIMIT: usize = 1024 * 1024;

fn dummy_input(size: Option<usize>, malformed: bool) -> tempfile::NamedTempFile {
    let mut body = format!("TOKEN={SECRET}\n");
    if let Some(size) = size {
        if malformed {
            body.push_str("TOKEN=\"unterminated\n");
        }
        body.push('#');
        body.extend(std::iter::repeat_n(' ', size - body.len()));
    }
    let mut file = tempfile::NamedTempFile::new().expect("create private dummy input");
    file.write_all(body.as_bytes()).expect("write dummy input");
    file
}

fn exact_limit_input() -> tempfile::NamedTempFile {
    let binding = format!("\nTOKEN={SECRET}");
    let mut body = String::with_capacity(DOTENV_LIMIT);
    body.push('#');
    body.extend(std::iter::repeat_n(' ', DOTENV_LIMIT - binding.len() - 1));
    body.push_str(&binding);

    let mut file = tempfile::NamedTempFile::new().expect("create private exact-limit input");
    file.write_all(body.as_bytes())
        .expect("write exact-limit input");
    file
}

fn run_secrets(input: &Path, pipe: bool) -> Output {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("pipeline.js");
    std::fs::write(&script, PIPELINE).expect("write script");
    let binary = env!("CARGO_BIN_EXE_orno");

    let mut command = if pipe {
        // Bash feeds the private fixture to orno through /dev/fd.
        let mut bash = Command::new("bash");
        bash.args(["-c", r#"exec "$0" run "$1" --secrets-file <(cat -- "$2")"#])
            .arg(binary)
            .arg(&script)
            .arg(input);
        bash
    } else {
        let mut orno = Command::new(binary);
        orno.arg("run")
            .arg(&script)
            .arg("--secrets-file")
            .arg(input);
        orno
    };
    command.env_remove("TOKEN").output().expect("run orno")
}

fn assert_no_secret_output(output: &Output) {
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains(SECRET),
        "dummy credential appeared in events"
    );
    assert!(
        !String::from_utf8_lossy(&output.stderr).contains(SECRET),
        "dummy credential appeared in diagnostics"
    );
}

fn assert_resolved_and_redacted(output: &Output) {
    assert_no_secret_output(output);
    let stdout = std::str::from_utf8(&output.stdout).expect("utf8 stdout");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}\n{stdout}");
    let last: Value = serde_json::from_str(stdout.lines().last().expect("events")).expect("json");
    let finished = &last["event"];
    assert_eq!(finished["type"], "run_finished", "{finished}");
    assert_eq!(finished["ok"], true, "{finished}");
    assert_eq!(
        finished["output"]["length"],
        SECRET.len().to_string(),
        "{finished}"
    );
    assert_eq!(finished["output"]["echoed"], "***", "{finished}");
}

#[test]
fn a_secrets_file_read_from_a_pipe_resolves_and_is_redacted() {
    let file = dummy_input(None, false);
    assert_resolved_and_redacted(&run_secrets(file.path(), true));
}

#[test]
fn private_secrets_file_accepts_exact_byte_limit() {
    let file = exact_limit_input();
    assert_resolved_and_redacted(&run_secrets(file.path(), false));
}

#[test]
fn piped_secrets_file_accepts_exact_byte_limit() {
    let file = exact_limit_input();
    assert_resolved_and_redacted(&run_secrets(file.path(), true));
}

#[test]
fn private_secrets_file_rejects_oversize_before_parsing() {
    assert_oversize_rejected(false);
}

#[test]
fn piped_secrets_file_rejects_oversize_before_parsing() {
    assert_oversize_rejected(true);
}

fn assert_oversize_rejected(pipe: bool) {
    for malformed in [false, true] {
        let file = dummy_input(Some(DOTENV_LIMIT + 1), malformed);
        let output = run_secrets(file.path(), pipe);
        assert_no_secret_output(&output);
        assert!(!output.status.success(), "oversized input was accepted");
        assert!(output.stdout.is_empty(), "run started with oversized input");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("limit") || stderr.contains("too large") || stderr.contains("exceeds"),
            "expected an input size error: {stderr}"
        );
        assert!(!stderr.contains("unterminated"), "{stderr}");
        if pipe {
            assert!(stderr.contains("/dev/fd/"), "{stderr}");
        } else {
            assert!(
                stderr.contains(file.path().to_str().expect("utf8 path")),
                "{stderr}"
            );
        }
    }
}
