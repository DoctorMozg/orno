//! `orno run --secrets-file /dev/fd/N`: a dotenv fed through a pipe.
#![cfg(unix)]

use std::process::Command;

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

#[test]
fn a_secrets_file_read_from_a_pipe_resolves_and_is_redacted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("pipeline.js");
    std::fs::write(&script, PIPELINE).expect("write script");

    // Process substitution hands orno `/dev/fd/N`, the read end of a pipe.
    let output = Command::new("bash")
        .arg("-c")
        .arg(r#""$0" run "$1" --secrets-file <(printf 'TOKEN=%s\n' "$2")"#)
        .arg(env!("CARGO_BIN_EXE_orno"))
        .arg(&script)
        .arg(SECRET)
        .env_remove("TOKEN")
        .output()
        .expect("run orno through bash");

    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}\n{stdout}");
    assert!(
        !stdout.contains(SECRET),
        "the secret leaked into events: {stdout}"
    );
    assert!(
        !stderr.contains(SECRET),
        "the secret leaked into logs: {stderr}"
    );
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
