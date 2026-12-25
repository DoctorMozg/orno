//! Failures while a script loads or plans.

use super::*;

fn assert_private_fatal_startup(module_load: &str, plan: &str, phase: &str) {
    let source = r#"
export const env = ["ORNO_FATAL_STARTUP_EFFECT"];
function fatal() {
  const error = new Error("opaque-fatal-startup-message");
  error.stack = "opaque-fatal-startup-stack";
  throw error;
}
console.warn("opaque-fatal-startup-module-console");
MODULE_LOAD
export function plan(ctx) {
  console.error("opaque-fatal-startup-plan-console");
  PLAN_BODY
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
    commands: { mark: { argv: ["touch", ctx.env.ORNO_FATAL_STARTUP_EFFECT] } },
  };
}
export async function run(ctx) { await ctx.cmd.mark(); }
"#;
    let source = source
        .replace("MODULE_LOAD", module_load)
        .replace("PLAN_BODY", plan);
    let (dir, path) = write_script("opaque-fatal-startup-path.js", &source);
    let tape = dir.path().join("startup.ndjson");
    let effect = dir.path().join("effect");

    let result = traced_script("run", &path)
        .env("ORNO_FATAL_STARTUP_EFFECT", &effect)
        .arg("--record")
        .arg(&tape)
        .assert()
        .code(1)
        .stdout(predicates::str::is_empty())
        .stderr(contains("opaque-fatal-startup-").not())
        .stderr(contains("\"js.level\"").not());
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let terminal: Vec<_> = stderr
        .lines()
        .filter(|line| !line.starts_with('{'))
        .collect();
    let expected = format!("error: pipeline {phase} failed (JavaScript exception)");
    assert_eq!(terminal, [expected.as_str()]);
    assert!(!tape.exists(), "fatal startup created a recording");
    assert!(!effect.exists(), "fatal startup ran a command");
}

#[test]
fn module_exception_reports_safe_startup_metadata_before_recording() {
    assert_private_fatal_startup("fatal();", "", "module load");
}

#[test]
fn plan_exception_reports_safe_startup_metadata_before_recording() {
    assert_private_fatal_startup("", "fatal();", "plan()");
}

fn assert_private_invalid_plan(extra: &str) {
    let source = format!(
        r#"
console.warn("opaque-invalid-plan-load-console");
export function plan() {{
    console.warn("opaque-invalid-plan-plan-console");
    return {{
        budget: {{ max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 30 }},
        commands: {{ marker: {{ argv: ["touch", "marker"] }} }},
        ...{extra}
    }};
}}
export async function run(ctx) {{ await ctx.cmd.marker(); }}
"#
    );
    let (dir, path) = write_script("opaque-invalid-plan-path.js", &source);
    let tape = dir.path().join("invalid.ndjson");
    traced_script("run", &path)
        .current_dir(dir.path())
        .arg("--record")
        .arg(&tape)
        .assert()
        .code(1)
        .stdout(predicates::str::is_empty())
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("opaque-invalid-plan-").not())
        .stderr(contains("\"js.level\"").not());
    assert!(!tape.exists(), "invalid plan created a recording");
    assert!(
        !dir.path().join("marker").exists(),
        "invalid plan ran a command"
    );
}

#[test]
fn invalid_plan_schema_withholds_unresolved_values_before_recording() {
    assert_private_invalid_plan(r#"{ "opaque-invalid-plan-field": "opaque-invalid-plan-value" }"#);
}

#[test]
fn invalid_plan_semantics_withhold_unresolved_values_before_recording() {
    assert_private_invalid_plan(
        r#"{ agents: { "opaque-invalid-plan-agent": {
            provider: "opaque-invalid-plan-value", model: "fixture",
            policy: {
                max_iterations: 1, max_total_tokens: 1, max_tool_calls: 0, max_subagent_depth: 0,
                allow_mutations: false, allow_network: false, max_parse_retries: 0,
            }
        } } }"#,
    );
}

#[test]
fn console_withholds_load_and_plan_messages_when_tape_admission_fails() {
    let (dir, path) = write_script(
        "staged-entry@example.test.js",
        r#"
export const env = ["ORNO_CONSOLE_TAPE_INPUT"];
console.debug("waiting-load-console");
export function plan(ctx) {
  console.warn("waiting-plan-console", ctx.env.ORNO_CONSOLE_TAPE_INPUT);
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    middleware: { pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] } },
  };
}
export async function run() { console.info("waiting-run-console"); }
"#,
    );
    let tape = dir.path().join("blocked.ndjson");
    let seed = dir.path().join("admissible.ndjson");
    let email = "staged-console@example.test";
    traced_script("run", &path)
        .env("ORNO_CONSOLE_TAPE_INPUT", "admissible-console-input")
        .arg("--record")
        .arg(&seed)
        .assert()
        .success();
    let original_tape = std::fs::read(&seed).expect("read admissible tape");
    for (flag, tape_path) in [("--record", &tape), ("--resume", &seed)] {
        traced_script("run", &path)
            .env("ORNO_CONSOLE_TAPE_INPUT", email)
            .arg(flag)
            .arg(tape_path)
            .assert()
            .code(1)
            .stdout(predicates::str::is_empty())
            .stderr(contains("ORNO_CONSOLE_TAPE_INPUT"))
            .stderr(contains("\"js.level\"").not())
            .stderr(contains("waiting-load-console").not())
            .stderr(contains("waiting-plan-console").not())
            .stderr(contains("waiting-run-console").not())
            .stderr(contains("staged-entry@example.test").not())
            .stderr(contains(email).not());
        assert!(!tape.exists());
        assert_eq!(
            std::fs::read(&seed).expect("read admissible tape"),
            original_tape
        );
    }
    traced_script("run", &path)
        .env("ORNO_CONSOLE_TAPE_INPUT", email)
        .assert()
        .success()
        .stderr(contains("waiting-load-console"))
        .stderr(contains("waiting-plan-console"))
        .stderr(contains("waiting-run-console"))
        .stderr(contains("staged-entry@example.test").not())
        .stderr(contains(email).not());
}
