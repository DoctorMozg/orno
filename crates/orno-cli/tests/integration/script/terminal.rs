//! Final output and failures made safe for display.

use super::*;

#[test]
fn run_sanitizes_final_output_and_progress_before_display() {
    let safe_label = "job [REDACTED:EMAIL]";
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
    middleware: { pii: {
      fields: [{ id: "run-output", pointer: "/private_value", action: "redact" }],
      recognizers: [{ id: "progress-email", kind: "email", action: "redact" }],
    } },
    commands: { show: { argv: ["echo", "usable-command"] } },
  };
}
export async function run(ctx) {
  await ctx.cmd.show([], { phase: "safe-stage", label: "job opaque-progress@example.test" });
  return { private_value: "opaque-final-output", sibling: "visible-final-output" };
}
"#,
    );
    // The 24-byte cap cuts the raw label within the email, before its domain suffix.
    let result = traced_script("run", &path)
        .args(["--progress", "--stderr-tail-bytes", "24"])
        .assert()
        .success()
        .stderr(contains(format!(
            "progress [safe-stage] started {safe_label}\n"
        )))
        .stderr(contains(format!(
            "progress [safe-stage] finished {safe_label}\n"
        )))
        .stderr(contains("opaque-progress").not())
        .stderr(contains("opaque-final-output").not())
        .stdout(contains("opaque-progress").not())
        .stdout(contains("opaque-final-output").not());
    let events = envelopes(&result.get_output().stdout);
    for kind in ["node_started", "node_finished"] {
        let event = events
            .iter()
            .map(|row| &row["event"])
            .find(|event| event["type"] == kind && event["node_id"] == "show#1")
            .expect("command lifecycle event");
        assert_eq!(event["label"], safe_label);
        assert_eq!(event["phase"], "safe-stage");
    }
    let output = &last_event(&events)["output"];
    assert_eq!(output["private_value"], "[REDACTED:FIELD]");
    assert_eq!(output["sibling"], "visible-final-output");
}

#[test]
fn run_sanitizes_failed_command_stderr_before_taking_its_tail() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
    middleware: { pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] } },
    commands: { fail: { argv: ["sh", "-c",
      "printf 'long-safe-prefix %s@%s tail-ok' 'opaque-shell-local' 'tail-fragment.invalid' >&2; exit 23"
    ] } },
  };
}
export async function run(ctx) {
  const result = await ctx.cmd.fail();
  return result.exit_code === 23 && result.stderr === "long-safe-prefix [REDACTED:EMAIL] tail-ok";
}
"#,
    );
    // A tail taken from the raw stderr starts inside the email and has no `@`.
    let result = traced_script("run", &path)
        .args(["--stderr-tail-bytes", "28"])
        .assert()
        .success()
        .stdout(contains("fragment.invalid").not())
        .stderr(contains("fragment.invalid").not());
    let events = envelopes(&result.get_output().stdout);
    let node = events
        .iter()
        .map(|row| &row["event"])
        .find(|event| event["type"] == "node_finished" && event["node_id"] == "fail#1")
        .expect("failed command event");
    assert_eq!(node["ok"], false);
    assert_eq!(node["failure"]["kind"], "node_payload_failure");
    assert_eq!(node["failure"]["exit_code"], 23);
    assert_eq!(node["failure"]["stderr_tail"], "… [REDACTED:EMAIL] tail-ok");
    assert_eq!(last_event(&events)["output"], true);
}

#[test]
fn run_sanitizes_uncaught_exception_in_terminal_and_events() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    middleware: { pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] } },
  };
}
export async function run() {
  const error = new Error("stage failed for opaque-exception@example.test");
  error.stack = "pipeline frame for opaque-stack@example.test";
  throw error;
}
"#,
    );
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains(
            "run failed: run() threw: stage failed for [REDACTED:EMAIL]",
        ))
        .stderr(contains("opaque-exception").not())
        .stderr(contains("opaque-stack").not())
        .stdout(contains("opaque-exception").not())
        .stdout(contains("opaque-stack").not());
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], "stage failed for [REDACTED:EMAIL]");
    assert_eq!(
        end["error"]["stack_tail"],
        "pipeline frame for [REDACTED:EMAIL]"
    );
}

#[test]
fn run_reports_the_legacy_primitive_throw_with_privacy_disabled() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() { throw "primitive throw fixture"; }
"#,
    );
    let expected = "thrown non-error value: primitive throw fixture";
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains(format!("run failed: run() threw: {expected}")));
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], expected);
    assert_eq!(end["error"]["stack_tail"], "");
}

const STRUCTURED_THROW_SCRIPT: &str = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: {
    fields: [{ id: "private-exception", pointer: "/private_value", action: "THROW_ACTION" }],
  } } };
}
export async function run() {
  throw { private_value: "opaque-structured-throw", sibling: "visible-structured-throw" };
}
"#;

#[test]
fn run_applies_field_privacy_to_structured_thrown_values() {
    let (_dir, path) = write_script(
        "pipeline.js",
        &STRUCTURED_THROW_SCRIPT.replace("THROW_ACTION", "redact"),
    );
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains("visible-structured-throw").and(contains("[REDACTED:FIELD]")))
        .stderr(contains("opaque-structured-throw").not())
        .stdout(contains("opaque-structured-throw").not());
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["stack_tail"], "");
    let message = end["error"]["message"]
        .as_str()
        .expect("exception diagnostic");
    assert!(message.contains("visible-structured-throw"), "{message}");
    assert!(message.contains("[REDACTED:FIELD]"), "{message}");
}

#[test]
fn run_reports_only_safe_exception_metadata_when_a_thrown_field_is_blocked() {
    let (_dir, path) = write_script(
        "pipeline.js",
        &STRUCTURED_THROW_SCRIPT.replace("THROW_ACTION", "block"),
    );
    let diagnostic = "script exception details omitted by privacy policy";
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains(format!("run failed: run() threw: {diagnostic}")))
        .stderr(contains("-structured-throw").not())
        .stdout(contains("-structured-throw").not());
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], diagnostic);
    assert_eq!(end["error"]["stack_tail"], "");
}
