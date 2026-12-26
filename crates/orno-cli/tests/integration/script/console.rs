//! `console` output, from load to run.

use super::*;

const CONSOLE_SCRIPT: &str = r#"
function logWithObject(log, stage, tail) {
  const value = { sibling: `safe-${stage}`, private_value: `opaque-orchid-${stage}` };
  log(stage, value, tail);
  value.sibling = "changed-after-console";
}
logWithObject(console.debug, "load-first", false);
logWithObject(console.log, "load-second", 17);
export function plan() {
  logWithObject(console.warn, "plan", null);
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() {
  logWithObject(console.error, "run-first", "tail");
  await Promise.resolve();
  logWithObject(console.info, "run-second", [1, 2]);
}
"#;

const CONSOLE_LINES: [(&str, &str, &str, &str); 5] = [
    ("load-first", "debug", "DEBUG", "false"),
    ("load-second", "log", "INFO", "17"),
    ("plan", "warn", "WARN", "null"),
    ("run-first", "error", "ERROR", "tail"),
    ("run-second", "info", "INFO", "[1,2]"),
];

#[test]
fn console_sanitizes_structured_arguments_at_load_plan_and_run() {
    let source = CONSOLE_SCRIPT.replace("CONSOLE_PII", CONSOLE_FIELD_RULE);
    let (_dir, path) = write_script("pipeline.js", &source);
    for (subcommand, expected_count) in [("plan", 3), ("run", 5)] {
        let result = traced_script(subcommand, &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        assert!(!stderr.contains("opaque-orchid-"), "{subcommand}: {stderr}");
        assert!(!stdout.contains("opaque-orchid-"), "{subcommand}: {stdout}");
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), expected_count, "{subcommand}: {stderr}");
        for (row, (stage, js_level, level, tail)) in rows.iter().zip(CONSOLE_LINES) {
            assert_eq!(row["level"], level, "{row}");
            assert_eq!(row["fields"]["js.level"], js_level, "{row}");
            let message = row["fields"]["message"].as_str().expect("console message");
            let object = message
                .strip_prefix(&format!("{stage} "))
                .and_then(|args| args.strip_suffix(&format!(" {tail}")))
                .expect("console arguments in order");
            let object: Value = serde_json::from_str(object).expect("object argument is JSON");
            let sibling = format!("safe-{stage}");
            assert_eq!(object["sibling"], sibling);
            assert_eq!(object["private_value"], "[REDACTED:FIELD]");
            assert!(!stdout.contains(&sibling), "{subcommand}: {stdout}");
        }
    }
}

#[test]
fn console_preserves_rendering_levels_and_order_with_privacy_disabled() {
    let source = CONSOLE_SCRIPT.replace("CONSOLE_PII", "false");
    let (_dir, path) = write_script("pipeline.js", &source);
    for (subcommand, expected_count) in [("plan", 3), ("run", 5)] {
        let result = traced_script(subcommand, &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        assert!(!stdout.contains("opaque-orchid-"), "{subcommand}: {stdout}");
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), expected_count, "{subcommand}: {stderr}");
        for (row, (stage, js_level, level, tail)) in rows.iter().zip(CONSOLE_LINES) {
            assert_eq!(row["level"], level, "{row}");
            assert_eq!(row["fields"]["js.level"], js_level, "{row}");
            let canary = format!("opaque-orchid-{stage}");
            let sibling = format!("safe-{stage}");
            let expected =
                format!(r#"{stage} {{"sibling":"{sibling}","private_value":"{canary}"}} {tail}"#);
            assert_eq!(row["fields"]["message"], expected, "{row}");
            assert_eq!(stderr.matches(canary.as_str()).count(), 1, "{stderr}");
            assert!(!stdout.contains(&sibling), "{subcommand}: {stdout}");
        }
    }
}

#[test]
fn console_masks_declared_secrets_with_privacy_disabled() {
    let secret = "opaque-declared-console-secret";
    let source = format!("export const secrets = ['ORNO_CONSOLE_SECRET'];\n{CONSOLE_SCRIPT}")
        .replace("CONSOLE_PII", "false")
        .replace("opaque-orchid-${stage}", secret);
    let (_dir, path) = write_script("pipeline.js", &source);
    for (subcommand, expected_count) in [("plan", 3), ("run", 5)] {
        let result = traced_script(subcommand, &path)
            .env("ORNO_CONSOLE_SECRET", secret)
            .assert()
            .success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        assert!(!stderr.contains(secret), "{subcommand}: {stderr}");
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), expected_count, "{subcommand}: {stderr}");
        for (row, (stage, _, _, _)) in rows.iter().zip(CONSOLE_LINES) {
            let message = row["fields"]["message"].as_str().expect("console message");
            assert!(message.contains(&format!("safe-{stage}")), "{row}");
            assert!(message.contains("***"), "{row}");
        }
    }
}

#[test]
fn console_uses_metadata_for_uninspectable_values_under_privacy() {
    let omission = "[console argument omitted by privacy policy]";
    let source = r#"
function logCyclic(log, stage) {
  const cyclic = {
    private_value: `opaque-cyclic-console-${stage}`,
    toString() { return this.private_value; },
  };
  cyclic.self = cyclic;
  log(`visible-cyclic-${stage}`, cyclic);
}
logCyclic(console.debug, "load");
export function plan() {
  logCyclic(console.warn, "plan");
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() { logCyclic(console.error, "run"); }
"#;
    let phases = [
        ("load", "debug", "DEBUG"),
        ("plan", "warn", "WARN"),
        ("run", "error", "ERROR"),
    ];
    for (settings, raw_count) in [(CONSOLE_FIELD_RULE, 0), ("false", 1)] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", settings));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        for marker in ["opaque-cyclic-console-", "visible-cyclic-", omission] {
            assert!(!stdout.contains(marker), "{stdout}");
        }
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), phases.len(), "{stderr}");
        for (row, (stage, js_level, level)) in rows.iter().zip(phases) {
            let canary = format!("opaque-cyclic-console-{stage}");
            let argument = if raw_count == 0 { omission } else { &canary };
            assert_eq!(row["level"], level, "{row}");
            assert_eq!(row["fields"]["js.level"], js_level, "{row}");
            assert_eq!(
                row["fields"]["message"],
                format!("visible-cyclic-{stage} {argument}"),
                "{row}"
            );
            assert_eq!(
                stderr.matches(canary.as_str()).count(),
                raw_count,
                "{stderr}"
            );
        }
    }
}

#[test]
fn console_unresolved_policy_keeps_startup_path_and_payload_private() {
    let (_dir, path) = write_script(
        "opaque-unresolved-entry.js",
        r#"
export const env = ["ORNO_CONSOLE_REQUIRED_INPUT"];
console.debug("opaque-unresolved-payload");
export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 60 } }; }
export async function run() {}
"#,
    );
    traced_script("plan", &path)
        .env_remove("ORNO_CONSOLE_REQUIRED_INPUT")
        .assert()
        .code(1)
        .stderr(contains("ORNO_CONSOLE_REQUIRED_INPUT").and(contains("no value")))
        .stderr(contains("opaque-unresolved-entry").not())
        .stderr(contains("opaque-unresolved-payload").not());
    traced_script("plan", &path)
        .env("ORNO_CONSOLE_REQUIRED_INPUT", "ready")
        .assert()
        .success()
        .stderr(contains("pipeline module loaded").and(contains("opaque-unresolved-entry.js")))
        .stderr(contains("opaque-unresolved-payload").count(1));
}

#[test]
fn console_preserves_late_startup_records_above_the_old_pending_limit() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
for (let i = 0; i < 16; i++) {
  console.log(`startup-${i}-`.padEnd(65472, "x"));
}
console.debug("late-load", "y".repeat(512));
export function plan() {
  console.warn("late-plan", "z".repeat(512));
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() { console.info("run-after-startup"); }
"#,
    );
    let result = traced_script("run", &path).assert().success();
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let rows = console_rows(&stderr);
    let messages: Vec<_> = rows
        .iter()
        .map(|row| row["fields"]["message"].as_str().expect("console message"))
        .collect();
    let late_load = format!("late-load {}", "y".repeat(512));
    let late_plan = format!("late-plan {}", "z".repeat(512));
    assert!(
        messages.contains(&late_load.as_str()),
        "late load record lost"
    );
    assert!(
        messages.contains(&late_plan.as_str()),
        "late plan record lost"
    );
    assert_eq!(rows.len(), 19);
    for (i, message) in messages[..16].iter().enumerate() {
        let prefix = format!("startup-{i}-");
        let body = message
            .strip_prefix(&prefix)
            .expect("startup record in order");
        assert_eq!(message.len(), 65_472);
        assert!(body.bytes().all(|byte| byte == b'x'));
    }
    assert_eq!(
        messages[16..],
        [late_load.as_str(), late_plan.as_str(), "run-after-startup"]
    );
    for (row, (js_level, level)) in
        rows[16..]
            .iter()
            .zip([("debug", "DEBUG"), ("warn", "WARN"), ("info", "INFO")])
    {
        assert_eq!(row["fields"]["js.level"], js_level);
        assert_eq!(row["level"], level);
    }
}
