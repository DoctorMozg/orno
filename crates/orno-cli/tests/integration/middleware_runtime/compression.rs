//! Tool output compressed before the model sees it.

use super::*;

#[test]
fn compression_reduces_only_provider_copy_and_keeps_tool_pairing() {
    let disabled = run_mcp_compression_fixture(false);
    disabled.require_success();
    assert_eq!(disabled.requests.len(), 3);
    let heartbeats = format!("{MCP_HEARTBEAT}\n").repeat(90);
    let original_output = format!("{heartbeats}{MCP_NOVEL_LINE}");
    for (index, id) in [(1, "turn-one"), (2, "turn-one"), (2, "turn-two")] {
        assert_eq!(tool_result(&disabled.requests[index], id), original_output);
    }

    let result = run_mcp_compression_fixture(true);
    result.require_success();
    assert_eq!(
        tool_history_wire_order(&result.requests[2]),
        [
            ("call", "turn-one"),
            ("result", "turn-one"),
            ("call", "turn-two"),
            ("result", "turn-two"),
        ],
    );
    let first_shortened = tool_result(&result.requests[1], "turn-one");
    assert_eq!(
        first_shortened,
        tool_result(&result.requests[2], "turn-one")
    );
    for shortened in [
        first_shortened,
        tool_result(&result.requests[2], "turn-two"),
    ] {
        assert_eq!(shortened.matches(MCP_HEARTBEAT).count(), 1);
        assert!(shortened.contains("89 identical lines"));
        assert!(shortened.contains(MCP_NOVEL_LINE));
    }
    assert_mcp_events_keep_original_output(&result, &original_output);
    assert!(
        result.requests[2]["messages"]
            .to_string()
            .contains("Synthetic runtime fixture.")
    );
    assert_eq!(
        tool_history_wire_order(&disabled.requests[2]),
        tool_history_wire_order(&result.requests[2])
    );
    for (index, id) in [(1, "turn-one"), (2, "turn-one"), (2, "turn-two")] {
        assert_ne!(tool_result(&result.requests[index], id), original_output);
    }
}

fn run_mcp_compression_fixture(compress: bool) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "repeat");
    if compress {
        plan["middleware"]["compression"] = json!({});
    }
    run(
        upstream,
        &plan,
        vec![
            tool("turn-one", "mcp_fake_echo", &json!({"message":"first"})),
            tool("turn-two", "mcp_fake_echo", &json!({"message":"second"})),
            text("done", 4, 2),
        ],
        dir.path(),
    )
}

fn assert_mcp_events_keep_original_output(result: &Run, original_output: &str) {
    let completed = result.events("mcp_tool_call_completed");
    assert_eq!(completed.len(), 2);
    assert_eq!(completed[1]["call_id"], "turn-two");
    assert_eq!(completed[1]["ok"], true);
    assert_eq!(
        completed[1]["output_excerpt"]
            .as_str()
            .unwrap()
            .matches("INFO periodic fixture heartbeat completed")
            .count(),
        90,
    );
    let recorded = result.events("tool_call_recorded");
    assert_eq!(recorded.len(), 2);
    for (event, call_id) in recorded.iter().zip(["turn-one", "turn-two"]) {
        assert_eq!(event["call_id"], call_id);
        assert_eq!(event["output_excerpt"].as_str().unwrap(), original_output);
    }
}

const CARGO_FAILURE_FIXTURE: &str = r#"#!/usr/bin/python3
import sys
assert sys.argv[1:] == ["test"]
with open("cargo-invocations", "a") as count:
    count.write("ran\n")
print("running 20001 tests")
for i in range(20000):
    print(f"test fixture::passing_case_{i} ... ok")
    print(f"   Compiling synthetic_fixture_{i} v0.1.0", file=sys.stderr)
print("""test fixture::stdout_assertion ... FAILED

failures:

---- fixture::stdout_assertion stdout ----
thread 'fixture::stdout_assertion' panicked at tests/stdout_fixture.rs:41:9:
assertion failed: stdout marker

failures:
    fixture::stdout_assertion

test result: FAILED. 20000 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s""")
print("""    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s
     Running unittests src/lib.rs (target/debug/deps/0000000000000000)
thread 'fixture::stderr_assertion' panicked at tests/stderr_fixture.rs:73:5:
assertion failed: stderr marker
error: test failed, to rerun pass `--lib`""", file=sys.stderr)
sys.exit(101)
"#;

#[test]
fn literal_cargo_projection_retains_both_failure_tails_within_model_cap() {
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(dir.path(), "cargo", CARGO_FAILURE_FIXTURE);
    let result = cargo_with_middleware(dir.path(), "cargo test", 1000, None);
    result.require_success();
    let count = dir.path().join("cargo-invocations");
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "ran\n");
    let projected = tool_result(&result.requests[1], "cargo-check");
    assert!(projected.len() <= 1000);
    for evidence in [
        "exit_code: 101",
        "fixture::stdout_assertion",
        "tests/stdout_fixture.rs:41:9",
        "assertion failed: stdout marker",
        "fixture::stderr_assertion",
        "tests/stderr_fixture.rs:73:5",
        "assertion failed: stderr marker",
    ] {
        assert!(
            projected.contains(evidence),
            "missing {evidence} in {projected}"
        );
    }

    let nonliteral = cargo_with_middleware(dir.path(), "command cargo test", 1000, None);
    nonliteral.require_success();
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "ran\nran\n");
    let fallback = tool_result(&nonliteral.requests[1], "cargo-check");
    assert!(fallback.len() <= 1000, "{fallback}");
    assert!(fallback.contains("exit_code: 101"));
    assert!(fallback.contains("fixture::passing_case_0"), "{fallback}");
    assert!(
        !fallback.contains("tests/stdout_fixture.rs:41:9"),
        "{fallback}"
    );
    assert!(
        !fallback.contains("tests/stderr_fixture.rs:73:5"),
        "{fallback}"
    );

    let tiny = cargo_with_middleware(dir.path(), "cargo test", 128, None);
    tiny.require_success();
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "ran\nran\nran\n");
    let omission = tool_result(&tiny.requests[1], "cargo-check");
    assert!(omission.len() <= 128, "{omission}");
    assert!(omission.contains("101"), "{omission}");
    assert!(
        omission.contains("evidence") && omission.contains("cap"),
        "{omission}"
    );

    let disabled = bash_fixture(dir.path(), "cargo test", 1000, json!({}));
    disabled.require_success();
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "ran\nran\nran\nran\n"
    );
    let unprojected = tool_result(&disabled.requests[1], "cargo-check");
    assert_eq!(unprojected, fallback);
    assert_ne!(unprojected, projected);
}

#[test]
fn literal_git_commands_project_diff_and_status() {
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(
        dir.path(),
        "git",
        r#"#!/usr/bin/python3
import sys
with open("git-invocations", "a") as calls:
    calls.write(" ".join(sys.argv[1:]) + "\n")
if sys.argv[1:] == ["diff", "--", "src/lib.rs"]:
    print("diff --git a/src/lib.rs b/src/lib.rs")
    print("index 7898192..6178079 100644\n--- a/src/lib.rs\n+++ b/src/lib.rs")
    print("@@ -12,25 +12,25 @@ fn check()")
    print(" synthetic unchanged line with a lot of payload\n" * 24, end="")
    print("-old_assertion();\n+new_assertion();")
elif sys.argv[1:] == ["status", "--short"]:
    for i in range(40):
        print(f" M src/changed_{i}.rs")
else:
    sys.exit(64)
"#,
    );
    for (command, marker, evidence) in [
        (
            "git diff -- src/lib.rs",
            "24 context lines omitted",
            "-old_assertion();\n+new_assertion();",
        ),
        (
            "git status --short",
            "40 status entries",
            "src/changed_39.rs",
        ),
    ] {
        let disabled = bash_fixture(dir.path(), command, 2_000, json!({}));
        let enabled = bash_fixture(dir.path(), command, 2_000, json!({"command_filter":{}}));
        disabled.require_success();
        enabled.require_success();
        let raw = tool_result(&disabled.requests[1], "cargo-check");
        let projected = tool_result(&enabled.requests[1], "cargo-check");
        assert!(raw.contains(evidence) && projected.contains(evidence));
        assert!(!raw.contains(marker), "{raw}");
        assert!(projected.contains(marker), "{projected}");
        assert!(projected.len() < raw.len());
    }
    assert_eq!(
        std::fs::read_to_string(dir.path().join("git-invocations")).unwrap(),
        "diff -- src/lib.rs\ndiff -- src/lib.rs\nstatus --short\nstatus --short\n"
    );
}

#[test]
fn pytest_pack_projects_bash_feedback_without_changing_the_command() {
    let dir = tempfile::tempdir().unwrap();
    let passing = "tests/test_long_passing_filename.py ........ [ 88%]";
    let script = format!(
        r#"#!/bin/sh
test "$#" -eq 0 || exit 64
printf 'ran\n' >> pytest-invocations
printf '%s' '============================= test session starts =============================
collected 9 items

{passing}
tests/test_failure.py F [100%]

=================================== FAILURES ===================================
E   AssertionError: expected sentinel
tests/test_failure.py:3: AssertionError
========================= 1 failed, 8 passed in 0.03s ==========================
'
exit 1
"#,
    );
    write_bash_fixture_executable(dir.path(), "pytest", &script);
    let disabled = bash_fixture(dir.path(), "pytest", 2_000, json!({}));
    let enabled = bash_fixture(dir.path(), "pytest", 2_000, json!({"command_filter": {}}));
    disabled.require_success();
    enabled.require_success();
    let original = tool_result(&disabled.requests[1], "cargo-check");
    let projected = tool_result(&enabled.requests[1], "cargo-check");
    assert!(original.contains(passing), "{original}");
    assert!(!projected.contains(passing), "{projected}");
    for evidence in [
        "exit_code: 1",
        "AssertionError: expected sentinel",
        "tests/test_failure.py:3: AssertionError",
        "1 failed, 8 passed",
    ] {
        assert!(projected.contains(evidence), "{projected}");
    }
    assert!(projected.len() < original.len());
    assert_eq!(
        std::fs::read_to_string(dir.path().join("pytest-invocations")).unwrap(),
        "ran\nran\n"
    );
}
