//! Bash output with secrets and incomplete streams.

use super::*;

#[test]
fn bash_redacts_cross_row_matches_before_projecting_complete_captures() {
    const DROPPED: &str = "CROSS_ROW_DROPPED";
    const RETAINED: &str = "CROSS_ROW_RETAINED";
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(
        dir.path(),
        "cargo",
        r#"#!/usr/bin/python3
import sys

assert sys.argv[1:] == ["test"]
print("running 1 test\ntest fixture::passes ... ok")
print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s")
for i in range(16):
    print(f"   Compiling synthetic_fixture_{i} v0.1.0", file=sys.stderr)
print("   Compiling CROSS_ROW_DROPPED v0.1.0", file=sys.stderr)
print("    Finished CROSS_ROW_RETAINED safe cargo detail", file=sys.stderr)
print("     Running unittests src/lib.rs", file=sys.stderr)
"#,
    );
    let fallback = cargo_with_middleware(dir.path(), "command cargo test", 2048, None);
    fallback.require_success();
    let raw = tool_result(&fallback.requests[1], "cargo-check");
    assert!(raw.contains(&format!("{DROPPED} v0.1.0\n    Finished {RETAINED}")));
    assert!(!raw.contains("progress rows omitted"));

    let unmasked = cargo_with_middleware(dir.path(), "cargo test", 2048, None);
    unmasked.require_success();
    let raw_projection = tool_result(&unmasked.requests[1], "cargo-check");
    assert!(raw_projection.contains("[17 compilation progress rows omitted]"));
    assert!(raw_projection.contains(RETAINED));
    assert!(!raw_projection.contains(DROPPED));

    let pii = json!({"recognizers":[{
        "id":"complete_cargo_match","kind":"regex","action":"redact",
        "pattern":r"CROSS_ROW_DROPPED v0\.1\.0\n    Finished CROSS_ROW_RETAINED"
    }]});
    let protected = cargo_with_middleware(dir.path(), "cargo test", 2048, Some(pii));
    protected.require_success();
    let wire = tool_result(&protected.requests[1], "cargo-check");
    let recorded = protected.events("tool_call_recorded");
    assert_eq!(recorded[0]["call_id"], "cargo-check");
    let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
    for boundary in [wire, excerpt] {
        for safe in [
            "exit_code: 0",
            "1 passed; 0 failed",
            "[16 compilation progress rows omitted]",
            "[REDACTED:REGEX] safe cargo detail",
            "Running unittests src/lib.rs",
        ] {
            assert!(boundary.contains(safe), "missing {safe} in {boundary}");
        }
        assert!(boundary.len() <= 2048);
    }
    protected.excludes(&[DROPPED, RETAINED]);
}

const SPLIT_BASH_FIXTURE: &str = r#"#!/usr/bin/python3
import os
from pathlib import Path
import signal
import sys

assert sys.argv[1:] in [[], ["test"], ["timeout"], ["short-timeout"]]
stream = Path("stream.txt").read_text()
assert stream in {"stdout", "stderr"}
if sys.argv[1:] == ["short-timeout"]:
    assert stream == "stdout"
    print("complete-sibling sibling-canary@example.test", file=sys.stderr, flush=True)
    os.close(2)
    print("ordinary-short-timeout-row\nTIMEOUT_PARTIAL", flush=True)
    signal.pause()
prefix_size = 256 * 1024
tail_size = 32 * 1024
head_left = b"CANARY_HEAD_LEFT"
tail_right = b"TAIL_RIGHT"
title = b"retained-prefix"
stdout_failure = b"""test fixture::gap_test ... FAILED

failures:

---- fixture::gap_test stdout ----
thread 'fixture::gap_test' panicked at tests/split_pipe.rs:73:5:
assertion failed: projection-tail-evidence

failures:
    fixture::gap_test

test result: FAILED. 14000 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
"""
stderr_failure = b"""    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s
     Running tests/split_pipe.rs (target/debug/deps/split_pipe) stderr-fixture-routine-row
thread 'fixture::gap_test' panicked at tests/split_pipe.rs:73:5:
assertion failed: projection-tail-evidence
error: test failed, to rerun pass `--lib`
"""
if stream == "stdout":
    start, end = b"test ", b" ... ok\n"
    header = b"running 14001 tests\n" + start + title + end
    failure = stdout_failure
    sibling = b"complete-sibling sibling-canary@example.test\n"
else:
    start, end = b"   Compiling ", b" v0.1.0\n"
    header = start + title + end
    failure = stderr_failure
    sibling = b"running 1 test\n" + stdout_failure.replace(
        b"projection-tail-evidence", b"complete-sibling sibling-canary@example.test"
    ).replace(b"14000 passed", b"0 passed")

routine = start + b"routine_fixture_case" + end
head_rows, head_pad = divmod(
    prefix_size - len(header) - len(head_left) - len(start), len(routine)
)
head = header + routine * head_rows + start + b"p" * head_pad + head_left
tail_row = tail_right + end
tail_rows, tail_pad = divmod(
    tail_size - len(tail_row) - len(failure) - len(start) - len(end), len(routine)
)
tail = tail_row + routine * tail_rows + start + b"t" * tail_pad + end + failure
gap_rows = 14000 - (head_rows + tail_rows + 4)
out = head + b"HEAD_RIGHT" + end + routine * gap_rows + start + b"CANARY_TAIL_LEFT" + tail
assert out[prefix_size-len(head_left):prefix_size] == head_left
assert out[-tail_size:-tail_size+len(tail_right)] == tail_right
assert len(tail) == tail_size
if stream == "stdout":
    assert out.count(end) == 14000
    sys.stdout.buffer.write(out)
    sys.stderr.buffer.write(sibling)
else:
    sys.stdout.buffer.write(sibling)
    sys.stderr.buffer.write(out)
if sys.argv[1:] == ["timeout"]:
    sys.stdout.flush()
    sys.stderr.flush()
    os.close(2 if stream == "stdout" else 1)
    signal.pause()
sys.exit(101)
"#;

fn split_stream_policy() -> Value {
    let mut pii = email_pii();
    pii["recognizers"].as_array_mut().unwrap().push(json!({
        "id":"split_case","kind":"regex","action":"redact",
        "pattern":"CANARY_(HEAD_LEFTHEAD_RIGHT|TAIL_LEFTTAIL_RIGHT)|TIMEOUT_PARTIAL_END"
    }));
    pii
}

fn assert_only_stream_omission(feedback: &str, stream: &str) {
    let (header, body) = feedback.split_once("\nstdout:\n").expect("stdout section");
    let (stdout, stderr) = body.split_once("\nstderr:\n").expect("stderr section");
    let suppressed = if stream == "stdout" { stdout } else { stderr };
    let mut lines = suppressed.lines().filter(|line| !line.trim().is_empty());
    if let Some(omission) = lines.next() {
        assert!(omission.contains("omitted"), "{feedback}");
        assert!(lines.next().is_none(), "{feedback}");
    } else {
        assert!(
            header
                .lines()
                .any(|line| line.contains(stream) && line.contains("omitted")),
            "{feedback}"
        );
    }
}

fn inspect_split_stream(cwd: &Path, stream: &str) {
    std::fs::write(cwd.join("stream.txt"), stream).unwrap();
    let prefix = cargo_with_middleware(
        cwd,
        "/usr/bin/python3 split.py",
        SPLIT_PIPE_RENDER_CAP,
        None,
    );
    prefix.require_success();
    let output = tool_result(&prefix.requests[1], "cargo-check");
    assert!(output.contains("retained-prefix") && output.contains("CANARY_HEAD_LEFT"));
    assert!(output.contains("sibling-canary@example.test"));
    assert!(output.contains("routine_fixture_case"));

    for command in ["/usr/bin/python3 split.py", "cargo test"] {
        let protected = cargo_with_middleware(
            cwd,
            command,
            SPLIT_PIPE_RENDER_CAP,
            Some(split_stream_policy()),
        );
        protected.require_success();
        let output = tool_result(&protected.requests[1], "cargo-check");
        let completed = protected.events("tool_call_recorded");
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0]["call_id"], "cargo-check");
        let excerpt = completed[0]["output_excerpt"].as_str().unwrap();
        for feedback in [output, excerpt] {
            assert!(feedback.contains("complete-sibling [REDACTED:EMAIL]"));
            assert!(
                feedback.lines().any(|line| line == "exit_code: 101"),
                "{feedback}"
            );
            assert!(
                feedback
                    .lines()
                    .any(|line| line.contains(stream) && line.contains("omitted")),
                "missing {stream} omission metadata in {feedback}"
            );
            assert_only_stream_omission(feedback, stream);
        }
        protected.excludes(&[
            "CANARY_HEAD_LEFT",
            "HEAD_RIGHT",
            "CANARY_TAIL_LEFT",
            "TAIL_RIGHT",
            "retained-prefix",
            "routine_fixture_case",
            "projection-tail-evidence",
            "running 14001 tests",
            "stderr-fixture-routine-row",
            "sibling-canary@example.test",
        ]);
    }

    assert_split_stream_projects_without_privacy(cwd);
}

fn assert_split_stream_projects_without_privacy(cwd: &Path) {
    let projection = cargo_with_middleware(cwd, "cargo test", 1000, None);
    projection.require_success();
    let output = tool_result(&projection.requests[1], "cargo-check");
    assert!(output.contains("projection-tail-evidence"), "{output}");
    assert!(output.contains("tests/split_pipe.rs:73:5"), "{output}");
    assert!(
        output.contains("partial boundary lines excluded"),
        "{output}"
    );
}

#[test]
fn bash_suppresses_real_incomplete_streams_with_and_without_projection() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("split.py"), SPLIT_BASH_FIXTURE).unwrap();
    write_bash_fixture_executable(dir.path(), "cargo", SPLIT_BASH_FIXTURE);
    for stream in ["stdout", "stderr"] {
        inspect_split_stream(dir.path(), stream);
    }
}

#[test]
fn bash_timeout_suppresses_the_incomplete_stream_and_keeps_its_complete_sibling() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("split.py"), SPLIT_BASH_FIXTURE).unwrap();
    std::fs::write(dir.path().join("stream.txt"), "stdout").unwrap();
    for (mode, row, partial) in [
        ("timeout", "running 14001 tests", "CANARY_HEAD_LEFT"),
        (
            "short-timeout",
            "ordinary-short-timeout-row",
            "TIMEOUT_PARTIAL",
        ),
    ] {
        for protect in [false, true] {
            let upstream = Upstream::start();
            let mut plan = spec(&upstream.url, &["Bash"]);
            plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(SPLIT_PIPE_RENDER_CAP);
            if protect {
                plan["middleware"]["pii"] = split_stream_policy();
            }
            let result = run(
                upstream,
                &plan,
                vec![
                    tool(
                        "timed-out",
                        "Bash",
                        &json!({"command":format!("exec /usr/bin/python3 split.py {mode}"),"timeout_secs":2}),
                    ),
                    text("done", 4, 2),
                ],
                dir.path(),
            );
            result.require_success();
            assert_bash_timeout_feedback(&result, protect, row, partial);
        }
    }
}

fn assert_bash_timeout_feedback(result: &Run, protect: bool, row: &str, partial: &str) {
    assert_eq!(result.requests.len(), 2);
    assert!(
        result
            .stderr
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|record| {
                record["fields"]["tool.name"] == "Bash"
                    && record["fields"]["error.kind"] == "timeout"
            })
    );
    let output = tool_result(&result.requests[1], "timed-out");
    let recorded = result.events("tool_call_recorded");
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0]["call_id"], "timed-out");
    let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
    for feedback in [output, excerpt] {
        assert!(feedback.contains("timed out"), "{feedback}");
        if protect {
            assert!(
                feedback.contains("stdout") && feedback.contains("omitted"),
                "{feedback}"
            );
            assert!(
                feedback.contains("complete-sibling [REDACTED:EMAIL]"),
                "{feedback}"
            );
            assert_only_stream_omission(feedback, "stdout");
        } else {
            assert!(feedback.contains(row));
            assert!(feedback.contains(partial));
            assert!(feedback.contains("complete-sibling sibling-canary@example.test"));
        }
    }
    if protect {
        result.excludes(&[
            "CANARY_HEAD_LEFT",
            "HEAD_RIGHT",
            "CANARY_TAIL_LEFT",
            "TAIL_RIGHT",
            "retained-prefix",
            "routine_fixture_case",
            "projection-tail-evidence",
            row,
            partial,
            "sibling-canary@example.test",
        ]);
    }
}

#[test]
fn configured_secret_stays_redacted_in_tool_output_with_and_without_pii() {
    const EMAIL: &str = "result-neighbor@example.test";
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("synthetic-result.txt"),
        format!("safe prefix {FIXTURE_SECRET} safe suffix\n"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("synthetic-stderr.txt"),
        format!("safe email prefix {EMAIL} safe email suffix\n"),
    )
    .unwrap();
    for privacy_enabled in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        plan["agents"]["a"]["headers"]["x-fixture-credential"] = json!(FIXTURE_SECRET);
        if privacy_enabled {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool(
                    "secret-output",
                    "Bash",
                    &json!({"command":"/bin/cat synthetic-result.txt && /bin/cat synthetic-stderr.txt >&2"}),
                ),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: 56,
                ..RunOptions::default()
            },
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let history = tool_result(&result.requests[1], "secret-output");
        let excerpt = result.events("tool_call_recorded")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(history.contains("safe prefix *** safe suffix"));
        assert!(excerpt.contains("safe prefix *** safe suffix"));
        assert!(excerpt.len() <= 56);
        assert!(result.stderr.contains("shell command finished"));
        result.excludes(&[FIXTURE_SECRET, "ORNO_SYNTHETIC_"]);
        if privacy_enabled {
            assert!(
                history.contains("stderr:\nsafe email prefix [REDACTED:EMAIL] safe email suffix")
            );
            result.excludes(&[EMAIL]);
        } else {
            assert!(history.contains(&format!(
                "stderr:\nsafe email prefix {EMAIL} safe email suffix"
            )));
        }
    }
}

#[test]
fn bash_masks_configured_secret_before_classifying_cargo_rows() {
    const SECRET: &str = "Compiling fixture_sensitive_credential";
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(
        dir.path(),
        "cargo",
        r#"#!/usr/bin/python3
import sys
assert sys.argv[1:] == ["test"]
print("running 1 test\ntest fixture::passes ... ok")
print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s")
for i in range(16):
    print(f"   Compiling ordinary_fixture_{i} v0.1.0", file=sys.stderr)
print("   Compiling fixture_sensitive_credential v7.692.17", file=sys.stderr)
print("    Finished fixture", file=sys.stderr)
"#,
    );
    for configured in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        plan["middleware"]["command_filter"] = json!({});
        if configured {
            plan["agents"]["a"]["headers"]["x-fixture-credential"] = json!(SECRET);
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("compile", "Bash", &json!({"command":"cargo test"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                fixture_path: Some(dir.path()),
                ..RunOptions::default()
            },
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let paired = tool_result(&result.requests[1], "compile");
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded[0]["call_id"], "compile");
        let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
        for feedback in [paired, excerpt] {
            assert!(feedback.contains("Finished fixture"), "{feedback}");
            if configured {
                assert!(feedback.contains("*** v7.692.17"), "{feedback}");
                assert!(
                    feedback.contains("[16 compilation progress rows omitted]"),
                    "{feedback}"
                );
            } else {
                assert!(!feedback.contains("v7.692.17"), "{feedback}");
                assert!(
                    feedback.contains("[17 compilation progress rows omitted]"),
                    "{feedback}"
                );
            }
        }
        result.excludes(&[SECRET, "fixture_sensitive_credential"]);
    }
}

#[test]
fn bash_invocation_diagnostics_hide_configured_secret() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join(FIXTURE_SECRET);
    std::fs::create_dir(&target).unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Bash"]);
    plan["agents"]["a"]["headers"]["x-fixture-credential"] = json!(FIXTURE_SECRET);
    plan["agents"]["a"]["policy"]["roots"] = json!([dir.path()]);
    plan["agents"]["a"]["policy"]["unconfined_shell"] = json!(true);
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "trace-command",
                "Bash",
                &json!({"command":format!(": '{FIXTURE_SECRET}' > trace-marker"),"cwd":FIXTURE_SECRET}),
            ),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    assert!(tool_result(&result.requests[1], "trace-command").contains("exit_code: 0"));
    assert!(target.join("trace-marker").is_file());
    assert!(result.stderr.contains("invoking shell command"));
    let recorded = result.events("tool_call_recorded");
    assert_eq!(recorded[0]["call_id"], "trace-command");
    assert!(
        recorded[0]["input_excerpt"]
            .as_str()
            .unwrap()
            .contains("***")
    );
    result.excludes(&[FIXTURE_SECRET]);
}

#[test]
fn bash_redacts_complete_stdout_before_bounding_the_event() {
    const RAW: &str = "ordinary-output-canary-section-long@example.test";
    const FRAGMENT: &str = "ordinary-output-canary";
    const CAP: u32 = 56;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("output.txt"), format!("safe {RAW} end")).unwrap();
    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("stdout", "Bash", &json!({"command":"/bin/cat output.txt"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: CAP,
                ..RunOptions::default()
            },
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let paired = tool_result(&result.requests[1], "stdout");
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded[0]["call_id"], "stdout");
        let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
        assert!(excerpt.len() <= CAP as usize);
        if protect {
            for feedback in [paired, excerpt] {
                assert!(feedback.contains("safe [REDACTED:EMAIL] end"), "{feedback}");
            }
            result.excludes(&[FRAGMENT]);
        } else {
            assert!(paired.contains(RAW), "{paired}");
            assert!(excerpt.contains(FRAGMENT), "{excerpt}");
            assert!(!excerpt.contains(RAW), "{excerpt}");
            assert!(excerpt.ends_with('…'), "{excerpt}");
        }
    }
}
