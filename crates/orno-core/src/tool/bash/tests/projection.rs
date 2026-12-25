//! Output shortened to its failure evidence.

use super::super::capture::capture_command;
use super::*;
use crate::util::child_guard::Finished;
use tokio::process::Command;

async fn capture_large_cargo_failure(stderr_variant: &str, status_width: &str) -> BashCapture {
    let script = r#"
            printf 'running 20001 tests\n'
            i=0
            while [ "$i" -lt 20000 ]; do
                printf 'test fixture::passing_case_%s ... ok\n' "$i"
                if [ "$i" -eq 10000 ]; then
                    row='   Compiling synthetic_fixture_with_a_name_long_enough_to_pad_a_warning v0.1.0'
                    if [ "$1" = warning ]; then
                        diagnostic='warning: gap fixture'
                        printf '%s\n%-*s\n' "$diagnostic" "$((${#row} - ${#diagnostic} - 1))" ' --> tests/gap.rs:19:7' >&2
                    else
                        printf '%s\n' "$row" >&2
                    fi
                fi
                printf '   Compiling synthetic_fixture_%s v0.1.0\n' "$i" >&2
                i=$((i + 1))
            done
            printf '%s\n' 'test fixture::stdout_assertion ... FAILED' 'failures:' '---- fixture::stdout_assertion stdout ----' \
                "thread 'fixture::stdout_assertion' panicked at tests/stdout_fixture.rs:41:9:" 'assertion `left == right` failed: stdout marker' \
                'failures:' '    fixture::stdout_assertion' \
                'test result: FAILED. 20000 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s'
            printf '    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s\n' >&2
            printf '     Running unittests src/lib.rs (target/debug/deps/%0*d)\n' "$2" 0 >&2
            printf '%s\n' "thread 'fixture::stderr_assertion' panicked at tests/stderr_fixture.rs:73:5:" \
                'assertion failed: stderr marker' 'error: test failed, to rerun pass `--lib`' >&2
            exit 101
        "#;
    let mut child = Command::new("/bin/sh");
    child.args(["-c", script, "fixture", stderr_variant, status_width]);
    capture_command(
        &mut child,
        5,
        CommandIdentity::identify("cargo test"),
        false,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn projects_failure_evidence_beyond_the_prefix_on_both_streams() {
    let captured = capture_large_cargo_failure("progress", "16").await;
    let Finished::Exited(done) = &captured.finished else {
        panic!("fixture timed out")
    };
    assert!(!done.stdout.is_complete() && !done.stderr.is_complete());
    assert_eq!(done.status.code(), Some(101));
    let baseline = captured.render_fallback().unwrap();
    assert!(!baseline.contains("stdout_assertion") && !baseline.contains("stderr_assertion"));
    let expanded = captured.projection(2_000).expect("full diagnostics fit");
    assert!(
        expanded.len() <= 1_000,
        "{} bytes: {expanded}",
        expanded.len()
    );
    let projected = captured.render(Some(1_000)).unwrap();
    assert_eq!(projected, expanded);
    let (header, streams) = projected.split_once("\nstdout:\n").unwrap();
    let (stdout, stderr) = streams.split_once("\nstderr:\n").unwrap();
    assert!(header.starts_with("exit_code: 101\n"), "{header}");
    assert!(header.contains("stdout omitted") && header.contains("stderr omitted"));
    for expected in [
        "fixture::stdout_assertion",
        "tests/stdout_fixture.rs:41:9",
        "assertion `left == right` failed: stdout marker",
        "20000 passed; 1 failed",
    ] {
        assert!(
            stdout.contains(expected),
            "missing {expected:?} in {stdout:?}"
        );
    }
    for expected in [
        "fixture::stderr_assertion",
        "tests/stderr_fixture.rs:73:5",
        "assertion failed: stderr marker",
        "    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s",
        "     Running unittests src/lib.rs (target/debug/deps/0000000000000000)",
    ] {
        assert!(
            stderr.contains(expected),
            "missing {expected:?} in {stderr:?}"
        );
    }
}

#[tokio::test]
async fn falls_back_when_ambiguous_cargo_status_rows_exceed_cap() {
    let captured = capture_large_cargo_failure("progress", "460").await;
    let expanded = captured.projection(2_000).expect("full diagnostics fit");
    assert!(expanded.len() > 1_000);
    assert!(expanded.contains("Running unittests"), "{expanded}");
    assert!(captured.projection(1_000).is_none());
    assert_eq!(
        captured.render(Some(1_000)).unwrap(),
        captured.render_fallback().unwrap()
    );
}

#[tokio::test]
async fn rejects_stderr_gap_with_warning_inside_identical_windows() {
    let progress = capture_large_cargo_failure("progress", "16").await;
    let warning = capture_large_cargo_failure("warning", "16").await;
    let Finished::Exited(done) = &progress.finished else {
        panic!("fixture timed out")
    };
    let Finished::Exited(with_warning) = &warning.finished else {
        panic!("fixture timed out")
    };
    assert_eq!(with_warning.status.code(), done.status.code());
    assert_eq!(with_warning.stderr.prefix.bytes, done.stderr.prefix.bytes);
    assert_eq!(with_warning.stderr.tail, done.stderr.tail);
    assert_eq!(with_warning.stderr.prefix.total, done.stderr.prefix.total);
    assert_eq!(with_warning.stderr.gap(), done.stderr.gap());
    assert_eq!(with_warning.stderr.reached_eof, done.stderr.reached_eof);
    assert!(progress.projection(1_000).is_some());
    assert!(
        warning.projection(1_000).is_none(),
        "stderr gap hid a diagnostic"
    );
    assert_eq!(
        warning.render(Some(1_000)).unwrap(),
        progress.render_fallback().unwrap()
    );
}

#[tokio::test]
async fn review_regression_reports_insufficient_evidence_at_tiny_cap() {
    let captured = capture_large_cargo_failure("progress", "16").await;
    assert!(captured.projection(usize::MAX).is_some());
    for cap in [0, 1, 16] {
        let error = captured
            .render_for_model(cap)
            .expect_err("a cap too small for the omission marker must report failure");
        assert!(matches!(error, ToolError::Invocation { .. }), "{error:?}");
        let detail = std::error::Error::source(&error).unwrap().to_string();
        assert!(detail.contains("insufficient output cap"), "{detail}");
        assert!(detail.contains("exit_code: 101"), "{detail}");
    }
}

#[tokio::test]
async fn review_regression_declined_projection_keeps_bounded_error_prefix() {
    let mut child = Command::new("/bin/sh");
    child.args([
        "-c",
        "printf 'fixture diagnostic: compilation stopped\\n'; printf '%0256d\\n' 0; exit 1",
    ]);
    let captured = capture_command(
        &mut child,
        5,
        CommandIdentity::identify("cargo test"),
        false,
    )
    .await
    .unwrap();
    assert!(captured.projection(usize::MAX).is_none());
    let rendered = captured.render_for_model(128).unwrap();
    assert!(rendered.starts_with("exit_code: 1\nstdout:\n"));
    assert!(rendered.contains("fixture diagnostic: compilation stopped"));
    assert!(rendered.len() <= 128);
    assert!(rendered.ends_with('…'), "{rendered}");
    assert!(matches!(
        captured.render_for_model(2),
        Err(ToolError::Invocation { .. })
    ));
}

#[tokio::test]
async fn ambiguous_command_keeps_bounded_fallback_and_incomplete_metadata() {
    let captured = BashHandler::default()
        .invoke_captured(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "head -c 262145 /dev/zero | tr '\\000' x", "timeout_secs": 5 }),
            true,
        )
        .await
        .unwrap();
    let Finished::Exited(done) = &captured.finished else {
        panic!("fixture timed out")
    };
    assert_eq!(
        done.stdout.gap(),
        MAX_OUTPUT_BYTES_PER_STREAM..MAX_OUTPUT_BYTES_PER_STREAM + 1
    );
    assert!(!done.stdout.is_complete());
    assert!(done.stderr.is_complete());
    assert!(done.stdout.tail.is_empty());
    assert!(captured.projection(900).is_none());
    assert!(
        captured
            .render_fallback()
            .unwrap()
            .starts_with("[stdout truncated at 262144 bytes]")
    );
}

#[tokio::test]
async fn signaled_result_keeps_numeric_signal_in_fallback() {
    let mut child = Command::new("/bin/sh");
    child.args(["-c", "kill -TERM $$"]);
    let captured = capture_command(
        &mut child,
        5,
        CommandIdentity::identify("cargo test"),
        false,
    )
    .await
    .unwrap();
    assert!(captured.projection(900).is_none());
    assert!(
        captured
            .render(Some(900))
            .unwrap()
            .starts_with("exit_code: signal (signal: 15)\n")
    );
}
