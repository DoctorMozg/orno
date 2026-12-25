use super::*;

use std::collections::BTreeMap;

use crate::events::{InMemorySink, Redactor};
use crate::pipeline::{AgentPolicy, OnHistoryOverflow};

fn test_policy() -> AgentPolicy {
    AgentPolicy {
        max_iterations: 1,
        max_total_tokens: 0,
        max_output_tokens: None,
        max_cost_usd: None,
        max_tool_calls: 0,
        max_subagent_depth: 0,
        max_tool_output_bytes: None,
        allow_mutations: false,
        allow_network: false,
        allow_context_writes: false,
        allowed_domains: Vec::new(),
        blocked_domains: Vec::new(),
        max_parse_retries: 0,
        on_tool_denied: Default::default(),
        on_unknown_tool: Default::default(),
        max_output_corrections: None,
        on_iteration_limit: Default::default(),
        roots: Vec::new(),
        search: Default::default(),
        bash_env: Default::default(),
        max_message_history_bytes: None,
        on_history_overflow: OnHistoryOverflow::Truncate,
        unconfined_shell: false,
        sandbox: None,
    }
}

#[tokio::test]
async fn echoes_stdout() {
    let exec = ShellExecutor::default();
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "echo".to_string(),
        args: vec!["hi".to_string()],
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "test_node", req).await.unwrap();

    assert_eq!(resp.node_id, "test_node");
    let stdout = resp.output["stdout"].as_str().unwrap();
    assert!(
        stdout.contains("hi"),
        "stdout should contain 'hi': {stdout:?}"
    );
    assert_eq!(resp.output["exit_code"], json!(0));
}

// `false` is a POSIX utility; Windows has no equivalent builtin that
// is guaranteed on PATH, so we gate this to unix.
#[cfg(unix)]
#[tokio::test]
async fn captures_non_zero_exit() {
    let exec = ShellExecutor::default();
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "false".to_string(),
        args: Vec::new(),
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec
        .execute("run_test", "fail_node", req)
        .await
        .expect("execute should return Ok on non-zero exit");

    let code = resp.output["exit_code"].as_i64().expect("exit_code is i64");
    assert_ne!(
        code, 0,
        "exit_code for `false` should be non-zero: got {code}"
    );
}

#[tokio::test]
async fn agent_request_rejected_as_execution_error() {
    // Defensive regression guard: if a runner bug ever routes an
    // agent payload into the shell executor, `execute` must return
    // NodeError::Execution (carrying the node id) rather than panic
    // or silently spawn something.
    use super::super::AgentNodeRequest;
    let exec = ShellExecutor::default();
    let req = NodeRequest::Agent(Box::new(AgentNodeRequest {
        agent: "x".to_string(),
        initial_prompt: String::new(),
        history: Vec::new(),
        system: None,
        provider: "openai".into(),
        model: "gpt-5".into(),
        effort: None,
        policy: test_policy(),
        allowed_tools: Vec::new(),
        output_schema: None,
        endpoint: None,
        price: None,
        parent_budget: None,
        deadline: None,
        workspace: None,
        controls: crate::node::CallControls::default(),
    }));

    let err = exec
        .execute("run_test", "wrong_kind", req)
        .await
        .expect_err("agent request must be rejected");

    match err {
        NodeError::Execution { id, source: _ } => {
            assert_eq!(id, "wrong_kind");
        },
        other => panic!("expected NodeError::Execution, got {other:?}"),
    }
}

#[tokio::test]
async fn unknown_program_is_execution_error() {
    let exec = ShellExecutor::default();
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "definitely-not-a-real-program-xyz-12345".to_string(),
        args: Vec::new(),
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    });

    let err = exec
        .execute("run_test", "unknown", req)
        .await
        .expect_err("spawn failure should return Err");

    match err {
        NodeError::Execution { id, source: _ } => {
            assert_eq!(id, "unknown");
        },
        other => panic!("expected NodeError::Execution, got {other:?}"),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stdin_content_is_piped_to_child() {
    let exec = ShellExecutor::default();
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "cat".to_string(),
        args: Vec::new(),
        stdin: Some("hello over stdin\n".to_string()),
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "cat_node", req).await.unwrap();

    assert_eq!(resp.output["stdout"], json!("hello over stdin\n"));
    assert_eq!(resp.output["exit_code"], json!(0));
}

#[cfg(unix)]
#[tokio::test]
async fn stdin_none_matches_prior_null_behavior() {
    // Regression guard for the pre-stdin contract: `None` must keep
    // stdin closed. Reading stdin of a null pipe returns EOF
    // immediately, so cat exits cleanly with empty stdout.
    let exec = ShellExecutor::default();
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "cat".to_string(),
        args: Vec::new(),
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "cat_node", req).await.unwrap();

    assert_eq!(resp.output["stdout"], json!(""));
    assert_eq!(resp.output["exit_code"], json!(0));
}

#[cfg(unix)]
#[tokio::test]
async fn stdin_large_payload_does_not_deadlock() {
    // A payload larger than a typical pipe buffer (64 KiB on Linux,
    // 16 KiB on macOS) would deadlock if we wrote stdin inline and
    // the child produced stdout faster than we consumed it. The
    // concurrent writer task exists to prevent exactly this.
    let payload = "A".repeat(256 * 1024);
    let exec = ShellExecutor::default();
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "cat".to_string(),
        args: Vec::new(),
        stdin: Some(payload.clone()),
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "big", req).await.unwrap();

    assert_eq!(resp.output["exit_code"], json!(0));
    assert_eq!(
        resp.output["stdout"].as_str().unwrap().len(),
        payload.len(),
        "round-trip size must match"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn stdin_broken_pipe_is_tolerated() {
    // `head -c 4` consumes four bytes and exits; the rest of our
    // stdin write fails with EPIPE. That failure must not bubble
    // up as a NodeError — the child's own exit status is the
    // source of truth.
    let exec = ShellExecutor::default();
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "head".to_string(),
        args: vec!["-c".to_string(), "4".to_string()],
        stdin: Some("A".repeat(256 * 1024)),
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "head_node", req).await.unwrap();

    assert_eq!(resp.output["exit_code"], json!(0));
    assert_eq!(resp.output["stdout"], json!("AAAA"));
}

#[cfg(unix)]
#[tokio::test]
async fn stdout_capped_at_max_node_output_bytes_emits_truncation_event() {
    // Pinned cap (16 KiB) chosen to keep the test fast — the child
    // produces ~64 KiB of stdout, comfortably above the cap and
    // well above the read-chunk size so the truncation branch
    // executes inside the loop, not at EOF.
    let cap = 16 * 1024;
    let sink = Arc::new(InMemorySink::new());
    let exec = ShellExecutor::with_config(sink.clone(), cap, Arc::new(Redactor::default()));

    // `yes A | head -c 65536` produces deterministic, easily
    // verifiable bytes without depending on /dev/urandom or shell
    // tricks. Wrapped in `sh -c` so the pipeline runs in a single
    // child process tree.
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "sh".to_string(),
        args: vec!["-c".to_string(), "yes A | head -c 65536".to_string()],
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "noisy", req).await.unwrap();

    // Captured stdout is exactly the cap (UTF-8 boundary check is
    // a no-op since 'A' is single-byte). The exit code is 0
    // because `head` ends the pipeline cleanly.
    assert_eq!(
        resp.output["stdout"].as_str().unwrap().len(),
        cap,
        "captured stdout must be truncated to cap",
    );
    assert_eq!(resp.output["exit_code"], json!(0));

    // One NodeOutputTruncated envelope, stream=stdout,
    // total_bytes=64 KiB, cap=16 KiB.
    let envs = sink.snapshot();
    let trunc = envs
        .iter()
        .filter_map(|e| match &e.event {
            Event::NodeOutputTruncated {
                node_id,
                node_kind,
                stream,
                total_bytes,
                cap_bytes,
                ..
            } => Some((
                node_id.clone(),
                node_kind.clone(),
                stream.clone(),
                *total_bytes,
                *cap_bytes,
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(trunc.len(), 1, "exactly one truncation event: {envs:?}");
    let (node_id, node_kind, stream, captured, cap_reported) = &trunc[0];
    assert_eq!(node_id, "noisy");
    assert_eq!(node_kind, "cmd", "same kind as node_started for a command");
    assert_eq!(stream, "stdout");
    assert_eq!(*captured, 65536, "total_bytes must echo total");
    assert_eq!(*cap_reported, cap as u64);
}

#[cfg(unix)]
#[tokio::test]
async fn stderr_capped_independently_from_stdout() {
    // Each stream has its own cap budget — a noisy stderr must not
    // prevent stdout from being captured up to the same cap.
    let cap = 8 * 1024;
    let sink = Arc::new(InMemorySink::new());
    let exec = ShellExecutor::with_config(sink.clone(), cap, Arc::new(Redactor::default()));

    // 32 KiB of stdout + 32 KiB of stderr, both above the 8 KiB cap.
    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "sh".to_string(),
        args: vec![
            "-c".to_string(),
            "yes O | head -c 32768; yes E | head -c 32768 1>&2".to_string(),
        ],
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "both", req).await.unwrap();

    assert_eq!(resp.output["stdout"].as_str().unwrap().len(), cap);
    assert_eq!(resp.output["stderr"].as_str().unwrap().len(), cap);

    let envs = sink.snapshot();
    let streams: Vec<String> = envs
        .iter()
        .filter_map(|e| match &e.event {
            Event::NodeOutputTruncated { stream, .. } => Some(stream.clone()),
            _ => None,
        })
        .collect();
    assert!(streams.contains(&"stdout".to_string()));
    assert!(streams.contains(&"stderr".to_string()));
    assert_eq!(streams.len(), 2, "one envelope per truncated stream");
}

#[cfg(unix)]
#[tokio::test]
async fn under_cap_output_is_not_truncated_no_event_emitted() {
    // Negative regression: a child whose total output stays under
    // the cap must not produce a NodeOutputTruncated envelope.
    let cap = 1024;
    let sink = Arc::new(InMemorySink::new());
    let exec = ShellExecutor::with_config(sink.clone(), cap, Arc::new(Redactor::default()));

    let req = NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "echo".to_string(),
        args: vec!["small payload".to_string()],
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    });

    let resp = exec.execute("run_test", "small", req).await.unwrap();

    assert!(resp.output["stdout"].as_str().unwrap().contains("small"));
    let envs = sink.snapshot();
    let any_trunc = envs
        .iter()
        .any(|e| matches!(e.event, Event::NodeOutputTruncated { .. }));
    assert!(!any_trunc, "no truncation event for under-cap output");
}

#[cfg(unix)]
fn secret_redactor(secret: &str) -> Arc<Redactor> {
    let secrets = BTreeMap::from([("k".to_string(), secret.to_string())]);
    Arc::new(Redactor::new(&secrets))
}

#[cfg(unix)]
fn truncations(sink: &InMemorySink) -> Vec<(String, u64, u64)> {
    sink.snapshot()
        .iter()
        .filter_map(|e| match &e.event {
            Event::NodeOutputTruncated {
                stream,
                total_bytes,
                cap_bytes,
                ..
            } => Some((stream.clone(), *total_bytes, *cap_bytes)),
            _ => None,
        })
        .collect()
}

#[cfg(unix)]
#[tokio::test]
async fn secret_split_at_capture_cap_is_redacted() {
    // Capturing exactly `cap` bytes would keep "SECRE", which no pattern matches.
    let sink = Arc::new(InMemorySink::new());
    let exec = ShellExecutor::with_config(sink.clone(), 10, secret_redactor("SECRETVALUE"));

    let resp = exec
        .execute(
            "run_test",
            "split",
            sh_node("printf 'abcdeSECRETVALUEtail'".into()),
        )
        .await
        .unwrap();

    let stdout = resp.output["stdout"].as_str().unwrap();
    assert_eq!(stdout, "abcde***");
    assert!(stdout.len() <= 10, "{stdout}");
    assert!(!stdout.contains("SECRE"), "{stdout}");
}

#[cfg(unix)]
#[tokio::test]
async fn redaction_shrinkage_does_not_pull_later_secret_bytes_in() {
    // Redacting the whole window and then bounding would yield "******SECRETVAL".
    let sink = Arc::new(InMemorySink::new());
    let exec = ShellExecutor::with_config(sink.clone(), 20, secret_redactor("SECRETVALUE"));

    let resp = exec
        .execute(
            "run_test",
            "shrink",
            sh_node("printf 'SECRETVALUESECRETVALUESECRETVALUE'".into()),
        )
        .await
        .unwrap();

    let stdout = resp.output["stdout"].as_str().unwrap();
    assert!(stdout.len() <= 20, "{stdout}");
    for fragment in ["SECRET", "SECR", "VALUE"] {
        assert!(!stdout.contains(fragment), "{fragment} leaked: {stdout}");
    }
    assert_eq!(stdout, "******");
    assert_eq!(
        truncations(&sink),
        vec![("stdout".to_string(), 33, 20)],
        "truncation is keyed on the raw total even though the redacted text fits",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn empty_redactor_keeps_capture_identical() {
    // Guard: with no secrets the window adds nothing and the UTF-8 walk-back still applies.
    let sink = Arc::new(InMemorySink::new());
    let exec = ShellExecutor::with_config(sink.clone(), 5, Arc::new(Redactor::default()));

    let resp = exec
        .execute("run_test", "plain", sh_node("printf 'éééééééé'".into()))
        .await
        .unwrap();

    assert_eq!(resp.output["stdout"], json!("éé"));
    assert_eq!(truncations(&sink), vec![("stdout".to_string(), 16, 5)]);
}

#[cfg(unix)]
fn sh_node(script: String) -> NodeRequest {
    NodeRequest::Shell(ShellNodeRequest {
        sandbox: None,
        cwd: None,
        command: "sh".to_string(),
        args: vec!["-c".to_string(), script],
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
    })
}

#[cfg(unix)]
#[tokio::test]
async fn background_grandchild_does_not_hang_the_node() {
    let exec = ShellExecutor::default();
    let run = exec.execute("run_test", "bg", sh_node("sleep 100 & echo hi".into()));
    let resp = tokio::time::timeout(std::time::Duration::from_secs(10), run)
        .await
        .expect("node must not wait for the grandchild")
        .unwrap();

    assert_eq!(resp.output["stdout"], json!("hi\n"));
    assert_eq!(resp.output["exit_code"], json!(0));
}

#[cfg(unix)]
#[tokio::test]
async fn timed_out_node_leaves_no_grandchild() {
    use crate::util::child_guard::test_support::{read_pid_file, wait_until_gone};
    let tmp = tempfile::TempDir::new().unwrap();
    let pid_file = tmp.path().join("pid");
    let script = format!("sleep 100 & echo $! > {}; wait", pid_file.display());

    let exec = ShellExecutor::default();
    let run = exec.execute("run_test", "slow", sh_node(script));
    // Mirrors the script runner's backstop, which drops the future.
    let timed_out = tokio::time::timeout(std::time::Duration::from_secs(1), run).await;
    assert!(timed_out.is_err(), "node should still be running");

    let pid = read_pid_file(&pid_file).await;
    assert!(
        wait_until_gone(pid).await,
        "grandchild {pid} survived the timeout"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn request_timeout_returns_captured_output_and_kills_the_group() {
    use crate::util::child_guard::test_support::{read_pid_file, wait_until_gone};
    let tmp = tempfile::TempDir::new().unwrap();
    let pid_file = tmp.path().join("pid");
    let script = format!(
        "echo partial-out; echo partial-err 1>&2; sleep 100 & echo $! > {}; wait",
        pid_file.display()
    );
    let NodeRequest::Shell(mut req) = sh_node(script) else {
        unreachable!()
    };
    req.timeout = Some(std::time::Duration::from_secs(1));

    let exec = ShellExecutor::default();
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        exec.execute("run_test", "slow", NodeRequest::Shell(req)),
    )
    .await
    .expect("executor must enforce its own deadline")
    .unwrap();

    assert_eq!(resp.output["timed_out"], json!(true));
    assert_eq!(resp.output["stdout"], json!("partial-out\n"));
    assert_eq!(resp.output["stderr"], json!("partial-err\n"));
    assert_eq!(resp.output["exit_code"], json!(null));
    let pid = read_pid_file(&pid_file).await;
    assert!(
        wait_until_gone(pid).await,
        "grandchild {pid} survived the timeout"
    );
}

#[cfg(unix)]
pub(crate) const SHELL_DEADLINE_FIXTURE: &str = r#"
echo partial-out
echo partial-err >&2
: > "$1/ready" || exit 1
remaining=1000
while [ ! -f "$1/probe" ] && [ "$remaining" -gt 0 ]; do
    sleep 0.1 || exit 1
    remaining=$((remaining - 1))
done
[ -f "$1/probe" ] && : > "$1/alive" && exec sleep 100
"#;

#[cfg(unix)]
fn watch_shell_deadline_markers(
    markers: [(std::path::PathBuf, tokio::sync::oneshot::Sender<()>); 2],
    wait_for_finish: &std::sync::mpsc::Receiver<()>,
) {
    use std::sync::mpsc::RecvTimeoutError;
    use std::time::{Duration, Instant};

    let deadline = Instant::now() + Duration::from_secs(10);
    for (marker, notify) in markers {
        while !marker.is_file() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "shell never wrote {marker:?}");
            if wait_for_finish.recv_timeout(remaining.min(Duration::from_millis(10)))
                != Err(RecvTimeoutError::Timeout)
            {
                return;
            }
        }
        if notify.send(()).is_err() {
            return;
        }
    }
    assert_ne!(
        wait_for_finish.recv_timeout(deadline.saturating_duration_since(Instant::now())),
        Err(RecvTimeoutError::Timeout),
        "shell timeout did not settle"
    );
}

#[cfg(unix)]
pub(crate) async fn run_past_shell_deadline<T>(
    fixture: &Path,
    limit: std::time::Duration,
    run: impl Future<Output = T>,
) -> T {
    use std::sync::mpsc;
    use std::time::Duration;

    const TICK: Duration = Duration::from_millis(1);

    let (ready, wait_for_ready) = tokio::sync::oneshot::channel();
    let (alive, wait_for_alive) = tokio::sync::oneshot::channel();
    let (finished, wait_for_finish) = mpsc::channel::<()>();
    let markers = [
        (fixture.join("ready"), ready),
        (fixture.join("alive"), alive),
    ];
    // Keep automatic advances disabled until the real shell and VM have settled.
    let mut watchdog = tokio::task::spawn_blocking(move || {
        watch_shell_deadline_markers(markers, &wait_for_finish);
    });

    let cutoff = tokio::time::Instant::now() + limit;
    let run_at_cutoff = async {
        tokio::pin!(run);
        let probe = async {
            wait_for_ready.await.expect("shell wrote both streams");
            let before_cutoff = cutoff - TICK;
            // The checkpoint forces the timer driver to process the advance.
            let checkpoint = tokio::time::sleep_until(before_cutoff - TICK);
            let before_limit = limit.checked_sub(TICK).expect("deadline exceeds one tick");
            tokio::join!(checkpoint, tokio::time::advance(before_limit));
            tokio::task::yield_now().await;
            std::fs::write(fixture.join("probe"), "").expect("probe the running shell");
            wait_for_alive.await.expect("shell acknowledged the probe");
            assert_eq!(tokio::time::Instant::now(), before_cutoff);
        };
        tokio::select! {
            biased;
            _ = &mut run => panic!("shell settled before its deadline"),
            () = probe => {},
        }
        tokio::time::advance(TICK * 2).await;
        let result = run.await;
        assert_eq!(tokio::time::Instant::now(), cutoff + TICK);
        result
    };
    let result = tokio::select! {
        biased;
        status = &mut watchdog => panic!("shell fixture watchdog ended early: {status:?}"),
        result = run_at_cutoff => result,
    };
    drop(finished);
    watchdog.await.expect("shell fixture watchdog stopped");
    result
}

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn request_timeout_serializes_both_streams_and_explicit_null_status_fields() {
    let dir = tempfile::tempdir().expect("timeout fixture");
    let limit = std::time::Duration::from_secs(1);
    let NodeRequest::Shell(mut request) = sh_node(SHELL_DEADLINE_FIXTURE.into()) else {
        unreachable!("shell fixture");
    };
    request
        .args
        .extend(["sh".into(), dir.path().display().to_string()]);
    request.timeout = Some(limit);
    let exec = ShellExecutor::default();
    let response = run_past_shell_deadline(
        dir.path(),
        limit,
        exec.execute("run_test", "wire-timeout", NodeRequest::Shell(request)),
    )
    .await
    .expect("timed-out shell returns captured output");

    assert_eq!(
        response.output,
        json!({
            "stdout": "partial-out\n",
            "stderr": "partial-err\n",
            "exit_code": null,
            "signal": null,
            "timed_out": true,
        })
    );
}

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn typed_shell_timeout_preserves_captured_output_and_missing_status() {
    let dir = tempfile::tempdir().expect("timeout fixture");
    let limit = std::time::Duration::from_secs(1);
    let NodeRequest::Shell(mut request) = sh_node(SHELL_DEADLINE_FIXTURE.into()) else {
        unreachable!("shell fixture");
    };
    request
        .args
        .extend(["sh".into(), dir.path().display().to_string()]);
    request.timeout = Some(limit);
    let exec = ShellExecutor::default();
    let output = run_past_shell_deadline(
        dir.path(),
        limit,
        exec.run_shell("run_test", "typed-timeout", request),
    )
    .await
    .expect("timed-out shell returns captured output");

    assert_eq!(output.stdout, "partial-out\n");
    assert_eq!(output.stderr, "partial-err\n");
    assert_eq!(output.exit_code, None);
    assert_eq!(output.signal, None);
    assert!(output.timed_out);
}

#[cfg(unix)]
#[rstest::rstest]
#[case::ordinary_exit("exit 7", Some(7), None)]
#[case::signaled("kill -TERM $$", None, Some(15))]
#[tokio::test]
async fn generic_shell_completions_keep_the_exact_wire_shape(
    #[case] command: &str,
    #[case] exit_code: Option<i64>,
    #[case] signal: Option<i32>,
) {
    let request = sh_node(format!("printf out; printf err >&2; {command}"));
    let exec = ShellExecutor::default();
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        exec.execute("run_test", "wire-completion", request),
    )
    .await
    .expect("shell completed")
    .expect("valid command");

    assert_eq!(
        response.output,
        json!({
            "stdout": "out",
            "stderr": "err",
            "exit_code": exit_code,
            "signal": signal,
        })
    );
}

#[cfg(unix)]
#[rstest::rstest]
#[case::ordinary_exit("exit 7", Some(7), None)]
#[case::signaled("kill -TERM $$", None, Some(15))]
#[tokio::test]
async fn typed_shell_results_distinguish_an_exit_from_a_signal(
    #[case] command: &str,
    #[case] exit_code: Option<i64>,
    #[case] signal: Option<i32>,
) {
    let NodeRequest::Shell(request) = sh_node(format!("printf out; printf err >&2; {command}"))
    else {
        unreachable!("shell fixture");
    };
    let exec = ShellExecutor::default();

    let output = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        exec.run_shell("run_test", "typed", request),
    )
    .await
    .expect("shell result")
    .expect("valid command");

    assert_eq!(output.stdout, "out");
    assert_eq!(output.stderr, "err");
    assert_eq!(output.exit_code, exit_code);
    assert_eq!(output.signal, signal);
    assert!(!output.timed_out);
}

// A sandbox-less build must refuse a sandboxed command, with or without a `Bwrap`, never run it open.
#[cfg(all(unix, not(feature = "sandbox")))]
#[rstest::rstest]
#[case::without_bwrap(false)]
#[case::with_bwrap(true)]
#[tokio::test]
async fn without_the_feature_a_sandboxed_command_is_refused(#[case] has_bwrap: bool) {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("ran");
    let bwrap: Option<Arc<dyn SandboxBackend>> = has_bwrap.then(|| {
        Arc::new(Bwrap::for_test(Path::new("/nonexistent/bwrap"))) as Arc<dyn SandboxBackend>
    });
    let exec = ShellExecutor::default().with_sandbox(bwrap);
    let req = NodeRequest::Shell(ShellNodeRequest {
        command: "touch".into(),
        args: vec![marker.display().to_string()],
        stdin: None,
        env: BTreeMap::new(),
        timeout: None,
        sandbox: Some(SandboxSpec {
            ro: vec![],
            rw: vec![std::path::PathBuf::from("/work")],
            network: false,
        }),
        cwd: None,
    });

    let err = exec
        .execute("run_test", "test_node", req)
        .await
        .expect_err("a sandboxed command must be refused");

    match err {
        NodeError::Execution { id, source } => {
            assert_eq!(id, "test_node");
            assert!(
                matches!(
                    source.downcast_ref::<SandboxError>(),
                    Some(SandboxError::FeatureDisabled)
                ),
                "{source:?}"
            );
        },
        other => panic!("expected NodeError::Execution, got {other:?}"),
    }
    assert!(!marker.exists(), "the command ran unconfined");
}
