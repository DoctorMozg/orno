//! Sessions that cannot open.

use super::*;

const SESSION_OPEN_CASE_ENV: &str = "ORNO_TEST_SDK_SESSION_OPEN_CASE";

struct ReadySignalWriter {
    captured: CapturedFrames,
    signaled: Option<oneshot::Sender<()>>,
    fail_all: bool,
}

impl Write for ReadySignalWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.fail_all {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.captured.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Some(tx) = self.signaled.take() {
            let _ = tx.send(());
        }
        Ok(())
    }
}

struct BlockedReadyWriter(std::sync::mpsc::Receiver<()>);

impl Write for BlockedReadyWriter {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
        let _ = self.0.recv();
        Err(io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn session_open_out(
    case: &str,
    captured: CapturedFrames,
    ready_tx: oneshot::Sender<()>,
) -> (SdkOut, Option<std::sync::mpsc::Sender<()>>) {
    if case == "broken_timeout" {
        let (release, wait) = std::sync::mpsc::channel();
        let out = SdkOut::new(BlockedReadyWriter(wait), 4096).expect("writer");
        out.set_deadline(tokio::time::Instant::now());
        return (out, Some(release));
    }
    let (cap, signaled, fail_all) = match case {
        "broken_before_ready" => (4096, None, true),
        "broken_after_ready" => (256, Some(ready_tx), false),
        _ => (4096, Some(ready_tx), false),
    };
    let writer = ReadySignalWriter {
        captured,
        signaled,
        fail_all,
    };
    (SdkOut::new(writer, cap).expect("writer"), None)
}

async fn run_session_open_child(case: &str) {
    let (hub, calls) = CallbackHub::new();
    let (cancel_handle, cancel_signal) = cancel_pair();
    let captured = CapturedFrames::default();
    let (ready_tx, ready_rx) = oneshot::channel();
    let (out, release) = session_open_out(case, captured.clone(), ready_tx);
    let ready_env = BTreeMap::from([("TARGET".to_owned(), "alpha".to_owned())]);
    let inputs = SessionOpen {
        out: out.clone(),
        callbacks: hub,
        callback_calls: calls,
        cancel: &cancel_signal,
        run_id: "run_open_test".to_owned(),
        ready_env: Some(&ready_env),
    };
    let mut open = Box::pin(Session::open_with(inputs));
    if matches!(case, "interrupted" | "broken_after_ready") {
        beside(open.as_mut(), "open_with", ready_rx)
            .await
            .expect("ready flushed");
        if case == "interrupted" {
            cancel_handle.cancel();
        } else {
            drop(out.enqueue_line(StdoutFrame::new(vec![b'x'; 512], FrameGate::None)));
        }
    }
    let result = tokio::time::timeout(STEP_BOUND, open)
        .await
        .expect("open_with completes");
    assert_session_open_result(case, result, &captured);
    drop(release);
}

fn assert_invalid_start_error(case: &str, inner: &anyhow::Error) {
    if case == "non_start" {
        assert!(
            format!("{inner:#}").contains("expected an SDK run plan"),
            "{inner:#}"
        );
        return;
    }
    assert!(
        inner
            .downcast_ref::<orno_core::execution::sdk_protocol::FrameDecodeError>()
            .is_some(),
        "FrameDecodeError must be preserved: {inner:#}"
    );
    if case == "unknown_hook" {
        let msg = format!("{inner:#}");
        assert!(
            msg.contains("start") && msg.contains("hooks") && !msg.contains("before_dinner"),
            "{msg}"
        );
    }
}

fn assert_session_open_result(
    case: &str,
    result: Result<(Session, StartRequest), SessionOpenError>,
    captured: &CapturedFrames,
) {
    let err = result.expect_err("expected SessionOpenError");
    match case {
        "interrupted" => {
            assert!(matches!(err, SessionOpenError::Interrupted), "{err:?}");
            let bytes = captured.0.lock().unwrap();
            let ready: Value = serde_json::from_slice(&bytes).expect("ready JSON");
            assert_eq!(ready["env"], json!({"TARGET": "alpha"}));
        },
        "disconnected" => {
            assert!(matches!(err, SessionOpenError::Disconnected), "{err:?}");
        },
        "broken_before_ready" | "broken_after_ready" | "broken_timeout" => {
            assert!(matches!(err, SessionOpenError::BrokenOutput(_)), "{err:?}");
        },
        "invalid_json" | "unknown_hook" | "non_start" => {
            let SessionOpenError::InvalidStart(inner) = err else {
                panic!("expected InvalidStart: {err:?}");
            };
            assert_invalid_start_error(case, &inner);
        },
        other => panic!("unknown case {other}"),
    }
}

fn spawn_pipe_reader(
    mut pipe: impl io::Read + Send + 'static,
) -> std::sync::mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        drop(pipe.read_to_end(&mut buf));
        drop(tx.send(buf));
    });
    rx
}

fn run_session_open_case(test_name: &str, case: &str, stdin_payload: Option<&str>) {
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", test_name, "--nocapture"])
        .env(SESSION_OPEN_CASE_ENV, case)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn session open child");
    let mut stdin = child.stdin.take();
    let stdout_rx = spawn_pipe_reader(child.stdout.take().expect("child stdout"));
    let stderr_rx = spawn_pipe_reader(child.stderr.take().expect("child stderr"));
    let mut guard = SdkTestChildGuard::new(child);
    if let Some(payload) = stdin_payload {
        if !payload.is_empty() {
            writeln!(stdin.as_mut().expect("stdin"), "{payload}").expect("write stdin");
        }
        drop(stdin.take());
    }
    let status = guard.wait_bounded(STEP_BOUND);
    drop(stdin);
    let stdout = stdout_rx
        .recv_timeout(STEP_BOUND)
        .expect("bounded stdout read");
    let stderr = stderr_rx
        .recv_timeout(STEP_BOUND)
        .expect("bounded stderr read");
    let stdout = String::from_utf8_lossy(&stdout);
    // libtest also succeeds when the name matches no test at all.
    assert!(
        status.success() && stdout.contains("test result: ok. 1 passed;"),
        "case {case} failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&stderr)
    );
}

#[tokio::test]
async fn sdk_session_open_with_distinguishes_interrupted_disconnected_broken_output_and_invalid_start()
 {
    if let Ok(case) = std::env::var(SESSION_OPEN_CASE_ENV) {
        run_session_open_child(&case).await;
        return;
    }
    let test_name = std::thread::current().name().expect("test name").to_owned();
    let cases: &[(&str, Option<&str>)] = &[
        ("interrupted", None),
        ("disconnected", Some("")),
        ("broken_before_ready", None),
        ("broken_after_ready", None),
        ("broken_timeout", None),
        ("invalid_json", Some("{not json\n")),
        (
            "unknown_hook",
            Some(r#"{"type":"start","plan":{},"env":{},"secrets":{},"hooks":["before_dinner"]}"#),
        ),
        ("non_start", Some(r#"{"type":"finish"}"#)),
    ];
    for (case, stdin_payload) in cases {
        run_session_open_case(&test_name, case, *stdin_payload);
    }
}
