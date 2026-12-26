//! In-process tests for `Session::open_with_reader` failure and handshake paths.

use super::*;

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

struct BlockedReadyWriter {
    release: std::sync::mpsc::Receiver<()>,
    _exited: std::sync::mpsc::Sender<()>,
}

impl Write for BlockedReadyWriter {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
        let _ = self.release.recv();
        Err(io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Holds stdin open until its paired sender drops, then reports EOF.
struct HeldStdin {
    release: std::sync::mpsc::Receiver<()>,
    _exited: std::sync::mpsc::Sender<()>,
}

impl io::Read for HeldStdin {
    fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
        let _ = self.release.recv();
        Ok(0)
    }
}

struct BlockingHandle {
    release: Option<std::sync::mpsc::Sender<()>>,
    exited: std::sync::mpsc::Receiver<()>,
}

impl BlockingHandle {
    fn release_and_wait(mut self, label: &str) {
        drop(self.release.take());
        assert!(
            matches!(
                self.exited.recv_timeout(STEP_BOUND),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
            ),
            "{label} thread did not exit after release"
        );
    }
}

impl Drop for BlockingHandle {
    fn drop(&mut self) {
        drop(self.release.take());
    }
}

fn session_open_out(
    case: &str,
    captured: CapturedFrames,
    ready_tx: oneshot::Sender<()>,
) -> (SdkOut, Option<BlockingHandle>) {
    if case == "broken_timeout" {
        let (release, wait) = std::sync::mpsc::channel();
        let (exited_tx, exited_rx) = std::sync::mpsc::channel();
        let writer = BlockedReadyWriter {
            release: wait,
            _exited: exited_tx,
        };
        let out = SdkOut::new(writer, 4096).expect("writer");
        out.set_deadline(tokio::time::Instant::now());
        return (
            out,
            Some(BlockingHandle {
                release: Some(release),
                exited: exited_rx,
            }),
        );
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

async fn run_session_open_case(case: &str, stdin_payload: Option<&str>) {
    let (hub, calls) = CallbackHub::new();
    let (cancel_handle, cancel_signal) = cancel_pair();
    let captured = CapturedFrames::default();
    let (ready_tx, ready_rx) = oneshot::channel();
    let (out, writer_handle) = session_open_out(case, captured.clone(), ready_tx);
    let ready_env = BTreeMap::from([("TARGET".to_owned(), "alpha".to_owned())]);
    let inputs = SessionOpen {
        out: out.clone(),
        callbacks: hub,
        callback_calls: calls,
        cancel: &cancel_signal,
        run_id: "run_open_test".to_owned(),
        ready_env: Some(&ready_env),
    };
    let (reader, stdin_handle): (Box<dyn BufRead + Send>, Option<BlockingHandle>) =
        if let Some(payload) = stdin_payload {
            (Box::new(io::Cursor::new(payload.as_bytes().to_vec())), None)
        } else {
            let (tx, rx) = std::sync::mpsc::channel();
            let (exited_tx, exited_rx) = std::sync::mpsc::channel();
            let stdin = HeldStdin {
                release: rx,
                _exited: exited_tx,
            };
            (
                Box::new(BufReader::new(stdin)),
                Some(BlockingHandle {
                    release: Some(tx),
                    exited: exited_rx,
                }),
            )
        };
    let mut open = Box::pin(Session::open_with_reader(inputs, reader));
    if matches!(case, "interrupted" | "broken_after_ready") {
        beside(open.as_mut(), "open_with_reader", ready_rx)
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
        .expect("open_with_reader completes");
    assert_session_open_result(case, result, &captured);
    drop(out);
    if let Some(handle) = stdin_handle {
        handle.release_and_wait("stdin reader");
    }
    if let Some(handle) = writer_handle {
        handle.release_and_wait("stdout writer");
    }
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

#[tokio::test]
async fn sdk_session_open_with_distinguishes_interrupted_disconnected_broken_output_and_invalid_start()
 {
    let cases: &[(&str, Option<&str>)] = &[
        ("interrupted", None),
        ("disconnected", Some("")),
        ("broken_before_ready", None),
        ("broken_after_ready", None),
        ("broken_timeout", None),
        ("invalid_json", Some("{not json\n")),
        (
            "unknown_hook",
            Some(
                "{\"type\":\"start\",\"plan\":{},\"env\":{},\"secrets\":{},\"hooks\":[\"before_dinner\"]}\n",
            ),
        ),
        ("non_start", Some("{\"type\":\"finish\"}\n")),
    ];
    for (case, stdin_payload) in cases {
        run_session_open_case(case, *stdin_payload).await;
    }
}

#[tokio::test]
async fn sdk_session_open_with_reader_accepts_valid_start_in_process() {
    let (hub, calls) = CallbackHub::new();
    let (_cancel_handle, cancel_signal) = cancel_pair();
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("writer");
    let inputs = SessionOpen {
        out,
        callbacks: hub,
        callback_calls: calls,
        cancel: &cancel_signal,
        run_id: "run_valid_open".to_owned(),
        ready_env: None,
    };
    let payload = concat!(
        r#"{"type":"start","plan":{"budget":{"max_agent_calls":1,"timeout_secs":5}},"#,
        r#""env":{"MODE":"ci"},"secrets":{}}"#,
        "\n"
    );
    let (session, start) = Session::open_with_reader(inputs, io::Cursor::new(payload.as_bytes()))
        .await
        .expect("valid start must open session");
    assert_eq!(session.run_id, "run_valid_open");
    assert_eq!(start.env.get("MODE").map(String::as_str), Some("ci"));
    let ready: Value = serde_json::from_slice(&captured.0.lock().unwrap()).expect("ready frame");
    assert_eq!(ready["type"], "ready");
    assert_eq!(ready["run_id"], "run_valid_open");
}
