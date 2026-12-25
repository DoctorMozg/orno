//! Cancelled calls that settle while the host reads slowly.

use super::*;

const SLOW_HOST_REPLY_BYTES: usize = 8 * 1024 * 1024;

async fn settle_with_a_large_queued_reply(preexisting: bool) {
    let (hub, calls) = CallbackHub::new();
    let (mut session, _frames) = session(&hub, calls);
    let mut in_flight = InFlight::default();
    register_agent(&mut in_flight, "cancelled#1");
    in_flight.cancel(fixture_id(1), &hub, None);
    let (reply_tx, mut replies) = mpsc::unbounded_channel();
    session.out = SdkOut::stdout().expect("SDK stdout");
    let out = session.out.clone();
    let redactor = Redactor::default();
    let payload = json!({"ok": true, "stdout": "x".repeat(SLOW_HOST_REPLY_BYTES), "stderr": ""});
    in_flight.calls.insert(
        fixture_id(2),
        PendingCall {
            kind: HostKind::Cmd,
            node_id: Arc::from("command#1"),
            structured_reply: None,
            agent: None,
        },
    );
    if preexisting {
        queue_prior_large_reply(&mut in_flight, &out, &redactor, &payload);
    } else {
        reply_tx
            .send(ExternalReply {
                id: fixture_id(2),
                ok: true,
                value: payload,
            })
            .expect("buffer the large reply before settlement");
    }
    let started = Instant::now();
    settle(&mut in_flight, &mut session, &mut replies, &redactor)
        .await
        .expect("settlement succeeded");
    let elapsed = started.elapsed();
    assert!(
        in_flight.cancelled.contains(&fixture_id(1)),
        "the cancelled call never replied"
    );
    writeln!(io::stderr().lock(), "settled {}", elapsed.as_micros())
        .expect("notify the host that settlement ended");
    tokio::time::timeout(
        STEP_BOUND,
        wait_for_flush(
            out.enqueue_frame(StdoutFrame::new(Vec::new(), FrameGate::None))
                .unwrap(),
        ),
    )
    .await
    .expect("the writer processes its entire queue")
    .expect("stdout drains");
}

fn queue_prior_large_reply(
    in_flight: &mut InFlight,
    out: &SdkOut,
    redactor: &Redactor,
    payload: &Value,
) {
    // This earlier frame keeps the outstanding reply at zero bytes until grace expires.
    let frame = StdoutFrame::json(
        &json!({"type": "reply", "id": 2, "ok": true, "value": payload}),
        FrameGate::None,
    )
    .expect("prior reply");
    let _prior = out
        .enqueue_frame(frame)
        .expect("queue the frame in front of the cancelled reply");
    in_flight
        .queue_reply(
            out,
            redactor,
            ExternalReply {
                id: fixture_id(1),
                ok: false,
                value: json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
            },
        )
        .expect("queue the live reply before settlement");
}

fn start_slow_stdout_child(marker: &str) -> std::process::Child {
    let test = std::thread::current();
    Command::new(std::env::current_exe().expect("current test binary"))
        .args(["--exact", test.name().expect("test name"), "--nocapture"])
        .env(marker, "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start settlement subprocess")
}

fn read_settlement_time(
    stderr: BufReader<std::process::ChildStderr>,
    settled_tx: &std::sync::mpsc::Sender<Duration>,
) {
    for line in stderr.lines() {
        if let Some(elapsed) = line
            .expect("read subprocess stderr")
            .strip_prefix("settled ")
        {
            settled_tx
                .send(Duration::from_micros(
                    elapsed.parse().expect("elapsed microseconds"),
                ))
                .expect("test awaits the settlement marker");
        }
    }
}

fn read_backpressured_reply(
    mut stdout: BufReader<std::process::ChildStdout>,
    preexisting: bool,
    started_tx: &std::sync::mpsc::Sender<()>,
    drain_rx: &std::sync::mpsc::Receiver<()>,
    drained_tx: &std::sync::mpsc::Sender<()>,
) {
    let mut prefix = Vec::new();
    stdout
        .read_until(b'{', &mut prefix)
        .expect("find reply start");
    assert_eq!(prefix.last(), Some(&b'{'), "the subprocess wrote no reply");
    started_tx
        .send(())
        .expect("test is waiting for the first bytes");
    drain_rx
        .recv_timeout(STEP_BOUND)
        .expect("host eventually starts reading");

    let mut line = String::from("{");
    stdout
        .read_line(&mut line)
        .expect("read the large queued reply");
    assert!(line.ends_with('\n'), "the queued reply is unterminated");
    let reply: Value = serde_json::from_str(&line).expect("the queued frame is intact");
    assert_eq!(reply["type"], "reply");
    assert_eq!(reply["id"], 2);
    assert_eq!(reply["ok"], true);
    let payload = reply["value"]["stdout"].as_str().expect("stdout");
    assert!(
        payload.len() == SLOW_HOST_REPLY_BYTES && payload.bytes().all(|byte| byte == b'x'),
        "the queued reply changed its payload"
    );
    let mut preexisting_count = 0usize;
    line.clear();
    while stdout
        .read_line(&mut line)
        .expect("read through subprocess EOF")
        > 0
    {
        let tail = line
            .strip_suffix('\n')
            .expect("subprocess output must end with a newline")
            .trim_end_matches('\r');
        assert_backpressured_tail_line(tail, preexisting, &mut preexisting_count);
        line.clear();
    }
    assert_eq!(
        preexisting_count,
        usize::from(preexisting),
        "already-admitted reply id 1 must be delivered exactly once when preexisting"
    );
    drained_tx.send(()).expect("test awaits full output");
}

fn assert_backpressured_tail_line(tail: &str, preexisting: bool, preexisting_count: &mut usize) {
    if preexisting && tail.starts_with('{') {
        let admitted: Value = serde_json::from_str(tail).expect("already-admitted reply JSON");
        assert_eq!(admitted["type"], "reply");
        assert_eq!(admitted["id"], 1);
        assert_eq!(admitted["ok"], false);
        assert_eq!(admitted["value"]["kind"], "cancelled");
        *preexisting_count += 1;
        return;
    }
    assert!(
        matches!(
            tail,
            "" | "ok"
                | "test commands::run::sdk::tests::slow_stdout::settle_counts_backpressured_queued_replies_in_the_cancel_grace ... ok"
                | "test commands::run::sdk::tests::slow_stdout::settle_bounds_wait_on_admitted_reply_without_dropping_it ... ok"
        ) || slow_stdout_test_summary(tail),
        "unexpected output after the queued reply: {tail}"
    );
}

fn slow_stdout_test_summary(line: &str) -> bool {
    line.strip_prefix("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; ")
        .and_then(|summary| summary.split_once(" filtered out; finished in "))
        .is_some_and(|(count, duration)| {
            count.parse::<usize>().is_ok()
                && duration
                    .strip_suffix('s')
                    .and_then(|duration| duration.parse::<f64>().ok())
                    .is_some_and(|seconds| seconds.is_finite() && seconds >= 0.0)
        })
}

#[test]
fn settle_counts_backpressured_queued_replies_in_the_cancel_grace() {
    assert_settlement_with_stdout_paused(false);
}

#[test]
fn settle_bounds_wait_on_admitted_reply_without_dropping_it() {
    assert_settlement_with_stdout_paused(true);
}

fn assert_settlement_with_stdout_paused(preexisting: bool) {
    const CHILD: &str = "ORNO_TEST_SDK_SLOW_STDOUT_CHILD";
    if std::env::var_os(CHILD).is_some() {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("settlement runtime")
            .block_on(settle_with_a_large_queued_reply(preexisting));
        return;
    }

    let mut child = start_slow_stdout_child(CHILD);
    let stdout = BufReader::new(child.stdout.take().expect("subprocess stdout"));
    let stderr = BufReader::new(child.stderr.take().expect("subprocess stderr"));
    let mut guard = SdkTestChildGuard::new(child);
    let (started_tx, started) = std::sync::mpsc::channel();
    let (drain, drain_rx) = std::sync::mpsc::channel();
    let (drained_tx, drained) = std::sync::mpsc::channel();
    let (settled_tx, settled) = std::sync::mpsc::channel();
    let (diag_done_tx, diag_done) = std::sync::mpsc::channel();
    let diagnostics = std::thread::spawn(move || {
        read_settlement_time(stderr, &settled_tx);
        let _ = diag_done_tx.send(());
    });
    let reader = std::thread::spawn(move || {
        read_backpressured_reply(stdout, preexisting, &started_tx, &drain_rx, &drained_tx);
    });

    started
        .recv_timeout(STEP_BOUND)
        .expect("the queued reply never began");
    let limit = CANCEL_SETTLE_GRACE + Duration::from_millis(750);
    // The host lets the frame finish only after the cancellation grace ended.
    let elapsed = settled.recv_timeout(limit).unwrap_or_else(|error| {
        panic!("settlement did not end within {limit:?} while backpressured: {error}")
    });
    assert!(
        (CANCEL_SETTLE_GRACE..=limit).contains(&elapsed),
        "settlement took {elapsed:?}, expected {CANCEL_SETTLE_GRACE:?} to {limit:?}"
    );
    drain
        .send(())
        .expect("host resumes reading the backpressured frame");
    drained
        .recv_timeout(STEP_BOUND)
        .expect("the subprocess did not finish writing after the host resumed");
    diag_done
        .recv_timeout(STEP_BOUND)
        .expect("stderr reader did not finish within bound");
    assert!(guard.wait_bounded(STEP_BOUND).success());
    reader.join().expect("slow-reading host thread");
    diagnostics.join().expect("stderr reader thread");
}
