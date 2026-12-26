//! Recording, replay and shutdown while stdout is blocked.

use super::*;

enum ReadCmd {
    Line,
    #[cfg(unix)]
    Exact(usize),
}

enum ReadReply {
    Line(io::Result<Option<String>>),
    #[cfg(unix)]
    Bytes(io::Result<Vec<u8>>),
}

struct BoundedStdout {
    cmd_tx: mpsc::Sender<ReadCmd>,
    reply_rx: Receiver<ReadReply>,
}

impl BoundedStdout {
    fn new(stdout: ChildStdout) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (reply_tx, reply_rx) = mpsc::channel();
        thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            while let Ok(cmd) = cmd_rx.recv() {
                let reply = match cmd {
                    ReadCmd::Line => {
                        let mut line = String::new();
                        match reader.read_line(&mut line) {
                            Ok(0) => ReadReply::Line(Ok(None)),
                            Ok(_) => ReadReply::Line(Ok(Some(line))),
                            Err(err) => ReadReply::Line(Err(err)),
                        }
                    },
                    #[cfg(unix)]
                    ReadCmd::Exact(len) => {
                        let mut buf = vec![0u8; len];
                        ReadReply::Bytes(reader.read_exact(&mut buf).map(|()| buf))
                    },
                };
                if reply_tx.send(reply).is_err() {
                    break;
                }
            }
        });
        Self { cmd_tx, reply_rx }
    }

    fn next_line_until(&self, deadline: Instant) -> Option<Value> {
        self.cmd_tx
            .send(ReadCmd::Line)
            .expect("stdout reader alive");
        let wait = deadline.saturating_duration_since(Instant::now());
        match self.reply_rx.recv_timeout(wait) {
            Ok(ReadReply::Line(Ok(Some(line)))) => {
                Some(serde_json::from_str(&line).expect("valid SDK JSON frame"))
            },
            Ok(ReadReply::Line(Ok(None))) => None,
            Ok(ReadReply::Line(Err(err))) => panic!("reading SDK stdout failed: {err}"),
            #[cfg(unix)]
            Ok(ReadReply::Bytes(_)) => panic!("unexpected byte reply for line read"),
            Err(RecvTimeoutError::Disconnected) => None,
            Err(RecvTimeoutError::Timeout) => panic!("timed out waiting for SDK stdout line"),
        }
    }

    fn next_line(&self, bound: Duration) -> Option<Value> {
        self.next_line_until(Instant::now() + bound)
    }

    fn drain_until(&self, deadline: Instant) -> Vec<Value> {
        let mut out = Vec::new();
        while let Some(frame) = self.next_line_until(deadline) {
            out.push(frame);
        }
        out
    }

    #[cfg(unix)]
    fn read_prefix(&self, len: usize, bound: Duration) -> Vec<u8> {
        self.cmd_tx
            .send(ReadCmd::Exact(len))
            .expect("stdout reader alive");
        match self.reply_rx.recv_timeout(bound) {
            Ok(ReadReply::Bytes(Ok(bytes))) => bytes,
            Ok(ReadReply::Bytes(Err(err))) => panic!("reading SDK stdout prefix failed: {err}"),
            Ok(ReadReply::Line(_)) => panic!("unexpected line reply for prefix read"),
            Err(RecvTimeoutError::Disconnected) => panic!("stdout reader closed before prefix"),
            Err(RecvTimeoutError::Timeout) => {
                panic!("timed out waiting for {len}-byte stdout prefix within {bound:?}")
            },
        }
    }
}

fn watch_stderr_checkpoint(
    stderr: ChildStderr,
    needle: &'static str,
) -> (Receiver<()>, Receiver<String>) {
    let (hit_tx, hit_rx) = mpsc::channel();
    let (all_tx, all_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut all = String::new();
        let mut notified = false;
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if !notified && line.contains(needle) {
                let _ = hit_tx.send(());
                notified = true;
            }
            all.push_str(&line);
            all.push('\n');
        }
        drop(all_tx.send(all));
    });
    (hit_rx, all_rx)
}

fn spawn_raw_bp_worker(
    args: &[&str],
    plan: &Value,
) -> (
    ChildGuard,
    ChildStdin,
    BoundedStdout,
    Receiver<()>,
    Receiver<String>,
) {
    let mut cmd = sdk_cmd(args);
    cmd.env("RUST_LOG", "orno::commands::run::sdk_out=debug");
    let mut child = cmd.spawn().expect("spawn backpressure worker");
    let mut stdin = child.stdin.take().unwrap();
    let stdout = BoundedStdout::new(child.stdout.take().unwrap());
    let (hit, stderr_rx) = watch_stderr_checkpoint(
        child.stderr.take().unwrap(),
        "SDK event publication is waiting for stdout",
    );
    let guard = ChildGuard::new(child);
    assert_eq!(
        stdout.next_line(FRAME_WAIT).expect("ready frame")["type"],
        "ready"
    );
    let mut start = start_msg(plan, json!({}), json!({}));
    start["max_parallel"] = json!(16);
    writeln!(stdin, "{start}").unwrap();
    stdin.flush().unwrap();
    assert_eq!(
        stdout.next_line(FRAME_WAIT).expect("started frame")["type"],
        "started"
    );
    (guard, stdin, stdout, hit, stderr_rx)
}

const BP_CALLS: u64 = 320;
const BP_CALLS_LEN: usize = 320;

fn record_bp_cmd_tape(tape: &Path, plan: &Value) {
    let mut start = start_msg(plan, json!({}), json!({}));
    start["max_parallel"] = json!(16);
    let cmd = sdk_cmd(&["--host", "python", "--record", tape.to_str().unwrap()]);
    let (mut worker, _) = SdkWorker::open_session(cmd, &start);
    let calls: Vec<Value> = (1..=BP_CALLS).map(|id| cmd_call(id, "spy", "4k")).collect();
    let (done_tx, done_rx) = mpsc::channel();
    let feeder_done = spawn_stdin_feeder(worker.take_stdin(), calls, done_rx);
    let mut seen_ids = BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    while seen_ids.len() < BP_CALLS_LEN {
        let frame = worker
            .frames
            .next_until(deadline)
            .expect("frame before recorded replies");
        if frame["type"] == "reply" {
            let id = frame["id"].as_u64().expect("numeric reply id");
            assert!((1..=BP_CALLS).contains(&id), "unexpected id {id}");
            assert!(seen_ids.insert(id), "duplicate recorded reply id {id}");
            assert_eq!(frame["ok"], true, "{frame}");
            assert_eq!(frame["value"]["stdout"].as_str().unwrap().len(), 4096);
        }
    }
    drop(done_tx.send(Some(json!({"type": "finish", "output": "done"}))));
    drop(worker.frames.drain_until(deadline));
    feeder_done
        .recv_timeout(CLEANUP_WAIT)
        .expect("bounded feeder join");
    let (status, stderr) = worker.wait_exit(CLEANUP_WAIT);
    assert!(status.success(), "stderr={stderr}");
    assert_eq!(seen_ids, (1..=BP_CALLS).collect::<BTreeSet<u64>>());
}

fn assert_bp_replay_frames_complete(frames: &[Value]) {
    let all_replies: Vec<u64> = frames
        .iter()
        .filter(|f| f["type"] == "reply")
        .map(|f| {
            assert_eq!(f["ok"], true, "{f}");
            assert_eq!(f["value"]["stdout"].as_str().unwrap().len(), 4096);
            f["id"].as_u64().expect("numeric reply id")
        })
        .collect();
    assert_eq!(
        all_replies.len(),
        BP_CALLS_LEN,
        "expected {BP_CALLS} total reply frames across full stream, got {}",
        all_replies.len()
    );
    assert_eq!(
        all_replies.into_iter().collect::<BTreeSet<u64>>(),
        (1..=BP_CALLS).collect::<BTreeSet<u64>>()
    );
    let run_fin_pos = frames
        .iter()
        .position(|f| f["type"] == "event" && f["event"]["event"]["type"] == "run_finished")
        .expect("run_finished event");
    let finished_pos = frames
        .iter()
        .position(|f| f["type"] == "finished")
        .expect("finished frame");
    let last_reply = frames
        .iter()
        .rposition(|f| f["type"] == "reply")
        .expect("reply frames");
    assert!(last_reply < run_fin_pos && last_reply < finished_pos);
    assert!(event_payloads(frames).len() >= BP_CALLS_LEN * 2 + 2);
}

fn check_bp_replay_saturation_resumes(tape: &Path, plan: &Value) {
    let args = ["--host", "python", "--replay", tape.to_str().unwrap()];
    let (mut guard, stdin, stdout, hit, stderr_rx) = spawn_raw_bp_worker(&args, plan);
    let calls: Vec<Value> = (1..=BP_CALLS).map(|id| cmd_call(id, "spy", "4k")).collect();
    let (done_tx, done_rx) = mpsc::channel();
    let feeder_done = spawn_stdin_feeder(stdin, calls, done_rx);
    hit.recv_timeout(FRAME_WAIT)
        .expect("expected 256-permit backpressure checkpoint on replay stderr");

    let mut frames = Vec::new();
    let mut seen_ids = BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while seen_ids.len() < BP_CALLS_LEN {
        let frame = stdout
            .next_line_until(deadline)
            .expect("frame before replayed replies");
        if frame["type"] == "reply" {
            let id = frame["id"].as_u64().expect("numeric reply id");
            assert!((1..=BP_CALLS).contains(&id), "unexpected id {id}");
            assert!(seen_ids.insert(id), "duplicate replayed reply id {id}");
        }
        frames.push(frame);
    }
    drop(done_tx.send(Some(json!({"type": "finish", "output": "done"}))));
    frames.extend(stdout.drain_until(deadline));
    feeder_done
        .recv_timeout(CLEANUP_WAIT)
        .expect("bounded feeder join");
    let status = guard.wait_bounded(CLEANUP_WAIT);
    let stderr = stderr_rx
        .recv_timeout(CLEANUP_WAIT)
        .expect("bounded stderr read");
    assert!(status.success(), "stderr={stderr}");
    assert_bp_replay_frames_complete(&frames);
}

#[cfg(unix)]
fn check_blocked_pipe_sigterm_on_replay(tape: &Path, plan: &Value) {
    let args = ["--host", "python", "--replay", tape.to_str().unwrap()];
    let (mut guard, stdin, _stdout, hit, _stderr_rx) = spawn_raw_bp_worker(&args, plan);
    let calls: Vec<Value> = (1..=BP_CALLS).map(|id| cmd_call(id, "spy", "4k")).collect();
    let (_hold_tx, hold_rx) = mpsc::channel();
    let _feeder = spawn_stdin_feeder(stdin, calls, hold_rx);
    hit.recv_timeout(FRAME_WAIT)
        .expect("expected backpressure checkpoint on replay stderr");

    let began = Instant::now();
    send_sigterm(guard.id());
    let status = guard.wait_bounded(Duration::from_secs(8));
    assert_eq!(status.code(), Some(143), "elapsed={:?}", began.elapsed());
}

#[cfg(unix)]
fn record_4m_reply_tape(tape: &Path, start: &Value) {
    let (mut rec, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--record", tape.to_str().unwrap()]),
        start,
    );
    let mut collected = Vec::new();
    rec.send(&cmd_call(1, "spy", "4m"));
    assert_eq!(
        read_until_type(&rec, "reply", &mut collected)["value"]["stdout"]
            .as_str()
            .unwrap()
            .len(),
        4 * 1024 * 1024
    );
    rec.send(&cmd_call(2, "spy", "ok"));
    read_until_type(&rec, "reply", &mut collected);
    rec.send(&json!({"type": "finish", "output": "ok"}));
    drop(rec.drain_all());
    assert!(rec.wait_exit(CLEANUP_WAIT).0.success());
}

#[cfg(unix)]
fn check_blocked_4m_reply_sigterm(dir: &Path, script: &Path, log: &Path) {
    let tape = dir.join("big_4m.ndjson");
    let plan = spy_plan(script, log, 2, 60);
    let mut start = start_msg(&plan, json!({}), json!({}));
    start["max_node_output_bytes"] = json!(8 * 1024 * 1024);
    record_4m_reply_tape(&tape, &start);

    let mut child = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()])
        .spawn()
        .expect("spawn 4m replay worker");
    let mut stdin = child.stdin.take().unwrap();
    let stdout = BoundedStdout::new(child.stdout.take().unwrap());
    let _stderr_rx = spawn_pipe_reader(child.stderr.take().unwrap());
    let mut guard = ChildGuard::new(child);
    assert_eq!(stdout.next_line(FRAME_WAIT).unwrap()["type"], "ready");
    writeln!(stdin, "{start}").unwrap();
    stdin.flush().unwrap();
    assert_eq!(stdout.next_line(FRAME_WAIT).unwrap()["type"], "started");
    writeln!(stdin, "{}", cmd_call(1, "spy", "4m")).unwrap();
    stdin.flush().unwrap();

    let deadline = Instant::now() + FRAME_WAIT;
    loop {
        let frame = stdout
            .next_line_until(deadline)
            .expect("frame before spy#1 node_finished");
        if frame["type"] == "event"
            && frame["event"]["event"]["type"] == "node_finished"
            && frame["event"]["event"]["node_id"] == "spy#1"
        {
            break;
        }
    }
    let prefix_bytes = stdout.read_prefix(64, FRAME_WAIT);
    let prefix = std::str::from_utf8(&prefix_bytes).expect("UTF-8 reply prefix");
    assert!(
        prefix.starts_with('{')
            && prefix.contains(r#""type":"reply""#)
            && prefix.contains(r#""id":1"#),
        "unexpected 4 MiB reply prefix: {prefix:?}"
    );
    let began = Instant::now();
    send_sigterm(guard.id());
    let status = guard.wait_bounded(Duration::from_secs(8));
    assert_eq!(status.code(), Some(143), "elapsed={:?}", began.elapsed());
}

#[test]
fn backpressure_permit_saturation_resumes_cleanly_and_sigterm_bounds_blocked_pipe() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("bp320.ndjson");
    let plan = spy_plan(&script, &log, BP_CALLS, 60);

    record_bp_cmd_tape(&tape, &plan);
    check_bp_replay_saturation_resumes(&tape, &plan);
    #[cfg(unix)]
    {
        check_blocked_pipe_sigterm_on_replay(&tape, &plan);
        check_blocked_4m_reply_sigterm(dir.path(), &script, &log);
    }
}
