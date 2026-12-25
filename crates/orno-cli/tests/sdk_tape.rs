#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Spawned-worker NDJSON protocol integration suite for SDK tape recording,
//! strict offline replay, resume, pre-start refusals, backpressure, and
//! bounded signal teardown.

use std::collections::BTreeSet;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;

const FRAME_WAIT: Duration = Duration::from_secs(15);
const CLEANUP_WAIT: Duration = Duration::from_secs(10);

const SPY_SCRIPT: &str = r#"
import sys, time
log_path = sys.argv[1]
arg = sys.argv[2] if len(sys.argv) > 2 else ""
with open(log_path, "a", encoding="utf-8") as fh:
    fh.write(arg + "\n")
if arg == "sleep":
    time.sleep(15)
elif arg == "4k":
    sys.stdout.write("x" * 4096)
elif arg == "4m":
    sys.stdout.write("y" * (4 * 1024 * 1024))
elif arg.startswith("mask:"):
    sys.stdout.write(arg[5:] + " token=***\n")
else:
    sys.stdout.write(arg + "\n")
sys.stdout.flush()
"#;

struct ChildGuard {
    child: Child,
    exited: bool,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self {
            child,
            exited: false,
        }
    }

    #[cfg(unix)]
    fn id(&self) -> u32 {
        self.child.id()
    }

    fn wait_bounded(&mut self, bound: Duration) -> ExitStatus {
        let deadline = Instant::now() + bound;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll worker exit") {
                self.exited = true;
                return status;
            }
            if Instant::now() >= deadline {
                drop(self.child.kill());
                reap_bounded(&mut self.child, Duration::from_secs(2));
                self.exited = true;
                panic!("worker did not exit within {bound:?}");
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}

fn reap_bounded(child: &mut Child, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if !self.exited {
            drop(self.child.kill());
            reap_bounded(&mut self.child, Duration::from_secs(2));
        }
    }
}

fn spawn_pipe_reader(mut pipe: impl Read + Send + 'static) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut text = String::new();
        drop(pipe.read_to_string(&mut text));
        drop(tx.send(text));
    });
    rx
}

fn run_command_bounded(mut cmd: Command, bound: Duration) -> (ExitStatus, String, String) {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn command");
    let stdout_rx = spawn_pipe_reader(child.stdout.take().expect("command stdout"));
    let stderr_rx = spawn_pipe_reader(child.stderr.take().expect("command stderr"));
    let mut guard = ChildGuard::new(child);
    let status = guard.wait_bounded(bound);
    let stdout = stdout_rx
        .recv_timeout(CLEANUP_WAIT)
        .expect("bounded stdout read");
    let stderr = stderr_rx
        .recv_timeout(CLEANUP_WAIT)
        .expect("bounded stderr read");
    (status, stdout, stderr)
}

#[cfg(feature = "test-transport")]
fn accept_bounded(listener: &std::net::TcpListener, bound: Duration) -> std::net::TcpStream {
    listener
        .set_nonblocking(true)
        .expect("set gate listener nonblocking");
    let deadline = Instant::now() + bound;
    loop {
        match listener.accept() {
            Ok((stream, _)) => return stream,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for reply gate accept within {bound:?}"
                );
                thread::sleep(Duration::from_millis(10));
            },
            Err(err) => panic!("reply gate accept failed: {err}"),
        }
    }
}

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

struct FrameReader {
    rx: Receiver<io::Result<String>>,
    _handle: JoinHandle<()>,
}

impl FrameReader {
    fn from_stdout(stdout: ChildStdout) -> Self {
        let mut reader = BufReader::new(stdout);
        let (tx, rx) = mpsc::channel();
        let handle = thread::spawn(move || {
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) if tx.send(Ok(line)).is_err() => break,
                    Ok(_) => {},
                    Err(err) => {
                        drop(tx.send(Err(err)));
                        break;
                    },
                }
            }
        });
        Self {
            rx,
            _handle: handle,
        }
    }

    fn next_until(&self, deadline: Instant) -> Option<Value> {
        let wait = deadline.saturating_duration_since(Instant::now());
        match self.rx.recv_timeout(wait) {
            Ok(Ok(line)) => Some(serde_json::from_str(&line).expect("valid SDK JSON frame")),
            Ok(Err(err)) => panic!("reading SDK stdout failed: {err}"),
            Err(RecvTimeoutError::Disconnected) => None,
            Err(RecvTimeoutError::Timeout) => panic!("timed out waiting for SDK stdout frame"),
        }
    }

    fn drain_until(&self, deadline: Instant) -> Vec<Value> {
        let mut out = Vec::new();
        while let Some(frame) = self.next_until(deadline) {
            out.push(frame);
        }
        out
    }
}

struct SdkWorker {
    child: ChildGuard,
    stdin: Option<ChildStdin>,
    frames: FrameReader,
    stderr: Option<Receiver<String>>,
}

impl SdkWorker {
    fn spawn(mut cmd: Command) -> Self {
        let mut child = cmd.spawn().expect("spawn orno sdk-run");
        let stdin = child.stdin.take().expect("worker stdin");
        let stdout = child.stdout.take().expect("worker stdout");
        let stderr = child.stderr.take().expect("worker stderr");
        Self {
            child: ChildGuard::new(child),
            stdin: Some(stdin),
            frames: FrameReader::from_stdout(stdout),
            stderr: Some(spawn_pipe_reader(stderr)),
        }
    }

    fn open_session(cmd: Command, start: &Value) -> (Self, Value) {
        let mut worker = Self::spawn(cmd);
        let ready = worker.next_frame().expect("ready frame");
        assert_eq!(ready["type"], "ready", "{ready}");
        worker.send(start);
        loop {
            let frame = worker.next_frame().expect("started frame");
            if frame["type"] == "event" {
                continue;
            }
            assert_eq!(frame["type"], "started", "{frame}");
            break;
        }
        (worker, ready)
    }

    fn send(&mut self, frame: &Value) {
        let stdin = self.stdin.as_mut().expect("worker stdin open");
        writeln!(stdin, "{frame}").expect("write SDK frame");
        stdin.flush().expect("flush SDK frame");
    }

    fn take_stdin(&mut self) -> ChildStdin {
        self.stdin.take().expect("worker stdin open")
    }

    fn close_stdin(&mut self) {
        self.stdin.take();
    }

    fn next_frame(&self) -> Option<Value> {
        self.frames.next_until(Instant::now() + FRAME_WAIT)
    }

    fn drain_all(&self) -> Vec<Value> {
        self.frames.drain_until(Instant::now() + FRAME_WAIT)
    }

    fn wait_exit(&mut self, bound: Duration) -> (ExitStatus, String) {
        let status = self.child.wait_bounded(bound);
        let stderr = self
            .stderr
            .take()
            .map(|rx| rx.recv_timeout(CLEANUP_WAIT).expect("bounded stderr read"))
            .unwrap_or_default();
        (status, stderr)
    }
}

impl Drop for SdkWorker {
    fn drop(&mut self) {
        self.stdin.take();
    }
}

fn sdk_cmd(args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orno"));
    cmd.arg("sdk-run")
        .args(args)
        .env_remove("OPENAI_API_KEY")
        .env_remove("ANTHROPIC_API_KEY")
        .env_remove("OPENROUTER_API_KEY")
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .env_remove("ORNO_TEST_SCRIPTED_TAPE")
        .env_remove("ORNO_TEST_SDK_REPLY_GATE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

fn write_spy_cmd(dir: &Path) -> (PathBuf, PathBuf) {
    let script = dir.join("spy.py");
    let log = dir.join("spy.log");
    std::fs::write(&script, SPY_SCRIPT).expect("write spy script");
    (script, log)
}

fn read_spy_log(log: &Path) -> Vec<String> {
    match std::fs::read_to_string(log) {
        Ok(text) => text.lines().map(ToOwned::to_owned).collect(),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(err) => panic!("read spy log: {err}"),
    }
}

fn clear_spy_log(log: &Path) {
    drop(std::fs::remove_file(log));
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

fn spawn_stdin_feeder(
    mut stdin: ChildStdin,
    frames: Vec<Value>,
    hold: Receiver<Option<Value>>,
) -> Receiver<()> {
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        for frame in frames {
            if writeln!(stdin, "{frame}").is_err() || stdin.flush().is_err() {
                let _ = done_tx.send(());
                return;
            }
        }
        if let Ok(Some(final_frame)) = hold.recv() {
            drop(writeln!(stdin, "{final_frame}"));
            drop(stdin.flush());
        }
        let _ = done_tx.send(());
    });
    done_rx
}

fn read_tape_lines(path: &Path) -> Vec<Value> {
    let text = std::fs::read_to_string(path).expect("read tape");
    text.lines()
        .map(|line| serde_json::from_str(line).expect("valid tape line JSON"))
        .collect()
}

fn write_tape_lines(path: &Path, lines: &[Value]) {
    let mut text = String::new();
    for line in lines {
        text.push_str(&line.to_string());
        text.push('\n');
    }
    std::fs::write(path, text).expect("write tape lines");
}

fn v2_header(host: &str, workflow: Option<&str>, env: Value) -> Value {
    let mut header = json!({
        "type": "header",
        "format_version": 2,
        "host": host,
        "run_id": "run_fixture_v2",
        "clock_ms": 1_700_000_000_000.0,
    });
    header["env"] = env;
    if let Some(wf) = workflow {
        header["workflow"] = json!(wf);
    }
    header
}

fn write_v1_tape(path: &Path) {
    let line = json!({
        "type": "header",
        "format_version": 1,
        "host": "python",
        "run_id": "run_v1",
        "clock_ms": 1_700_000_000_000.0,
        "env": {},
    });
    write_tape_lines(path, &[line]);
}

fn sample_call_line(node_id: &str, order: &[u64]) -> Value {
    json!({
        "type": "call",
        "node_id": node_id,
        "request_hash": "hash_fixture",
        "failure": null,
        "result": {"resolved": {"ok": true, "stdout": "ok\n", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false}},
        "usage": {"total_tokens": 0, "input_tokens": 0, "output_tokens": 0},
        "events": [],
        "order": order,
    })
}

fn write_gapped_tape(path: &Path) {
    write_tape_lines(
        path,
        &[
            v2_header("python", None, json!({})),
            sample_call_line("spy#1", &[1, 2]),
        ],
    );
}

fn cmd_call(id: u64, name: &str, arg: &str) -> Value {
    json!({"type": "call", "id": id, "kind": "cmd", "name": name, "payload": {"args": [arg]}})
}

fn start_msg(plan: &Value, env: Value, secrets: Value) -> Value {
    let mut msg = json!({"type": "start", "plan": plan});
    msg["env"] = env;
    msg["secrets"] = secrets;
    msg
}

fn spy_plan(script: &Path, log: &Path, max_cmd: u64, timeout_secs: u64) -> Value {
    json!({
        "budget": {"max_agent_calls": 1, "max_cmd_calls": max_cmd, "timeout_secs": timeout_secs},
        "commands": {"spy": {"argv": ["python3", script, log]}},
    })
}

fn read_until_type(worker: &SdkWorker, kind: &str, out: &mut Vec<Value>) -> Value {
    let deadline = Instant::now() + FRAME_WAIT;
    loop {
        let frame = worker
            .frames
            .next_until(deadline)
            .unwrap_or_else(|| panic!("EOF before {kind}: {out:?}"));
        let matched = frame["type"] == kind;
        out.push(frame.clone());
        if matched {
            return frame;
        }
    }
}

#[cfg(feature = "test-transport")]
fn read_until_node_started(worker: &SdkWorker, node_id: &str, out: &mut Vec<Value>) {
    let deadline = Instant::now() + FRAME_WAIT;
    loop {
        let frame = worker
            .frames
            .next_until(deadline)
            .unwrap_or_else(|| panic!("EOF before node_started {node_id}: {out:?}"));
        let hit = frame["type"] == "event"
            && frame["event"]["event"]["type"] == "node_started"
            && frame["event"]["event"]["node_id"] == node_id;
        out.push(frame);
        if hit {
            return;
        }
    }
}

fn run_stage1_refusal(args: &[&str], expected_kind: &str) -> (Value, String) {
    let mut worker = SdkWorker::spawn(sdk_cmd(args));
    worker.close_stdin();
    let frames = worker.drain_all();
    let (status, stderr) = worker.wait_exit(CLEANUP_WAIT);
    assert_eq!(status.code(), Some(1), "stderr={stderr} frames={frames:?}");
    assert_eq!(frames.len(), 1, "expected single refused frame: {frames:?}");
    assert_eq!(frames[0]["type"], "refused", "{frames:?}");
    assert_eq!(frames[0]["kind"], expected_kind, "{frames:?}");
    assert!(!frames[0]["message"].as_str().unwrap().is_empty());
    (frames[0].clone(), stderr)
}

fn run_stage2_refusal(args: &[&str], start: &Value, expected_kind: &str) -> (Value, String) {
    let mut worker = SdkWorker::spawn(sdk_cmd(args));
    let ready = worker.next_frame().expect("ready frame");
    assert_eq!(ready["type"], "ready", "{ready}");
    worker.send(start);
    let rest = worker.drain_all();
    let (status, stderr) = worker.wait_exit(CLEANUP_WAIT);
    assert_eq!(status.code(), Some(1), "stderr={stderr} rest={rest:?}");
    assert!(rest.iter().all(|f| f["type"] != "started"), "{rest:?}");
    assert_eq!(rest.len(), 1, "expected single refused frame: {rest:?}");
    assert_eq!(rest[0]["type"], "refused", "{rest:?}");
    assert_eq!(rest[0]["kind"], expected_kind, "{rest:?}");
    assert!(!rest[0]["message"].as_str().unwrap().is_empty());
    (rest[0].clone(), stderr)
}

#[cfg(unix)]
fn send_sigterm(pid: u32) {
    let mut cmd = Command::new("kill");
    cmd.args(["-TERM", &pid.to_string()]);
    let (status, _, stderr) = run_command_bounded(cmd, CLEANUP_WAIT);
    assert!(status.success(), "kill -TERM {pid} failed: {stderr}");
}

#[cfg(unix)]
fn write_mcp_fixture(path: &Path) {
    std::fs::write(
        path,
        r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg["method"] == "initialize":
        result = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                  "serverInfo": {"name": "first", "version": "1"}}
    elif msg["method"] == "tools/list":
        result = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#,
    )
    .expect("write MCP fixture");
}

fn event_payloads(frames: &[Value]) -> Vec<&Value> {
    frames
        .iter()
        .filter(|f| f["type"] == "event")
        .map(|f| &f["event"]["event"])
        .collect()
}

fn find_run_finished(frames: &[Value]) -> &Value {
    event_payloads(frames)
        .into_iter()
        .find(|e| e["type"] == "run_finished")
        .expect("run_finished event")
}

fn assert_run_parity(recorded: &[Value], replayed: &[Value], expected_env: &Value) {
    let recorded_types: Vec<_> = recorded.iter().map(|f| &f["type"]).collect();
    let replayed_types: Vec<_> = replayed.iter().map(|f| &f["type"]).collect();
    assert_eq!(recorded_types, replayed_types, "frame sequence mismatch");

    let (recorded_ready, replayed_ready) = (&recorded[0], &replayed[0]);
    assert_eq!(recorded_ready["run_id"], replayed_ready["run_id"]);
    assert_eq!(recorded_ready["protocol"], replayed_ready["protocol"]);
    assert_eq!(
        recorded_ready["capabilities"],
        replayed_ready["capabilities"]
    );
    assert!(recorded_ready.get("env").is_none());
    assert_eq!(&replayed_ready["env"], expected_env);

    assert_eq!(event_payloads(recorded), event_payloads(replayed));
    let recorded_replies: Vec<_> = recorded.iter().filter(|f| f["type"] == "reply").collect();
    let replayed_replies: Vec<_> = replayed.iter().filter(|f| f["type"] == "reply").collect();
    assert_eq!(recorded_replies, replayed_replies);
    assert_eq!(recorded.last(), replayed.last());
}

fn check_stage1_flag_refusals(dir: &Path, existing: &Path) {
    let a = dir.join("a.ndjson");
    let b = dir.join("b.ndjson");
    let (a_s, b_s) = (a.to_str().unwrap(), b.to_str().unwrap());
    let ex_s = existing.to_str().unwrap();

    run_stage1_refusal(
        &["--host", "python", "--replay", a_s, "--resume", b_s],
        "invalid_options",
    );
    run_stage1_refusal(
        &["--host", "python", "--replay", a_s, "--record", b_s],
        "invalid_options",
    );
    run_stage1_refusal(&["--record", b_s], "invalid_options");
    run_stage1_refusal(&["--host", "ruby", "--record", b_s], "invalid_options");
    run_stage1_refusal(
        &["--host", "python", "--resume", ex_s, "--record", ex_s],
        "invalid_options",
    );
    #[cfg(unix)]
    {
        let link = dir.join("link.ndjson");
        std::os::unix::fs::symlink(existing, &link).expect("symlink");
        let link_s = link.to_str().unwrap();
        run_stage1_refusal(
            &["--host", "python", "--resume", ex_s, "--record", link_s],
            "invalid_options",
        );
    }
    run_stage1_refusal(&["--host", "python", "--replay", a_s], "tape_io");
    run_stage1_refusal(&["--host", "python", "--record", ex_s], "tape_io");
    assert_eq!(std::fs::read_to_string(existing).unwrap(), "keep");
}

fn check_stage1_io_and_solo_record(dir: &Path) {
    let existing = dir.join("existing.ndjson");
    std::fs::write(&existing, "keep").expect("write existing");
    check_stage1_flag_refusals(dir, &existing);

    let plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let missing_parent = dir.join("no_such_dir").join("out.ndjson");
    run_stage2_refusal(
        &[
            "--host",
            "python",
            "--record",
            missing_parent.to_str().unwrap(),
        ],
        &start_msg(&plan, json!({}), json!({})),
        "tape_io",
    );

    let solo = dir.join("solo.ndjson");
    let cmd = sdk_cmd(&["--host", "python", "--record", solo.to_str().unwrap()]);
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&plan, json!({}), json!({})));
    worker.send(&json!({"type": "finish", "output": "ok"}));
    drop(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    assert!(solo.exists());
}

fn build_bad_format_tapes(dir: &Path) -> Vec<(&'static str, String, &'static str)> {
    let v1 = dir.join("v1_src.ndjson");
    write_v1_tape(&v1);
    let gap = dir.join("gap_src.ndjson");
    write_gapped_tape(&gap);
    let hdr = v2_header("python", None, json!({}));
    let refused_hdr = json!({
        "type": "header", "format_version": 2, "host": "python", "run_id": "run_r",
        "clock_ms": 1_700_000_000_000.0, "env": {},
        "refused": {"kind": "preflight_failed", "message": "blocked"},
    });
    let dup_body = format!(
        "{hdr}\n{}\n{}\n",
        sample_call_line("secret_agent_42#1", &[0, 1]),
        sample_call_line("secret_agent_42#1", &[2, 3])
    );
    let mut tapes = vec![
        (
            "v1.ndjson",
            std::fs::read_to_string(&v1).unwrap(),
            "it is version 1; record the run again with this build",
        ),
        (
            "gap.ndjson",
            std::fs::read_to_string(&gap).unwrap(),
            "position 0 is missing",
        ),
        (
            "corrupt.ndjson",
            format!("{hdr}\nnot-json {{\"canary\":\"SECRET_BODY_CANARY\"}}\n"),
            "recording body is malformed",
        ),
        (
            "dup.ndjson",
            dup_body,
            "recording contains a duplicate call entry",
        ),
        (
            "refused_torn.ndjson",
            format!("{refused_hdr}\n{{\"type\":\"call\","),
            "a refused recording must not contain trailing data",
        ),
    ];
    tapes.extend(build_bad_marker_tapes(&hdr));
    tapes
}

fn build_bad_marker_tapes(hdr: &Value) -> Vec<(&'static str, String, &'static str)> {
    let drain_ev = json!({"type": "run_event", "phase": "drain", "position": 0, "event": {"type": "mcp_server_exited", "run_id": "run_fixture_v2", "server": "s"}});
    let bad_sf = json!({"type": "startup_failed", "failure": {"kind": "replay_miss", "node_id": "a#1", "reason": "bad"}});
    let mcp_sf = json!({"type": "startup_failed", "failure": {"kind": "mcp_server_failed", "server": "s", "reason": "boom"}});
    let tok_bb = json!({"type": "budget_breached", "kind": "tokens"});
    let wc_bb = json!({"type": "budget_breached", "kind": "wall_clock"});
    let intr = json!({"type": "interrupted", "stage": "during_script", "run_started": true});
    vec![
        (
            "bad_sf_kind.ndjson",
            format!("{hdr}\n{bad_sf}\n"),
            "startup failure marker must record an mcp_server_failed error",
        ),
        (
            "bad_sf_phase.ndjson",
            format!("{hdr}\n{drain_ev}\n{mcp_sf}\n"),
            "a startup failure recording may only contain before-phase run events",
        ),
        (
            "bad_bb_kind.ndjson",
            format!("{hdr}\n{tok_bb}\n"),
            "recording budget breach marker must be wall_clock",
        ),
        (
            "bad_bb_combo.ndjson",
            format!("{hdr}\n{intr}\n{wc_bb}\n"),
            "recording cannot combine budget breach with interruption or startup failure",
        ),
    ]
}

fn check_stage1_safe_tape_format_refusals(dir: &Path) {
    for (name, body, expected_msg) in build_bad_format_tapes(dir) {
        let path = dir.join(name);
        std::fs::write(&path, body).expect("write bad tape");
        let args = ["--host", "python", "--replay", path.to_str().unwrap()];
        let (frame, stderr) = run_stage1_refusal(&args, "tape_format");
        let msg = frame["message"].as_str().expect("refused message");
        assert_eq!(msg, expected_msg, "{name}: unexpected Stage 1 refusal");
        let combined = format!("{frame} {stderr}");
        assert!(
            !combined.contains("SECRET_BODY_CANARY"),
            "{name}: {combined}"
        );
        assert!(!combined.contains("secret_agent_42"), "{name}: {combined}");
    }
}

fn check_stage2_option_and_plan_refusals() {
    let bad_hook = json!({
        "type": "start",
        "plan": {"budget": {"max_agent_calls": 1, "timeout_secs": 10}},
        "env": {}, "secrets": {}, "hooks": ["before_dinner"],
    });
    let (refused, _) = run_stage2_refusal(&["--host", "python"], &bad_hook, "invalid_options");
    let msg = refused["message"].as_str().unwrap();
    assert!(msg.contains("start") && msg.contains("hooks"), "{msg}");
    assert!(!msg.contains("before_dinner"), "{msg}");

    run_stage2_refusal(
        &["--host", "python"],
        &json!({"type": "finish"}),
        "invalid_options",
    );

    let bad_plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 0}});
    let bad_start = start_msg(&bad_plan, json!({}), json!({}));
    run_stage2_refusal(&["--host", "python"], &bad_start, "plan_invalid");
}

fn check_stage2_identity_refusals(dir: &Path) {
    let wf_tape = dir.join("wf.ndjson");
    write_tape_lines(
        &wf_tape,
        &[v2_header(
            "python",
            Some("wf-alpha"),
            json!({"TARGET": "alpha"}),
        )],
    );
    let wf_s = wf_tape.to_str().unwrap();
    let alpha_env = json!({"TARGET": "alpha"});

    let wrong_wf =
        json!({"workflow": "wf-beta", "budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let (wf_ref, _) = run_stage2_refusal(
        &["--host", "python", "--replay", wf_s],
        &start_msg(&wrong_wf, alpha_env.clone(), json!({})),
        "tape_identity",
    );
    let wf_msg = wf_ref["message"].as_str().unwrap();
    assert!(!wf_msg.contains("wf-alpha") && !wf_msg.contains("wf-beta"));

    let no_wf_tape = dir.join("no_wf.ndjson");
    write_tape_lines(&no_wf_tape, &[v2_header("python", None, json!({}))]);
    let plain = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    run_stage2_refusal(
        &["--host", "node", "--replay", no_wf_tape.to_str().unwrap()],
        &start_msg(&plain, json!({}), json!({})),
        "tape_identity",
    );

    let pii = json!({"workflow": "wf-alpha", "budget": {"max_agent_calls": 1, "timeout_secs": 10}, "middleware": {"pii": {}}});
    run_stage2_refusal(
        &["--host", "python", "--replay", wf_s],
        &start_msg(&pii, alpha_env, json!({})),
        "tape_identity",
    );

    let ok_wf =
        json!({"workflow": "wf-alpha", "budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let (env_ref, _) = run_stage2_refusal(
        &["--host", "python", "--replay", wf_s],
        &start_msg(&ok_wf, json!({"TARGET": "beta"}), json!({})),
        "tape_identity",
    );
    let env_msg = env_ref["message"].as_str().unwrap();
    assert!(!env_msg.contains("TARGET") && !env_msg.contains("alpha") && !env_msg.contains("beta"));
}

fn check_stage2_privacy_refusals(dir: &Path) {
    let plain = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let priv_out = dir.join("priv_refused.ndjson");
    let priv_s = priv_out.to_str().unwrap();
    let secret = json!({"S": "secret-val-99"});
    run_stage2_refusal(
        &["--host", "python", "--record", priv_s],
        &start_msg(&plain, json!({"E": "secret-val-99"}), secret.clone()),
        "tape_privacy",
    );
    assert!(!priv_out.exists());
    let leaky_wf = json!({"workflow": "wf-secret-val-99", "budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    run_stage2_refusal(
        &["--host", "python", "--record", priv_s],
        &start_msg(&leaky_wf, json!({}), secret),
        "tape_privacy",
    );
    assert!(!priv_out.exists());
}

fn check_cli_replay_on_refused_tape(dir: &Path, tape: &Path, plan: &Value, expected_msg: &str) {
    let sentinel = dir.join("preflight_sentinel");
    let js_path = dir.join("preflight_replay.js");
    let js = format!(
        r#"
export function plan() {{
  return {plan};
}}
export async function run(ctx) {{
  await ctx.cmd.sentinel([]);
  return "ran";
}}
"#,
        plan = serde_json::to_string(plan).expect("serialize plan JSON"),
    );
    std::fs::write(&js_path, js).expect("write preflight_replay.js");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orno"));
    cmd.args([
        "replay",
        tape.to_str().unwrap(),
        "--script",
        js_path.to_str().unwrap(),
    ]);
    let (status, stdout, stderr) = run_command_bounded(cmd, FRAME_WAIT);
    assert_eq!(status.code(), Some(1), "stdout={stdout} stderr={stderr}");
    assert!(stdout.is_empty(), "expected empty stdout: {stdout}");
    assert!(!stderr.is_empty(), "expected refusal on stderr");
    assert!(
        stderr.contains("preflight_failed"),
        "stderr did not name refusal kind `preflight_failed`: {stderr}"
    );
    assert!(
        stderr.contains(expected_msg),
        "stderr did not name refusal `{expected_msg}`: {stderr}"
    );
    assert!(!stderr.contains("secret-preflight-canary"), "{stderr}");
    assert!(!sentinel.exists(), "refused replay must not execute run()");
}

fn check_preflight_refusal_and_replay(dir: &Path) {
    let tape = dir.join("preflight.ndjson");
    let sentinel = dir.join("preflight_sentinel");
    let tape_s = tape.to_str().unwrap();
    let canary = "secret-preflight-canary";
    let plan = json!({
        "workflow": "preflight-refusal-demo",
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 10},
        "git": {"repo": format!("missing-{canary}"), "max_worktrees": 1, "merge_into": []},
        "commands": {"sentinel": {"argv": [
            "python3", "-c", "import sys; open(sys.argv[1], 'w').write('ran')", sentinel
        ]}},
    });
    let (live_ref, live_err) = run_stage2_refusal(
        &["--host", "python", "--record", tape_s],
        &start_msg(&plan, json!({}), json!({"P": canary})),
        "preflight_failed",
    );
    assert!(!live_ref.to_string().contains(canary) && !live_err.contains(canary));

    let lines = read_tape_lines(&tape);
    assert_eq!(lines.len(), 1, "refused tape must be a single header line");
    assert_eq!(lines[0]["refused"]["kind"], "preflight_failed");
    assert_eq!(lines[0]["refused"]["message"], live_ref["message"]);
    assert!(!std::fs::read_to_string(&tape).unwrap().contains(canary));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&tape).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    let (rep_ref, _) = run_stage2_refusal(
        &["--host", "python", "--replay", tape_s],
        &start_msg(&plan, json!({}), json!({})),
        "preflight_failed",
    );
    assert_eq!(rep_ref["message"], live_ref["message"]);
    check_cli_replay_on_refused_tape(dir, &tape, &plan, live_ref["message"].as_str().unwrap());
}

#[cfg(unix)]
fn check_open_stdin_sigterm() {
    let mut open_worker = SdkWorker::spawn(sdk_cmd(&["--host", "python"]));
    assert_eq!(open_worker.next_frame().unwrap()["type"], "ready");
    send_sigterm(open_worker.child.id());
    let rest = open_worker.drain_all();
    let (status, _) = open_worker.wait_exit(Duration::from_secs(5));
    assert_eq!(status.code(), Some(143));
    assert!(
        rest.is_empty(),
        "open-stdin SIGTERM emits no frames: {rest:?}"
    );
}

#[cfg(unix)]
fn slow_mcp_plan(first: &Path, started_flag: &Path) -> Value {
    json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 20},
        "agents": {"user": {
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.first.*", "mcp.slow.*"],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                       "max_parse_retries": 0},
        }},
        "mcp_servers": {
            "first": {"transport": "stdio", "command": ["python3", first]},
            "slow": {"transport": "stdio", "command": ["sh", "-c", "touch \"$1\"; exec sleep 15", "mcp", started_flag]},
        },
    })
}

#[cfg(unix)]
fn record_mcp_sigterm_before_started(tape: &Path, started_flag: &Path, plan: &Value) {
    let mut live = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--record",
        tape.to_str().unwrap(),
    ]));
    assert_eq!(live.next_frame().unwrap()["type"], "ready");
    live.send(&start_msg(plan, json!({}), json!({})));
    let deadline = Instant::now() + Duration::from_secs(8);
    while !started_flag.exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(started_flag.exists(), "slow MCP server did not start");
    send_sigterm(live.child.id());
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(Duration::from_secs(8)).0.code(), Some(143));
    assert!(
        live_rest
            .iter()
            .all(|f| f["type"] != "started" && f["type"] != "refused")
    );
    let live_events = event_payloads(&live_rest);
    assert!(live_events.iter().any(|e| e["type"] == "run_started"));
    assert_eq!(
        live_events.last().unwrap()["failed_nodes"],
        json!(["<interrupted>"])
    );
}

#[cfg(unix)]
fn check_mcp_sigterm_before_started(dir: &Path) {
    let first = dir.join("first.py");
    let started_flag = dir.join("mcp_started");
    let tape = dir.join("mcp_sig.ndjson");
    write_mcp_fixture(&first);
    let plan = slow_mcp_plan(&first, &started_flag);
    record_mcp_sigterm_before_started(&tape, &started_flag, &plan);

    let tape_lines = read_tape_lines(&tape);
    assert!(tape_lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "before_script"
        && l["run_started"] == false));

    let mut replay = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--replay",
        tape.to_str().unwrap(),
    ]));
    assert_eq!(replay.next_frame().unwrap()["type"], "ready");
    replay.send(&start_msg(&plan, json!({}), json!({})));
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(rep_rest.iter().all(|f| f["type"] != "started"));
    let rep_events = event_payloads(&rep_rest);
    assert!(
        !rep_events.is_empty(),
        "expected Before MCP events in replay: {rep_rest:?}"
    );
    assert!(
        rep_events
            .iter()
            .any(|e| e["type"] == "mcp_server_starting"),
        "expected mcp_server_starting in replayed Before prefix: {rep_events:?}"
    );
    assert!(
        rep_events
            .iter()
            .all(|e| e["type"] != "run_started" && e["type"] != "run_finished")
    );
    assert_eq!(
        rep_rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
}

#[cfg(unix)]
fn assert_mcp_startup_failed_events(label: &str, frames: &[Value]) {
    let events = event_payloads(frames);
    assert!(
        !events.is_empty(),
        "{label}: expected non-empty startup failure events: {frames:?}"
    );
    let started_pos = events
        .iter()
        .position(|e| e["type"] == "run_started")
        .unwrap_or_else(|| panic!("{label}: missing run_started: {events:?}"));
    let finished_pos = events
        .iter()
        .position(|e| e["type"] == "run_finished")
        .unwrap_or_else(|| panic!("{label}: missing run_finished: {events:?}"));
    assert!(
        started_pos < finished_pos,
        "{label}: expected run_started before run_finished: {events:?}"
    );
    assert_eq!(
        events[finished_pos]["error"]["kind"], "mcp_server_failed",
        "{label}: unexpected run_finished error: {}",
        events[finished_pos]
    );
}

#[cfg(unix)]
fn check_mcp_startup_failed_parity(dir: &Path) {
    let tape = dir.join("mcp_fail.ndjson");
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 15},
        "agents": {"user": {
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.broken.*"],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                       "max_parse_retries": 0},
        }},
        "mcp_servers": {"broken": {"transport": "stdio", "command": ["false"]}},
    });
    let mut live = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--record",
        tape.to_str().unwrap(),
    ]));
    let live_ready = live.next_frame().unwrap();
    live.send(&start_msg(&plan, json!({}), json!({})));
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        live_rest
            .iter()
            .all(|f| f["type"] != "started" && f["type"] != "refused")
    );
    assert!(
        read_tape_lines(&tape)
            .iter()
            .any(|l| l["type"] == "startup_failed" && l["failure"]["kind"] == "mcp_server_failed")
    );

    let mut replay = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--replay",
        tape.to_str().unwrap(),
    ]));
    assert_eq!(replay.next_frame().unwrap()["run_id"], live_ready["run_id"]);
    replay.send(&start_msg(&plan, json!({}), json!({})));
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        rep_rest
            .iter()
            .all(|f| f["type"] != "started" && f["type"] != "refused")
    );
    assert_mcp_startup_failed_events("live", &live_rest);
    assert_mcp_startup_failed_events("replay", &rep_rest);
    assert_eq!(event_payloads(&live_rest), event_payloads(&rep_rest));
}

#[test]
fn pre_start_refusals_safe_stage1_errors_open_stdin_signal_and_startup_parity() {
    let dir = TempDir::new().expect("tempdir");
    check_stage1_io_and_solo_record(dir.path());
    check_stage1_safe_tape_format_refusals(dir.path());
    check_stage2_option_and_plan_refusals();
    check_stage2_identity_refusals(dir.path());
    check_stage2_privacy_refusals(dir.path());
    check_preflight_refusal_and_replay(dir.path());
    #[cfg(unix)]
    {
        check_open_stdin_sigterm();
        check_mcp_sigterm_before_started(dir.path());
        check_mcp_startup_failed_parity(dir.path());
    }
}

fn cross_host_plan(script: &Path, log: &Path) -> Value {
    json!({
        "workflow": "cross-host-demo",
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 2, "timeout_secs": 30},
        "agents": {"unused": {
            "model": "m", "provider": "openai",
            "base_url": "https://api.example.invalid/v1",
            "headers": {"Authorization": {"$secret": "API_KEY"}},
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 0,
                       "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
                       "max_parse_retries": 0},
        }},
        "commands": {"spy": {"argv": ["python3", script, log]}},
    })
}

fn run_two_spy_calls(args: &[&str], plan: &Value, secrets: Value, send_cancel: bool) -> Vec<Value> {
    let start = start_msg(plan, json!({"TARGET": "alpha"}), secrets);
    let (mut worker, ready) = SdkWorker::open_session(sdk_cmd(args), &start);
    let mut frames = vec![ready, json!({"type": "started"})];
    worker.send(&cmd_call(1, "spy", "mask:one"));
    if send_cancel {
        worker.send(&json!({"type": "cancel", "id": 1}));
    }
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "one token=***\n"
    );
    worker.send(&cmd_call(2, "spy", "mask:two"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "two token=***\n"
    );
    worker.send(&json!({"type": "finish", "output": "got ***"}));
    frames.extend(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    frames
}

fn check_replay_misses(tape: &Path, plan: &Value) {
    let tape_s = tape.to_str().unwrap();
    let start = start_msg(plan, json!({"TARGET": "alpha"}), json!({}));
    for early_finish in [false, true] {
        let (mut worker, _) =
            SdkWorker::open_session(sdk_cmd(&["--host", "python", "--replay", tape_s]), &start);
        if early_finish {
            let mut collected = Vec::new();
            worker.send(&cmd_call(1, "spy", "mask:one"));
            read_until_type(&worker, "reply", &mut collected);
            worker.send(&json!({"type": "finish", "output": "early"}));
        } else {
            worker.send(&cmd_call(1, "spy", "mask:altered"));
        }
        let rest = worker.drain_all();
        assert_eq!(worker.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
        assert_eq!(find_run_finished(&rest)["error"]["kind"], "replay_miss");
    }
}

fn check_cli_cross_host_replay(dir: &Path, tape: &Path, script: &Path, log: &Path) {
    let js_path = dir.join("pipeline.js");
    let js = format!(
        r#"
import {{ secret }} from "orno";
export const env = ["TARGET"];
export const secrets = ["API_KEY"];
export function plan(ctx) {{
  if (ctx.env.TARGET !== "alpha") throw new Error("env mismatch");
  return {{
    workflow: "cross-host-demo",
    budget: {{ max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 30 }},
    agents: {{ unused: {{
      model: "m", provider: "openai", base_url: "https://api.example.invalid/v1",
      headers: {{ Authorization: secret("API_KEY") }},
      policy: {{ max_iterations: 1, max_total_tokens: 1000, max_tool_calls: 0,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false, max_parse_retries: 0 }},
    }} }},
    commands: {{ spy: {{ argv: ["python3", {spy}, {log}] }} }},
  }};
}}
export async function run(ctx) {{
  const a = await ctx.cmd.spy(["mask:one"]);
  const b = await ctx.cmd.spy(["mask:two"]);
  if (a.stdout !== "one token=***\n" || b.stdout !== "two token=***\n") throw new Error("bad stdout");
  return "got ***";
}}
"#,
        spy = serde_json::to_string(script.to_str().unwrap()).unwrap(),
        log = serde_json::to_string(log.to_str().unwrap()).unwrap(),
    );
    std::fs::write(&js_path, js).expect("write cross-host pipeline.js");
    clear_spy_log(log);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orno"));
    cmd.args([
        "replay",
        tape.to_str().unwrap(),
        "--script",
        js_path.to_str().unwrap(),
    ])
    .env_remove("API_KEY");
    let (status, stdout, stderr) = run_command_bounded(cmd, FRAME_WAIT);
    assert!(status.success(), "stderr={stderr}");
    assert!(read_spy_log(log).is_empty());
    let last: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(last["event"]["type"], "run_finished");
    assert_eq!(last["event"]["ok"], true);
    assert_eq!(last["event"]["output"], "got ***");
}

#[test]
fn sdk_command_record_strict_replay_env_binding_and_cli_cross_host() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("cmd.ndjson");
    let plan = cross_host_plan(&script, &log);

    let recorded_frames = run_two_spy_calls(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        &plan,
        json!({"API_KEY": "live-secret-token-99"}),
        false,
    );
    assert_eq!(read_spy_log(&log), vec!["mask:one", "mask:two"]);

    clear_spy_log(&log);
    let replayed_frames = run_two_spy_calls(
        &["--host", "python", "--replay", tape.to_str().unwrap()],
        &plan,
        json!({}),
        true,
    );
    assert!(read_spy_log(&log).is_empty());
    assert_run_parity(
        &recorded_frames,
        &replayed_frames,
        &json!({"TARGET": "alpha"}),
    );
    check_replay_misses(&tape, &plan);
    check_cli_cross_host_replay(dir.path(), &tape, &script, &log);
}

#[cfg(unix)]
fn record_wall_clock_tape(tape: &Path, start: &Value) {
    let cmd = sdk_cmd(&["--host", "python", "--record", tape.to_str().unwrap()]);
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(&cmd_call(1, "spy", "fast"));
    let mut live_seen = Vec::new();
    assert_eq!(
        read_until_type(&live, "reply", &mut live_seen)["value"]["stdout"],
        "fast\n"
    );
    live.send(&cmd_call(2, "spy", "sleep"));
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(
        find_run_finished(&live_rest)["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "wall_clock"})
    );
    let lines = read_tape_lines(tape);
    assert!(
        lines
            .iter()
            .any(|l| l["node_id"] == "spy#1" && l["result"]["resolved"].is_object())
    );
    assert!(
        lines
            .iter()
            .any(|l| l["node_id"] == "spy#2" && l["result"] == "unsettled")
    );
    assert!(
        lines
            .iter()
            .any(|l| l["type"] == "budget_breached" && l["kind"] == "wall_clock")
    );
}

#[cfg(unix)]
#[test]
fn sdk_wall_clock_timeout_records_budget_breached_and_replays_immediately() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("wall_clock.ndjson");
    let plan = spy_plan(&script, &log, 2, 3);
    let mut start = start_msg(&plan, json!({}), json!({}));
    start["max_parallel"] = json!(2);
    record_wall_clock_tape(&tape, &start);

    clear_spy_log(&log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, _) = SdkWorker::open_session(cmd, &start);
    replay.send(&cmd_call(1, "spy", "fast"));
    let mut collected = Vec::new();
    assert_eq!(read_until_type(&replay, "reply", &mut collected)["id"], 1);
    replay.send(&cmd_call(2, "spy", "sleep"));
    let began = Instant::now();
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        began.elapsed() < Duration::from_millis(1500),
        "elapsed={:?}",
        began.elapsed()
    );
    assert!(rep_rest.iter().all(|f| f["type"] != "reply"));
    assert_eq!(
        find_run_finished(&rep_rest)["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "wall_clock"})
    );
    assert!(read_spy_log(&log).is_empty());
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

#[cfg(all(unix, feature = "test-transport"))]
fn record_host_cancel_tape(tape: &Path, start: &Value) {
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gate");
    let port = gate.local_addr().unwrap().port();
    let mut cmd = sdk_cmd(&["--host", "python", "--record", tape.to_str().unwrap()]);
    cmd.env("ORNO_TEST_SDK_REPLY_GATE", port.to_string());
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(&cmd_call(1, "spy", "one"));
    live.send(&cmd_call(2, "spy", "two"));
    let mut collected = Vec::new();
    let first = read_until_type(&live, "reply", &mut collected);
    assert_eq!(
        (&first["id"], &first["value"]["stdout"]),
        (&json!(1), &json!("one\n"))
    );
    let _held = accept_bounded(&gate, FRAME_WAIT);
    live.close_stdin();
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(
        live_rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    let lines = read_tape_lines(tape);
    assert!(
        lines
            .iter()
            .any(|l| l["node_id"] == "spy#1" && l["result"]["resolved"].is_object())
    );
    assert!(
        lines
            .iter()
            .any(|l| l["node_id"] == "spy#2" && l["result"] == "unsettled")
    );
    assert!(lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "during_script"
        && l["run_started"] == true));
}

#[cfg(all(unix, feature = "test-transport"))]
#[test]
fn host_cancel_records_interruption_and_replay_delivers_last_settled_reply_once() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("host_cancel.ndjson");
    let plan = spy_plan(&script, &log, 2, 30);
    let mut start = start_msg(&plan, json!({}), json!({}));
    start["max_parallel"] = json!(2);
    record_host_cancel_tape(&tape, &start);

    clear_spy_log(&log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, _) = SdkWorker::open_session(cmd, &start);
    let (_hold_tx, hold_rx) = mpsc::channel();
    let _feeder = spawn_stdin_feeder(
        replay.take_stdin(),
        vec![cmd_call(1, "spy", "one"), cmd_call(2, "spy", "two")],
        hold_rx,
    );
    let rep_frames = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    let replies: Vec<_> = rep_frames
        .iter()
        .enumerate()
        .filter(|(_, f)| f["type"] == "reply")
        .collect();
    assert_eq!(replies.len(), 1, "{rep_frames:?}");
    assert_eq!(
        (&replies[0].1["id"], &replies[0].1["value"]["stdout"]),
        (&json!(1), &json!("one\n"))
    );
    let run_fin_pos = rep_frames
        .iter()
        .position(|f| f["type"] == "event" && f["event"]["event"]["type"] == "run_finished")
        .unwrap();
    assert!(replies[0].0 < run_fin_pos);
    assert_eq!(
        rep_frames.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    assert!(read_spy_log(&log).is_empty());
}

struct ResumeFixture {
    seed_path: PathBuf,
    seed_bytes: Vec<u8>,
    header: Value,
    plan: Value,
    log: PathBuf,
}

fn record_resume_seed(dir: &Path, script: &Path, log: &Path) -> ResumeFixture {
    let seed_path = dir.join("seed.ndjson");
    let plan = json!({
        "workflow": "resume-demo",
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 4, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", script, log]}},
    });
    let cmd = sdk_cmd(&["--host", "python", "--record", seed_path.to_str().unwrap()]);
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&plan, json!({}), json!({})));
    let mut collected = Vec::new();
    for (id, arg) in [(1, "one"), (2, "two"), (3, "three")] {
        worker.send(&cmd_call(id, "spy", arg));
        assert_eq!(
            read_until_type(&worker, "reply", &mut collected)["value"]["stdout"],
            format!("{arg}\n")
        );
    }
    worker.send(&json!({"type": "finish", "output": "seed"}));
    drop(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    let seed_bytes = std::fs::read(&seed_path).unwrap();
    let header = read_tape_lines(&seed_path)[0].clone();
    ResumeFixture {
        seed_path,
        seed_bytes,
        header,
        plan,
        log: log.to_path_buf(),
    }
}

fn replay_three_calls_offline(tape: &Path, fx: &ResumeFixture) {
    clear_spy_log(&fx.log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, ready) =
        SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    assert_eq!(ready["run_id"], fx.header["run_id"]);
    let mut collected = Vec::new();
    for (id, arg) in [(1, "one"), (2, "two-edited"), (3, "three")] {
        replay.send(&cmd_call(id, "spy", arg));
        assert_eq!(
            read_until_type(&replay, "reply", &mut collected)["value"]["stdout"],
            format!("{arg}\n")
        );
    }
    replay.send(&json!({"type": "finish", "output": "combined"}));
    drop(replay.drain_all());
    assert!(replay.wait_exit(CLEANUP_WAIT).0.success());
    assert!(read_spy_log(&fx.log).is_empty());
}

fn check_resume_live_suffix(dir: &Path, fx: &ResumeFixture) {
    let combined = dir.join("combined.ndjson");
    clear_spy_log(&fx.log);
    let cmd = sdk_cmd(&[
        "--host",
        "python",
        "--resume",
        fx.seed_path.to_str().unwrap(),
        "--record",
        combined.to_str().unwrap(),
    ]);
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    let mut collected = Vec::new();
    let mut stdouts = Vec::new();
    for (id, arg) in [(1, "one"), (2, "two-edited"), (3, "three")] {
        worker.send(&cmd_call(id, "spy", arg));
        let reply = read_until_type(&worker, "reply", &mut collected);
        stdouts.push(reply["value"]["stdout"].as_str().unwrap().to_owned());
    }
    worker.send(&json!({"type": "finish", "output": "combined"}));
    drop(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    assert_eq!(stdouts, vec!["one\n", "two-edited\n", "three\n"]);
    assert_eq!(read_spy_log(&fx.log), vec!["two-edited", "three"]);
    assert_eq!(std::fs::read(&fx.seed_path).unwrap(), fx.seed_bytes);

    let lines = read_tape_lines(&combined);
    assert_eq!(
        (&lines[0]["host"], &lines[0]["workflow"]),
        (&json!("python"), &json!("resume-demo"))
    );
    assert_eq!(
        (&lines[0]["run_id"], &lines[0]["clock_ms"]),
        (&fx.header["run_id"], &fx.header["clock_ms"])
    );
    assert!(lines[0].get("refused").is_none());
    let orders: Vec<_> = lines
        .iter()
        .filter(|l| l["type"] == "call")
        .map(|l| &l["order"])
        .collect();
    assert_eq!(orders, vec![&json!([0, 1]), &json!([2, 3]), &json!([4, 5])]);
    replay_three_calls_offline(&combined, fx);
}

#[cfg(all(unix, feature = "test-transport"))]
fn replay_resume_eof_offline(tape: &Path, fx: &ResumeFixture) {
    clear_spy_log(&fx.log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, _) = SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    let mut collected = Vec::new();
    replay.send(&cmd_call(1, "spy", "one"));
    assert_eq!(read_until_type(&replay, "reply", &mut collected)["id"], 1);
    replay.send(&cmd_call(3, "spy", "two-edited"));
    assert_eq!(read_until_type(&replay, "reply", &mut collected)["id"], 3);
    replay.send(&cmd_call(2, "spy", "three"));
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(rep_rest.iter().all(|f| f["type"] != "reply"));
    assert_eq!(
        rep_rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    assert!(read_spy_log(&fx.log).is_empty());
}

#[cfg(all(unix, feature = "test-transport"))]
fn check_resume_eof_interruption(dir: &Path, fx: &ResumeFixture) {
    let combined = dir.join("combined_eof.ndjson");
    clear_spy_log(&fx.log);
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gate");
    let port = gate.local_addr().unwrap().port();
    let mut cmd = sdk_cmd(&[
        "--host",
        "python",
        "--resume",
        fx.seed_path.to_str().unwrap(),
        "--record",
        combined.to_str().unwrap(),
    ]);
    cmd.env("ORNO_TEST_SDK_REPLY_GATE", port.to_string());
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    let mut collected = Vec::new();
    worker.send(&cmd_call(1, "spy", "one"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut collected)["value"]["stdout"],
        "one\n"
    );
    worker.send(&cmd_call(3, "spy", "two-edited"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut collected)["value"]["stdout"],
        "two-edited\n"
    );
    worker.send(&cmd_call(2, "spy", "three"));
    let _held = accept_bounded(&gate, FRAME_WAIT);
    worker.close_stdin();
    let rest = worker.drain_all();
    assert_eq!(worker.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(
        rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    assert_eq!(std::fs::read(&fx.seed_path).unwrap(), fx.seed_bytes);

    let lines = read_tape_lines(&combined);
    let calls: Vec<_> = lines.iter().filter(|l| l["type"] == "call").collect();
    assert_eq!(
        calls.iter().map(|c| &c["order"]).collect::<Vec<_>>(),
        vec![&json!([0, 1]), &json!([2, 3]), &json!([4, 5])]
    );
    assert_eq!(calls[2]["result"], "unsettled");
    assert!(lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "during_script"
        && l["run_started"] == true));
    replay_resume_eof_offline(&combined, fx);
}

#[test]
fn sdk_resume_live_suffix_combined_tape_replays_offline() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let fx = record_resume_seed(dir.path(), &script, &log);
    check_resume_live_suffix(dir.path(), &fx);
}

#[cfg(all(unix, feature = "test-transport"))]
#[test]
fn sdk_resume_eof_interruption_combined_tape_replays_offline() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let fx = record_resume_seed(dir.path(), &script, &log);
    check_resume_eof_interruption(dir.path(), &fx);
}

#[cfg(feature = "test-transport")]
fn scripted_sdk_cmd(args: &[&str], responses_path: &Path) -> Command {
    let mut cmd = sdk_cmd(args);
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", responses_path);
    cmd
}

#[cfg(feature = "test-transport")]
fn write_scripted_responses(dir: &Path, name: &str, responses: &Value) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, responses.to_string()).expect("write scripted responses");
    path
}

#[cfg(feature = "test-transport")]
fn base_agent_cfg(allowed_tools: Value) -> Value {
    let mut cfg = json!({
        "model": "m",
        "provider": "openai",
        "policy": {
            "max_iterations": 2, "max_total_tokens": 10_000, "max_tool_calls": 1,
            "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
            "max_parse_retries": 0,
        },
    });
    cfg["allowed_tools"] = allowed_tools;
    cfg
}

#[cfg(feature = "test-transport")]
fn record_scripted_agent_call(tape: &Path, responses: &Path, start: &Value, call: &Value) -> Value {
    let cmd = scripted_sdk_cmd(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        responses,
    );
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(call);
    let live_reply = loop {
        let frame = live.next_frame().expect("frame");
        match frame["type"].as_str().unwrap() {
            "hook" => live.send(&json!({"type": "hook_result", "id": frame["id"]})),
            "tool_call" => live.send(
                &json!({"type": "tool_result", "id": frame["id"], "ok": true, "content": "Ada"}),
            ),
            "reply" => break frame,
            _ => {},
        }
    };
    live.send(&json!({"type": "finish", "output": "ok"}));
    drop(live.drain_all());
    assert!(live.wait_exit(CLEANUP_WAIT).0.success());
    live_reply
}

#[cfg(feature = "test-transport")]
#[test]
fn sdk_agent_record_and_strict_replay_rendered_pii_zero_callbacks_hooks_deltas() {
    let dir = TempDir::new().expect("tempdir");
    let tape = dir.path().join("agent.ndjson");
    let responses = write_scripted_responses(
        dir.path(),
        "agent_resp.json",
        &json!([
            {"content": "calling", "finish_reason": "tool_calls",
             "tool_calls": [{"call_id": "c1", "fn_name": "callback_lookup", "fn_arguments": {"q": "ada"}}],
             "usage": {"input_tokens": 5, "output_tokens": 3, "total_tokens": 8}},
            {"content": "clean answer", "finish_reason": "stop",
             "usage": {"input_tokens": 4, "output_tokens": 2, "total_tokens": 6}},
        ]),
    );
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "middleware": {"pii": {"recognizers": [{"id": "card", "kind": "regex", "pattern": r"\b\d{16}\b", "action": "redact"}]}},
        "agents": {"helper": base_agent_cfg(json!(["callback.lookup"]))},
        "callback_tools": {"lookup": {
            "description": "Lookup", "effect": "read_only",
            "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}},
        }},
    });
    let mut start = start_msg(&plan, json!({}), json!({}));
    start["hooks"] = json!(["before_llm_call", "before_dispatch", "after_result"]);
    let call = json!({"type": "call", "id": 1, "kind": "agent", "name": "helper", "stream": true,
                      "payload": {"prompt": "Review card", "input": {"card": 4_111_111_111_111_111_u64}}});
    let live_reply = record_scripted_agent_call(&tape, &responses, &start, &call);

    let (mut replay, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]),
        &start,
    );
    replay.send(&call);
    let mut rep_frames = Vec::new();
    let rep_reply = read_until_type(&replay, "reply", &mut rep_frames);
    replay.send(&json!({"type": "finish", "output": "ok"}));
    rep_frames.extend(replay.drain_all());
    assert!(replay.wait_exit(CLEANUP_WAIT).0.success());
    assert_eq!(rep_reply["value"], live_reply["value"]);
    assert!(
        rep_frames
            .iter()
            .all(|f| !matches!(f["type"].as_str(), Some("hook" | "tool_call" | "delta")))
    );
    assert_eq!(find_run_finished(&rep_frames)["usage"]["total_tokens"], 14);
}

#[cfg(feature = "test-transport")]
fn assert_privacy_node_finished_clean(frames: &[Value]) {
    let events = event_payloads(frames);
    let node_fins: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "node_finished")
        .collect();
    assert_eq!(node_fins.len(), 2, "{node_fins:?}");
    assert_eq!(
        (&node_fins[0]["node_id"], &node_fins[0]["failure"]["kind"]),
        (&json!("helper#1"), &json!("privacy_blocked"))
    );
    assert_eq!(
        (&node_fins[1]["node_id"], &node_fins[1]["failure"]["kind"]),
        (&json!("sibling#1"), &json!("cancelled"))
    );
    for nf in &node_fins {
        let failure_json = nf["failure"].to_string();
        assert!(
            !failure_json.contains("41"),
            "node_finished failure leaked canary: {failure_json}"
        );
    }
}

#[cfg(feature = "test-transport")]
fn record_event_only_privacy_failure(
    tape: &Path,
    responses: &Path,
    plan: &Value,
    helper_call: &Value,
) -> String {
    let mut live_start = start_msg(plan, json!({}), json!({"CANARY": "41"}));
    live_start["max_parallel"] = json!(2);
    let cmd = scripted_sdk_cmd(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        responses,
    );
    let (mut live, _) = SdkWorker::open_session(cmd, &live_start);
    live.send(&cmd_call(1, "sibling", "sleep"));
    let mut live_frames = Vec::new();
    read_until_node_started(&live, "sibling#1", &mut live_frames);
    live.send(helper_call);
    live_frames.extend(live.drain_all());
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));

    assert_privacy_node_finished_clean(&live_frames);
    let live_fin = find_run_finished(&live_frames);
    assert_eq!(live_fin["error"]["kind"], "internal");
    let live_msg = live_fin["error"]["message"].as_str().unwrap().to_owned();
    assert!(
        !live_msg.contains("JS engine error: ") && !live_msg.contains("41"),
        "{live_msg}"
    );

    let lines = read_tape_lines(tape);
    let helper_line = lines.iter().find(|l| l["node_id"] == "helper#1").unwrap();
    assert_eq!(
        helper_line["result"]["protocol_failure"]["message"],
        live_msg
    );
    assert!(!helper_line["failure"].to_string().contains("41"));
    assert_eq!(
        lines.iter().find(|l| l["node_id"] == "sibling#1").unwrap()["result"],
        "unsettled"
    );
    live_msg
}

#[cfg(feature = "test-transport")]
#[test]
fn event_only_privacy_failure_with_unsettled_sibling_replays_promptly() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("privacy_fail.ndjson");
    let responses = write_scripted_responses(
        dir.path(),
        "priv_resp.json",
        &json!([
            {"content": "A clean reply", "finish_reason": "stop",
             "usage": {"input_tokens": 5, "output_tokens": 3, "total_tokens": 8}},
        ]),
    );
    let plan = json!({
        "budget": {"max_agent_calls": 2, "max_cmd_calls": 2, "timeout_secs": 30},
        "commands": {"sibling": {"argv": ["python3", script, log]}},
        "agents": {"helper": base_agent_cfg(json!([]))},
    });
    let helper_call = json!({"type": "call", "id": 41, "kind": "agent", "name": "helper",
                             "payload": {"prompt": "Answer"}});
    let live_msg = record_event_only_privacy_failure(&tape, &responses, &plan, &helper_call);

    let began = Instant::now();
    let mut rep_start = start_msg(&plan, json!({}), json!({}));
    rep_start["max_parallel"] = json!(2);
    let (mut replay, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]),
        &rep_start,
    );
    replay.send(&cmd_call(1, "sibling", "sleep"));
    let mut rep_frames = Vec::new();
    read_until_node_started(&replay, "sibling#1", &mut rep_frames);
    replay.send(&helper_call);
    rep_frames.extend(replay.drain_all());
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "elapsed={:?}",
        began.elapsed()
    );
    assert!(rep_frames.iter().all(|f| f["type"] != "reply"));
    assert_privacy_node_finished_clean(&rep_frames);
    let rep_fin = find_run_finished(&rep_frames);
    assert_eq!(
        (&rep_fin["error"]["kind"], &rep_fin["error"]["message"]),
        (&json!("internal"), &json!(live_msg))
    );
    assert_eq!(rep_fin["usage"]["total_tokens"], 8);
}

#[cfg(feature = "test-transport")]
fn record_two_sibling_token_breach(tape: &Path, responses: &Path, start: &Value) {
    let call_b = json!({"type": "call", "id": 2, "kind": "agent", "name": "b", "payload": {"prompt": "first"}});
    let call_a = json!({"type": "call", "id": 1, "kind": "agent", "name": "a", "payload": {"prompt": "second"}});
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gate");
    let port = gate.local_addr().unwrap().port();
    let mut cmd = scripted_sdk_cmd(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        responses,
    );
    cmd.env("ORNO_TEST_SDK_REPLY_GATE", port.to_string());
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(&call_b);
    let mut live_frames = Vec::new();
    read_until_node_started(&live, "b#1", &mut live_frames);
    let _held = accept_bounded(&gate, FRAME_WAIT);
    live.send(&call_a);
    live_frames.extend(live.drain_all());
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(live_frames.iter().all(|f| f["type"] != "reply"));
    let lines = read_tape_lines(tape);
    let breaching = lines
        .iter()
        .find(|l| l["type"] == "call" && l["node_id"] == "a#1")
        .expect("a#1 tape call line");
    assert_eq!(
        breaching["result"],
        json!({"budget_exceeded": {"budget_kind": "tokens"}}),
        "{breaching}"
    );
    assert_eq!(breaching["usage"]["total_tokens"], 20, "{breaching}");
    let sibling = lines
        .iter()
        .find(|l| l["type"] == "call" && l["node_id"] == "b#1")
        .expect("b#1 tape call line");
    assert_eq!(sibling["result"], "unsettled", "{sibling}");
    assert_eq!(sibling["usage"]["total_tokens"], 7, "{sibling}");
}

#[cfg(feature = "test-transport")]
fn check_two_sibling_token_breach(dir: &Path, plan: &Value) {
    let tape = dir.join("breach2.ndjson");
    let responses = write_scripted_responses(
        dir,
        "breach2_resp.json",
        &json!([
            {"content": "from b", "finish_reason": "stop", "usage": {"input_tokens": 3, "output_tokens": 4, "total_tokens": 7}},
            {"content": "from a", "finish_reason": "stop", "usage": {"input_tokens": 15, "output_tokens": 5, "total_tokens": 20}},
        ]),
    );
    let mut start = start_msg(plan, json!({}), json!({}));
    start["max_parallel"] = json!(2);
    record_two_sibling_token_breach(&tape, &responses, &start);

    let call_b = json!({"type": "call", "id": 2, "kind": "agent", "name": "b", "payload": {"prompt": "first"}});
    let call_a = json!({"type": "call", "id": 1, "kind": "agent", "name": "a", "payload": {"prompt": "second"}});
    let (mut replay, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]),
        &start,
    );
    replay.send(&call_b);
    let mut rep_frames = Vec::new();
    read_until_node_started(&replay, "b#1", &mut rep_frames);
    replay.send(&call_a);
    rep_frames.extend(replay.drain_all());
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(rep_frames.iter().all(|f| f["type"] != "reply"));
    let rep_fin = find_run_finished(&rep_frames);
    assert_eq!(
        rep_fin["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "tokens"})
    );
    assert_eq!(rep_fin["usage"]["total_tokens"], 27);
}

#[cfg(feature = "test-transport")]
fn record_single_spy_seed(seed_path: &Path, start: &Value) -> Vec<u8> {
    let (mut rec, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--record", seed_path.to_str().unwrap()]),
        start,
    );
    rec.send(&cmd_call(1, "spy", "one"));
    let mut collected = Vec::new();
    assert_eq!(
        read_until_type(&rec, "reply", &mut collected)["value"]["stdout"],
        "one\n"
    );
    rec.send(&json!({"type": "finish", "output": "seed"}));
    drop(rec.drain_all());
    assert!(rec.wait_exit(CLEANUP_WAIT).0.success());
    std::fs::read(seed_path).unwrap()
}

#[cfg(feature = "test-transport")]
fn record_seed_and_resume_breach(dir: &Path, plan: &Value, log: &Path) -> PathBuf {
    let seed_path = dir.join("seed_breach.ndjson");
    let combined = dir.join("combined_breach.ndjson");
    let responses = write_scripted_responses(
        dir,
        "resume_breach_resp.json",
        &json!([
            {"content": "over", "finish_reason": "stop", "usage": {"input_tokens": 15, "output_tokens": 5, "total_tokens": 20}},
        ]),
    );
    let start = start_msg(plan, json!({}), json!({}));
    let seed_bytes = record_single_spy_seed(&seed_path, &start);

    clear_spy_log(log);
    let helper_call = json!({"type": "call", "id": 3, "kind": "agent", "name": "helper", "payload": {"prompt": "over"}});
    let cmd = scripted_sdk_cmd(
        &[
            "--host",
            "python",
            "--resume",
            seed_path.to_str().unwrap(),
            "--record",
            combined.to_str().unwrap(),
        ],
        &responses,
    );
    let (mut resumed, _) = SdkWorker::open_session(cmd, &start);
    resumed.send(&cmd_call(1, "spy", "one"));
    let mut resumed_seen = Vec::new();
    assert_eq!(
        read_until_type(&resumed, "reply", &mut resumed_seen)["value"]["stdout"],
        "one\n"
    );
    resumed.send(&helper_call);
    let resumed_rest = resumed.drain_all();
    assert_eq!(resumed.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(std::fs::read(&seed_path).unwrap(), seed_bytes);
    assert!(read_spy_log(log).is_empty());
    assert_eq!(
        find_run_finished(&resumed_rest)["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "tokens"})
    );
    combined
}

#[cfg(feature = "test-transport")]
fn check_resume_miss_to_token_breach(dir: &Path, plan: &Value, log: &Path) {
    let combined = record_seed_and_resume_breach(dir, plan, log);
    let lines = read_tape_lines(&combined);
    let calls: Vec<_> = lines.iter().filter(|l| l["type"] == "call").collect();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["order"], json!([0, 1]));
    assert_eq!(calls[1]["order"][0], json!(2));

    clear_spy_log(log);
    let start = start_msg(plan, json!({}), json!({}));
    let helper_call = json!({"type": "call", "id": 3, "kind": "agent", "name": "helper", "payload": {"prompt": "over"}});
    let (mut replayed, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", combined.to_str().unwrap()]),
        &start,
    );
    replayed.send(&cmd_call(1, "spy", "one"));
    let mut replayed_seen = Vec::new();
    assert_eq!(
        read_until_type(&replayed, "reply", &mut replayed_seen)["value"]["stdout"],
        "one\n"
    );
    replayed.send(&helper_call);
    let replayed_rest = replayed.drain_all();
    assert_eq!(replayed.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(replayed_rest.iter().all(|f| f["type"] != "reply"));
    let replayed_fin = find_run_finished(&replayed_rest);
    assert_eq!(
        replayed_fin["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "tokens"})
    );
    assert_eq!(replayed_fin["usage"]["total_tokens"], 20);
    assert!(read_spy_log(log).is_empty());
}

#[cfg(feature = "test-transport")]
#[test]
fn abandoned_budget_breach_two_siblings_and_resume_miss_to_token_breach_replay_offline() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let plan = json!({
        "budget": {"max_agent_calls": 4, "max_cmd_calls": 2, "max_total_tokens": 10, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", script, log]}},
        "agents": {
            "a": base_agent_cfg(json!([])),
            "b": base_agent_cfg(json!([])),
            "helper": base_agent_cfg(json!([])),
        },
    });
    check_two_sibling_token_breach(dir.path(), &plan);
    check_resume_miss_to_token_breach(dir.path(), &plan, &log);
}

#[cfg(unix)]
struct PidFileGuard {
    pid_file: PathBuf,
    script_marker: String,
    disarmed: bool,
}

#[cfg(unix)]
impl PidFileGuard {
    fn new(pid_file: PathBuf, script: &Path) -> Self {
        Self {
            pid_file,
            script_marker: script.display().to_string(),
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

#[cfg(unix)]
fn pid_matches_marker(pid: u32, marker: &str) -> bool {
    #[cfg(target_os = "linux")]
    {
        std::fs::read(format!("/proc/{pid}/cmdline"))
            .is_ok_and(|bytes| String::from_utf8_lossy(&bytes).contains(marker))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let Ok(out) = Command::new("ps")
            .args(["-o", "args=", "-p", &pid.to_string()])
            .output()
        else {
            return false;
        };
        out.status.success() && String::from_utf8_lossy(&out.stdout).contains(marker)
    }
}

#[cfg(unix)]
impl Drop for PidFileGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let Ok(text) = std::fs::read_to_string(&self.pid_file) else {
            return;
        };
        for line in text.lines() {
            if let Ok(pid) = line.trim().parse::<u32>()
                && pid_matches_marker(pid, &self.script_marker)
            {
                drop(Command::new("kill").args(["-9", &pid.to_string()]).output());
            }
        }
    }
}

#[cfg(unix)]
fn read_all_pids_sync(path: &Path) -> Vec<u32> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            line.trim().parse::<u32>().unwrap_or_else(|err| {
                panic!("invalid PID line {line:?} in {}: {err}", path.display())
            })
        })
        .collect()
}

#[cfg(unix)]
fn wait_file_sync(path: &Path, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("file {} did not appear within {bound:?}", path.display());
}

#[cfg(unix)]
fn wait_all_pids_dead(
    pid_file: &Path,
    script_path: &Path,
    expect_any: bool,
    bound: Duration,
) -> Vec<u32> {
    let pids = read_all_pids_sync(pid_file);
    if expect_any {
        assert!(
            !pids.is_empty(),
            "expected at least one logged PID in {}",
            pid_file.display()
        );
    }
    let marker = script_path.to_str().expect("utf-8 script path");
    for &pid in &pids {
        assert_pid_dead_sync(pid, marker, bound);
    }
    pids
}

#[cfg(unix)]
fn assert_pid_dead_sync(pid: u32, marker: &str, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if !pid_matches_marker(pid, marker) {
            return;
        }
        let out = Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .expect("ps available");
        let stat = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!("process {pid} stayed alive past {bound:?}");
}

#[cfg(unix)]
fn mcp_lifecycle_from_events<'a>(events: &[&'a Value]) -> Vec<(&'a str, &'a str)> {
    events
        .iter()
        .filter_map(|e| {
            let kind = e["type"].as_str()?;
            matches!(
                kind,
                "mcp_server_starting"
                    | "mcp_server_handshaked"
                    | "mcp_server_shutting_down"
                    | "mcp_server_exited"
            )
            .then(|| (kind, e["server"].as_str().unwrap_or("")))
        })
        .collect()
}

#[cfg(unix)]
fn write_blocked_deferred_mcp(path: &Path) {
    std::fs::write(
        path,
        r#"
import json, os, sys, time
pid_file, ready_file, block_flag = sys.argv[1], sys.argv[2], sys.argv[3]
with open(pid_file, "a", encoding="utf-8") as fh:
    fh.write(f"{os.getpid()}\n")
    fh.flush()
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")
    if method == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
               "serverInfo": {"name": "blocked", "version": "1"}}
    elif method == "tools/list":
        if os.path.exists(block_flag):
            rtmp = ready_file + ".tmp"
            with open(rtmp, "w", encoding="utf-8") as fh:
                fh.write("ready\n")
            os.replace(rtmp, ready_file)
            time.sleep(300)
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#,
    )
    .expect("write blocked deferred MCP");
}

#[cfg(unix)]
fn record_blocked_mcp_seed(seed_path: &Path, start: &Value) {
    let (mut rec, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--record", seed_path.to_str().unwrap()]),
        start,
    );
    rec.send(&cmd_call(1, "spy", "one"));
    let mut seen = Vec::new();
    assert_eq!(
        read_until_type(&rec, "reply", &mut seen)["value"]["stdout"],
        "one\n"
    );
    rec.send(&json!({"type": "finish", "output": "seed"}));
    drop(rec.drain_all());
    assert!(rec.wait_exit(CLEANUP_WAIT).0.success());
}

#[cfg(unix)]
fn blocked_deferred_plan(spy: (&Path, &Path), mcp: &Path, files: (&Path, &Path, &Path)) -> Value {
    let (spy_script, spy_log) = spy;
    let (pid_file, ready_file, block_flag) = files;
    json!({
        "workflow": "sdk-deferred-eof",
        "budget": {"max_agent_calls": 2, "max_cmd_calls": 2, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", spy_script, spy_log]}},
        "agents": {"worker": {
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.blocked.*"],
            "policy": {"max_iterations": 2, "max_total_tokens": 1000, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
                       "max_parse_retries": 0},
        }},
        "mcp_servers": {"blocked": {
            "transport": "stdio", "effect": "read_only",
            "command": ["python3", mcp, pid_file, ready_file, block_flag],
        }},
    })
}

#[cfg(unix)]
fn assert_blocked_eof_interrupted(
    worker: &mut SdkWorker,
    frames: &mut Vec<Value>,
    pid_file: &Path,
    mcp_script: &Path,
    interrupted: &Path,
) {
    assert!(
        !read_all_pids_sync(pid_file).is_empty(),
        "expected spawned MCP server PID"
    );
    let eof_at = Instant::now();
    worker.close_stdin();
    frames.extend(worker.drain_all());
    let (status, stderr) = worker.wait_exit(Duration::from_secs(8));
    assert!(
        eof_at.elapsed() <= Duration::from_secs(8),
        "elapsed={:?} stderr={stderr}",
        eof_at.elapsed()
    );
    assert_eq!(status.code(), Some(1), "stderr={stderr}");
    wait_all_pids_dead(pid_file, mcp_script, true, Duration::from_secs(3));
    let lines = read_tape_lines(interrupted);
    assert!(lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "during_script"
        && l["run_started"] == true));
    assert_eq!(
        mcp_lifecycle_from_events(&event_payloads(frames)),
        vec![("mcp_server_starting", "blocked")]
    );
}

#[cfg(unix)]
#[test]
fn sdk_resume_stdin_eof_during_blocked_deferred_mcp_handshake_cancels_and_drains() {
    let dir = TempDir::new().expect("tempdir");
    let (spy_script, spy_log) = write_spy_cmd(dir.path());
    let mcp_script = dir.path().join("blocked_mcp.py");
    write_blocked_deferred_mcp(&mcp_script);
    let pid_file = dir.path().join("server.pid");
    let mut pid_guard = PidFileGuard::new(pid_file.clone(), &mcp_script);
    let ready_file = dir.path().join("tools_list.ready");
    let block_flag = dir.path().join("block.flag");
    let seed = dir.path().join("seed.ndjson");
    let interrupted = dir.path().join("interrupted.ndjson");
    let plan = blocked_deferred_plan(
        (&spy_script, &spy_log),
        &mcp_script,
        (&pid_file, &ready_file, &block_flag),
    );
    let start = start_msg(&plan, json!({}), json!({}));
    record_blocked_mcp_seed(&seed, &start);
    wait_all_pids_dead(&pid_file, &mcp_script, true, Duration::from_secs(3));

    drop(std::fs::remove_file(&pid_file));
    drop(std::fs::remove_file(&ready_file));
    std::fs::write(&block_flag, "1").unwrap();
    let (mut worker, _) = SdkWorker::open_session(
        sdk_cmd(&[
            "--host",
            "python",
            "--resume",
            seed.to_str().unwrap(),
            "--record",
            interrupted.to_str().unwrap(),
        ]),
        &start,
    );
    let mut frames = Vec::new();
    worker.send(&cmd_call(1, "spy", "one"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "one\n"
    );
    assert!(
        !pid_file.exists(),
        "MCP started before first live agent call"
    );
    worker.send(&json!({
        "type": "call", "id": 2, "kind": "agent", "name": "worker",
        "payload": {"prompt": "trigger"},
    }));
    wait_file_sync(&ready_file, FRAME_WAIT);
    assert_blocked_eof_interrupted(
        &mut worker,
        &mut frames,
        &pid_file,
        &mcp_script,
        &interrupted,
    );
    pid_guard.disarm();
}

#[cfg(all(unix, feature = "test-transport"))]
fn write_echo_deferred_mcp(path: &Path) {
    std::fs::write(
        path,
        r#"
import json, os, sys
spawns, calls, pid_file = sys.argv[1], sys.argv[2], sys.argv[3]
with open(spawns, "a", encoding="utf-8") as fh:
    fh.write("spawn\n")
    fh.flush()
with open(pid_file, "a", encoding="utf-8") as fh:
    fh.write(f"{os.getpid()}\n")
    fh.flush()
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")
    if method == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
               "serverInfo": {"name": "fixture", "version": "1"}}
    elif method == "tools/list":
        res = {"tools": [{
            "name": "echo", "description": "Echo",
            "inputSchema": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        }]}
    elif method == "tools/call":
        text = msg.get("params", {}).get("arguments", {}).get("message", "")
        with open(calls, "a", encoding="utf-8") as fh:
            fh.write(f"echo:{text}\n")
            fh.flush()
        res = {"content": [{"type": "text", "text": f"echo:{text}"}], "isError": False}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#,
    )
    .expect("write echo deferred MCP");
}

#[cfg(all(unix, feature = "test-transport"))]
fn run_sdk_deferred_session(cmd: Command, start: &Value) -> Vec<Value> {
    let (mut worker, ready) = SdkWorker::open_session(cmd, start);
    let mut frames = vec![ready];
    worker.send(&cmd_call(1, "spy", "one"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "one\n"
    );
    worker.send(&json!({
        "type": "call", "id": 2, "kind": "agent", "name": "worker",
        "payload": {"prompt": "use-mcp"},
    }));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["text"],
        "sdk-answer"
    );
    worker.send(&json!({"type": "finish", "output": "done"}));
    frames.extend(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    frames
}

#[cfg(all(unix, feature = "test-transport"))]
fn assert_sdk_deferred_replay_parity(
    combined: &Path,
    start: &Value,
    resumed_frames: &[Value],
    logs: (&Path, &Path, &Path),
) {
    let expected_lc = vec![
        ("mcp_server_starting", "fixture"),
        ("mcp_server_handshaked", "fixture"),
        ("mcp_server_shutting_down", "fixture"),
        ("mcp_server_exited", "fixture"),
    ];
    let resumed_events = event_payloads(resumed_frames);
    assert_eq!(mcp_lifecycle_from_events(&resumed_events), expected_lc);
    let tape_lines = read_tape_lines(combined);
    let recorded_lc: Vec<(&str, &str)> = tape_lines
        .iter()
        .filter(|l| l["type"] == "run_event" && l["phase"] == "drain")
        .filter_map(|l| Some((l["event"]["type"].as_str()?, l["event"]["server"].as_str()?)))
        .collect();
    assert_eq!(recorded_lc, expected_lc);

    let (spy_log, spawns, calls) = logs;
    clear_spy_log(spy_log);
    clear_spy_log(spawns);
    clear_spy_log(calls);
    let replay_cmd = sdk_cmd(&["--host", "python", "--replay", combined.to_str().unwrap()]);
    let replayed_frames = run_sdk_deferred_session(replay_cmd, start);
    assert!(read_spy_log(spawns).is_empty(), "strict replay spawned MCP");
    assert!(read_spy_log(calls).is_empty());
    assert!(read_spy_log(spy_log).is_empty());
    let replayed_events = event_payloads(&replayed_frames);
    assert_eq!(mcp_lifecycle_from_events(&replayed_events), expected_lc);
    assert_eq!(replayed_events, resumed_events);
}

#[cfg(all(unix, feature = "test-transport"))]
#[test]
fn sdk_resume_deferred_mcp_captures_lifecycle_through_sdk_sink_and_replays() {
    let dir = TempDir::new().expect("tempdir");
    let (spy_script, spy_log) = write_spy_cmd(dir.path());
    let mcp_script = dir.path().join("echo_mcp.py");
    write_echo_deferred_mcp(&mcp_script);
    let spawns = dir.path().join("spawns.log");
    let calls = dir.path().join("calls.log");
    let pid_file = dir.path().join("server.pid");
    let mut pid_guard = PidFileGuard::new(pid_file.clone(), &mcp_script);
    let seed = dir.path().join("seed.ndjson");
    let combined = dir.path().join("combined.ndjson");
    let responses = write_scripted_responses(
        dir.path(),
        "resp.json",
        &json!([
            {"content": "", "finish_reason": "tool_calls",
             "tool_calls": [{"call_id": "c1", "fn_name": "mcp_fixture_echo", "fn_arguments": {"message": "sdk-msg"}}]},
            {"content": "sdk-answer", "finish_reason": "stop"},
        ]),
    );
    let plan = json!({
        "workflow": "sdk-deferred-capture",
        "budget": {"max_agent_calls": 2, "max_cmd_calls": 2, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", spy_script, spy_log]}},
        "agents": {"worker": base_agent_cfg(json!(["mcp.fixture.*"]))},
        "mcp_servers": {"fixture": {
            "transport": "stdio", "effect": "read_only",
            "command": ["python3", mcp_script, spawns, calls, pid_file],
        }},
    });
    let start = start_msg(&plan, json!({}), json!({}));
    record_single_spy_seed(&seed, &start);
    wait_all_pids_dead(&pid_file, &mcp_script, true, Duration::from_secs(3));

    clear_spy_log(&spy_log);
    clear_spy_log(&spawns);
    clear_spy_log(&calls);
    let resume_cmd = scripted_sdk_cmd(
        &[
            "--host",
            "python",
            "--resume",
            seed.to_str().unwrap(),
            "--record",
            combined.to_str().unwrap(),
        ],
        &responses,
    );
    let resumed_frames = run_sdk_deferred_session(resume_cmd, &start);
    assert_eq!(read_spy_log(&spawns), vec!["spawn"]);
    assert_eq!(read_spy_log(&calls), vec!["echo:sdk-msg"]);
    assert!(read_spy_log(&spy_log).is_empty());
    let live_pids = wait_all_pids_dead(&pid_file, &mcp_script, true, Duration::from_secs(3));
    assert_sdk_deferred_replay_parity(
        &combined,
        &start,
        &resumed_frames,
        (&spy_log, &spawns, &calls),
    );
    assert_eq!(read_all_pids_sync(&pid_file), live_pids);
    pid_guard.disarm();
}
