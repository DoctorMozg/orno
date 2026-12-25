#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Spawned-worker NDJSON protocol integration suite for SDK tape recording,
//! strict offline replay, resume, pre-start refusals, backpressure, and
//! bounded signal teardown.

mod backpressure;
#[cfg(feature = "test-transport")]
mod budget;
#[cfg(unix)]
mod deferred_mcp;
#[cfg(all(unix, feature = "test-transport"))]
mod interruption;
mod refusals;
mod replay;
mod resume;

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

#[cfg(unix)]
fn send_sigterm(pid: u32) {
    let mut cmd = Command::new("kill");
    cmd.args(["-TERM", &pid.to_string()]);
    let (status, _, stderr) = run_command_bounded(cmd, CLEANUP_WAIT);
    assert!(status.success(), "kill -TERM {pid} failed: {stderr}");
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
