mod callback_tools;
mod cancel;
#[cfg(unix)]
mod commands;
mod cutoff;
mod frames;
mod held_call;
mod hooks;
#[cfg(unix)]
mod mcp_startup;
mod protocol;
mod start;
mod stdout_loss;
mod stream;

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use frames::{Frames, ReplyPause};
use held_call::{Ended, HeldCall};

fn read_message(stdout: &mut BufReader<ChildStdout>) -> Value {
    let mut line = String::new();
    assert!(stdout.read_line(&mut line).expect("read SDK stdout") > 0);
    serde_json::from_str(&line).expect("SDK message")
}

fn send(stdin: &mut ChildStdin, message: &Value) {
    writeln!(stdin, "{message}").expect("send SDK message");
}

fn read_past_events(stdout: &mut BufReader<ChildStdout>, events: &mut Vec<Value>) -> Value {
    loop {
        let message = read_message(stdout);
        if message["type"] != "event" {
            return message;
        }
        events.push(message["event"]["event"].clone());
    }
}

fn sdk_command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orno"));
    cmd.arg("sdk-run")
        .env_remove("ORNO_TEST_SCRIPTED_STREAM_GATE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    cmd
}

fn sdk() -> Child {
    sdk_command().spawn().expect("launch Orno")
}

fn start_frame(plan: &Value, secrets: &Value) -> Value {
    json!({"type": "start", "plan": plan, "env": {}, "secrets": secrets})
}

fn small_budget() -> Value {
    json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}})
}

/// What a worker that refused `start` wrote before exiting: its frames and stderr.
struct Refusal {
    frames: Vec<Value>,
    stderr: String,
}

/// Sends `start` to a fresh worker and expects it to exit without starting the
/// callback. A worker that starts anyway is disconnected so the test fails fast.
fn refused_start(start: &Value) -> Refusal {
    let mut child = sdk_command()
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    let mut stderr = child.stderr.take().expect("SDK stderr");
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(&mut stdin, start);
    let mut frames = Vec::new();
    let mut line = String::new();
    while stdout.read_line(&mut line).expect("read SDK stdout") > 0 {
        let frame: Value = serde_json::from_str(&line).expect("SDK message");
        line.clear();
        let started = frame["type"] == "started";
        frames.push(frame);
        if started {
            break;
        }
    }
    drop(stdin);
    for rest in stdout.lines() {
        frames.push(serde_json::from_str(&rest.expect("read SDK stdout")).expect("SDK message"));
    }
    let mut text = String::new();
    stderr.read_to_string(&mut text).expect("read SDK stderr");
    let status = child.wait().expect("wait for Orno");
    assert!(
        frames.iter().all(|frame| frame["type"] != "started"),
        "the worker started a run for {start}: {frames:?}"
    );
    assert!(!status.success(), "the worker accepted {start}");
    Refusal {
        frames,
        stderr: text,
    }
}

#[cfg(unix)]
fn write_mcp_discovery_fixture(path: &std::path::Path) {
    std::fs::write(
        path,
        r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg["method"] == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"first","version":"1"}}
    elif msg["method"] == "tools/list":
        result = {"tools":[]}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"result":result}), flush=True)
"#,
    )
    .unwrap();
}

#[cfg(not(feature = "test-transport"))]
fn require_test_transport() {
    panic!(
        "this test needs a worker with the test hooks: run with `--features test-transport` (or `--all-features`)"
    );
}

#[cfg(feature = "test-transport")]
fn require_test_transport() {}

fn stream_plan() -> Value {
    json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "agents": {"helper": {
            "model": "m", "provider": "openai", "allowed_tools": [],
            "policy": {"max_iterations": 1, "max_total_tokens": 100_000,
                "max_tool_calls": 1, "max_subagent_depth": 0,
                "allow_mutations": false, "allow_network": false,
                "max_parse_retries": 0}
        }}
    })
}

/// A worker on the scripted transport whose model gives `response` to agent `helper`.
struct StreamWorker {
    child: Child,
    stdin: ChildStdin,
    frames: Frames,
}

impl StreamWorker {
    /// With `gate`, the scripted model connects there before its first delta and waits for one byte.
    fn start(
        dir: &std::path::Path,
        plan: &Value,
        response: &Value,
        secrets: &Value,
        gate: Option<&str>,
    ) -> Self {
        Self::spawn(
            Self::command(dir, response, gate),
            &start_frame(plan, secrets),
            Frames::read,
        )
    }

    fn command(dir: &std::path::Path, response: &Value, gate: Option<&str>) -> Command {
        require_test_transport();
        let tape = dir.join("responses.json");
        std::fs::write(&tape, json!([response]).to_string()).expect("write scripted reply");
        let mut cmd = sdk_command();
        cmd.current_dir(dir)
            .env_remove("OPENAI_API_KEY")
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", &tape);
        if let Some(gate) = gate {
            cmd.env("ORNO_TEST_SCRIPTED_STREAM_GATE", gate);
        }
        cmd
    }

    fn spawn(
        mut cmd: Command,
        start: &Value,
        read_frames: impl FnOnce(BufReader<ChildStdout>) -> Frames,
    ) -> Self {
        let mut child = cmd.spawn().expect("launch Orno");
        let mut stdin = child.stdin.take().expect("SDK stdin");
        let frames = read_frames(BufReader::new(child.stdout.take().expect("SDK stdout")));
        let next = || {
            frames
                .next_until(Instant::now() + FRAME_WAIT)
                .expect("SDK handshake frame")
        };
        assert_eq!(next()["type"], "ready");
        send(&mut stdin, start);
        assert_eq!(next()["type"], "started");
        Self {
            child,
            stdin,
            frames,
        }
    }

    fn call_helper(&mut self, stream: bool) {
        let mut call = json!({"type": "call", "id": 41, "kind": "agent", "name": "helper",
            "payload": {"prompt": "Tell me the answer."}});
        if stream {
            call["stream"] = json!(true);
        }
        send(&mut self.stdin, &call);
    }

    fn next(&self) -> Value {
        self.frames
            .next_until(Instant::now() + FRAME_WAIT)
            .expect("SDK frame")
    }

    /// Appends frames to `timeline` up to and including the first `reply`.
    fn read_through_reply(&self, timeline: &mut Vec<Value>) {
        loop {
            let frame = self.next();
            let is_reply = frame["type"] == "reply";
            assert_ne!(frame["type"], "finished", "{frame}");
            timeline.push(frame);
            if is_reply {
                return;
            }
        }
    }

    /// Finishes the run and returns `timeline` with every later frame.
    fn finish(mut self, mut timeline: Vec<Value>) -> Vec<Value> {
        send(&mut self.stdin, &json!({"type": "finish"}));
        let deadline = Instant::now() + FRAME_WAIT;
        let rest = self
            .frames
            .rest(deadline)
            .unwrap_or_else(|err| stop_worker(&mut self.child, err));
        timeline.extend(rest);
        drop(self.stdin);
        assert!(
            wait_for_worker(&mut self.child, deadline).success(),
            "{timeline:?}"
        );
        timeline
    }
}

fn only_sdk_frame<'a>(timeline: &'a [Value], kind: &str, event: bool) -> (usize, &'a Value) {
    let mut matching = timeline
        .iter()
        .enumerate()
        .map(|(at, frame)| {
            (
                at,
                if event {
                    &frame["event"]["event"]
                } else {
                    frame
                },
            )
        })
        .filter(|(_, payload)| payload["type"] == kind);
    let matched = matching
        .next()
        .unwrap_or_else(|| panic!("missing {kind}: {timeline:?}"));
    assert!(matching.next().is_none(), "duplicate {kind}: {timeline:?}");
    matched
}

/// Agent `helper` may call `callback.lookup`, optionally with its own `timeout_secs`.
fn callback_plan(timeout_secs: Option<u64>) -> Value {
    let mut lookup = json!({
        "description": "Look a user up by name.",
        "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}},
        "effect": "read_only"
    });
    if let Some(secs) = timeout_secs {
        lookup["timeout_secs"] = json!(secs);
    }
    json!({
        "budget": {"max_agent_calls": 2, "timeout_secs": 30},
        "agents": {"helper": {
            "model": "m", "provider": "openai", "allowed_tools": ["callback.lookup"],
            "policy": {"max_iterations": 2, "max_total_tokens": 100_000,
                "max_tool_calls": 1, "max_subagent_depth": 0,
                "allow_mutations": false, "allow_network": false,
                "max_parse_retries": 0}
        }},
        "callback_tools": {"lookup": lookup}
    })
}

/// An SDK worker in `dir` whose scripted model makes `helper` say `first_text` while it calls
/// `callback.lookup` once, then answer `done`.
fn scripted_lookup_command(dir: &std::path::Path, first_text: &str) -> Command {
    require_test_transport();
    let tape = dir.join("responses.json");
    let replies = json!([
        {"content": first_text, "finish_reason": "tool_calls", "tool_calls": [
            {"call_id": "c1", "fn_name": "callback_lookup", "fn_arguments": {"q": "ada"}}
        ]},
        {"content": "done", "finish_reason": "stop"}
    ]);
    std::fs::write(&tape, replies.to_string()).expect("write scripted replies");
    let mut cmd = sdk_command();
    cmd.current_dir(dir)
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &tape);
    cmd
}

fn callback_worker(dir: &std::path::Path) -> Child {
    callback_command(dir).spawn().expect("launch Orno")
}

fn callback_command(dir: &std::path::Path) -> Command {
    scripted_lookup_command(dir, "")
}

fn start_pending_callback(
    stdin: &mut ChildStdin,
    plan: &Value,
    secrets: &Value,
    mut next: impl FnMut(&mut Vec<Value>) -> Value,
) -> (Value, Vec<Value>) {
    let mut events = Vec::new();
    let ready = next(&mut events);
    assert_eq!(ready["type"], "ready", "{ready}");
    let mut start = start_frame(plan, secrets);
    start["max_parallel"] = json!(1);
    send(stdin, &start);
    let started = next(&mut events);
    assert_eq!(started["type"], "started", "{started}");
    send(
        stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "helper",
            "payload": {"prompt": "who is ada?"}}),
    );
    let tool_call = next(&mut events);
    assert_eq!(tool_call["type"], "tool_call", "{tool_call}");
    (tool_call, events)
}

/// How long a cancel test waits for the worker's next frame before failing.
const FRAME_WAIT: Duration = Duration::from_secs(10);

fn stop_worker(child: &mut Child, problem: impl std::fmt::Display) -> ! {
    drop(child.kill());
    child.wait().expect("reap Orno");
    panic!("{problem}");
}

fn wait_for_worker(child: &mut Child, deadline: Instant) -> std::process::ExitStatus {
    loop {
        if let Some(status) = child.try_wait().expect("wait for Orno") {
            return status;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            stop_worker(child, "the worker did not exit after closing stdout");
        }
        std::thread::sleep(left.min(Duration::from_millis(10)));
    }
}

fn cancel_frame(id: u64) -> Value {
    json!({"type": "cancel", "id": id})
}

fn queued_agent_frame(id: u64) -> Value {
    json!({"type": "call", "id": id, "kind": "agent", "name": "helper",
        "payload": {"prompt": "queued"}})
}

fn finish_frame() -> Value {
    json!({"type": "finish"})
}

fn assert_cancelled_reply(reply: &Value) {
    assert_eq!(reply["type"], "reply", "{reply}");
    assert_eq!(reply["id"], 1, "{reply}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "cancelled", "{reply}");
    assert_eq!(reply["value"]["node_id"], "helper#1", "{reply}");
}

fn assert_queued_cancel_lifecycle(events: &[Value], node_id: &str) -> usize {
    let queued: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event["node_id"] == node_id)
        .collect();
    let [(_, started), (finished_at, finished)] = queued.as_slice() else {
        panic!(
            "expected one start and one finish for {node_id}, got {} events",
            queued.len()
        );
    };
    assert_eq!(started["type"], "node_started", "{started}");
    assert_eq!(finished["type"], "node_finished", "{finished}");
    assert_eq!(finished["ok"], false, "{finished}");
    assert_eq!(
        finished["failure"],
        json!({"kind": "cancelled", "reason": "cancelled by the embedder"})
    );
    *finished_at
}

/// The worker's exit status, or `None` after killing it once `limit` passed.
fn exit_within(child: &mut Child, limit: Duration) -> Option<std::process::ExitStatus> {
    exit_within_while(child, limit, || {})
}

fn exit_within_while(
    child: &mut Child,
    limit: Duration,
    mut while_running: impl FnMut(),
) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().expect("try waiting for Orno") {
            return Some(status);
        }
        if Instant::now() >= deadline {
            child.kill().expect("stop the hung worker");
            child.wait().expect("reap Orno");
            return None;
        }
        while_running();
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The worker's stderr, read on a thread so a chatty worker never blocks on a full pipe.
struct StderrReader(std::sync::mpsc::Receiver<String>);

impl StderrReader {
    fn start(child: &mut Child) -> Self {
        let mut stderr = child.stderr.take().expect("SDK stderr");
        let (done, text) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut text = String::new();
            if let Err(error) = stderr.read_to_string(&mut text) {
                text = format!("{text}<reading stderr failed: {error}>");
            }
            // The test may have stopped waiting; nobody is left to tell.
            drop(done.send(text));
        });
        Self(text)
    }

    /// Everything written to stderr; bounded, since a grandchild of a killed worker may still hold the pipe.
    fn text(self) -> String {
        self.0
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| "<stderr still open 5 s after the worker exited>".to_string())
    }
}

/// Reads one HTTP request from `socket` and answers it with `body`.
fn answer(mut socket: std::net::TcpStream, body: &Value) -> std::io::Result<()> {
    socket.set_read_timeout(Some(FRAME_WAIT))?;
    let mut reader = BufReader::new(&mut socket);
    let mut length = 0;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header == "\r\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().expect("content length");
        }
    }
    let mut request = vec![0; length];
    reader.read_exact(&mut request)?;
    let body = body.to_string();
    write!(
        socket,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

#[cfg(unix)]
struct ReapedCommandWorker {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
}

#[cfg(unix)]
impl ReapedCommandWorker {
    fn start() -> (Self, Frames) {
        let mut worker = Self {
            child: Some(sdk()),
            stdin: None,
        };
        let child = worker.child.as_mut().expect("SDK worker");
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("SDK output");
        worker.stdin = stdin;
        (worker, Frames::read(BufReader::new(stdout)))
    }

    fn send(&mut self, frame: &Value) {
        send(self.stdin.as_mut().expect("SDK input"), frame);
    }

    fn wait(&mut self, until: Instant) -> std::process::ExitStatus {
        let status = reap_command_worker(self.child.as_mut().expect("SDK worker"), until)
            .expect("wait for SDK worker")
            .expect("SDK worker exited");
        drop(self.child.take());
        status
    }
}

#[cfg(unix)]
impl Drop for ReapedCommandWorker {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let Some(mut child) = self.child.take() else {
            return;
        };
        let graceful = reap_command_worker(&mut child, Instant::now() + Duration::from_secs(2));
        if matches!(graceful, Ok(Some(_))) {
            return;
        }
        let kill = child.kill();
        let forced = reap_command_worker(&mut child, Instant::now() + FRAME_WAIT);
        if !matches!((&graceful, &kill, &forced), (Ok(None), Ok(()), Ok(Some(_)))) {
            let error = format!(
                "SDK worker {} cleanup failed: graceful reap {graceful:?}, kill {kill:?}, forced reap {forced:?}",
                child.id()
            );
            if std::thread::panicking() {
                // Fallible output keeps an existing panic from becoming a double panic.
                drop(writeln!(std::io::stderr(), "{error}"));
            } else {
                panic!("{error}");
            }
        }
    }
}

#[cfg(unix)]
fn reap_command_worker(
    child: &mut Child,
    until: Instant,
) -> std::io::Result<Option<std::process::ExitStatus>> {
    loop {
        let status = child.try_wait()?;
        let remaining = until.saturating_duration_since(Instant::now());
        if status.is_some() || remaining.is_zero() {
            return Ok(status);
        }
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

fn raw_sdk_input(frames: &[Value]) -> std::process::Output {
    let mut input = Vec::new();
    for frame in frames {
        writeln!(input, "{frame}").expect("encode client frame");
    }
    assert_cmd::Command::from_std(sdk_command())
        .timeout(Duration::from_secs(6))
        .write_stdin(input)
        .output()
        .expect("run raw SDK worker")
}

fn assert_sdk_decode_refusal(
    output: &std::process::Output,
    frame_kind: &str,
    expected_field: &str,
    markers: [&str; 2],
) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stdout}\n{stderr}");
    assert!(output.stdout.len() < 8 * 1024, "oversized SDK stdout");
    assert!(output.stderr.len() < 8 * 1024, "oversized SDK stderr");
    for marker in markers {
        assert!(!stdout.contains(marker), "raw marker appeared in stdout");
        assert!(!stderr.contains(marker), "raw marker appeared in stderr");
    }
    let diagnostic = format!("{stdout}\n{stderr}").to_ascii_lowercase();
    for part in [
        "invalid",
        "data",
        frame_kind,
        expected_field,
        "line",
        "column",
    ] {
        assert!(diagnostic.contains(part), "missing {part}: {diagnostic}");
    }
}
