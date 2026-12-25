//! Calls still open when the run ends.

mod cancel_grace;
mod order;

use super::*;

/// An OpenAI-style provider that holds its first connection until the test releases it.
struct HeldProvider {
    url: String,
    entered: std::sync::mpsc::Receiver<Instant>,
    release: Option<std::sync::mpsc::Sender<()>>,
    worker: Option<std::thread::JoinHandle<bool>>,
}

impl HeldProvider {
    /// If present, writes a first response immediately, then gates the next response.
    fn start(first: Option<Value>, held: Value) -> Self {
        Self::sequence(first, held, Vec::new())
    }

    fn sequence(first: Option<Value>, held: Value, rest: Vec<Value>) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind held provider");
        listener
            .set_nonblocking(true)
            .expect("bound provider accept");
        let url = format!(
            "http://{}/v1",
            listener.local_addr().expect("provider address")
        );
        let (entered_tx, entered) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            if let Some(first) = first {
                let Some(socket) = Self::accept(&listener, &released) else {
                    return false;
                };
                socket
                    .set_nonblocking(false)
                    .expect("read the first request");
                answer(socket, &first).expect("answer the first request");
            }
            let Some(socket) = Self::accept(&listener, &released) else {
                return false;
            };
            socket
                .set_nonblocking(false)
                .expect("read the held HTTP request");
            if entered_tx.send(Instant::now()).is_err()
                || released.recv_timeout(FRAME_WAIT).is_err()
            {
                return false;
            }
            answer(socket, &held).expect("answer the held request");
            for response in rest {
                let Some(socket) = Self::accept(&listener, &released) else {
                    return false;
                };
                socket
                    .set_nonblocking(false)
                    .expect("read the next request");
                if let Err(error) = answer(socket, &response) {
                    assert!(
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::UnexpectedEof
                        ),
                        "answer the next request: {error}"
                    );
                    return false;
                }
            }
            true
        });
        Self {
            url,
            entered,
            release: Some(release),
            worker: Some(worker),
        }
    }

    fn accept(
        listener: &std::net::TcpListener,
        released: &std::sync::mpsc::Receiver<()>,
    ) -> Option<std::net::TcpStream> {
        let deadline = Instant::now() + FRAME_WAIT;
        loop {
            match listener.accept() {
                Ok((socket, _)) => return Some(socket),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero()
                        || released.recv_timeout(left.min(Duration::from_millis(5)))
                            != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                    {
                        return None;
                    }
                },
                Err(error) => panic!("the held provider could not accept its request: {error}"),
            }
        }
    }

    fn release(&self) {
        self.release
            .as_ref()
            .expect("provider release sender")
            .send(())
            .expect("release the sibling's provider response");
    }

    fn finish(mut self) -> bool {
        self.worker
            .take()
            .expect("provider thread")
            .join()
            .expect("held provider thread")
    }
}

fn provider_tool(name: &str, arguments: &Value) -> Value {
    json!({
        "id": "held", "object": "chat.completion", "model": "m",
        "choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": null,
            "tool_calls": [{"id": "c1", "type": "function", "function": {
                "name": name, "arguments": arguments.to_string()}}]
        }}],
        "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6}
    })
}

impl Drop for HeldProvider {
    fn drop(&mut self) {
        drop(self.release.take());
        if let Some(worker) = self.worker.take()
            && let Err(error) = worker.join()
            && !std::thread::panicking()
        {
            std::panic::resume_unwind(error);
        }
    }
}

/// `helper` calls `callback.lookup` through `url` in its only turn.
fn cutoff_plan(url: &str, nested: bool) -> Value {
    let mut plan = callback_plan(None);
    let helper = &mut plan["agents"]["helper"];
    helper["base_url"] = json!(url);
    helper["headers"] = json!({"authorization": "Bearer fixture-key"});
    helper["policy"]["max_iterations"] = json!(1);
    let mut slow = helper.clone();
    if nested {
        let leaf = helper.clone();
        helper["allowed_tools"] = json!(["subagent.leaf"]);
        helper["policy"]["max_subagent_depth"] = json!(1);
        helper["policy"]["max_tool_calls"] = json!(2);
        plan["agents"]["leaf"] = leaf;
    }
    slow["allowed_tools"] = json!([]);
    plan["agents"]["slow"] = slow;
    plan
}

/// What a worker wrote after the host cancelled a queued call and ended the run while a
/// sibling's provider response was held until callback dispatch closed.
struct Cutoff {
    timeline: Vec<Value>,
    status: std::process::ExitStatus,
    stderr: String,
    released: bool,
}

impl Cutoff {
    fn position(&self, what: &str, matches: impl Fn(&Value) -> bool) -> usize {
        let found: Vec<_> = self
            .timeline
            .iter()
            .enumerate()
            .filter(|(_, frame)| matches(frame))
            .map(|(at, _)| at)
            .collect();
        let [at] = found.as_slice() else {
            panic!(
                "expected one {what}, got {}: {:?}",
                found.len(),
                self.timeline
            );
        };
        *at
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CutoffLog {
    CancelAccepted,
    CancelWithoutAgent,
    DispatchClosed,
    ReplyHeld,
    CallbackRefused,
    GraceExpired(OffsetDateTime),
    HubClosed,
    StdoutSaturated,
}

/// Reads the real worker's cutoff and callback refusal diagnostics over stderr.
fn dispatch_watching_worker(
    port: u16,
    worker_threads: Option<u8>,
) -> (
    Child,
    std::sync::mpsc::Receiver<CutoffLog>,
    std::thread::JoinHandle<String>,
) {
    require_test_transport();
    let mut command = sdk_command();
    if let Some(worker_threads) = worker_threads {
        command.env("TOKIO_WORKER_THREADS", worker_threads.to_string());
    }
    let child = command
        .env_remove("OPENAI_API_KEY")
        .env(
            "RUST_LOG",
            "orno_core::tool::callback=debug,orno_sdk_test=debug,orno::commands::run::sdk=debug",
        )
        .env("ORNO_TEST_SDK_REPLY_GATE", port.to_string())
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch Orno");
    watch_cutoff_logs(child)
}

fn watch_cutoff_logs(
    mut child: Child,
) -> (
    Child,
    std::sync::mpsc::Receiver<CutoffLog>,
    std::thread::JoinHandle<String>,
) {
    let stderr = BufReader::new(child.stderr.take().expect("SDK stderr"));
    let (observed, logs) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        for line in stderr.lines().map_while(Result::ok) {
            let log = if line.contains(r#""message":"SDK agent call cancelled""#)
                && line.contains(r#""sdk.call_id":2"#)
            {
                Some(CutoffLog::CancelAccepted)
            } else if line.contains(r#""message":"ignoring a cancel for no in-flight agent call""#)
                && line.contains(r#""sdk.call_id":99"#)
            {
                Some(CutoffLog::CancelWithoutAgent)
            } else if line.contains(r#""message":"callback dispatch closed""#) {
                Some(CutoffLog::DispatchClosed)
            } else if line.contains(r#""message":"SDK fixture holds reply""#) {
                Some(CutoffLog::ReplyHeld)
            } else if line
                .contains(r#""message":"cancelled SDK calls did not reply before the run ended""#)
            {
                let diagnostic: Value = serde_json::from_str(&line).expect("expiry diagnostic");
                Some(CutoffLog::GraceExpired(utc_timestamp(&diagnostic)))
            } else if line.contains(r#""message":"callback hub closed with calls pending""#)
                && line.contains(r#""pending":1"#)
            {
                Some(CutoffLog::HubClosed)
            } else if line.contains(r#""message":"callback host is gone""#)
                && line.contains(r#""tool.name":"callback.lookup""#)
            {
                Some(CutoffLog::CallbackRefused)
            } else if line.contains("SDK stdout queue is full")
                || line.contains("SDK event publication is waiting for stdout")
            {
                Some(CutoffLog::StdoutSaturated)
            } else {
                None
            };
            if let Some(log) = log {
                observed.send(log).ok();
            }
            text.push_str(&line);
            text.push('\n');
        }
        text
    });
    (child, logs, reader)
}

fn wait_for_closed_dispatch_and_held_reply(
    logs: &std::sync::mpsc::Receiver<CutoffLog>,
    child: &mut Child,
) {
    let expected = match next_dispatch_log(logs) {
        Ok(CutoffLog::DispatchClosed) => CutoffLog::ReplyHeld,
        Ok(CutoffLog::ReplyHeld) => CutoffLog::DispatchClosed,
        observed => stop_worker(
            child,
            format_args!(
                "expected dispatch closure and the debug reply-gate connection: {observed:?}"
            ),
        ),
    };
    expect_cutoff_log(logs, expected, child);
}

fn next_dispatch_log(
    logs: &std::sync::mpsc::Receiver<CutoffLog>,
) -> Result<CutoffLog, std::sync::mpsc::RecvTimeoutError> {
    let deadline = Instant::now() + FRAME_WAIT;
    loop {
        let log = logs.recv_timeout(deadline.saturating_duration_since(Instant::now()))?;
        if log != CutoffLog::CancelAccepted {
            return Ok(log);
        }
    }
}

fn expect_cutoff_log(
    logs: &std::sync::mpsc::Receiver<CutoffLog>,
    expected: CutoffLog,
    child: &mut Child,
) {
    match next_dispatch_log(logs) {
        Ok(observed) if observed == expected => {},
        observed if expected == CutoffLog::ReplyHeld => stop_worker(
            child,
            format_args!(
                "worker did not hold reply 2: {observed:?}. Build the worker with test-transport"
            ),
        ),
        observed => stop_worker(child, format_args!("expected {expected:?}: {observed:?}")),
    }
}

fn is_cutoff_sibling_finish(frame: &Value) -> bool {
    frame["type"] == "node_finished" && frame["node_id"] == "helper#1"
}

fn is_cutoff_leaf_failure(frame: &Value) -> bool {
    frame["type"] == "subagent_failed"
        && frame["parent_node_id"] == "helper#1"
        && frame["child_agent"] == "leaf"
}

fn frame_body(frame: Value) -> Value {
    if frame["type"] == "event" {
        frame["event"]["event"].clone()
    } else {
        frame
    }
}

fn start_cutoff_agent(stdin: &mut ChildStdin, timeout_secs: Option<u64>) {
    let mut payload = json!({"prompt": "who is ada?"});
    if let Some(timeout_secs) = timeout_secs {
        payload["timeout_secs"] = json!(timeout_secs);
    }
    send(
        stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "helper", "payload": payload}),
    );
}

fn send_cutoff_terminal(mut stdin: ChildStdin, terminal: &Value) {
    // Call 1 holds the only slot, so call 2 is still queued when its cancel arrives.
    let batch = format!("{}{terminal}\n", cutoff_cancel_batch());
    stdin
        .write_all(batch.as_bytes())
        .and_then(|()| stdin.flush())
        .expect("send call, cancel and terminal frame in one write");
}

fn cutoff_cancel_batch() -> String {
    let slow = json!({"type": "call", "id": 2, "kind": "agent", "name": "slow",
        "payload": {"prompt": "queued"}});
    format!("{slow}\n{}\n", cancel_frame(2))
}

fn start_cutoff_worker(
    child: &mut Child,
    stdin: &mut ChildStdin,
    frames: &Frames,
    start: impl FnOnce() -> Value,
) -> Vec<Value> {
    let mut timeline = Vec::new();
    let deadline = Instant::now() + FRAME_WAIT;
    let next = |timeline: &mut Vec<Value>, child: &mut Child| {
        frames
            .next_past_events_until(timeline, deadline)
            .unwrap_or_else(|err| stop_worker(child, format_args!("handshake failed: {err}")))
    };
    let ready = next(&mut timeline, child);
    assert_eq!(ready["type"], "ready", "{ready}");
    send(stdin, &start());
    let started = next(&mut timeline, child);
    assert_eq!(started["type"], "started", "{started}");
    timeline
}

fn fail_frame() -> Value {
    json!({"type": "fail", "message": "controlled failure"})
}

const PAYLOAD_BYTES: usize = 1024 * 1024;
const PAYLOAD_GATE: &str = "ORNO_TEST_SDK_STDOUT_PAYLOAD_GATE";

const BURST_TOOL_TURNS: u64 = 70;

fn burst_provider() -> HeldProvider {
    let state_response = |turn: u64| {
        let mut response = provider_tool("SetState", &json!({"key": "turn", "value": turn}));
        response["choices"][0]["message"]["tool_calls"][0]["id"] = json!(format!("state{turn}"));
        response
    };
    let mut responses: Vec<_> = (1..BURST_TOOL_TURNS).map(state_response).collect();
    responses.push(json!({
        "id": "last", "object": "chat.completion", "model": "m",
        "choices": [{"index": 0, "finish_reason": "stop", "message": {
            "role": "assistant", "content": "done"
        }}],
        "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6}
    }));
    HeldProvider::sequence(None, state_response(0), responses)
}

fn configure_burst_agent(agent: &mut Value, provider: &HeldProvider) {
    agent["base_url"] = json!(provider.url);
    agent["allowed_tools"] = json!(["SetState"]);
    agent["policy"]["max_iterations"] = json!(BURST_TOOL_TURNS + 1);
    agent["policy"]["max_tool_calls"] = json!(BURST_TOOL_TURNS);
    agent["policy"]["allow_context_writes"] = json!(true);
}

fn pause_at_payload_reply(
    child: &mut Child,
) -> (
    Frames,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (started, payload_started) = std::sync::mpsc::channel();
    let (resume_reading, resume) = std::sync::mpsc::channel();
    let frames = Frames::read_with_pause(
        BufReader::new(child.stdout.take().expect("SDK stdout")),
        Some(ReplyPause { started, resume }),
    );
    (frames, payload_started, resume_reading)
}

fn add_payload_command(plan: &mut Value, command_gate: &std::net::TcpListener) {
    let test = std::thread::current();
    let test_name = test.name().expect("test name");
    plan["commands"]["payload"] = json!({
        "argv": [std::env::current_exe().expect("test binary"), "--exact", test_name, "--nocapture"],
        "env": { PAYLOAD_GATE: command_gate.local_addr().expect("command gate address").to_string() }
    });
}

fn wait_for_payload_command(
    provider: &HeldProvider,
    command_gate: &std::net::TcpListener,
    child: &mut Child,
) -> std::net::TcpStream {
    provider
        .entered
        .recv_timeout(FRAME_WAIT)
        .unwrap_or_else(|error| {
            stop_worker(child, format_args!("provider never entered: {error}"))
        });
    let (_unused, accepting) = std::sync::mpsc::channel();
    let command = HeldProvider::accept(command_gate, &accepting)
        .unwrap_or_else(|| stop_worker(child, "command never entered its gate"));
    command.set_nonblocking(false).expect("open command gate");
    command
}

fn start_payload_reply(
    mut command: &std::net::TcpStream,
    payload_started: &std::sync::mpsc::Receiver<()>,
    child: &mut Child,
) {
    command.write_all(b"1").unwrap_or_else(|error| {
        stop_worker(child, format_args!("release large command reply: {error}"))
    });
    payload_started
        .recv_timeout(FRAME_WAIT)
        .unwrap_or_else(|error| {
            stop_worker(
                child,
                format_args!("large command reply never started: {error}"),
            )
        });
}

fn write_gated_command_payload(address: String) {
    // The worker runs this same test as its command executor's gated payload source.
    let mut gate = std::net::TcpStream::connect(address).expect("connect payload gate");
    gate.set_read_timeout(Some(FRAME_WAIT))
        .expect("bound payload gate");
    gate.read_exact(&mut [0]).expect("release payload");
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(&vec![b'x'; PAYLOAD_BYTES])
        .expect("write command payload");
    stdout.write_all(b"\n").expect("end command payload");
}

fn utc_timestamp(record: &Value) -> OffsetDateTime {
    OffsetDateTime::parse(
        record["timestamp"].as_str().expect("UTC timestamp"),
        &Rfc3339,
    )
    .expect("RFC 3339 timestamp")
}
