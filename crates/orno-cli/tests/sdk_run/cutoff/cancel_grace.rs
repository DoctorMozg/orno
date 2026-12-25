//! The grace period of cancelled calls while stdout is blocked.

use super::*;

const GRACE_EARLIEST_EXPIRY: Duration = Duration::from_millis(1850);
const GRACE_LATEST_EXPIRY: Duration = Duration::from_millis(2750);

#[test]
fn cancel_grace_expires_with_stdout_paused_on_finish() {
    assert_cancel_grace_with_paused_stdout(&finish_frame(), true, false);
}

#[test]
fn cancel_grace_expires_with_stdout_paused_on_fail() {
    assert_cancel_grace_with_paused_stdout(&fail_frame(), false, false);
}

#[test]
fn cancel_grace_starts_with_stdout_already_blocked_on_finish() {
    assert_cancel_grace_with_paused_stdout(&finish_frame(), true, true);
}

#[test]
fn cancel_grace_starts_with_stdout_already_blocked_on_fail() {
    assert_cancel_grace_with_paused_stdout(&fail_frame(), false, true);
}

#[test]
fn cancel_grace_retains_a_nested_refusal_during_event_backpressure() {
    if let Ok(address) = std::env::var(PAYLOAD_GATE) {
        write_gated_command_payload(address);
        return;
    }
    let burst = burst_provider();
    let (mut paused, stdin) = start_paused_sdk(Some(&burst));
    let sent = paused.send_terminal(stdin, &finish_frame(), true);
    let (mut held, _) = paused.gate.accept().expect("cancel reply gate connected");

    paused.provider.release();
    expect_cutoff_log(&paused.logs, CutoffLog::CallbackRefused, &mut paused.child);
    burst.release();
    expect_cutoff_log(&paused.logs, CutoffLog::StdoutSaturated, &mut paused.child);
    let (expired, hub_closed) =
        observe_grace_and_hub_close(&paused.logs, sent, sent + GRACE_LATEST_EXPIRY);
    assert!(expired.is_some() && hub_closed, "{expired:?}, {hub_closed}");

    paused.resume_reading.send(()).expect("resume stdout");
    held.write_all(b"1").expect("release cancel reply gate");
    let raw = paused
        .frames
        .rest(Instant::now() + FRAME_WAIT)
        .unwrap_or_else(|error| stop_worker(&mut paused.child, error));
    let status = wait_for_worker(&mut paused.child, Instant::now() + FRAME_WAIT);
    let ended = Cutoff {
        timeline: raw.into_iter().map(frame_body).collect(),
        status,
        stderr: paused.stderr.join().expect("stderr reader"),
        released: paused.provider.finish(),
    };
    assert!(ended.status.success(), "{}", ended.stderr);
    let root = ended.position("helper finish", is_cutoff_sibling_finish);
    assert_eq!(ended.timeline[root]["failure"]["kind"], "executor_error");
    let leaf = ended.position("leaf failure", is_cutoff_leaf_failure);
    let run = ended.position("run finish", |frame| frame["type"] == "run_finished");
    assert!(leaf < root && root < run, "{leaf}, {root}, {run}");
    let finished = ended.timeline.last().expect("finished frame");
    assert_eq!(finished["type"], "finished");
    assert_eq!(finished["ok"], true);
}

fn assert_cancel_grace_with_paused_stdout(terminal: &Value, ok: bool, block_before_terminal: bool) {
    if let Ok(address) = std::env::var(PAYLOAD_GATE) {
        write_gated_command_payload(address);
        return;
    }

    let (mut paused, stdin) = start_paused_sdk(None);
    let terminal_sent = paused.send_terminal(stdin, terminal, block_before_terminal);
    let PausedSdk {
        mut child,
        logs,
        stderr,
        frames,
        provider,
        gate,
        resume_reading,
        ..
    } = paused;
    let (mut held, _) = gate.accept().unwrap_or_else(|error| {
        stop_worker(&mut child, format_args!("accept reply relay: {error}"))
    });
    provider.release();

    // Keep stdout paused while the released sibling starts emitting events.
    let deadline = terminal_sent + GRACE_LATEST_EXPIRY;
    let provider_answered = provider.finish() && terminal_sent.elapsed() < GRACE_EARLIEST_EXPIRY;
    let (expired, hub_closed) = observe_grace_and_hub_close(&logs, terminal_sent, deadline);
    resume_reading.send(()).expect("resume stdout");
    held.write_all(b"1").unwrap_or_else(|error| {
        stop_worker(
            &mut child,
            format_args!("release gated cancel reply: {error}"),
        )
    });
    let raw = frames
        .rest(Instant::now() + FRAME_WAIT)
        .unwrap_or_else(|error| stop_worker(&mut child, error));
    let status = wait_for_worker(&mut child, Instant::now() + FRAME_WAIT);
    let stderr = stderr.join().expect("stderr reader");
    assert!(
        provider_answered,
        "the sibling provider did not answer before grace expiry"
    );
    let sibling_response_at = assert_paused_stdout_frames(&raw, ok);
    assert_eq!(status.success(), ok, "{stderr}");
    assert_paused_grace_expiry(expired, hub_closed, sibling_response_at, &stderr);
}

struct PausedSdk {
    child: Child,
    logs: std::sync::mpsc::Receiver<CutoffLog>,
    stderr: std::thread::JoinHandle<String>,
    frames: Frames,
    provider: HeldProvider,
    gate: std::net::TcpListener,
    command: std::net::TcpStream,
    payload_started: std::sync::mpsc::Receiver<()>,
    resume_reading: std::sync::mpsc::Sender<()>,
}

impl PausedSdk {
    fn send_terminal(
        &mut self,
        mut stdin: ChildStdin,
        terminal: &Value,
        block_before_terminal: bool,
    ) -> Instant {
        if !block_before_terminal {
            let sent = Instant::now();
            send_cutoff_terminal(stdin, terminal);
            wait_for_closed_dispatch_and_held_reply(&self.logs, &mut self.child);
            start_payload_reply(&self.command, &self.payload_started, &mut self.child);
            return sent;
        }

        stdin
            .write_all(cutoff_cancel_batch().as_bytes())
            .and_then(|()| stdin.flush())
            .expect("send call and cancel");
        match self.logs.recv_timeout(FRAME_WAIT) {
            Ok(CutoffLog::CancelAccepted) => {},
            observed => stop_worker(
                &mut self.child,
                format_args!("cancel was not accepted: {observed:?}"),
            ),
        }
        expect_cutoff_log(&self.logs, CutoffLog::ReplyHeld, &mut self.child);
        start_payload_reply(&self.command, &self.payload_started, &mut self.child);
        let sent = Instant::now();
        send(&mut stdin, terminal);
        drop(stdin);
        match self.logs.recv_timeout(GRACE_EARLIEST_EXPIRY) {
            Ok(CutoffLog::DispatchClosed) => {},
            observed => stop_worker(
                &mut self.child,
                format_args!(
                    "callback dispatch did not close while stdout was blocked: {observed:?}"
                ),
            ),
        }
        sent
    }
}

fn start_paused_sdk(burst: Option<&HeldProvider>) -> (PausedSdk, ChildStdin) {
    let lookup = provider_tool("callback_lookup", &json!({"q": "ada"}));
    let first = burst
        .is_some()
        .then(|| provider_tool("subagent_leaf", &json!({"prompt": "find Ada"})));
    let provider = HeldProvider::start(first, lookup.clone());
    let unanswered = HeldProvider::start(None, lookup);
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind reply gate");
    gate.set_nonblocking(true)
        .expect("accept after the relay signals");
    let port = gate.local_addr().expect("reply gate address").port();
    let command_gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind command gate");
    command_gate
        .set_nonblocking(true)
        .expect("bound command gate");
    let mut plan = paused_stdout_plan(&provider, &unanswered, &command_gate, burst.is_some());
    if let Some(burst) = burst {
        plan["agents"]["burst"] = plan["agents"]["helper"].clone();
        configure_burst_agent(&mut plan["agents"]["burst"], burst);
        plan["budget"]["max_agent_calls"] = json!(4);
    }
    let (mut child, logs, stderr) = dispatch_watching_worker(port, Some(1));
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let (frames, payload_started, resume_reading) = pause_at_payload_reply(&mut child);
    start_cutoff_worker(&mut child, &mut stdin, &frames, || {
        let mut start = start_frame(&plan, &json!({}));
        start["max_parallel"] = json!(if burst.is_some() { 4 } else { 3 });
        start
    });
    start_unanswered_callback(unanswered, &mut stdin, &frames, &mut child);
    start_cutoff_agent(&mut stdin, None);
    if let Some(burst) = burst {
        start_burst_agent(&mut stdin, &mut child, burst);
    }
    send(
        &mut stdin,
        &json!({"type": "call", "id": 3, "kind": "cmd", "name": "payload", "payload": {}}),
    );
    let command = wait_for_payload_command(&provider, &command_gate, &mut child);
    (
        PausedSdk {
            child,
            logs,
            stderr,
            frames,
            provider,
            gate,
            command,
            payload_started,
            resume_reading,
        },
        stdin,
    )
}

fn start_burst_agent(stdin: &mut ChildStdin, child: &mut Child, burst: &HeldProvider) {
    send(
        stdin,
        &json!({"type": "call", "id": 5, "kind": "agent", "name": "burst", "payload": {"prompt": "burst"}}),
    );
    burst
        .entered
        .recv_timeout(FRAME_WAIT)
        .unwrap_or_else(|error| {
            stop_worker(child, format_args!("burst provider never entered: {error}"))
        });
}

fn paused_stdout_plan(
    provider: &HeldProvider,
    unanswered: &HeldProvider,
    command_gate: &std::net::TcpListener,
    nested: bool,
) -> Value {
    let mut plan = cutoff_plan(&provider.url, nested);
    let waiting = if nested { "leaf" } else { "helper" };
    plan["agents"]["waiting"] = plan["agents"][waiting].clone();
    plan["agents"]["waiting"]["base_url"] = json!(unanswered.url);
    plan["budget"]["max_agent_calls"] = json!(3);
    add_payload_command(&mut plan, command_gate);
    plan
}

fn assert_paused_grace_expiry(
    expired: Option<(Duration, OffsetDateTime)>,
    hub_closed: bool,
    sibling_response_at: OffsetDateTime,
    stderr: &str,
) {
    let Some((elapsed, expiry_at)) = expired else {
        panic!("cancel grace did not expire while stdout was paused\n{stderr}");
    };
    assert!(
        (GRACE_EARLIEST_EXPIRY..=GRACE_LATEST_EXPIRY).contains(&elapsed),
        "cancel grace did not expire around 2 s while stdout was paused: {expired:?}\n{stderr}"
    );
    assert!(
        sibling_response_at < expiry_at,
        "sibling event started at {sibling_response_at}, after grace expired at {expiry_at}"
    );
    assert!(
        hub_closed,
        "the sent callback still waited when stdout resumed:\n{stderr}"
    );
}

fn start_unanswered_callback(
    provider: HeldProvider,
    stdin: &mut ChildStdin,
    frames: &Frames,
    child: &mut Child,
) {
    send(
        stdin,
        &json!({"type": "call", "id": 4, "kind": "agent", "name": "waiting",
        "payload": {"prompt": "await the host"}}),
    );
    provider
        .entered
        .recv_timeout(FRAME_WAIT)
        .unwrap_or_else(|error| {
            stop_worker(
                child,
                format_args!("callback provider never entered: {error}"),
            )
        });
    provider.release();
    let callback = frames
        .next_past_events_until(&mut Vec::new(), Instant::now() + FRAME_WAIT)
        .unwrap_or_else(|error| stop_worker(child, format_args!("no callback frame: {error}")));
    assert_eq!(callback["type"], "tool_call", "{callback}");
    assert_eq!(callback["agent_node_id"], "waiting#1", "{callback}");
    assert!(provider.finish());
}

fn observe_grace_and_hub_close(
    logs: &std::sync::mpsc::Receiver<CutoffLog>,
    terminal: Instant,
    deadline: Instant,
) -> (Option<(Duration, OffsetDateTime)>, bool) {
    let mut expired = None;
    while let Ok(log) = logs.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        match log {
            CutoffLog::GraceExpired(at) => expired = Some((terminal.elapsed(), at)),
            CutoffLog::HubClosed => return (expired, true),
            _ => {},
        }
    }
    (expired, false)
}

fn assert_paused_stdout_frames(raw: &[Value], ok: bool) -> OffsetDateTime {
    let final_frame = raw.last().expect("final frame");
    assert_eq!(final_frame["type"], "finished");
    assert_eq!(final_frame["ok"], ok);
    if !ok {
        assert!(
            final_frame["error"]
                .as_str()
                .is_some_and(|error| error.contains("controlled failure")),
            "{final_frame}"
        );
    }
    let mut sequences = raw
        .iter()
        .filter(|frame| frame["type"] == "event")
        .map(|frame| frame["event"]["seq"].as_u64().expect("event sequence"));
    let first = sequences.next().expect("events precede the final frame");
    assert!(
        sequences
            .zip(first + 1..)
            .all(|(actual, expected)| actual == expected)
    );
    let payloads: Vec<_> = raw
        .iter()
        .filter(|frame| frame["type"] == "reply" && frame["id"] == 3)
        .collect();
    let [reply] = payloads.as_slice() else {
        panic!("expected one payload reply, received {}", payloads.len());
    };
    assert_eq!(reply["ok"], true);
    let stdout = reply["value"]["stdout"].as_str().expect("command stdout");
    assert!(
        stdout
            .lines()
            .any(|line| line.len() == PAYLOAD_BYTES && line.bytes().all(|byte| byte == b'x'))
    );
    let sibling = raw
        .iter()
        .find(|frame| {
            frame["event"]["event"]["type"] == "llm_response_received"
                && frame["event"]["event"]["node_id"] == "helper#1"
        })
        .expect("sibling LLM response event");
    utc_timestamp(&sibling["event"])
}
