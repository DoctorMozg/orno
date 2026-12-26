//! The order of replies and events around the cutoff.

use super::*;

fn is_cutoff_sibling_timeout(frame: &Value) -> bool {
    frame["type"] == "node_timed_out" && frame["node_id"] == "helper#1"
}

/// Observe worker output with the confirmed cancelled reply still gated.
fn assert_cutoff_sibling_stays_pending(
    frames: &Frames,
    child: &mut Child,
    timeline: &mut Vec<Value>,
    until: Instant,
) {
    loop {
        match frames
            .0
            .recv_timeout(until.saturating_duration_since(Instant::now()))
        {
            Ok(Ok(Some(frame))) => {
                let frame = frame_body(frame);
                if is_cutoff_sibling_finish(&frame)
                    || is_cutoff_sibling_timeout(&frame)
                    || is_cutoff_leaf_failure(&frame)
                    || frame["type"] == "reply" && frame["id"] == 2
                    || frame["type"] == "tool_call"
                    || frame["type"] == "hook"
                {
                    stop_worker(
                        child,
                        format_args!("premature frame while cancel reply was held: {frame}"),
                    );
                }
                timeline.push(frame);
            },
            Ok(Ok(None)) => stop_worker(child, "worker closed stdout during settlement"),
            Ok(Err(error)) => stop_worker(child, error),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return,
            Err(err) => stop_worker(
                child,
                format_args!("worker lost stdout during settlement: {err}"),
            ),
        }
    }
}

/// Holds `helper#1` in its provider request, then writes queued call 2 to `slow`, its
/// cancel and `terminal` in one write and releases the provider once dispatch closed.
fn cancel_then_cutoff(
    terminal: &Value,
    timeout_secs: Option<u64>,
    nested: bool,
    before_dispatch_hook: bool,
) -> Cutoff {
    let first = nested.then(|| provider_tool("subagent_leaf", &json!({"prompt": "find Ada"})));
    let provider = HeldProvider::start(
        first,
        provider_tool("callback_lookup", &json!({"q": "ada"})),
    );
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind reply gate");
    gate.set_nonblocking(true)
        .expect("accept only after the gate signals");
    let port = gate.local_addr().expect("reply gate address").port();
    let (mut child, logs, stderr_reader) = dispatch_watching_worker(port, None);
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut timeline = start_cutoff_worker(&mut child, &mut stdin, &frames, || {
        cutoff_start_frame(&provider.url, nested, before_dispatch_hook)
    });
    start_cutoff_agent(&mut stdin, timeout_secs);
    let provider_entered = provider
        .entered
        .recv_timeout(FRAME_WAIT)
        .unwrap_or_else(|err| {
            stop_worker(
                &mut child,
                format_args!("helper#1 never reached the provider: {err}"),
            )
        });
    send_cutoff_terminal(stdin, terminal);
    wait_for_closed_dispatch_and_held_reply(&logs, &mut child);
    let (mut held, _) = gate.accept().unwrap_or_else(|error| {
        stop_worker(
            &mut child,
            format_args!("the acknowledged reply gate did not connect: {error}"),
        )
    });
    provider.release();
    if before_dispatch_hook {
        wait_for_cutoff_model_response(&frames, &mut child, &mut timeline);
    } else {
        expect_cutoff_log(&logs, CutoffLog::CallbackRefused, &mut child);
    }
    // The worker checks the deadline before refusing the callback and starts it before provider entry.
    let until = timeout_secs.map_or_else(
        || Instant::now() + Duration::from_millis(250),
        |seconds| provider_entered + Duration::from_secs(seconds) + Duration::from_millis(150),
    );
    assert_cutoff_sibling_stays_pending(&frames, &mut child, &mut timeline, until);
    held.write_all(b"1").expect("release the cancelled reply");
    let rest = frames
        .rest(Instant::now() + FRAME_WAIT)
        .unwrap_or_else(|err| stop_worker(&mut child, err));
    let status = wait_for_worker(&mut child, Instant::now() + FRAME_WAIT);
    timeline.extend(rest.into_iter().map(frame_body));
    Cutoff {
        timeline,
        status,
        stderr: stderr_reader.join().expect("stderr reader thread"),
        released: provider.finish(),
    }
}

fn cutoff_start_frame(url: &str, nested: bool, before_dispatch_hook: bool) -> Value {
    let mut start = start_frame(&cutoff_plan(url, nested), &json!({}));
    start["max_parallel"] = json!(1);
    if before_dispatch_hook {
        start["hooks"] = json!(["before_dispatch"]);
    }
    start
}

fn wait_for_cutoff_model_response(frames: &Frames, child: &mut Child, timeline: &mut Vec<Value>) {
    let deadline = Instant::now() + FRAME_WAIT;
    loop {
        let frame = frames
            .next_until(deadline)
            .unwrap_or_else(|err| stop_worker(child, err));
        let event = frame_body(frame);
        let model_returned =
            event["type"] == "llm_response_received" && event["node_id"] == "helper#1";
        timeline.push(event);
        if model_returned {
            return;
        }
    }
}

/// The cancel sent before `terminal` was answered before the sibling the cutoff refused finished.
fn assert_cancel_reply_precedes_cutoff_sibling(
    terminal: &Value,
    timeout_secs: Option<u64>,
    nested: bool,
) -> Cutoff {
    let ended = cancel_then_cutoff(terminal, timeout_secs, nested, false);

    assert_cutoff_refusal_observed(&ended);
    let reply_at = ended.position("reply to call 2", |frame| {
        frame["type"] == "reply" && frame["id"] == 2
    });
    let reply = &ended.timeline[reply_at];
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "cancelled", "{reply}");
    assert_eq!(reply["value"]["node_id"], "slow#1", "{reply}");
    assert_queued_cancel_lifecycle(&ended.timeline, "slow#1");
    let sibling_at = ended.position("node_finished for helper#1", is_cutoff_sibling_finish);
    assert_eq!(
        ended.timeline[sibling_at]["ok"], false,
        "{:?}",
        ended.timeline
    );
    let failure = &ended.timeline[sibling_at]["failure"];
    assert_eq!(failure["kind"], "executor_error", "{failure}");
    assert!(
        failure["error"].as_str().is_some_and(
            |error| error.contains("the SDK host that serves callback tools disconnected")
        ),
        "{failure}"
    );
    assert!(
        reply_at < sibling_at,
        "helper#1 finished at frame {sibling_at} before the cancelled reply at frame {reply_at}: {:?}",
        ended.timeline
    );
    let run_finished_at = ended.position("run_finished", |event| event["type"] == "run_finished");
    assert!(sibling_at < run_finished_at, "{:?}", ended.timeline);
    if nested {
        assert_nested_cutoff_sequence(&ended, reply_at, sibling_at);
    }
    ended
}

fn assert_cutoff_refusal_observed(ended: &Cutoff) {
    assert!(
        ended.released,
        "the worker never logged that callback dispatch closed: {}",
        ended.stderr
    );
    assert!(
        ended
            .stderr
            .contains(r#""message":"callback host is gone""#),
        "helper#1 never attempted its callback after the cutoff: {}",
        ended.stderr
    );
    assert!(
        ended
            .timeline
            .iter()
            .all(|frame| frame["type"] != "tool_call"),
        "the worker sent a tool_call after the terminal frame: {:?}",
        ended.timeline
    );
    assert!(
        !ended.timeline.iter().any(is_cutoff_sibling_timeout),
        "cutoff refusal emitted a timeout event: {:?}",
        ended.timeline
    );
}

fn assert_nested_cutoff_sequence(ended: &Cutoff, reply_at: usize, sibling_at: usize) {
    let leaf_at = ended.position("subagent_failed for leaf", is_cutoff_leaf_failure);
    let failure = &ended.timeline[leaf_at];
    assert_eq!(
        failure["error"], "tool `callback_lookup` failed",
        "{failure}"
    );
    assert!(
        reply_at < leaf_at && leaf_at < sibling_at,
        "{:?}",
        ended.timeline
    );
}

#[test]
fn cancel_reply_precedes_a_sibling_the_finish_cutoff_refused() {
    let ended = assert_cancel_reply_precedes_cutoff_sibling(&finish_frame(), Some(1), false);

    let finished = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert_eq!(ended.timeline[finished]["ok"], true, "{:?}", ended.timeline);
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_reply_precedes_a_sibling_the_fail_cutoff_refused() {
    let ended = assert_cancel_reply_precedes_cutoff_sibling(
        &json!({"type": "fail", "message": "controlled failure"}),
        None,
        false,
    );

    let finished = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert_eq!(
        ended.timeline[finished]["ok"], false,
        "{:?}",
        ended.timeline
    );
    assert!(!ended.status.success(), "{:?}", ended.status);
}

#[test]
fn finish_retires_sibling_hooks_during_cancel_settlement() {
    assert_cutoff_retires_sibling_hooks(
        &finish_frame(),
        true,
        "run() returned while the call was in flight",
    );
}

#[test]
fn fail_retires_sibling_hooks_during_cancel_settlement() {
    assert_cutoff_retires_sibling_hooks(&fail_frame(), false, "run() ended with an error");
}

fn assert_cutoff_retires_sibling_hooks(terminal: &Value, ok: bool, reason: &str) {
    let ended = cancel_then_cutoff(terminal, None, false, true);
    assert!(ended.released);
    assert!(ended.timeline.iter().all(|frame| frame["type"] != "hook"));
    let reply_at = ended.position("cancel reply", |frame| {
        frame["type"] == "reply" && frame["id"] == 2
    });
    assert_eq!(ended.timeline[reply_at]["value"]["kind"], "cancelled");
    let sibling_at = ended.position("sibling finish", is_cutoff_sibling_finish);
    assert!(reply_at < sibling_at);
    assert_eq!(
        ended.timeline[sibling_at]["failure"],
        json!({"kind": "cancelled", "reason": reason})
    );
    let finished_at = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert_eq!(ended.timeline[finished_at]["ok"], ok);
    assert_eq!(ended.status.success(), ok);
}

#[test]
fn cancel_reply_precedes_nested_finish_cutoff_events() {
    assert_nested_cutoff_events(&finish_frame(), Some(1), true);
}

#[test]
fn cancel_reply_precedes_nested_fail_cutoff_events() {
    assert_nested_cutoff_events(&fail_frame(), None, false);
}

fn assert_nested_cutoff_events(terminal: &Value, timeout_secs: Option<u64>, ok: bool) {
    let ended = assert_cancel_reply_precedes_cutoff_sibling(terminal, timeout_secs, true);
    let finished = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert_eq!(ended.timeline[finished]["ok"], ok, "{:?}", ended.timeline);
    assert_eq!(ended.status.success(), ok, "{:?}", ended.status);
}

#[test]
fn cancel_worker_delivers_every_event_after_stdout_pressure() {
    if let Ok(address) = std::env::var(PAYLOAD_GATE) {
        write_gated_command_payload(address);
        return;
    }
    let (paused, provider) = start_stdout_burst(30);
    let BurstSdk {
        mut child,
        mut stdin,
        frames,
        logs: _,
        stderr,
        resume_reading,
    } = paused;
    resume_reading.send(()).expect("resume stdout");
    let until = Instant::now() + FRAME_WAIT;
    let mut raw = Vec::new();
    loop {
        let frame = frames
            .0
            .recv_timeout(until.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| {
                stop_worker(&mut child, format_args!("agent did not reply: {error}"))
            })
            .unwrap_or_else(|error| stop_worker(&mut child, error))
            .unwrap_or_else(|| stop_worker(&mut child, "worker closed stdout before agent reply"));
        if frame["type"] == "finished" {
            stop_worker(
                &mut child,
                format_args!("run finished before the agent reply: {frame}"),
            );
        }
        let agent_replied = frame["type"] == "reply" && frame["id"] == 1;
        raw.push(frame);
        if agent_replied {
            assert_eq!(raw.last().expect("agent reply")["ok"], true);
            break;
        }
    }
    send(&mut stdin, &finish_frame());
    raw.extend(
        frames
            .rest(Instant::now() + FRAME_WAIT)
            .unwrap_or_else(|error| stop_worker(&mut child, error)),
    );
    let status = wait_for_worker(&mut child, Instant::now() + FRAME_WAIT);
    let stderr = stderr.join().expect("stderr reader");
    assert!(status.success(), "{stderr}");
    assert!(provider.finish());
    assert_burst_events(&raw, BURST_TOOL_TURNS);
}

#[test]
fn cancel_worker_deadline_ends_a_saturated_stdout_with_no_reader() {
    if let Ok(address) = std::env::var(PAYLOAD_GATE) {
        write_gated_command_payload(address);
        return;
    }
    let (mut paused, _provider) = start_stdout_burst(3);
    send(&mut paused.stdin, &cancel_frame(99));
    expect_cutoff_log(
        &paused.logs,
        CutoffLog::CancelWithoutAgent,
        &mut paused.child,
    );
    let status = wait_for_worker(&mut paused.child, Instant::now() + FRAME_WAIT);
    let stderr = paused.stderr.join().expect("stderr reader");
    assert!(!status.success(), "{stderr}");
    assert!(
        stderr.contains("SDK stdout remained backpressured at the run's wall_clock deadline"),
        "{stderr}"
    );
}

struct BurstSdk {
    child: Child,
    stdin: ChildStdin,
    frames: Frames,
    logs: std::sync::mpsc::Receiver<CutoffLog>,
    stderr: std::thread::JoinHandle<String>,
    resume_reading: std::sync::mpsc::Sender<()>,
}

fn start_stdout_burst(timeout_secs: u64) -> (BurstSdk, HeldProvider) {
    let provider = burst_provider();
    let command_gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind command gate");
    command_gate
        .set_nonblocking(true)
        .expect("bound command gate");
    let mut plan = cutoff_plan(&provider.url, false);
    plan["budget"]["timeout_secs"] = json!(timeout_secs);
    configure_burst_agent(&mut plan["agents"]["helper"], &provider);
    add_payload_command(&mut plan, &command_gate);
    let child = sdk_command()
        .env("TOKIO_WORKER_THREADS", "1")
        .env("RUST_LOG", "warn,orno::commands::run::sdk=debug")
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch Orno");
    let (mut child, logs, stderr) = watch_cutoff_logs(child);
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let (frames, payload_started, resume_reading) = pause_at_payload_reply(&mut child);
    let before = start_cutoff_worker(&mut child, &mut stdin, &frames, || {
        start_frame(&plan, &json!({}))
    });
    assert!(before.is_empty(), "{before:?}");
    start_cutoff_agent(&mut stdin, None);
    send(
        &mut stdin,
        &json!({"type": "call", "id": 3, "kind": "cmd", "name": "payload", "payload": {}}),
    );
    let command = wait_for_payload_command(&provider, &command_gate, &mut child);
    start_payload_reply(&command, &payload_started, &mut child);
    provider.release();
    expect_cutoff_log(&logs, CutoffLog::StdoutSaturated, &mut child);
    (
        BurstSdk {
            child,
            stdin,
            frames,
            logs,
            stderr,
            resume_reading,
        },
        provider,
    )
}

fn assert_burst_events(raw: &[Value], turns: u64) {
    let events: Vec<_> = raw
        .iter()
        .filter(|frame| frame["type"] == "event")
        .collect();
    assert_eq!(events.len() as u64, 4 * turns + 9);
    assert_eq!(events[0]["event"]["event"]["type"], "run_started");
    for (index, frame) in events.iter().enumerate() {
        assert_eq!(frame["event"]["seq"], (index + 1) as u64);
    }
    let agent: Vec<_> = events
        .iter()
        .map(|frame| &frame["event"]["event"])
        .filter(|event| event["node_id"] == "helper#1")
        .map(|event| event["type"].as_str().expect("event type"))
        .collect();
    let mut expected = vec!["node_started"];
    for _ in 0..turns {
        expected.extend([
            "agent_iteration_started",
            "llm_request_started",
            "llm_response_received",
            "tool_call_recorded",
        ]);
    }
    expected.extend([
        "agent_iteration_started",
        "llm_request_started",
        "llm_response_received",
        "node_finished",
    ]);
    assert_eq!(agent, expected);
    let (final_frame, preceding) = raw.split_last().expect("final frame");
    assert_eq!(final_frame["type"], "finished");
    assert_eq!(final_frame["ok"], true);
    let run_finished: Vec<_> = preceding
        .iter()
        .filter(|frame| frame["event"]["event"]["type"] == "run_finished")
        .collect();
    assert_eq!(run_finished, vec![preceding.last().expect("last event")]);
    assert_eq!(run_finished[0]["event"]["event"]["ok"], true);
}

#[cfg(unix)]
#[test]
fn sigterm_with_a_held_call_drains_run_finished_and_exits_143() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let HeldCall {
        mut child,
        stdin,
        frames,
        ..
    } = HeldCall::new(dir.path());

    let kill = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("invoke kill");
    assert!(kill.success(), "kill -TERM must succeed");
    let status = exit_within(&mut child, Duration::from_secs(15));
    let rest = frames
        .rest(Instant::now() + FRAME_WAIT)
        .expect("drain SDK stdout");
    drop(stdin);

    let status = status.expect("the worker ignored SIGTERM");
    assert_eq!(status.code(), Some(143), "{status:?}: {rest:?}");
    let last_event = rest
        .iter()
        .rev()
        .find(|frame| frame["type"] == "event")
        .unwrap_or_else(|| panic!("no event after SIGTERM: {rest:?}"));
    let event = &last_event["event"]["event"];
    assert_eq!(event["type"], "run_finished", "{rest:?}");
    assert_eq!(event["ok"], false, "{event}");
}
