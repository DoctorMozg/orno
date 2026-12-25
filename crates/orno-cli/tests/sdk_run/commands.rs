//! Command replies and their events.

use super::*;

#[test]
fn sdk_command_reply_keeps_the_signal_separate_from_exit_code_and_timeout() {
    let (mut worker, frames) = ReapedCommandWorker::start();
    let until = Instant::now() + FRAME_WAIT;
    assert_eq!(frames.next_until(until).expect("ready")["type"], "ready");
    let mut plan = small_budget();
    plan["commands"]["signal"] = json!({
        "argv": ["sh", "-c", "printf before; printf diagnostic >&2; kill -TERM $$"]
    });
    worker.send(&start_frame(&plan, &json!({})));
    assert_eq!(
        frames.next_until(until).expect("started")["type"],
        "started"
    );
    worker.send(&json!({
        "type": "call", "id": 91, "kind": "cmd", "name": "signal", "payload": {}
    }));
    let mut terminal = None;
    let reply = loop {
        let frame = frames.next_until(until).expect("command reply or event");
        if frame["type"] == "reply" {
            break frame;
        }
        let event_type = &frame["event"]["event"]["type"];
        assert_ne!(event_type, "node_timed_out", "{frame}");
        if event_type == "node_finished" {
            assert!(terminal.replace(frame).is_none(), "one terminal event");
        }
    };
    assert_eq!(reply["id"], 91);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["ok"], false);
    assert_eq!(reply["value"]["stdout"], "before");
    assert_eq!(reply["value"]["stderr"], "diagnostic");
    assert_eq!(reply["value"].get("exit_code"), Some(&Value::Null));
    assert_eq!(reply["value"]["signal"], 15);
    assert_eq!(reply["value"]["timed_out"], false);
    let node = &terminal.expect("terminal event precedes reply")["event"]["event"];
    assert_eq!(node["node_id"], "signal#1");
    assert_eq!(node["node_kind"], "cmd");
    assert_eq!(node["ok"], false);
    let failure = &node["failure"];
    assert_eq!(failure["kind"], "node_payload_failure");
    assert_eq!(failure.get("exit_code"), Some(&Value::Null));
    assert_eq!(failure["signal"], 15);
    assert_eq!(failure["stderr_tail"], "diagnostic");

    worker.send(&finish_frame());
    let rest = frames.rest(until).expect("final SDK frames");
    assert_signal_command_summary(&rest);
    assert!(worker.wait(Instant::now() + FRAME_WAIT).success());
}

fn assert_signal_command_summary(rest: &[Value]) {
    assert!(
        rest.iter().all(|frame| {
            let event = &frame["event"]["event"];
            !(matches!(
                event["type"].as_str(),
                Some("node_finished" | "node_timed_out")
            ) && event["node_id"] == "signal#1"
                || frame["type"] == "reply" && frame["id"] == 91)
        }),
        "late duplicate command settlement: {rest:?}"
    );
    let summary = rest
        .iter()
        .find(|frame| frame["event"]["event"]["type"] == "run_finished")
        .expect("run summary");
    assert_eq!(
        summary["event"]["event"]["failed_nodes"],
        json!(["signal#1"])
    );
}

#[test]
fn sdk_command_timeout_preserves_the_reply_and_ordered_failure_events() {
    const LIMIT_SECS: u64 = 1;
    const COMMAND_WAIT: Duration = Duration::from_secs(30);

    let (mut worker, frames) = ReapedCommandWorker::start();
    // Dropping the directory releases the command before worker teardown, even on unwind.
    let fixture = tempfile::tempdir().expect("command timeout fixture");
    let helper = fixture.path().join("wait-for-release.sh");
    let ready = fixture.path().join("command-ready");
    let gate = fixture.path().join("hold-command");
    std::fs::write(&gate, "").expect("hold command gate");
    // The fallback outlasts the host's command wait and bounds an abandoned helper.
    std::fs::write(
        &helper,
        r#"[ "$#" -eq 2 ] && [ -f "$2" ] || exit 1
printf '%s\n' "$$" > "$1" || exit 1
remaining=60
while [ -f "$2" ] && [ "$remaining" -gt 0 ]; do
    sleep 1 || exit 1
    remaining=$((remaining - 1))
done
"#,
    )
    .expect("write dedicated command helper");

    let until = Instant::now() + FRAME_WAIT;
    assert_eq!(frames.next_until(until).expect("ready")["type"], "ready");
    let mut plan = small_budget();
    plan["budget"]["timeout_secs"] = json!(60);
    plan["commands"]["slow"] = json!({
        "argv": ["sh", helper, ready, gate],
        "timeout_secs": LIMIT_SECS,
    });
    worker.send(&start_frame(&plan, &json!({})));
    assert_eq!(
        frames.next_until(until).expect("started")["type"],
        "started"
    );

    let until = Instant::now() + COMMAND_WAIT;
    worker.send(&json!({"type": "call", "id": 92, "kind": "cmd", "name": "slow", "payload": {}}));
    let pid = wait_for_sdk_timeout_command(&ready, Instant::now() + FRAME_WAIT);
    let mut timeline = Vec::new();
    loop {
        let frame = frames.next_until(until).expect("command reply or event");
        let replied = frame["type"] == "reply";
        timeline.push(frame);
        if replied {
            break;
        }
    }
    assert!(gate.is_file(), "command gate is still held");
    assert_eq!(
        rustix::process::test_kill_process(pid),
        Err(rustix::io::Errno::SRCH),
        "command {pid} must be gone before the gate is released or the worker finishes"
    );

    worker.send(&finish_frame());
    let until = Instant::now() + FRAME_WAIT;
    timeline.extend(frames.rest(until).expect("final SDK frames"));
    assert!(worker.wait(until).success());

    assert_sdk_command_timeout(&timeline, LIMIT_SECS);
}

fn wait_for_sdk_timeout_command(ready: &std::path::Path, until: Instant) -> rustix::process::Pid {
    loop {
        match std::fs::read_to_string(ready) {
            Ok(marker) => {
                if let Some(pid) = marker.strip_suffix('\n') {
                    let pid = pid.parse().expect("command PID in readiness marker");
                    assert!(pid > 0, "invalid command PID {pid}");
                    return rustix::process::Pid::from_raw(pid).expect("positive command PID");
                }
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
            Err(error) => panic!("read command readiness marker: {error}"),
        }
        let remaining = until.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "command never entered its gate");
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

fn assert_sdk_command_timeout(timeline: &[Value], limit_secs: u64) {
    let (timeout_at, timeout) = only_sdk_frame(timeline, "node_timed_out", true);
    let (finished_at, node) = only_sdk_frame(timeline, "node_finished", true);
    let (reply_at, reply) = only_sdk_frame(timeline, "reply", false);
    assert!(
        timeout_at < finished_at && finished_at < reply_at,
        "{timeline:?}"
    );
    assert_eq!(timeout["node_id"], "slow#1");
    assert_eq!(timeout["limit_secs"], limit_secs);
    assert_eq!(node["node_id"], "slow#1");
    assert_eq!(node["node_kind"], "cmd");
    assert_eq!(node["ok"], false);
    assert_eq!(
        node["failure"],
        json!({"kind": "timed_out", "limit_secs": limit_secs, "stderr_tail": ""})
    );
    assert_eq!(reply["id"], 92);
    assert_eq!(reply["ok"], true);
    assert_eq!(
        reply["value"],
        json!({
            "ok": false,
            "exit_code": null,
            "signal": null,
            "timed_out": true,
            "stdout": "",
            "stderr": "",
        })
    );
}

#[test]
fn sdk_drain_keeps_measured_usage_and_worktree_until_the_outcome_commits() {
    for signal in [
        None,
        Some(("-INT", "SIGINT received", 130)),
        Some(("-TERM", "SIGTERM received", 143)),
    ] {
        assert_sdk_drain(signal);
    }
}

fn sdk_drain_plan(dir: &std::path::Path) -> Value {
    for args in [
        vec!["init", "--quiet"],
        vec!["commit", "--quiet", "--allow-empty", "-m", "fixture"],
    ] {
        let output = Command::new("git")
            .current_dir(dir)
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.test",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
    let fixture = dir.join("server.py");
    let release = dir.join("release");
    let entered = dir.join("drained-stdin");
    write_mcp_discovery_fixture(&fixture);
    {
        let source = std::fs::read_to_string(&fixture).unwrap();
        std::fs::write(&fixture, format!(
            "import signal, time, pathlib\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\n{source}\n{}",
            r"
pathlib.Path(sys.argv[1]).touch()
while not pathlib.Path(sys.argv[2]).exists():
    time.sleep(0.005)
"
        )).unwrap();
    }
    let tape = dir.join("responses.json");
    std::fs::write(
        &tape,
        json!([{
            "content": "paid", "finish_reason": "stop",
            "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7},
        }])
        .to_string(),
    )
    .unwrap();
    json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "git": {"repo": ".", "max_worktrees": 1},
        "agents": {"worker": {
            "model": "fixture", "provider": "openai", "allowed_tools": ["mcp.fixture.*"],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}
        }},
        "mcp_servers": {"fixture": {
            "transport": "stdio", "effect": "read_only",
            "command": ["python3", fixture, entered, release],
        }},
    })
}

fn sdk_work_until_drain(
    stdin: &mut ChildStdin,
    frames: &Frames,
    plan: &Value,
    deadline: Instant,
) -> (std::path::PathBuf, Vec<Value>) {
    assert_eq!(frames.next_until(deadline).unwrap()["type"], "ready");
    send(stdin, &start_frame(plan, &json!({})));
    let mut events = Vec::new();
    assert_eq!(
        frames
            .next_past_events_until(&mut events, deadline)
            .unwrap()["type"],
        "started"
    );
    send(
        stdin,
        &json!({
            "type": "call", "id": 1, "kind": "worktree", "name": "worktree",
            "payload": {"name": "candidate"},
        }),
    );
    let reply = frames
        .next_past_events_until(&mut events, deadline)
        .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    let worktree = std::path::PathBuf::from(reply["value"]["path"].as_str().unwrap());
    send(
        stdin,
        &json!({
            "type": "call", "id": 2, "kind": "agent", "name": "worker",
            "payload": {"prompt": "charge usage"},
        }),
    );
    assert_eq!(
        frames
            .next_past_events_until(&mut events, deadline)
            .unwrap()["ok"],
        true
    );
    send(stdin, &finish_frame());
    loop {
        let frame = frames.next_until(deadline).unwrap();
        assert_eq!(frame["type"], "event", "{frame}");
        let event = frame["event"]["event"].clone();
        assert_ne!(
            event["type"], "run_finished",
            "terminal event overtook MCP drain"
        );
        let draining = event["type"] == "mcp_server_shutting_down";
        events.push(event);
        if draining {
            break;
        }
    }
    (worktree, events)
}

fn signal_sdk_drain(
    child: &Child,
    diagnostics: &std::sync::mpsc::Receiver<String>,
    signal: Option<(&str, &str, i32)>,
    deadline: Instant,
) -> i32 {
    if let Some((signal, marker, code)) = signal {
        assert!(
            Command::new("kill")
                .args([signal, &child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        loop {
            let line = diagnostics
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap();
            if line.contains(marker) {
                break;
            }
        }
        code
    } else {
        0
    }
}

fn assert_sdk_drain_terminal(
    events: &[Value],
    rest: &[Value],
    worktree: &std::path::Path,
    interrupted: bool,
) {
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "run_finished")
            .count(),
        1
    );
    let tail: Vec<_> = events
        .iter()
        .rev()
        .take(3)
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        tail,
        [
            "run_finished",
            "mcp_server_exited",
            "mcp_server_shutting_down"
        ]
    );
    let terminal = events.last().unwrap();
    assert_eq!(terminal["usage"]["total_tokens"], 7);
    assert_eq!(terminal["ok"], !interrupted);
    assert_eq!(worktree.exists(), interrupted);
    if interrupted {
        assert_eq!(terminal["kept_worktrees"], json!([worktree]));
        assert_eq!(terminal["failed_nodes"], json!(["<interrupted>"]));
        assert!(terminal.get("output").is_none() && terminal.get("error").is_none());
    } else {
        assert!(terminal.get("kept_worktrees").is_none());
        assert_eq!(rest.last().unwrap()["type"], "finished");
    }
}

fn assert_sdk_drain(signal: Option<(&str, &str, i32)>) {
    let dir = tempfile::tempdir().unwrap();
    let plan = sdk_drain_plan(dir.path());
    let entered = dir.path().join("drained-stdin");
    let release = dir.path().join("release");
    let tape = dir.path().join("responses.json");
    let mut child = sdk_command()
        .current_dir(dir.path())
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &tape)
        .env("RUST_LOG", "info")
        .stderr(Stdio::piped())
        .spawn()
        .expect("start SDK");
    let mut stdin = child.stdin.take().unwrap();
    let frames = Frames::read(BufReader::new(child.stdout.take().unwrap()));
    let (logged, diagnostics) = std::sync::mpsc::channel();
    let stderr = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if logged.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + FRAME_WAIT;
    let (worktree, mut events) = sdk_work_until_drain(&mut stdin, &frames, &plan, deadline);
    while !entered.exists() {
        assert!(
            Instant::now() < deadline,
            "MCP fixture never reached its drain gate"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(worktree.is_dir());
    let code = signal_sdk_drain(&child, &diagnostics, signal, deadline);
    std::fs::write(release, "").unwrap();
    let rest = frames
        .rest(deadline)
        .unwrap_or_else(|err| stop_worker(&mut child, err));
    assert_eq!(
        exit_within(&mut child, FRAME_WAIT).unwrap().code(),
        Some(code)
    );
    events.extend(
        rest.iter()
            .filter(|frame| frame["type"] == "event")
            .map(|frame| frame["event"]["event"].clone()),
    );
    assert_sdk_drain_terminal(&events, &rest, &worktree, signal.is_some());
}
