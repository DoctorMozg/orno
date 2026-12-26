//! Tools served by the host.

use super::*;

/// How the test host answers the worker's `tool_call` frame.
enum HostAnswer {
    Result { ok: bool, content: Value },
    Never,
}

/// What one agent call that uses `callback.lookup` put on the SDK session.
struct CallbackRun {
    tool_call: Value,
    reply: Value,
    finished: Value,
    recorded_output: String,
}

/// A worker in `dir` whose agent `helper` already sent its `tool_call`; `events` holds what came before.
struct PendingCallback {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    tool_call: Value,
    events: Vec<Value>,
}

/// Starts a session on the given plan and calls `helper`, which is scripted
/// to call `callback.lookup` once and then answer `done`.
fn pending_callback(dir: &std::path::Path, plan: &Value) -> PendingCallback {
    let mut child = callback_worker(dir);
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    let (tool_call, events) = start_pending_callback(&mut stdin, plan, &json!({}), |events| {
        read_past_events(&mut stdout, events)
    });
    PendingCallback {
        child,
        stdin,
        stdout,
        tool_call,
        events,
    }
}

/// Drives agent `helper`, scripted to call `callback.lookup` once and then answer `done`,
/// with the host answering the callback as `answer` says.
fn run_callback_tool(timeout_secs: Option<u64>, answer: HostAnswer) -> CallbackRun {
    let dir = tempfile::tempdir().expect("fixture directory");
    let PendingCallback {
        mut child,
        mut stdin,
        mut stdout,
        tool_call,
        mut events,
    } = pending_callback(dir.path(), &callback_plan(timeout_secs));
    if let HostAnswer::Result { ok, content } = answer {
        send(
            &mut stdin,
            &json!({"type": "tool_result", "id": tool_call["id"], "ok": ok, "content": content}),
        );
    }
    let reply = read_past_events(&mut stdout, &mut events);
    send(&mut stdin, &json!({"type": "finish"}));
    let finished = read_past_events(&mut stdout, &mut events);
    drop(stdin);
    child.wait().expect("wait for Orno");
    let recorded_output = events
        .iter()
        .find(|event| event["type"] == "tool_call_recorded")
        .and_then(|event| event["output_excerpt"].as_str())
        .expect("the callback call was recorded")
        .to_string();
    CallbackRun {
        tool_call,
        reply,
        finished,
        recorded_output,
    }
}

#[test]
fn callback_tool_call_goes_to_the_host_and_its_result_to_the_model() {
    let run = run_callback_tool(
        None,
        HostAnswer::Result {
            ok: true,
            content: json!("ada: admin since 2019"),
        },
    );

    let call = &run.tool_call;
    assert!(call["id"].is_u64(), "{call}");
    assert_eq!(call["tool"], "lookup", "{call}");
    assert_eq!(call["args"], json!({"q": "ada"}), "{call}");
    assert_eq!(call["agent_node_id"], "helper#1", "{call}");
    assert_eq!(run.reply["type"], "reply", "{}", run.reply);
    assert_eq!(run.reply["ok"], true, "{}", run.reply);
    assert_eq!(run.reply["value"]["text"], "done", "{}", run.reply);
    assert!(
        run.recorded_output.contains("ada: admin since 2019"),
        "{}",
        run.recorded_output
    );
    assert_eq!(run.finished["ok"], true, "{}", run.finished);
}

#[test]
fn callback_tool_failure_reaches_the_model_and_the_agent_finishes() {
    let run = run_callback_tool(
        None,
        HostAnswer::Result {
            ok: false,
            content: json!("LookupError: no user named ada"),
        },
    );

    assert_eq!(run.reply["ok"], true, "{}", run.reply);
    assert_eq!(run.reply["value"]["text"], "done", "{}", run.reply);
    assert!(
        run.recorded_output.contains("no user named ada"),
        "{}",
        run.recorded_output
    );
    assert_eq!(run.finished["ok"], true, "{}", run.finished);
}

#[test]
fn callback_tool_timeout_is_recoverable_and_the_agent_finishes() {
    let started = Instant::now();
    let run = run_callback_tool(Some(1), HostAnswer::Never);

    assert_eq!(run.reply["ok"], true, "{}", run.reply);
    assert_eq!(run.reply["value"]["text"], "done", "{}", run.reply);
    let output = run.recorded_output.to_ascii_lowercase();
    assert!(
        output.contains("timed out") || output.contains("timeout"),
        "{}",
        run.recorded_output
    );
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the 1 s callback timeout, not the 30 s run budget, ended the wait"
    );
    assert_eq!(run.finished["ok"], true, "{}", run.finished);
}

#[test]
fn callback_tool_pending_when_the_host_disconnects_ends_the_run() {
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().expect("fixture directory");
    let PendingCallback {
        mut child,
        stdin,
        stdout,
        mut events,
        ..
    } = pending_callback(dir.path(), &callback_plan(None));
    drop(stdin);
    // Reads to EOF on its own thread, so a hung worker cannot block the test.
    let rest = std::thread::spawn(move || {
        stdout
            .lines()
            .map_while(Result::ok)
            .filter_map(|line| serde_json::from_str::<Value>(&line).ok())
            .collect::<Vec<_>>()
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().expect("try waiting for Orno") {
            break Some(status);
        }
        if Instant::now() >= deadline {
            child.kill().expect("stop the hung worker");
            child.wait().expect("reap Orno");
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let frames = rest.join().expect("stdout reader thread");

    let status = status.expect("the worker kept waiting for a host that disconnected");
    assert!(
        !status.success(),
        "a run whose host vanished cannot succeed"
    );
    for frame in &frames {
        if frame["type"] == "event" {
            events.push(frame["event"]["event"].clone());
        } else if frame["type"] == "finished" {
            assert_eq!(frame["ok"], false, "{frame}");
        }
    }
    for event in events
        .iter()
        .filter(|event| event["type"] == "run_finished")
    {
        assert_eq!(event["ok"], false, "{event}");
    }
}
