use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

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

/// True when some stderr line names `option` together with the bare `value` token.
fn names_option_and_value(stderr: &str, option: &str, value: &str) -> bool {
    stderr.lines().any(|line| {
        line.contains(option)
            && line
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '.')
                .any(|token| token == value)
    })
}

#[test]
fn drives_orno_from_callbacks_without_a_pipeline_file() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));

    let ready = read_message(&mut stdout);
    assert_eq!(ready["type"], "ready");
    assert!(ready["run_id"].is_string());
    send(
        &mut stdin,
        &json!({
            "type": "start",
            "plan": {
                "budget": {"max_agent_calls": 1, "timeout_secs": 10},
                "commands": {"git": {"argv": ["git", "--version"]}}
            },
            "env": {},
            "secrets": {}
        }),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");

    send(
        &mut stdin,
        &json!({
            "type": "call",
            "id": 1,
            "kind": "cmd",
            "name": "git",
            "payload": {"args": []},
            "label": "Check git"
        }),
    );
    let mut events = Vec::new();
    let reply = read_past_events(&mut stdout, &mut events);
    assert_eq!(reply["type"], "reply");
    assert_eq!(reply["id"], 1);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["ok"], true);
    let version = reply["value"]["stdout"].as_str().expect("git output");
    assert!(version.starts_with("git version"), "{version}");

    send(
        &mut stdin,
        &json!({"type": "finish", "output": {"ran": true}}),
    );
    let final_message = read_past_events(&mut stdout, &mut events);
    assert_eq!(final_message["type"], "finished");
    assert_eq!(final_message["ok"], true);
    assert_eq!(final_message["output"], json!({"ran": true}));
    assert!(events.iter().any(|event| event["node_id"] == "git#1"));
    assert_eq!(events.first().expect("start event")["type"], "run_started");
    assert_eq!(events.last().expect("finish event")["type"], "run_finished");
    assert!(child.wait().expect("wait for Orno").success());
}

#[test]
fn budget_expires_while_the_external_callback_has_not_settled() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(
        &mut stdin,
        &json!({
            "type": "start",
            "plan": {"budget": {"max_agent_calls": 1, "timeout_secs": 1}},
            "env": {},
            "secrets": {}
        }),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");
    let final_message = read_past_events(&mut stdout, &mut Vec::new());
    assert_eq!(final_message["type"], "finished");
    assert_eq!(final_message["ok"], false);
    assert!(
        final_message["error"]
            .as_str()
            .expect("budget error")
            .contains("wall_clock"),
        "{final_message}"
    );
    assert!(!child.wait().expect("wait while stdin is open").success());
    drop(stdin);
}

#[test]
fn refuses_an_invalid_plan_before_starting_the_callback() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(
        &mut stdin,
        &json!({"type": "start", "plan": {"spelling_error": true}, "env": {}, "secrets": {}}),
    );
    let mut trailing = String::new();
    assert_eq!(stdout.read_line(&mut trailing).expect("read SDK stdout"), 0);
    assert!(!child.wait().expect("wait for Orno").success());
}

#[cfg(unix)]
#[test]
fn closing_the_client_during_mcp_startup_stops_the_run() {
    use std::thread::sleep;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().expect("MCP fixture directory");
    let started = dir.path().join("started");
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(
        &mut stdin,
        &json!({
            "type": "start",
            "plan": {
                "budget": {"max_agent_calls": 1, "timeout_secs": 20},
                "agents": {"user": {
                    "model": "m", "provider": "openai", "allowed_tools": ["mcp.slow.*"],
                    "policy": {"max_iterations": 1, "max_total_tokens": 1000,
                        "max_tool_calls": 1, "max_subagent_depth": 0,
                        "allow_mutations": true, "allow_network": true,
                        "max_parse_retries": 0}
                }},
                "mcp_servers": {"slow": {
                    "transport": "stdio",
                    "command": ["sh", "-c", "touch \"$1\"; exec sleep 15", "mcp", started]
                }}
            },
            "env": {},
            "secrets": {}
        }),
    );
    let deadline = Instant::now() + Duration::from_secs(4);
    while !started.exists() && Instant::now() < deadline {
        sleep(Duration::from_millis(10));
    }
    let server_started = started.exists();
    drop(stdin);
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().expect("try waiting for Orno") {
            assert!(server_started, "MCP fixture did not start");
            assert!(!status.success());
            return;
        }
        sleep(Duration::from_millis(10));
    }
    child.kill().expect("stop unresponsive Orno");
    child.wait().expect("reap Orno");
    panic!("Orno kept waiting for the MCP server after the SDK disconnected");
}

#[test]
fn ready_announces_the_worker_version_and_protocol() {
    let mut child = sdk();
    let stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));

    let ready = read_message(&mut stdout);

    assert_eq!(ready["type"], "ready");
    assert_eq!(ready["version"], env!("CARGO_PKG_VERSION"), "{ready}");
    assert_eq!(ready["protocol"], 1, "{ready}");
    assert_eq!(ready["capabilities"], json!(["cancel"]), "{ready}");
    drop(stdin);
    child.wait().expect("wait for Orno");
}

#[test]
fn an_out_of_range_run_option_is_refused_before_the_callback() {
    let mut start = start_frame(&small_budget(), &json!({}));
    start["max_parallel"] = json!(0);

    let refusal = refused_start(&start);

    assert!(
        names_option_and_value(&refusal.stderr, "max_parallel", "0"),
        "the error must name max_parallel and 0: {}",
        refusal.stderr
    );
}

#[test]
fn a_failed_callback_reports_its_stack_tail_redacted() {
    let canary = "sdk-stack-canary-5b2f";
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(
        &mut stdin,
        &start_frame(&small_budget(), &json!({"API_TOKEN": canary})),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");

    let stack = format!(
        "Traceback (most recent call last):\n  File \"pipeline.py\", line 12, in explode\n    \
         raise ValueError(token)\nValueError: bad input {canary}"
    );
    send(
        &mut stdin,
        &json!({"type": "fail", "message": "bad input", "error_type": "ValueError", "stack": stack}),
    );
    let mut events = Vec::new();
    let finished = read_past_events(&mut stdout, &mut events);

    assert_eq!(finished["type"], "finished");
    assert_eq!(finished["ok"], false);
    let run_finished = events.last().expect("run_finished event");
    assert_eq!(run_finished["type"], "run_finished");
    let error = &run_finished["error"];
    assert_eq!(error["kind"], "exception", "{error}");
    let tail = error["stack_tail"].as_str().expect("stack_tail");
    assert!(tail.contains("in explode"), "{error}");
    assert!(!tail.contains(canary), "{error}");
    assert!(!finished.to_string().contains(canary), "{finished}");
    drop(stdin);
    child.wait().expect("wait for Orno");
}

#[cfg(unix)]
#[test]
fn secrets_arrive_by_value_and_stay_out_of_every_frame() {
    let canary = "sdk-secret-by-value-6d1e";
    let mut child = sdk_command()
        .env_remove("API_TOKEN")
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "commands": {"measure": {
            "argv": ["sh", "-c", "printf %s \"$API_TOKEN\" | wc -c"],
            "env": {"API_TOKEN": {"$secret": "API_TOKEN"}}
        }}
    });
    send(
        &mut stdin,
        &start_frame(&plan, &json!({"API_TOKEN": canary})),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");

    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "cmd", "name": "measure", "payload": {"args": []}}),
    );
    let mut events = Vec::new();
    let reply = read_past_events(&mut stdout, &mut events);
    send(&mut stdin, &json!({"type": "finish", "output": canary}));
    let finished = read_past_events(&mut stdout, &mut events);

    assert_eq!(reply["ok"], true, "{reply}");
    let measured = reply["value"]["stdout"].as_str().expect("command stdout");
    assert_eq!(measured.trim(), canary.len().to_string(), "{reply}");
    assert_eq!(finished["ok"], true, "{finished}");
    for frame in events.iter().chain([&reply, &finished]) {
        assert!(!frame.to_string().contains(canary), "{frame}");
    }
    drop(stdin);
    assert!(child.wait().expect("wait for Orno").success());
}

#[test]
fn malformed_secrets_are_refused_naming_the_name_never_the_value() {
    // (secrets, env, text the error must contain, value that must never appear)
    let cases = [
        (
            json!({"": "canary-empty-1"}),
            json!({}),
            "",
            "canary-empty-1",
        ),
        (
            json!({"API=TOKEN": "canary-equals-2"}),
            json!({}),
            "API=TOKEN",
            "canary-equals-2",
        ),
        (
            json!({"API_TOKEN": 271_828_182_845_u64}),
            json!({}),
            "API_TOKEN",
            "271828182845",
        ),
        (
            json!({"API_TOKEN": {"nested": "canary-object-3"}}),
            json!({}),
            "API_TOKEN",
            "canary-object-3",
        ),
        (
            json!({"API_TOKEN": "canary-in-env-4"}),
            json!({"API_TOKEN": "plain"}),
            "cannot also appear in env",
            "canary-in-env-4",
        ),
    ];
    for (secrets, env, named, value) in cases {
        let mut start = start_frame(&small_budget(), &secrets);
        start["env"] = env;

        let refusal = refused_start(&start);

        let stderr = &refusal.stderr;
        if named.is_empty() {
            assert!(
                stderr.contains("empty") || stderr.contains("\"\""),
                "an empty secret name must be reported as empty: {stderr}"
            );
        } else {
            assert!(stderr.contains(named), "{secrets}: {stderr}");
        }
        assert!(
            !stderr.contains(value),
            "{secrets} leaked its value: {stderr}"
        );
        for frame in &refusal.frames {
            assert!(!frame.to_string().contains(value), "{frame}");
        }
    }
}

#[test]
fn a_secrets_list_or_string_is_refused() {
    // 3.0 sends values, so the 2.x names list must not start a run.
    for secrets in [json!(["API_TOKEN"]), json!("API_TOKEN")] {
        refused_start(&start_frame(&small_budget(), &secrets));
    }
}

#[cfg(not(feature = "test-transport"))]
fn require_test_transport() {
    panic!(
        "this test needs the fake LLM transport: run with `--features test-transport` (or `--all-features`)"
    );
}

#[cfg(feature = "test-transport")]
fn require_test_transport() {}

/// The `output_excerpt` of the one `Read` call an agent makes on a 6.8 KB file.
fn read_excerpt(excerpt_bytes: Option<u64>) -> String {
    require_test_transport();
    let dir = tempfile::tempdir().expect("fixture directory");
    let big = dir.path().join("big.txt");
    std::fs::write(&big, "0123456789abcdef\n".repeat(400)).expect("write big file");
    let tape = dir.path().join("responses.json");
    let replies = json!([
        {"content": "", "finish_reason": "tool_calls", "tool_calls": [
            {"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": big}}
        ]},
        {"content": "done", "finish_reason": "stop"}
    ]);
    std::fs::write(&tape, replies.to_string()).expect("write scripted replies");
    let mut child = sdk_command()
        .current_dir(dir.path())
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &tape)
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 20},
        "agents": {"reader": {
            "model": "m", "provider": "openai", "allowed_tools": ["Read"],
            "policy": {"max_iterations": 2, "max_total_tokens": 100_000,
                "max_tool_calls": 1, "max_subagent_depth": 0,
                "allow_mutations": false, "allow_network": false,
                "max_parse_retries": 0, "roots": [dir.path()]}
        }}
    });
    let mut start = start_frame(&plan, &json!({}));
    if let Some(bytes) = excerpt_bytes {
        start["excerpt_bytes"] = json!(bytes);
    }
    send(&mut stdin, &start);
    assert_eq!(read_message(&mut stdout)["type"], "started");
    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "reader",
            "payload": {"prompt": "read big.txt"}}),
    );
    let mut events = Vec::new();
    let reply = read_past_events(&mut stdout, &mut events);
    assert_eq!(reply["ok"], true, "{reply}");
    send(&mut stdin, &json!({"type": "finish"}));
    read_past_events(&mut stdout, &mut events);
    drop(stdin);
    child.wait().expect("wait for Orno");
    events
        .iter()
        .find(|event| event["type"] == "tool_call_recorded")
        .and_then(|event| event["output_excerpt"].as_str())
        .expect("the Read call was recorded")
        .to_string()
}

#[test]
fn excerpt_bytes_widens_the_recorded_tool_excerpt() {
    let default = read_excerpt(None);
    let widened = read_excerpt(Some(8192));

    assert!(
        default.len() < 2300,
        "default cap is 2 KB: {}",
        default.len()
    );
    assert!(
        widened.len() > 2048,
        "excerpt_bytes=8192: {}",
        widened.len()
    );
    assert!(widened.len() <= 8192 + 64, "{}", widened.len());
}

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

/// A worker in `dir` whose agent `helper` already sent its `tool_call`; `events` holds what came before.
struct PendingCallback {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    tool_call: Value,
    events: Vec<Value>,
}

fn callback_worker(dir: &std::path::Path) -> Child {
    callback_command(dir).spawn().expect("launch Orno")
}

/// The worker command whose scripted `helper` calls `callback.lookup` once, then answers `done`.
fn callback_command(dir: &std::path::Path) -> Command {
    require_test_transport();
    let tape = dir.join("responses.json");
    let replies = json!([
        {"content": "", "finish_reason": "tool_calls", "tool_calls": [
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

/// How long a cancel test waits for the worker's next frame before failing.
const FRAME_WAIT: Duration = Duration::from_secs(10);

/// A worker's stdout frames, read on a thread so a hung worker fails the test instead of blocking it.
struct Frames(std::sync::mpsc::Receiver<Value>);

impl Frames {
    fn read(stdout: BufReader<ChildStdout>) -> Self {
        let (frames, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in stdout.lines().map_while(Result::ok) {
                let frame = serde_json::from_str(&line).expect("SDK message");
                if frames.send(frame).is_err() {
                    break;
                }
            }
        });
        Self(receiver)
    }

    /// The next frame that is not an event; the events before it go to `events`.
    fn next_past_events_until(
        &self,
        events: &mut Vec<Value>,
        deadline: Instant,
    ) -> Result<Value, std::sync::mpsc::RecvTimeoutError> {
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(std::sync::mpsc::RecvTimeoutError::Timeout);
            }
            let frame = self.0.recv_timeout(left)?;
            if frame["type"] != "event" {
                return Ok(frame);
            }
            events.push(frame["event"]["event"].clone());
        }
    }

    /// Every frame until the worker closes stdout or reaches the deadline.
    fn rest(&self, deadline: Instant) -> Result<Vec<Value>, String> {
        let mut frames = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            match self.0.recv_timeout(left) {
                Ok(frame) => frames.push(frame),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Ok(frames),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break,
            }
        }
        Err(format!(
            "the worker did not finish after {} frames",
            frames.len()
        ))
    }
}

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

/// A worker whose agent call 1, `helper#1`, is held inside a pending `callback.lookup`.
struct HeldCall {
    child: Child,
    stdin: ChildStdin,
    frames: Frames,
    tool_call: Value,
    /// Events seen so far, unwrapped from their frames.
    events: Vec<Value>,
}

/// What the worker wrote after the host's last write, and how it exited.
struct Ended {
    /// Events from before the last write, then every frame after it, events unwrapped.
    timeline: Vec<Value>,
    status: std::process::ExitStatus,
    /// From the last write until the worker closed stdout.
    elapsed: Duration,
}

impl HeldCall {
    fn new(dir: &std::path::Path) -> Self {
        Self::with_plan(dir, &callback_plan(None))
    }

    fn with_plan(dir: &std::path::Path, plan: &Value) -> Self {
        Self::from_worker(callback_worker(dir), plan, &json!({}))
    }

    /// Holds call 1 on `child`, a worker launched from [`callback_command`], started with `secrets`.
    fn from_worker(mut child: Child, plan: &Value, secrets: &Value) -> Self {
        let mut stdin = child.stdin.take().expect("SDK stdin");
        let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
        let deadline = Instant::now() + FRAME_WAIT;
        let (tool_call, events) = start_pending_callback(&mut stdin, plan, secrets, |events| {
            frames
                .next_past_events_until(events, deadline)
                .unwrap_or_else(|err| {
                    stop_worker(&mut child, format_args!("callback handshake failed: {err}"))
                })
        });
        Self {
            child,
            stdin,
            frames,
            tool_call,
            events,
        }
    }

    fn next_reply(&mut self) -> Value {
        self.frames
            .next_past_events_until(&mut self.events, Instant::now() + FRAME_WAIT)
            .unwrap_or_else(|err| {
                stop_worker(&mut self.child, format_args!("waiting for a reply: {err}"))
            })
    }

    /// Writes `lines` in one write and reads the worker to its exit.
    fn end_with(self, lines: &[Value]) -> Ended {
        let Self {
            mut child,
            mut stdin,
            frames,
            events,
            ..
        } = self;
        let mut bytes = String::new();
        for line in lines {
            bytes.push_str(&line.to_string());
            bytes.push('\n');
        }
        let started = Instant::now();
        let deadline = started + FRAME_WAIT;
        let rest = std::thread::scope(|scope| {
            let (written, written_result) = std::sync::mpsc::sync_channel(1);
            let input = &mut stdin;
            scope.spawn(move || {
                let result = input
                    .write_all(bytes.as_bytes())
                    .and_then(|()| input.flush());
                drop(written.send(result));
            });
            let rest = frames
                .rest(deadline)
                .unwrap_or_else(|err| stop_worker(&mut child, err));
            match written_result.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(Ok(())) => {},
                Ok(Err(err)) => stop_worker(&mut child, format_args!("write to SDK stdin: {err}")),
                Err(err) => {
                    stop_worker(&mut child, format_args!("SDK writer did not finish: {err}"))
                },
            }
            rest
        });
        let elapsed = started.elapsed();
        drop(stdin);
        let status = wait_for_worker(&mut child, deadline);
        let timeline = events
            .into_iter()
            .chain(rest.into_iter().map(|frame| {
                if frame["type"] == "event" {
                    frame["event"]["event"].clone()
                } else {
                    frame
                }
            }))
            .collect();
        Ended {
            timeline,
            status,
            elapsed,
        }
    }
}

impl Ended {
    fn position(&self, what: &str, matches: impl Fn(&Value) -> bool) -> usize {
        self.timeline
            .iter()
            .position(matches)
            .unwrap_or_else(|| panic!("no {what} in {:?}", self.timeline))
    }

    fn helper_finished(&self) -> (usize, &Value) {
        let at = self.position("node_finished for helper#1", |event| {
            event["type"] == "node_finished" && event["node_id"] == "helper#1"
        });
        (at, &self.timeline[at])
    }

    fn run_finished_at(&self) -> usize {
        self.position("run_finished", |event| event["type"] == "run_finished")
    }

    fn finished(&self) -> &Value {
        let at = self.position("finished frame", |frame| frame["type"] == "finished");
        &self.timeline[at]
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

/// The cancelled call kept its own reason, closed before the run did, and the run succeeded.
fn assert_cancelled_before_a_good_finish(ended: &Ended) {
    let (at, node_finished) = ended.helper_finished();
    assert_eq!(
        node_finished["failure"],
        json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
        "{node_finished}"
    );
    assert!(at < ended.run_finished_at(), "{:?}", ended.timeline);
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_ends_a_held_agent_call_as_cancelled_and_the_run_goes_on() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());

    send(&mut held.stdin, &cancel_frame(1));
    let reply = held.next_reply();

    assert_cancelled_reply(&reply);
    let node_finished = held
        .events
        .iter()
        .find(|event| event["type"] == "node_finished" && event["node_id"] == "helper#1")
        .expect("helper#1 finished before its reply");
    assert_eq!(
        node_finished["failure"]["kind"], "cancelled",
        "{node_finished}"
    );
    let ended = held.end_with(&[finish_frame()]);
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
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

#[test]
fn cancel_settles_a_queued_agent_while_the_worker_slot_is_held() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());
    send(&mut held.stdin, &queued_agent_frame(2));
    send(&mut held.stdin, &cancel_frame(2));

    let reply = held.next_reply();
    assert_eq!(reply["type"], "reply", "{reply}");
    assert_eq!(reply["id"], 2, "{reply}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "cancelled", "{reply}");
    assert_eq!(reply["value"]["node_id"], "helper#2", "{reply}");
    assert_queued_cancel_lifecycle(&held.events, "helper#2");

    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let holder_reply = held.next_reply();
    assert_eq!(holder_reply["id"], 1, "{holder_reply}");
    assert_eq!(holder_reply["ok"], true, "{holder_reply}");
    let ended = held.end_with(&[finish_frame()]);
    assert_eq!(
        ended
            .timeline
            .iter()
            .filter(|event| event["node_id"] == "helper#2")
            .count(),
        2,
        "{:?}",
        ended.timeline
    );
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_reply_survives_immediate_finish_with_a_large_queue() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    let last_id = 16_001;
    plan["budget"]["max_agent_calls"] = json!(last_id);
    let held = HeldCall::with_plan(dir.path(), &plan);
    let node_id = format!("helper#{last_id}");
    let frames: Vec<_> = (2..=last_id)
        .map(queued_agent_frame)
        .chain([cancel_frame(last_id), finish_frame()])
        .collect();

    let ended = held.end_with(&frames);

    assert!(ended.status.success(), "{:?}", ended.status);
    let final_frame = ended
        .timeline
        .last()
        .expect("the worker sent no final frame");
    assert_eq!(final_frame["type"], "finished");
    assert_eq!(final_frame["ok"], true, "{final_frame}");
    let finished_at = assert_queued_cancel_lifecycle(&ended.timeline, &node_id);
    let replies: Vec<_> = ended
        .timeline
        .iter()
        .enumerate()
        .filter(|(_, frame)| frame["type"] == "reply" && frame["id"] == last_id)
        .collect();
    let [(reply_at, reply)] = replies.as_slice() else {
        panic!(
            "{node_id} finished at frame {finished_at}; expected one reply to call {last_id}, got {} in {} frames",
            replies.len(),
            ended.timeline.len(),
        );
    };
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "cancelled", "{reply}");
    assert_eq!(reply["value"]["node_id"], node_id, "{reply}");
    assert_eq!(
        reply["value"]["reason"], "cancelled by the embedder",
        "{reply}"
    );
    let holder_at = ended
        .timeline
        .iter()
        .position(|event| event["type"] == "node_finished" && event["node_id"] == "helper#1")
        .expect("the holder did not finish");
    assert!(
        finished_at < *reply_at && *reply_at < holder_at,
        "expected {node_id} finish, reply, then holder finish; got frames {finished_at}, {reply_at}, {holder_at}"
    );
    assert!(
        ended
            .timeline
            .iter()
            .all(|event| event["type"] != "llm_request_started" || event["node_id"] != node_id),
        "{node_id} made an LLM request"
    );
}

#[test]
fn cancel_applies_the_same_privacy_rule_to_queued_and_running_calls() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    plan["agents"]["helper"]["middleware"]["pii"]["fields"] = json!([
        {"id": "private-reason", "pointer": "/reason", "action": "block"}
    ]);
    let mut held = HeldCall::with_plan(dir.path(), &plan);
    send(&mut held.stdin, &queued_agent_frame(2));
    send(&mut held.stdin, &cancel_frame(2));
    let queued_reply = held.next_reply();
    send(&mut held.stdin, &cancel_frame(1));
    let running_reply = held.next_reply();
    let ended = held.end_with(&[finish_frame()]);

    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
    for (reply, id, node_id) in [
        (running_reply, 1, "helper#1"),
        (queued_reply, 2, "helper#2"),
    ] {
        assert_eq!(reply["type"], "reply", "{reply}");
        assert_eq!(reply["id"], id, "{reply}");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(
            reply["value"],
            json!({
                "kind": "privacy_blocked",
                "message": "agent blocked by privacy policy",
                "node_id": node_id,
            }),
        );
        let lifecycle: Vec<_> = ended
            .timeline
            .iter()
            .enumerate()
            .filter(|(_, event)| event["type"] == "node_finished" && event["node_id"] == node_id)
            .collect();
        let [(at, finished)] = lifecycle.as_slice() else {
            panic!("expected one node_finished for {node_id}: {lifecycle:?}");
        };
        assert!(*at < ended.run_finished_at(), "{:?}", ended.timeline);
        assert_eq!(finished["ok"], false, "{finished}");
        assert_eq!(finished["failure"], json!({"kind": "privacy_blocked"}));
        assert!(
            ended
                .timeline
                .iter()
                .all(|frame| frame["type"] != "reply" || frame["id"] != id),
            "worker replied again to call {id}"
        );
    }
}

/// Debug records on the worker's stderr that name SDK call `id` and say it was cancelled.
fn cancel_diagnostics(stderr: &str, id: u64) -> Vec<Value> {
    stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|record| {
            let fields = &record["fields"];
            fields["sdk.call_id"] == id
                && fields["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("cancelled"))
        })
        .collect()
}

/// A callback worker that logs at debug level, with its stderr read to the end on a thread.
fn debug_callback_worker(dir: &std::path::Path) -> (Child, std::thread::JoinHandle<String>) {
    let mut cmd = callback_command(dir);
    cmd.env("RUST_LOG", "debug").stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("launch Orno");
    let mut stderr = child.stderr.take().expect("SDK stderr");
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        stderr.read_to_string(&mut text).expect("read SDK stderr");
        text
    });
    (child, reader)
}

/// The blocked call got one `privacy_blocked` reply and finish under one refusal ID.
fn assert_one_identity_refusal(ended: &Ended, reply: &Value, id: u64) {
    assert_eq!(reply["type"], "reply", "{reply}");
    assert_eq!(reply["id"], id, "{reply}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "privacy_blocked", "{reply}");
    let refusal_id = reply["value"]["node_id"]
        .as_str()
        .expect("the blocked reply names its node");
    assert!(refusal_id.starts_with("privacy-refusal:"), "{reply}");
    let lifecycle: Vec<_> = ended
        .timeline
        .iter()
        .filter(|event| event["type"] == "node_finished" && event["node_id"] == refusal_id)
        .collect();
    let [finished] = lifecycle.as_slice() else {
        panic!(
            "expected one node_finished for {refusal_id}: {:?}",
            ended.timeline
        );
    };
    assert_eq!(finished["failure"], json!({"kind": "privacy_blocked"}));
    assert!(
        ended
            .timeline
            .iter()
            .all(|frame| frame["type"] != "reply" || frame["id"] != id),
        "worker replied again to call {id}: {:?}",
        ended.timeline
    );
}

/// Only the holder `helper#1` reached the model or the host.
fn assert_only_the_holder_left_the_worker(ended: &Ended) {
    for event in &ended.timeline {
        let llm = event["type"]
            .as_str()
            .is_some_and(|kind| kind.starts_with("llm_"));
        assert!(
            !llm || event["node_id"] == "helper#1",
            "the blocked agent reached the model: {event}"
        );
        assert!(
            event["type"] != "tool_call" || event["agent_node_id"] == "helper#1",
            "the blocked agent sent a host callback: {event}"
        );
    }
}

#[test]
fn cancel_of_an_identity_blocked_agent_keeps_its_name_out_of_diagnostics() {
    // Synthetic value: the secret doubles as the blocked agent's name.
    let secret = "orno_probe_q7Zr4kLm";
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    plan["agents"][secret] = plan["agents"]["helper"].clone();
    let (child, stderr_reader) = debug_callback_worker(dir.path());
    let mut held = HeldCall::from_worker(child, &plan, &json!({"PROBE_TOKEN": secret}));
    let held_tool_call = held.tool_call.clone();

    // Call 1 holds the only slot, so call 2 is still queued when its cancel arrives.
    let blocked_call = json!({"type": "call", "id": 2, "kind": "agent", "name": secret,
        "payload": {"prompt": "queued"}});
    let together = format!("{blocked_call}\n{}\n", cancel_frame(2));
    held.stdin
        .write_all(together.as_bytes())
        .and_then(|()| held.stdin.flush())
        .expect("send the call and its cancel in one write");
    let blocked_reply = held.next_reply();
    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let holder_reply = held.next_reply();
    let ended = held.end_with(&[finish_frame()]);
    let stderr = stderr_reader.join().expect("stderr reader thread");

    assert_eq!(holder_reply["id"], 1, "{holder_reply}");
    assert_eq!(holder_reply["ok"], true, "{holder_reply}");
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
    assert_one_identity_refusal(&ended, &blocked_reply, 2);
    assert_only_the_holder_left_the_worker(&ended);
    assert!(
        !cancel_diagnostics(&stderr, 2).is_empty(),
        "no debug record of cancelling SDK call 2 was captured"
    );
    for frame in ended
        .timeline
        .iter()
        .chain([&held_tool_call, &blocked_reply, &holder_reply])
    {
        assert!(!frame.to_string().contains(secret), "{frame}");
    }
    let leaks: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains(secret))
        .collect();
    assert!(
        leaks.is_empty(),
        "the blocked agent's name reached stderr: {leaks:#?}"
    );
}

#[test]
fn cancel_for_an_unknown_id_leaves_the_held_call_running() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());

    send(&mut held.stdin, &cancel_frame(99));
    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let reply = held.next_reply();

    assert_eq!(reply["type"], "reply", "{reply}");
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["value"]["text"], "done", "{reply}");
    let ended = held.end_with(&[finish_frame()]);
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_for_an_answered_call_changes_nothing() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());
    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let reply = held.next_reply();
    assert_eq!(reply["ok"], true, "{reply}");

    let ended = held.end_with(&[cancel_frame(1), finish_frame()]);

    assert!(
        ended
            .timeline
            .iter()
            .all(|frame| frame["type"] != "reply" && frame["type"] != "tool_call"),
        "{:?}",
        ended.timeline
    );
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_and_finish_in_one_write_still_end_the_call_as_cancelled() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let held = HeldCall::new(dir.path());

    let ended = held.end_with(&[cancel_frame(1), finish_frame()]);

    assert_cancelled_before_a_good_finish(&ended);
    let reply_at = ended.position("reply to call 1", |frame| {
        frame["type"] == "reply" && frame["id"] == 1
    });
    assert_cancelled_reply(&ended.timeline[reply_at]);
    let finished_at = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert!(reply_at < finished_at, "{:?}", ended.timeline);
}

#[test]
fn finish_after_the_cancelled_reply_keeps_the_cancel_reason() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());
    send(&mut held.stdin, &cancel_frame(1));
    let reply = held.next_reply();
    assert_cancelled_reply(&reply);

    let ended = held.end_with(&[finish_frame()]);

    assert_cancelled_before_a_good_finish(&ended);
}

#[test]
fn finish_with_a_held_call_never_cancelled_tears_it_down_without_the_grace_wait() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let held = HeldCall::new(dir.path());

    let ended = held.end_with(&[finish_frame()]);

    let (at, node_finished) = ended.helper_finished();
    let failure = &node_finished["failure"];
    // Closing the callback hub at finish races the runner's own teardown; either may end the call.
    let torn_down = *failure
        == json!({"kind": "cancelled", "reason": "run() returned while the call was in flight"})
        || (failure["kind"] == "executor_error"
            && failure["error"]
                .as_str()
                .is_some_and(|error| error.contains("disconnected")));
    assert!(torn_down, "{node_finished}");
    assert!(at < ended.run_finished_at(), "{:?}", ended.timeline);
    assert!(
        ended.elapsed < Duration::from_millis(1500),
        "only cancelled calls get the 2 s settle grace: {:?}",
        ended.elapsed
    );
}

/// An OpenAI-style provider that holds its first connection until the test releases it.
struct HeldProvider {
    url: String,
    entered: std::sync::mpsc::Receiver<Instant>,
    release: Option<std::sync::mpsc::Sender<()>>,
    worker: Option<std::thread::JoinHandle<bool>>,
}

impl HeldProvider {
    /// Answers the first request with a `callback_lookup` call once released.
    fn start() -> Self {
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
            let lookup = json!({
                "id": "held", "object": "chat.completion", "model": "m",
                "choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
                    "role": "assistant", "content": null,
                    "tool_calls": [{"id": "c1", "type": "function", "function": {
                        "name": "callback_lookup", "arguments": "{\"q\":\"ada\"}"}}]
                }}],
                "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6}
            });
            answer(socket, &lookup);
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

/// Reads one HTTP request from `socket` and answers it with `body`.
fn answer(mut socket: std::net::TcpStream, body: &Value) {
    socket
        .set_read_timeout(Some(FRAME_WAIT))
        .expect("provider read bound");
    let mut reader = BufReader::new(&mut socket);
    let mut length = 0;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).expect("provider request") == 0 || header == "\r\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().expect("content length");
        }
    }
    let mut request = vec![0; length];
    reader
        .read_exact(&mut request)
        .expect("provider request body");
    let body = body.to_string();
    write!(
        socket,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("provider response");
}

/// `helper` calls `callback.lookup` through `url` in its only turn.
fn cutoff_plan(url: &str) -> Value {
    let mut plan = callback_plan(None);
    let helper = &mut plan["agents"]["helper"];
    helper["base_url"] = json!(url);
    helper["headers"] = json!({"authorization": "Bearer fixture-key"});
    helper["policy"]["max_iterations"] = json!(1);
    let mut slow = helper.clone();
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
    DispatchClosed,
    ReplyHeld,
    CallbackRefused,
}

/// Reads the real worker's cutoff and callback refusal diagnostics over stderr.
fn dispatch_watching_worker(
    port: u16,
) -> (
    Child,
    std::sync::mpsc::Receiver<CutoffLog>,
    std::thread::JoinHandle<String>,
) {
    let mut child = sdk_command()
        .env_remove("OPENAI_API_KEY")
        .env(
            "RUST_LOG",
            "orno_core::tool::callback=debug,orno_sdk_test=debug",
        )
        .env("ORNO_TEST_SDK_REPLY_GATE", port.to_string())
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch Orno");
    let stderr = BufReader::new(child.stderr.take().expect("SDK stderr"));
    let (observed, logs) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        for line in stderr.lines().map_while(Result::ok) {
            let log = if line.contains(r#""message":"callback dispatch closed""#) {
                Some(CutoffLog::DispatchClosed)
            } else if line.contains(r#""message":"SDK fixture holds reply""#) {
                Some(CutoffLog::ReplyHeld)
            } else if line.contains(r#""message":"callback host is gone""#)
                && line.contains(r#""tool.name":"callback.lookup""#)
            {
                Some(CutoffLog::CallbackRefused)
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
    let expected = match logs.recv_timeout(FRAME_WAIT) {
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

fn expect_cutoff_log(
    logs: &std::sync::mpsc::Receiver<CutoffLog>,
    expected: CutoffLog,
    child: &mut Child,
) {
    match logs.recv_timeout(FRAME_WAIT) {
        Ok(observed) if observed == expected => {},
        observed if expected == CutoffLog::ReplyHeld => stop_worker(
            child,
            format_args!(
                "worker did not hold reply 2: {observed:?}. Build the worker in debug mode or with test-transport"
            ),
        ),
        observed => stop_worker(child, format_args!("expected {expected:?}: {observed:?}")),
    }
}

fn is_cutoff_sibling_finish(frame: &Value) -> bool {
    frame["type"] == "node_finished" && frame["node_id"] == "helper#1"
}

fn is_cutoff_sibling_timeout(frame: &Value) -> bool {
    frame["type"] == "node_timed_out" && frame["node_id"] == "helper#1"
}

fn frame_body(frame: Value) -> Value {
    if frame["type"] == "event" {
        frame["event"]["event"].clone()
    } else {
        frame
    }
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
            Ok(frame) => {
                let frame = frame_body(frame);
                if is_cutoff_sibling_finish(&frame)
                    || is_cutoff_sibling_timeout(&frame)
                    || frame["type"] == "reply" && frame["id"] == 2
                    || frame["type"] == "tool_call"
                {
                    stop_worker(
                        child,
                        format_args!("premature frame while cancel reply was held: {frame}"),
                    );
                }
                timeline.push(frame);
            },
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return,
            Err(err) => stop_worker(
                child,
                format_args!("worker lost stdout during settlement: {err}"),
            ),
        }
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
    let slow = json!({"type": "call", "id": 2, "kind": "agent", "name": "slow",
        "payload": {"prompt": "queued"}});
    let batch = format!("{slow}\n{}\n{terminal}\n", cancel_frame(2));
    stdin
        .write_all(batch.as_bytes())
        .and_then(|()| stdin.flush())
        .expect("send call, cancel and terminal frame in one write");
}

/// Holds `helper#1` in its provider request, then writes queued call 2 to `slow`, its
/// cancel and `terminal` in one write and releases the provider once dispatch closed.
fn cancel_then_cutoff(terminal: &Value, timeout_secs: Option<u64>) -> Cutoff {
    let provider = HeldProvider::start();
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind reply gate");
    gate.set_nonblocking(true)
        .expect("accept only after the gate signals");
    let port = gate.local_addr().expect("reply gate address").port();
    let (mut child, logs, stderr_reader) = dispatch_watching_worker(port);
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut timeline = Vec::new();
    let deadline = Instant::now() + FRAME_WAIT;
    let next = |timeline: &mut Vec<Value>, child: &mut Child| {
        frames
            .next_past_events_until(timeline, deadline)
            .unwrap_or_else(|err| stop_worker(child, format_args!("handshake failed: {err}")))
    };
    let ready = next(&mut timeline, &mut child);
    assert_eq!(ready["type"], "ready", "{ready}");
    let mut start = start_frame(&cutoff_plan(&provider.url), &json!({}));
    start["max_parallel"] = json!(1);
    send(&mut stdin, &start);
    let started = next(&mut timeline, &mut child);
    assert_eq!(started["type"], "started", "{started}");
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
    expect_cutoff_log(&logs, CutoffLog::CallbackRefused, &mut child);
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

/// The cancel sent before `terminal` was answered before the sibling the cutoff refused finished.
fn assert_cancel_reply_precedes_cutoff_sibling(
    terminal: &Value,
    timeout_secs: Option<u64>,
) -> Cutoff {
    let ended = cancel_then_cutoff(terminal, timeout_secs);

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
    ended
}

#[test]
fn cancel_reply_precedes_a_sibling_the_finish_cutoff_refused() {
    let ended = assert_cancel_reply_precedes_cutoff_sibling(&finish_frame(), Some(1));

    let finished = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert_eq!(ended.timeline[finished]["ok"], true, "{:?}", ended.timeline);
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_reply_precedes_a_sibling_the_fail_cutoff_refused() {
    let ended = assert_cancel_reply_precedes_cutoff_sibling(
        &json!({"type": "fail", "message": "controlled failure"}),
        None,
    );

    let finished = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert_eq!(
        ended.timeline[finished]["ok"], false,
        "{:?}",
        ended.timeline
    );
    assert!(!ended.status.success(), "{:?}", ended.status);
}
