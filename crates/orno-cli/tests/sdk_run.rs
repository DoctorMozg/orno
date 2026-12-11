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
    assert_eq!(
        ready["capabilities"],
        json!(["cancel", "deltas"]),
        "{ready}"
    );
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
        let next = |frames: &Frames| frames.0.recv_timeout(FRAME_WAIT).expect("SDK frame");
        assert_eq!(next(&frames)["type"], "ready");
        send(&mut stdin, start);
        assert_eq!(next(&frames)["type"], "started");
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
        self.frames.0.recv_timeout(FRAME_WAIT).expect("SDK frame")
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

fn sdk_stream_call(plan: &Value, response: &Value, secrets: &Value, stream: bool) -> Vec<Value> {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = StreamWorker::start(dir.path(), plan, response, secrets, None);
    worker.call_helper(stream);
    let mut timeline = Vec::new();
    worker.read_through_reply(&mut timeline);
    worker.finish(timeline)
}

fn sdk_stream_text(timeline: &[Value]) -> (String, &str) {
    let reply_idx = timeline
        .iter()
        .position(|frame| frame["type"] == "reply")
        .unwrap();
    let reply = &timeline[reply_idx];
    assert_eq!(reply["id"], 41, "{reply}");
    assert_eq!(reply["ok"], true, "{reply}");
    let mut joined = String::new();
    for (idx, frame) in timeline
        .iter()
        .enumerate()
        .filter(|(_, frame)| frame["type"] == "delta")
    {
        assert!(idx < reply_idx, "delta came after reply: {frame}");
        assert_eq!(frame["id"], 41, "{frame}");
        assert_eq!(frame["node_id"], "helper#1", "{frame}");
        assert_eq!(frame["kind"], "text", "{frame}");
        let text = frame["text"].as_str().expect("delta text");
        assert!(!text.is_empty(), "{frame}");
        joined.push_str(text);
    }
    (joined, reply["value"]["text"].as_str().expect("reply text"))
}

#[test]
fn sdk_stream_plain_text_is_opt_in() {
    let response = json!({"content": "A plain reply", "finish_reason": "stop"});
    for (stream, expected) in [(true, "A plain reply"), (false, "")] {
        let timeline = sdk_stream_call(&stream_plan(), &response, &json!({}), stream);
        let (deltas, reply) = sdk_stream_text(&timeline);
        assert_eq!(deltas, expected);
        assert_eq!(reply, "A plain reply");
    }
}

#[test]
fn sdk_stream_does_not_open_a_gate_for_a_nonstreaming_call() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let response = json!({"content": "No stream", "finish_reason": "stop"});
    let mut worker = StreamWorker::start(
        dir.path(),
        &stream_plan(),
        &response,
        &json!({}),
        Some("invalid-test-address"),
    );
    worker.call_helper(false);
    let mut timeline = Vec::new();
    worker.read_through_reply(&mut timeline);
    let timeline = worker.finish(timeline);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert!(deltas.is_empty());
    assert_eq!(reply, "No stream");
}

#[test]
fn sdk_stream_structured_output_only_streams_the_model_text() {
    let mut plan = stream_plan();
    plan["agents"]["helper"]["output_schema"] = json!({"type": "object",
        "properties": {"answer": {"type": "string"}}, "required": ["answer"]});
    let response = json!({"content": "Here it is", "finish_reason": "tool_calls", "tool_calls": [
        {"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"answer": "done"}}
    ]});
    let timeline = sdk_stream_call(&plan, &response, &json!({}), true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, "Here it is");
    assert_eq!(reply, r#"{"answer":"done"}"#);
}

#[test]
fn sdk_stream_structured_reply_preserves_resolved_pii_policy() {
    let response = json!({"content": "", "finish_reason": "tool_calls", "tool_calls": [
        {"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"answer": "fixturetail"}}
    ]});
    let answer = json!({"answer": "fixturetail"});
    let field = json!({"fields": [{"id": "mask-text", "pointer": "/text", "action": "redact"}]});
    let recognizer = json!({"recognizers": [{"id": "mask-serialized-answer", "kind": "regex",
        "pattern": r#""answer":"fixturetail""#, "action": "redact"}]});
    let answer_field = json!({"fields": [
        {"id": "mask-answer", "pointer": "/json/answer", "action": "redact"}
    ]});
    for (default, override_, expected) in [
        (field.clone(), None, None),
        (field, Some(json!(false)), Some(answer)),
        (json!(false), Some(recognizer), None),
        (
            answer_field,
            None,
            Some(json!({"answer": "[REDACTED:FIELD]"})),
        ),
    ] {
        let mut plan = stream_plan();
        plan["agents"]["helper"]["output_schema"] = json!({"type": "object",
            "properties": {"answer": {"type": "string"}}, "required": ["answer"]});
        plan["middleware"] = json!({"pii": default});
        if let Some(pii) = override_ {
            plan["agents"]["helper"]["middleware"] = json!({"pii": pii});
        }
        let timeline = sdk_stream_call(&plan, &response, &json!({}), false);
        assert!(timeline.iter().any(|frame| {
            let event = &frame["event"]["event"];
            event["type"] == "node_finished" && event["ok"] == true
        }));
        let reply = timeline
            .iter()
            .find(|frame| frame["type"] == "reply")
            .unwrap();
        assert_eq!(reply["ok"], expected.is_some());
        if let Some(answer) = expected {
            assert_eq!(reply["value"]["json"], answer);
            assert_eq!(reply["value"]["text"], answer.to_string());
        } else {
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert!(reply["value"].get("text").is_none());
        }
    }
}

#[test]
fn sdk_stream_command_ignores_a_same_named_agent_schema() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = stream_plan();
    plan["agents"]["helper"]["output_schema"] = json!({"type": "object"});
    plan["commands"] = json!({"helper": {"argv": ["printf", "fixturetail"]}});
    let response = json!({"content": "", "finish_reason": "stop"});
    let mut worker = StreamWorker::start(dir.path(), &plan, &response, &json!({}), None);
    send(
        &mut worker.stdin,
        &json!({"type": "call", "id": 41, "kind": "cmd", "name": "helper", "payload": {}}),
    );
    let mut timeline = Vec::new();
    worker.read_through_reply(&mut timeline);
    let timeline = worker.finish(timeline);
    let reply = timeline
        .iter()
        .find(|frame| frame["type"] == "reply")
        .unwrap();
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["stdout"], "fixturetail");
}

#[test]
fn sdk_stream_redacts_overlapping_secrets_across_frames() {
    let response = json!({"content": "before abc-XYZ-def after", "finish_reason": "stop"});
    let secrets = json!({"FIRST": "abc-XYZ", "SECOND": "XYZ-def"});
    let timeline = sdk_stream_call(&stream_plan(), &response, &secrets, true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, "before *** after");
    assert_eq!(deltas, reply);
    for frame in &timeline {
        let text = frame.to_string();
        for fragment in ["abc-", "XYZ", "-def"] {
            assert!(!text.contains(fragment), "{frame}");
        }
    }
}

#[test]
fn sdk_stream_is_disabled_under_pii_middleware() {
    let mut plan = stream_plan();
    plan["middleware"] = json!({"pii": {"recognizers": [
        {"id": "email", "kind": "email", "action": "redact"}
    ]}});
    let response = json!({"content": "A plain reply", "finish_reason": "stop"});
    let timeline = sdk_stream_call(&plan, &response, &json!({}), true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert!(deltas.is_empty());
    assert_eq!(reply, "A plain reply");
}

#[test]
fn sdk_stream_rejects_command_calls() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut events = Vec::new();
    let mut next = || {
        frames
            .next_past_events_until(&mut events, Instant::now() + FRAME_WAIT)
            .unwrap_or_else(|err| {
                stop_worker(&mut child, format_args!("waiting for SDK frame: {err}"))
            })
    };
    assert_eq!(next()["type"], "ready");
    let mut plan = small_budget();
    plan["commands"] = json!({"measure": {"argv": ["echo"]}});
    send(&mut stdin, &start_frame(&plan, &json!({})));
    assert_eq!(next()["type"], "started");
    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "cmd", "name": "measure",
        "stream": true, "payload": {"args": []}}),
    );
    let frame = next();
    assert_eq!(frame["type"], "finished", "{frame}");
    assert_eq!(frame["ok"], false, "{frame}");
    assert!(
        frame["error"]
            .as_str()
            .is_some_and(|error| error.contains("only agent calls stream")),
        "{frame}"
    );
    drop(stdin);
    assert!(!child.wait().expect("wait for Orno").success());
}

#[test]
fn sdk_stream_redacts_a_secret_the_marker_would_complete() {
    let response = json!({"content": "x placeholderfake-token-suffix y", "finish_reason": "stop"});
    let secrets = json!({"FIRST": "placeholder", "SECOND": "***fake-token-suffix"});
    let timeline = sdk_stream_call(&stream_plan(), &response, &secrets, true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, reply);
    assert!(
        deltas.starts_with("x ") && deltas.ends_with(" y"),
        "{deltas:?}"
    );
    assert!(!deltas.contains("***fake-token-suffix"), "{deltas:?}");
    for frame in &timeline {
        let text = frame.to_string();
        assert!(!text.contains("placeholder"), "{frame}");
        assert!(!text.contains("***fake-token-suffix"), "{frame}");
    }
}

#[test]
fn sdk_stream_and_whole_replies_do_not_form_secrets_in_raw_json() {
    let secret = r#"***\"suffix"#;
    let content = format!("before placeholder\"suffix {}after", "safe ".repeat(20));
    let response = json!({"content": content, "finish_reason": "stop"});
    let secrets = json!({"RAW": "placeholder", "ESCAPED_EDGE": secret});
    let leaks = [false, true].map(|stream| {
        let (raw, lines) = std::sync::mpsc::channel();
        let dir = tempfile::tempdir().expect("fixture directory");
        let cmd = StreamWorker::command(dir.path(), &response, None);
        let mut worker =
            StreamWorker::spawn(cmd, &start_frame(&stream_plan(), &secrets), |stdout| {
                Frames::read_with(stdout, move |line| raw.send(line.to_owned()).unwrap())
            });
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        let (deltas, reply) = sdk_stream_text(&timeline);
        assert!(reply.starts_with("before ") && reply.ends_with("after"));
        assert_eq!(deltas, if stream { reply } else { "" });
        let lines: Vec<_> = lines.try_iter().collect();
        assert_eq!(lines.len(), timeline.len() + 2);
        lines.iter().any(|line| line.contains(secret))
    });
    assert_eq!(leaks, [false, false], "credential in SDK stdout");
}

#[test]
fn sdk_stream_and_whole_replies_repair_a_marker_at_a_json_delimiter() {
    assert_sdk_marker_delimiter_is_safe(&[], true);
}

macro_rules! sdk_metadata_cases {
    ($($name:ident: $canary:literal),+ $(,)?) => {
        $(
            #[test]
            fn $name() {
                assert_sdk_repairs_wire_only_metadata($canary);
            }
        )+
    };
}

sdk_metadata_cases! {
    sdk_stream_repairs_delta_id: r#"41,"kind""#,
    sdk_stream_repairs_delta_kind: r#":"text","#,
    sdk_stream_repairs_delta_node_id: r#":"helper#1""#,
    sdk_stream_repairs_delta_text_key: r#","text":"#,
    sdk_stream_repairs_delta_type: r#":"delta""#,
    sdk_stream_repairs_reply_id: r#"41,"ok""#,
    sdk_stream_repairs_reply_ok: r#"true,"type""#,
    sdk_stream_repairs_reply_type: r#":"reply""#,
    sdk_stream_repairs_reply_value_key: r#","value":"#,
}

fn assert_sdk_repairs_wire_only_metadata(canary: &str) {
    let response = json!({"content": "A clean reply with enough text.", "finish_reason": "stop"});
    for stream in [false, true] {
        let (_dir, mut worker, raw) =
            capture_metadata_worker(&response, &json!({"CANARY": canary}));
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        assert_metadata_wire_safe(&raw, canary, timeline.len());
        let (deltas, reply) = sdk_stream_text(&timeline);
        assert_eq!(reply, response["content"]);
        assert_eq!(deltas, if stream { reply } else { "" });
    }
}

#[test]
fn sdk_stream_withholds_a_delta_with_a_secret_in_its_decoded_type() {
    let canary = "elta";
    let response = json!({"content": "A clean reply", "finish_reason": "stop"});
    for stream in [false, true] {
        let (_dir, mut worker, raw) =
            capture_metadata_worker(&response, &json!({"CANARY": canary}));
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        assert_metadata_wire_safe(&raw, canary, timeline.len());
        assert!(timeline.iter().all(|frame| frame["type"] != "delta"));
        if stream {
            let reply = timeline
                .iter()
                .find(|frame| frame["type"] == "reply")
                .unwrap();
            assert_eq!(reply["id"], 41);
            assert_eq!(reply["ok"], false);
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert_eq!(reply["value"]["node_id"], "helper#1");
        } else {
            let (deltas, reply) = sdk_stream_text(&timeline);
            assert_eq!(deltas, "");
            assert_eq!(reply, response["content"]);
        }
    }
}

#[test]
fn sdk_stream_and_whole_replies_withhold_a_colliding_integer_id() {
    let canary = "41";
    let response = json!({"content": "A clean reply", "finish_reason": "stop"});
    for stream in [false, true] {
        let (_dir, mut worker, raw) =
            capture_metadata_worker(&response, &json!({"CANARY": canary}));
        worker.call_helper(stream);
        let deadline = Instant::now() + FRAME_WAIT;
        let mut timeline = Vec::new();
        loop {
            let frame = worker
                .frames
                .next_until(deadline)
                .unwrap_or_else(|err| stop_worker(&mut worker.child, err));
            let replied = frame["type"] == "reply";
            let finished = frame["type"] == "finished";
            timeline.push(frame);
            if replied {
                timeline = worker.finish(timeline);
                break;
            }
            if finished {
                drop(worker.stdin);
                timeline.extend(
                    worker
                        .frames
                        .rest(deadline)
                        .unwrap_or_else(|err| stop_worker(&mut worker.child, err)),
                );
                assert!(!wait_for_worker(&mut worker.child, deadline).success());
                break;
            }
        }
        assert_metadata_wire_safe(&raw, canary, timeline.len());
        assert!(
            timeline
                .iter()
                .all(|frame| !matches!(frame["type"].as_str(), Some("delta" | "reply")))
        );
        assert_eq!(timeline.last().unwrap()["ok"], false);
    }
}

fn capture_metadata_worker(
    response: &Value,
    secrets: &Value,
) -> (
    tempfile::TempDir,
    StreamWorker,
    std::sync::mpsc::Receiver<String>,
) {
    let (raw, lines) = std::sync::mpsc::channel();
    let dir = tempfile::tempdir().expect("fixture directory");
    let cmd = StreamWorker::command(dir.path(), response, None);
    let worker = StreamWorker::spawn(cmd, &start_frame(&stream_plan(), secrets), |stdout| {
        Frames::read_with(stdout, move |line| raw.send(line.to_owned()).unwrap())
    });
    (dir, worker, lines)
}

fn assert_metadata_wire_safe(
    raw: &std::sync::mpsc::Receiver<String>,
    canary: &str,
    timeline_len: usize,
) {
    let lines: Vec<_> = raw.try_iter().collect();
    assert_eq!(lines.len(), timeline_len + 2);
    for line in lines {
        let frame: Value = serde_json::from_str(&line).expect("raw SDK frame");
        if matches!(frame["type"].as_str(), Some("delta" | "reply")) {
            assert!(
                !line.contains(canary),
                "wire metadata canary reached stdout"
            );
        }
    }
}

#[test]
fn sdk_stream_and_whole_replies_repair_a_marker_when_the_lowercase_escape_collides() {
    assert_sdk_marker_delimiter_is_safe(&[r"\u002a"], true);
}

#[test]
fn sdk_stream_and_whole_replies_withhold_an_unsafe_marker_encoding() {
    assert_sdk_marker_delimiter_is_safe(&[r"\u002a", r"\u002A"], false);
}

fn assert_sdk_marker_delimiter_is_safe(blocked_escapes: &[&str], expect_success: bool) {
    let edge = "***\"";
    let prefix = "before ".repeat(8);
    let response = json!({"content": format!("{prefix}placeholder"), "finish_reason": "stop"});
    let mut secrets = json!({"RAW": "placeholder", "DELIMITER_EDGE": edge});
    for (index, escape) in blocked_escapes.iter().enumerate() {
        secrets[format!("BLOCKED_ESCAPE_{index}")] = json!(escape);
    }
    let mut start = start_frame(&stream_plan(), &secrets);
    // Keep the event excerpt inside the clean prefix to isolate delta and reply framing.
    start["excerpt_bytes"] = json!(16);
    for stream in [false, true] {
        let (raw, lines) = std::sync::mpsc::channel();
        let dir = tempfile::tempdir().expect("fixture directory");
        let cmd = StreamWorker::command(dir.path(), &response, None);
        let mut worker = StreamWorker::spawn(cmd, &start, |stdout| {
            Frames::read_with(stdout, move |line| raw.send(line.to_owned()).unwrap())
        });
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        let reply = timeline
            .iter()
            .find(|frame| frame["type"] == "reply")
            .unwrap();
        if expect_success {
            let (deltas, reply) = sdk_stream_text(&timeline);
            assert_eq!(reply, format!("{prefix}***"));
            assert_eq!(deltas, if stream { reply } else { "" });
        } else {
            assert_eq!(reply["ok"], false);
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert_eq!(reply["value"]["node_id"], "helper#1");
            assert!(stream || timeline.iter().all(|frame| frame["type"] != "delta"));
            let joined: String = timeline
                .iter()
                .filter(|frame| frame["type"] == "delta")
                .map(|frame| frame["text"].as_str().expect("delta text"))
                .collect();
            assert!(prefix.starts_with(&joined));
        }
        let lines: Vec<_> = lines.try_iter().collect();
        assert_eq!(lines.len(), timeline.len() + 2);
        assert!(lines.iter().all(|line| !line.contains("placeholder")));
        let matched_frames: Vec<_> = lines
            .iter()
            .filter(|line| line.contains(edge))
            .map(|line| {
                let frame: Value = serde_json::from_str(line).expect("raw SDK frame");
                (
                    frame["type"].clone(),
                    frame["event"]["event"]["type"].clone(),
                )
            })
            .collect();
        assert!(matched_frames.is_empty(), "{matched_frames:?}");
        for &escape in blocked_escapes {
            assert!(lines.iter().all(|line| !line.contains(escape)));
        }
    }
}

#[test]
fn sdk_stream_marker_is_stable_in_whole_replies_and_deltas() {
    let response = json!({"content": "before placeholder after", "finish_reason": "stop"});
    for stream in [false, true] {
        for unused in ["unused-value", "unused*value"] {
            let secrets = json!({"RAW": "placeholder", "UNUSED": unused});
            let timeline = sdk_stream_call(&stream_plan(), &response, &secrets, stream);
            let (deltas, reply) = sdk_stream_text(&timeline);
            assert_eq!(reply, "before *** after");
            assert_eq!(deltas, if stream { reply } else { "" });
        }
    }
}

#[test]
fn sdk_stream_suppresses_an_unsafe_marker_and_blocks_the_invalid_structured_reply() {
    let mut plan = stream_plan();
    plan["agents"]["helper"]["output_schema"] = json!({"type": "object",
        "properties": {"answer": {"type": "string", "minLength": 1}}, "required": ["answer"]});
    let response = json!({"content": "placeholder", "finish_reason": "tool_calls", "tool_calls": [
        {"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"answer": "placeholder"}}
    ]});
    let secrets = json!({"RAW": "placeholder", "MARKER": "***"});
    let timeline = sdk_stream_call(&plan, &response, &secrets, true);
    assert!(timeline.iter().all(|frame| frame["type"] != "delta"));
    let reply = timeline
        .iter()
        .find(|frame| frame["type"] == "reply")
        .unwrap();
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["value"]["kind"], "privacy_blocked");
    for frame in timeline {
        let wire = frame.to_string();
        assert!(!wire.contains("placeholder"));
        assert!(!wire.contains("***"));
    }
}

/// The scripted model connects to the gate before its first delta and holds its
/// answer until the host writes one byte, so the host can see deltas arrive mid-answer.
#[test]
fn sdk_stream_delivers_deltas_before_the_model_finishes() {
    let content = "Streaming before the gate opens";
    let response = json!({"content": content, "finish_reason": "stop"});
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the stream gate");
    gate.set_nonblocking(true).expect("nonblocking gate");
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = StreamWorker::start(
        dir.path(),
        &stream_plan(),
        &response,
        &json!({}),
        Some(&gate.local_addr().expect("gate address").to_string()),
    );
    worker.call_helper(true);

    let mut timeline = Vec::new();
    loop {
        let frame = worker.next();
        assert_ne!(frame["type"], "reply", "replied before any delta: {frame}");
        assert_ne!(frame["type"], "finished", "{frame}");
        let is_delta = frame["type"] == "delta";
        timeline.push(frame);
        if is_delta {
            break;
        }
    }
    // The model connected before its first delta, so the connection is already queued.
    let (mut held, _) = gate
        .accept()
        .expect("the model never reached the stream gate");
    held.set_nonblocking(false).expect("blocking gate stream");
    held.write_all(b"1").expect("release the stream gate");
    worker.read_through_reply(&mut timeline);
    let timeline = worker.finish(timeline);

    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, content);
    assert_eq!(reply, content);
}

/// The next frame, also appended to `timeline`.
fn record_next(
    frames: &Frames,
    child: &mut Child,
    deadline: Instant,
    timeline: &mut Vec<Value>,
) -> Value {
    let frame = frames
        .next_until(deadline)
        .unwrap_or_else(|err| stop_worker(child, format_args!("waiting for an SDK frame: {err}")));
    timeline.push(frame.clone());
    frame
}

/// The next `reply` frame, with everything up to it appended to `timeline`.
fn record_through_reply(
    frames: &Frames,
    child: &mut Child,
    deadline: Instant,
    timeline: &mut Vec<Value>,
) -> Value {
    loop {
        let frame = record_next(frames, child, deadline, timeline);
        if frame["type"] == "reply" {
            return frame;
        }
    }
}

fn record_through_held_callback(
    frames: &Frames,
    child: &mut Child,
    deadline: Instant,
    timeline: &mut Vec<Value>,
) -> String {
    let mut early = String::new();
    loop {
        let frame = record_next(frames, child, deadline, timeline);
        if frame["type"] == "reply" {
            stop_worker(child, "agent replied before the held callback");
        }
        if frame["type"] == "delta" {
            let Some(text) = frame["text"].as_str() else {
                stop_worker(child, "early delta had no text");
            };
            early.push_str(text);
        }
        if frame["type"] == "tool_call" {
            return early;
        }
    }
}

#[test]
fn sdk_stream_cancel_keeps_deltas_before_the_active_reply_and_none_for_a_queued_call() {
    let secret = "hidden-fixture";
    let prefix = "Looking up ada now. ";
    let tail = " safe cancellation tail.";
    let content = format!("{prefix}{secret}{tail}");
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut child = scripted_lookup_command(dir.path(), &content)
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut timeline = Vec::new();
    let deadline = Instant::now() + FRAME_WAIT;
    let ready = record_next(&frames, &mut child, deadline, &mut timeline);
    let mut start = start_frame(&callback_plan(None), &json!({"TEST_TOKEN": secret}));
    start["max_parallel"] = json!(1);
    send(&mut stdin, &start);
    let started = record_next(&frames, &mut child, deadline, &mut timeline);
    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "helper",
            "stream": true, "payload": {"prompt": "who is ada?"}}),
    );
    let early = record_through_held_callback(&frames, &mut child, deadline, &mut timeline);
    let after_callback = timeline.len();

    let mut queued = queued_agent_frame(2);
    queued["stream"] = json!(true);
    send(&mut stdin, &queued);
    send(&mut stdin, &cancel_frame(2));
    let queued_reply = record_through_reply(&frames, &mut child, deadline, &mut timeline);
    let after_queued = timeline.len();
    send(&mut stdin, &cancel_frame(1));
    let active_reply = record_through_reply(&frames, &mut child, deadline, &mut timeline);
    send(&mut stdin, &finish_frame());
    let deadline = Instant::now() + FRAME_WAIT;
    let rest = frames
        .rest(deadline)
        .unwrap_or_else(|err| stop_worker(&mut child, err));
    timeline.extend(rest);
    drop(stdin);
    assert!(
        wait_for_worker(&mut child, deadline).success(),
        "{timeline:?}"
    );

    assert_eq!(ready["type"], "ready");
    assert_eq!(started["type"], "started");
    assert_eq!(early, format!("{prefix}***"));
    assert_eq!(queued_reply["id"], 2, "{queued_reply}");
    assert_eq!(queued_reply["value"]["kind"], "cancelled", "{queued_reply}");
    assert_cancelled_reply(&active_reply);
    assert_no_delta_during_queued_cancellation(
        &timeline[after_callback..],
        after_queued - after_callback,
    );
    assert_cancelled_stream(&timeline, &format!("{early}{tail}"), secret);
}

fn assert_no_delta_during_queued_cancellation(timeline: &[Value], after_queued: usize) {
    assert!(
        timeline[..after_queued]
            .iter()
            .all(|frame| frame["type"] != "delta")
    );
    let after_queued = &timeline[after_queued..];
    let active_settlement = after_queued
        .iter()
        .position(|frame| {
            let event = &frame["event"]["event"];
            frame["type"] == "event"
                && event["type"] == "node_finished"
                && event["node_id"] == "helper#1"
                && event["failure"]["kind"] == "cancelled"
        })
        .expect("active cancelled settlement");
    assert!(
        after_queued[..active_settlement]
            .iter()
            .all(|frame| frame["type"] != "delta"),
        "tail left the worker before the active cancellation settled"
    );
}

fn assert_cancelled_stream(timeline: &[Value], expected: &str, secret: &str) {
    let active_reply_at = timeline
        .iter()
        .position(|frame| frame["type"] == "reply" && frame["id"] == 1)
        .expect("active reply");
    let mut joined = String::new();
    for (at, frame) in timeline.iter().enumerate() {
        if frame["type"] == "delta" {
            assert_eq!(frame["id"], 1, "only the active call streamed");
            assert!(at < active_reply_at, "delta after the active reply");
            joined.push_str(frame["text"].as_str().expect("delta text"));
        }
        assert!(!frame.to_string().contains(secret));
    }
    assert_eq!(joined, expected);
}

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
    scripted_lookup_command(dir, "")
        .spawn()
        .expect("launch Orno")
}

fn start_pending_callback(
    stdin: &mut ChildStdin,
    plan: &Value,
    mut next: impl FnMut(&mut Vec<Value>) -> Value,
) -> (Value, Vec<Value>) {
    let mut events = Vec::new();
    let ready = next(&mut events);
    assert_eq!(ready["type"], "ready", "{ready}");
    let mut start = start_frame(plan, &json!({}));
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
    let (tool_call, events) = start_pending_callback(&mut stdin, plan, |events| {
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
        Self::read_with(stdout, |_| {})
    }

    fn next_until(&self, deadline: Instant) -> Result<Value, std::sync::mpsc::RecvTimeoutError> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(std::sync::mpsc::RecvTimeoutError::Timeout);
        }
        self.0.recv_timeout(left)
    }

    fn read_with(
        stdout: BufReader<ChildStdout>,
        mut inspect: impl FnMut(&str) + Send + 'static,
    ) -> Self {
        let (frames, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in stdout.lines().map_while(Result::ok) {
                inspect(&line);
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
            let frame = self.next_until(deadline)?;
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
        let mut child = callback_worker(dir);
        let mut stdin = child.stdin.take().expect("SDK stdin");
        let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
        let deadline = Instant::now() + FRAME_WAIT;
        let (tool_call, events) = start_pending_callback(&mut stdin, plan, |events| {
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

// Most stdout-writer tests below are unix-only: they rely on EPIPE from a closed pipe, `sh` and `kill`.

/// The worker's stderr, read on a thread so a chatty worker never blocks on a full pipe.
#[cfg(unix)]
struct StderrReader(std::sync::mpsc::Receiver<String>);

#[cfg(unix)]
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

#[cfg(unix)]
const BROKEN_STDOUT: &str = "event stream write failed (downstream closed?)";

/// The next frame, failing the test after `FRAME_WAIT`; hands `stdout` back so the test can close it.
#[cfg(unix)]
fn read_message_within(stdout: BufReader<ChildStdout>) -> (Value, BufReader<ChildStdout>) {
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut stdout = stdout;
        let message = read_message(&mut stdout);
        drop(done.send((message, stdout)));
    });
    result
        .recv_timeout(FRAME_WAIT)
        .expect("the worker went silent or closed stdout")
}

/// A worker past `started`, its stderr collected on a thread.
#[cfg(unix)]
struct StartedWorker {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr: StderrReader,
    start_sent_at: Instant,
}

#[cfg(unix)]
impl StartedWorker {
    /// Spawns `cmd` with stderr piped, reads `ready`, sends `start` on `plan` and reads `started`.
    fn start(mut cmd: Command, plan: &Value) -> Self {
        let mut child = cmd.stderr(Stdio::piped()).spawn().expect("launch Orno");
        let stderr = StderrReader::start(&mut child);
        let mut stdin = child.stdin.take().expect("SDK stdin");
        let stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
        let (ready, stdout) = read_message_within(stdout);
        assert_eq!(ready["type"], "ready", "{ready}");
        let start_sent_at = Instant::now();
        send(&mut stdin, &start_frame(plan, &json!({})));
        let (started, stdout) = read_message_within(stdout);
        assert_eq!(started["type"], "started", "{started}");
        Self {
            child,
            stdin,
            stdout,
            stderr,
            start_sent_at,
        }
    }
}

#[cfg(unix)]
#[test]
fn a_host_that_stops_reading_stdout_cannot_keep_the_worker_past_its_deadline() {
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 3},
        "commands": {"spew": {"argv": ["sh", "-c", "head -c 200000 /dev/zero | tr '\\0' x"]}}
    });
    let mut cmd = sdk_command();
    cmd.env("RUST_LOG", "warn");
    let StartedWorker {
        mut child,
        mut stdin,
        stdout,
        stderr: stderr_reader,
        start_sent_at,
    } = StartedWorker::start(cmd, &plan);

    // Ten calls of 200 KB output each, well over the pipe buffer, and nobody reads them.
    for id in 1..=10 {
        send(
            &mut stdin,
            &json!({"type": "call", "id": id, "kind": "cmd", "name": "spew", "payload": {"args": []}}),
        );
    }
    let status = exit_within(&mut child, Duration::from_secs(30));
    let elapsed = start_sent_at.elapsed();
    drop(stdout);
    drop(stdin);
    let stderr = stderr_reader.text();

    let status = status.unwrap_or_else(|| {
        panic!("the worker outlived its 3 s budget plus the drain grace: {stderr}")
    });
    assert!(
        !status.success(),
        "a run whose output was lost cannot succeed: {stderr}"
    );
    assert!(
        elapsed <= Duration::from_secs(3 + 5 + 5),
        "the worker took {elapsed:?} to exit after start: {stderr}"
    );
    let warnings: Vec<_> = stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| entry["level"] == "WARN")
        .map(|entry| entry["fields"].clone())
        .collect();
    assert!(
        warnings
            .iter()
            .any(|fields| fields["message"] == "SDK stdout drain timed out"
                && fields["sdk.grace_secs"] == 5),
        "a stalled stdout drain should warn with its grace: {stderr}"
    );
    assert!(
        warnings.iter().any(|fields| fields["message"]
            == "SDK run failed and its output is incomplete"
            && fields["error"]
                .as_str()
                .is_some_and(|error| error.contains("wall_clock"))),
        "the incomplete-output warning should retain the wall_clock budget error: {stderr}"
    );
}

#[cfg(unix)]
#[test]
fn closing_stdout_during_mcp_startup_ends_the_worker() {
    use std::net::Shutdown;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 60},
        "agents": {"user": {
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.slow.*"],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true}
        }},
        "mcp_servers": {"slow": {
            "transport": "stdio",
            "command": ["sleep", "60"],
            "startup_timeout_secs": 45
        }}
    });
    let (host, worker) = UnixStream::pair().expect("SDK stdout socket pair");
    host.set_read_timeout(Some(FRAME_WAIT))
        .expect("ready read timeout");
    let mut cmd = sdk_command();
    cmd.stdout(Stdio::from(OwnedFd::from(worker)))
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("launch Orno");
    drop(cmd);
    let stderr_reader = StderrReader::start(&mut child);
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(host);
    let mut line = String::new();
    let ready = stdout
        .read_line(&mut line)
        .ok()
        .and_then(|_| serde_json::from_str::<Value>(&line).ok());
    if !ready.as_ref().is_some_and(|frame| frame["type"] == "ready") {
        exit_within(&mut child, Duration::ZERO);
        panic!("expected ready, got {line:?}: {}", stderr_reader.text());
    }

    // Explicit shutdown also closes the read side for any inherited descriptor.
    stdout
        .get_ref()
        .shutdown(Shutdown::Read)
        .expect("close SDK stdout");
    send(&mut stdin, &start_frame(&plan, &json!({})));
    let status = exit_within(&mut child, Duration::from_secs(8));
    drop(stdin);
    let stderr = stderr_reader.text();

    let status =
        status.unwrap_or_else(|| panic!("SDK stdout closure did not interrupt startup: {stderr}"));
    assert!(!status.success(), "{stderr}");
    assert!(stderr.contains(BROKEN_STDOUT), "{stderr}");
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

#[cfg(unix)]
#[test]
fn closing_stdout_mid_run_ends_the_worker_well_before_its_budget() {
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    // Far above the 15 s limit below, so only the broken stdout can end the run in time.
    plan["budget"]["timeout_secs"] = json!(60);
    plan["commands"] = json!({"probe": {"argv": ["sh", "-c", ":"]}});
    let StartedWorker {
        mut child,
        mut stdin,
        stdout,
        stderr: stderr_reader,
        ..
    } = StartedWorker::start(scripted_lookup_command(dir.path(), ""), &plan);

    drop(stdout);
    let agent = json!({"type": "call", "id": 1, "kind": "agent", "name": "helper",
        "payload": {"prompt": "who is ada?"}});
    drop(writeln!(stdin, "{agent}"));

    // Another test spawning a child can briefly keep the pipe open past drop(stdout).
    let interval = Duration::from_secs(1);
    let mut next_probe = Instant::now() + interval;
    let mut id = 2;
    let status = exit_within_while(&mut child, Duration::from_secs(15), || {
        let now = Instant::now();
        if now >= next_probe {
            let probe = json!({"type": "call", "id": id, "kind": "cmd", "name": "probe",
                "payload": {"args": []}});
            drop(writeln!(stdin, "{probe}"));
            id += 1;
            next_probe = now + interval;
        }
    });
    drop(stdin);
    let stderr = stderr_reader.text();

    let status = status.unwrap_or_else(|| {
        panic!("a closed stdout left the worker waiting on its 60 s budget: {stderr}")
    });
    assert!(!status.success(), "{stderr}");
    assert!(stderr.contains(BROKEN_STDOUT), "{stderr}");
    assert!(
        !stderr.contains("wall_clock"),
        "the budget, not the broken stdout, ended the run: {stderr}"
    );
}

// Nothing in the run fails, so only the broken stdout (latched mid-run or at `finished`) can make the exit non-zero.
#[cfg(unix)]
#[test]
fn an_ok_run_whose_final_frames_cannot_be_written_exits_non_zero() {
    let StartedWorker {
        mut child,
        mut stdin,
        stdout,
        stderr: stderr_reader,
        ..
    } = StartedWorker::start(sdk_command(), &small_budget());

    // Read the last frame sent before finish so an earlier write cannot end the run.
    let (started, stdout) = read_message_within(stdout);
    assert_eq!(
        started["event"]["event"]["type"], "run_started",
        "{started}"
    );
    drop(stdout);
    // Give other children time to close any read ends inherited while spawning.
    std::thread::sleep(Duration::from_millis(500));
    send(&mut stdin, &finish_frame());
    let status = exit_within(&mut child, Duration::from_secs(15));
    drop(stdin);
    let stderr = stderr_reader.text();

    let status = status
        .unwrap_or_else(|| panic!("the worker hung on `finish` with stdout closed: {stderr}"));
    assert!(!status.success(), "{stderr}");
    assert!(stderr.contains(BROKEN_STDOUT), "{stderr}");
}

#[cfg(unix)]
#[test]
fn a_stdout_closed_before_ready_ends_the_worker_without_start() {
    let (reader, writer) = std::io::pipe().expect("stdout pipe");
    drop(reader);
    let mut cmd = sdk_command();
    cmd.stdout(Stdio::from(writer)).stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("launch Orno");
    // Closes the parent's copy of the pipe's write end, which `cmd` still holds.
    drop(cmd);
    let stderr_reader = StderrReader::start(&mut child);
    let stdin = child.stdin.take().expect("SDK stdin");

    let status = exit_within(&mut child, Duration::from_secs(15));
    drop(stdin);
    let stderr = stderr_reader.text();

    let status = status
        .unwrap_or_else(|| panic!("the worker waited for `start` with nowhere to write: {stderr}"));
    assert!(!status.success(), "{stderr}");
    assert!(stderr.contains(BROKEN_STDOUT), "{stderr}");
}

#[test]
fn a_host_that_reads_everything_gets_finished_last_and_exit_zero() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(&mut stdin, &start_frame(&small_budget(), &json!({})));
    assert_eq!(read_message(&mut stdout)["type"], "started");
    let frames = Frames::read(stdout);

    send(&mut stdin, &finish_frame());
    let rest = frames
        .rest(Instant::now() + FRAME_WAIT)
        .unwrap_or_else(|err| stop_worker(&mut child, err));
    let status = exit_within(&mut child, Duration::from_secs(15));
    drop(stdin);

    let last = rest
        .last()
        .unwrap_or_else(|| panic!("nothing after `started`"));
    assert_eq!(last["type"], "finished", "{rest:?}");
    assert_eq!(last["ok"], true, "{last}");
    assert!(
        rest.iter()
            .any(|frame| frame["type"] == "event"
                && frame["event"]["event"]["type"] == "run_finished"),
        "{rest:?}"
    );
    let status = status.expect("the worker did not exit after `finished`");
    assert!(status.success(), "{status:?}");
}
