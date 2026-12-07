use std::io::{BufRead, BufReader, Write};
use std::process::{ChildStdin, ChildStdout, Command, Stdio};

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

fn sdk() -> std::process::Child {
    Command::new(env!("CARGO_BIN_EXE_orno"))
        .arg("sdk-run")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("launch Orno")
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
            "secrets": []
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
            "secrets": []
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
        &json!({"type": "start", "plan": {"spelling_error": true}, "env": {}, "secrets": []}),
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
                        "on_parse_error": "fail"}
                }},
                "mcp_servers": {"slow": {
                    "transport": "stdio",
                    "command": ["sh", "-c", "touch \"$1\"; exec sleep 15", "mcp", started]
                }}
            },
            "env": {},
            "secrets": []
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
