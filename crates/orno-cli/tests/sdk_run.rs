use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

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
fn sdk_v1_parser_refuses_custom_kinds() {
    for kind in ["custom", "custom/fixture"] {
        let call = json!({
            "type": "call", "id": 41, "kind": kind, "name": "fixture", "payload": {}
        });
        let output = assert_cmd::Command::from_std(sdk_command())
            .timeout(Duration::from_secs(5))
            .write_stdin(format!("{call}\n"))
            .output()
            .expect("run SDK worker");
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 SDK stdout");
        let stderr = String::from_utf8(output.stderr).expect("UTF-8 SDK stderr");
        assert_eq!(output.status.code(), Some(1), "{kind}: {stderr}");

        let mut lines = stdout.lines();
        let ready: Value = serde_json::from_str(lines.next().expect("SDK ready frame"))
            .expect("SDK ready frame JSON");
        assert_eq!(ready["type"], "ready");
        let refused: Value = serde_json::from_str(lines.next().expect("SDK refused frame"))
            .expect("SDK refused frame JSON");
        assert_eq!(refused["type"], "refused", "{refused}");
        assert_eq!(refused["kind"], "invalid_options", "{refused}");
        let message = refused["message"].as_str().expect("refusal message");
        assert!(
            message.contains("invalid SDK run request")
                && message.contains("call")
                && message.contains("kind")
                && !message.contains(kind),
            "{refused}"
        );
        assert!(lines.next().is_none(), "{kind}: {stdout}");
        assert!(stderr.contains("invalid SDK run request"), "{stderr}");
        assert!(
            stderr.contains("call") && stderr.contains("kind") && !stderr.contains(kind),
            "{stderr}"
        );
    }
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
    assert!(final_message.get("output").is_none());
    assert!(events.iter().any(|event| event["node_id"] == "git#1"));
    assert_eq!(events.first().expect("start event")["type"], "run_started");
    let run_finished = events.last().expect("finish event");
    assert_eq!(run_finished["type"], "run_finished");
    assert_eq!(run_finished["output"], json!({"ran": true}));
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

struct BoundedChild {
    child: Child,
    exited: bool,
}

impl BoundedChild {
    fn wait_bounded(&mut self, bound: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + bound;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll Orno exit") {
                self.exited = true;
                return status;
            }
            if Instant::now() >= deadline {
                drop(self.child.kill());
                reap_bounded(&mut self.child, Duration::from_secs(2));
                self.exited = true;
                panic!("Orno worker did not exit within {bound:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn reap_bounded(child: &mut Child, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

impl Drop for BoundedChild {
    fn drop(&mut self) {
        if !self.exited {
            drop(self.child.kill());
            reap_bounded(&mut self.child, Duration::from_secs(2));
        }
    }
}

#[test]
fn refuses_an_invalid_plan_before_starting_the_callback() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut guard = BoundedChild {
        child,
        exited: false,
    };
    let deadline = Instant::now() + FRAME_WAIT;
    assert_eq!(
        frames.next_until(deadline).expect("SDK ready frame")["type"],
        "ready"
    );
    send(
        &mut stdin,
        &json!({"type": "start", "plan": {"spelling_error": true}, "env": {}, "secrets": {}}),
    );
    let refused = frames.next_until(deadline).expect("SDK refused frame");
    assert_eq!(refused["type"], "refused", "{refused}");
    assert_eq!(refused["kind"], "plan_invalid", "{refused}");
    assert!(
        !refused["message"]
            .as_str()
            .expect("refusal message")
            .is_empty(),
        "{refused}"
    );
    assert_eq!(
        frames.next_until(deadline),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
        "expected stdout EOF after refusal while stdin stays open"
    );
    assert!(!guard.wait_bounded(FRAME_WAIT).success());
    drop(stdin);
}

#[test]
fn sdk_redacts_declared_secret_values_from_plan_setup_errors() {
    let canary = "fixture-sdk-secret-scheme";
    let mut plan = small_budget();
    plan["mcp_servers"]["fixture"] = json!({
        "transport": "http",
        "url": format!("{canary}://example.invalid"),
    });
    let start = start_frame(&plan, &json!({"SDK_TEST_TOKEN": canary}));
    let output = assert_cmd::Command::from_std(sdk_command())
        .timeout(Duration::from_secs(5))
        .write_stdin(format!("{start}\n"))
        .output()
        .expect("run SDK worker");
    assert_eq!(output.status.code(), Some(1), "worker refused the setup");

    let stdout = String::from_utf8(output.stdout).expect("UTF-8 SDK stdout");
    let mut lines = stdout.lines();
    let ready: Value =
        serde_json::from_str(lines.next().expect("SDK ready frame")).expect("SDK ready frame JSON");
    assert_eq!(ready["type"], "ready");
    let refused: Value = serde_json::from_str(lines.next().expect("SDK refused frame"))
        .expect("SDK refused frame JSON");
    assert_eq!(refused["type"], "refused", "{refused}");
    assert_eq!(refused["kind"], "plan_invalid", "{refused}");
    let message = refused["message"].as_str().expect("refusal message");
    assert!(
        !message.is_empty() && !message.contains(canary),
        "SDK refusal must be non-empty and redacted: {refused}"
    );
    assert!(
        lines.next().is_none(),
        "setup failed before the run started"
    );
    let stderr = String::from_utf8(output.stderr).expect("UTF-8 SDK stderr");
    assert!(
        !stderr.contains(canary),
        "SDK startup diagnostics exposed a declared secret value"
    );
    assert!(stderr.contains("validating the SDK pipeline plan"));
    assert!(stderr.contains("url scheme"));
    assert!(stderr.contains("use https or http://localhost"));
}

#[test]
fn sdk_masks_auth_metadata_and_prefix_in_post_resolution_setup_errors() {
    let mut plan = small_budget();
    plan["mcp_servers"]["fixture"] = json!({
        "transport": "http",
        "url": "https://mcp.example.invalid/rpc",
        "auth": { "kind": "oauth_client_secret", "client_id": "fixture-sdk-client-id",
                  "client_secret": { "$secret": "SDK_TEST_TOKEN", "prefix": "fixture-sdk-prefix" } }
    });
    plan["git"] = json!({
        "repo": "missing-fixture-sdk-client-id-fixture-sdk-prefix-fixture-sdk-token",
        "max_worktrees": 1,
        "merge_into": []
    });
    let refusal = refused_start(&start_frame(
        &plan,
        &json!({"SDK_TEST_TOKEN": "fixture-sdk-token"}),
    ));
    assert!(
        refusal.stderr.contains("the run needs a git repository"),
        "{}",
        refusal.stderr
    );
    for marker in [
        "fixture-sdk-client-id",
        "fixture-sdk-prefix",
        "fixture-sdk-token",
    ] {
        assert!(!refusal.stderr.contains(marker), "SDK setup emits {marker}");
    }
}

#[cfg(all(unix, feature = "test-transport"))]
const OAUTH_STARTUP_FAILURE_MCP: &str = r#"
import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, value=None):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        if value is not None:
            self.wfile.write(json.dumps(value).encode())

    def do_GET(self):
        if self.path != "/.well-known/oauth-authorization-server":
            return self.reply(405)
        self.reply(200, {
            "issuer": base, "authorization_endpoint": base + "/authorize",
            "token_endpoint": base + "/token", "response_types_supported": ["code"],
            "token_endpoint_auth_methods_supported": ["client_secret_post"],
        })

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/token":
            return self.reply(200, {"access_token": token, "token_type": "Bearer", "expires_in": 60})
        if self.headers.get("Authorization") != "Bearer " + token:
            return self.reply(401)
        request = json.loads(body)
        method = request["method"]
        if method == "initialize":
            result = {
                "protocolVersion": request["params"]["protocolVersion"],
                "capabilities": {"tools": {}}, "serverInfo": {"name": "fixture", "version": "1"},
            }
            return self.reply(200, {"jsonrpc": "2.0", "id": request["id"], "result": result})
        if method == "tools/list":
            error = {"code": -32603, "message": f"listing failed for {token} and {client_id}"}
            return self.reply(200, {"jsonrpc": "2.0", "id": request["id"], "error": error})
        self.reply(202)

token, client_id = sys.argv[1:]
with HTTPServer(("127.0.0.1", 0), Handler) as server:
    base = f"http://127.0.0.1:{server.server_port}"
    print(base, flush=True)
    Thread(target=server.serve_forever, daemon=True).start()
    sys.stdin.read()
"#;

#[cfg(all(unix, feature = "test-transport"))]
#[test]
fn run_modes_redact_late_oauth_tokens_from_startup_errors() {
    const TOKEN: &str = "fixture-mcp-access-token";
    const CLIENT_ID: &str = "fixture-mcp-client-id";
    let mut server = Command::new("python3")
        .args(["-c", OAUTH_STARTUP_FAILURE_MCP, TOKEN, CLIENT_ID])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start OAuth fixture");
    let mut base = String::new();
    BufReader::new(server.stdout.take().expect("fixture stdout"))
        .read_line(&mut base)
        .expect("read fixture address");
    assert!(!base.is_empty(), "OAuth fixture exited before it was ready");

    let mut plan = small_budget();
    plan["agents"]["user"] = json!({
        "model": "m", "provider": "openai", "allowed_tools": ["mcp.fixture.*"],
        "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                   "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                   "max_parse_retries": 0},
    });
    plan["mcp_servers"]["fixture"] = json!({
        "transport": "http", "url": format!("{}/mcp", base.trim()),
        "auth": {"kind": "oauth_client_secret", "client_id": CLIENT_ID,
                 "client_secret": "fixture-mcp-client-secret"},
    });
    let root = tempfile::tempdir().expect("pipeline directory");
    let path = root.path().join("pipeline.js");
    std::fs::write(
        &path,
        format!("export function plan() {{ return {plan}; }} export async function run() {{}}"),
    )
    .expect("write pipeline");
    let cli = assert_cmd::Command::cargo_bin("orno")
        .expect("orno binary")
        .args(["run"])
        .arg(path)
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .timeout(Duration::from_secs(15))
        .output()
        .expect("run CLI");
    let sdk = refused_start(&start_frame(&plan, &json!({})));
    drop(server.stdin.take());
    assert!(server.wait().expect("reap OAuth fixture").success());

    assert_eq!(cli.status.code(), Some(1));
    for (mode, stderr) in [
        ("CLI", String::from_utf8(cli.stderr).expect("CLI stderr")),
        ("SDK", sdk.stderr),
    ] {
        let error = stderr.lines().find(|line| line.starts_with("error: "));
        assert!(
            error.is_some_and(|line| line.contains("listing failed for *** and ***")),
            "{mode} did not mask both startup secrets in its final error: {stderr}"
        );
    }
}

#[cfg(unix)]
#[test]
fn closing_the_client_during_mcp_startup_stops_the_run() {
    use std::thread::sleep;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().expect("MCP fixture directory");
    let started = dir.path().join("started");
    let first = dir.path().join("first.py");
    write_mcp_discovery_fixture(&first);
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
                    "model": "m", "provider": "openai", "allowed_tools": ["mcp.first.*", "mcp.slow.*"],
                    "policy": {"max_iterations": 1, "max_total_tokens": 1000,
                        "max_tool_calls": 1, "max_subagent_depth": 0,
                        "allow_mutations": true, "allow_network": true,
                        "max_parse_retries": 0}
                }},
                "mcp_servers": {
                    "first": {"transport":"stdio","command":["python3",first]},
                    "slow": {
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
            assert_mcp_startup_drain(&mut stdout);
            return;
        }
        sleep(Duration::from_millis(10));
    }
    child.kill().expect("stop unresponsive Orno");
    child.wait().expect("reap Orno");
    panic!("Orno kept waiting for the MCP server after the SDK disconnected");
}

#[cfg(unix)]
#[test]
fn sigint_during_failed_mcp_startup_drain_wins() {
    assert_host_signal_during_failed_mcp_startup_drain("-INT", 130);
}

#[cfg(unix)]
#[test]
fn sigterm_during_failed_mcp_startup_drain_wins() {
    assert_host_signal_during_failed_mcp_startup_drain("-TERM", 143);
}

#[cfg(unix)]
#[test]
fn stalled_file_stdout_keeps_startup_failure_exit() {
    assert_stalled_file_startup_exit(None, 1);
}

#[cfg(unix)]
#[test]
fn stalled_file_stdout_keeps_sigint_exit() {
    assert_stalled_file_startup_exit(Some("-INT"), 130);
}

#[cfg(unix)]
#[test]
fn stalled_file_stdout_keeps_sigterm_exit() {
    assert_stalled_file_startup_exit(Some("-TERM"), 143);
}

#[cfg(unix)]
fn assert_stalled_file_startup_exit(signal: Option<&str>, expected: i32) {
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    let dir = tempfile::tempdir().unwrap();
    let entered = dir.path().join("entered");
    let release = dir.path().join("release");
    let mut plan = failed_mcp_startup_plan(&entered, &release);
    plan["mcp_servers"]["first"]["command"] = json!([
        "sh",
        "-c",
        "read -r line && touch \"$1\"; while [ ! -e \"$2\" ]; do sleep 0.02; done",
        "fixture",
        entered,
        release,
    ]);
    let path = dir.path().join("pipeline.js");
    std::fs::write(
        &path,
        format!("export function plan() {{ return {plan}; }} export async function run() {{}}"),
    )
    .unwrap();
    let (_unread, mut writer) = UnixStream::pair().unwrap();
    let stdout = Stdio::from(OwnedFd::from(writer.try_clone().unwrap()));
    let mut child = Command::new(env!("CARGO_BIN_EXE_orno"))
        .arg("run")
        .arg(path)
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .stdout(stdout)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    stall_stdout_during_mcp_handshake(&mut child, &entered, &mut writer);
    if let Some(signal) = signal {
        assert!(
            Command::new("kill")
                .args([signal, &child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    } else {
        std::fs::write(release, "").unwrap();
    }
    let status = exit_within(&mut child, Duration::from_secs(12))
        .expect("Orno must exit while stdout stays full and open");
    assert_eq!(status.code(), Some(expected));
    if signal.is_none() {
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(
            stderr.contains("MCP server `first` failed to initialize"),
            "{stderr}"
        );
    }
}

#[cfg(unix)]
fn stall_stdout_during_mcp_handshake(
    child: &mut Child,
    entered: &std::path::Path,
    writer: &mut std::os::unix::net::UnixStream,
) {
    let deadline = Instant::now() + FRAME_WAIT;
    while !entered.exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("Orno exited before the MCP handshake: {status}");
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("MCP handshake did not start");
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // Fill the still-open stdout socket while the server holds its initialize reply.
    writer.set_nonblocking(true).unwrap();
    let padding = [b' '; 8192];
    loop {
        match writer.write(&padding) {
            Ok(n) => assert!(n > 0),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("could not fill stdout: {error}"),
        }
    }
    writer.set_nonblocking(false).unwrap();
}

#[cfg(unix)]
fn assert_host_signal_during_failed_mcp_startup_drain(signal: &str, code: i32) {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.py");
    write_mcp_discovery_fixture(&first);
    let release = dir.path().join("release");
    let fixture = std::fs::read_to_string(&first).unwrap();
    std::fs::write(
        &first,
        fixture + "\nimport pathlib, time\nwhile not pathlib.Path(sys.argv[1]).exists():\n    time.sleep(0.01)\n",
    ).unwrap();
    let mut child = sdk();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    let plan = failed_mcp_startup_plan(&first, &release);
    send(&mut stdin, &start_frame(&plan, &json!({})));
    let frames = Frames::read(stdout);
    let deadline = Instant::now() + FRAME_WAIT;
    loop {
        let frame = frames.next_until(deadline).expect("partial cleanup starts");
        let event = &frame["event"]["event"];
        if event["type"] == "mcp_server_shutting_down" && event["server"] == "first" {
            break;
        }
    }
    assert!(
        Command::new("kill")
            .args([signal, &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    std::fs::write(release, "").unwrap();
    let status = exit_within(&mut child, Duration::from_secs(7)).expect("bounded shutdown");
    let rest = frames.rest(Instant::now() + FRAME_WAIT).unwrap();
    assert_eq!(status.code(), Some(code), "{rest:?}");
    let events: Vec<_> = rest
        .iter()
        .filter(|frame| frame["type"] == "event")
        .map(|frame| &frame["event"]["event"])
        .collect();
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "mcp_server_exited" && event["server"] == "first"),
        "{events:?}"
    );
    let last = events.last().unwrap();
    assert_eq!(last["type"], "run_finished");
    assert_eq!(last["ok"], false);
    assert_eq!(last["failed_nodes"], json!(["<interrupted>"]));
    assert!(last["error"].is_null());
}

#[cfg(unix)]
fn failed_mcp_startup_plan(first: &std::path::Path, release: &std::path::Path) -> Value {
    json!({
            "budget":{"max_agent_calls":1,"timeout_secs":20},
            "agents":{"a":{
                "provider":"openai","model":"fixture","allowed_tools":["mcp.first.*","mcp.later.*"],
                "policy":{"max_iterations":1,"max_total_tokens":1000,"max_tool_calls":1,
                          "max_subagent_depth":0,"allow_mutations":false,"allow_network":false}
            }},
            "mcp_servers":{
                "first":{"transport":"stdio","effect":"read_only","command":["python3",first,release]},
                "later":{"transport":"stdio","effect":"read_only","command":["false"]}
            }
    })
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

#[cfg(unix)]
fn assert_mcp_startup_drain(stdout: &mut impl Read) {
    let mut remaining = String::new();
    stdout
        .read_to_string(&mut remaining)
        .expect("read MCP lifecycle");
    let stages: Vec<String> = remaining
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter_map(|frame| {
            let event = &frame["event"]["event"];
            (event["server"] == "first").then(|| event["type"].as_str().unwrap().to_owned())
        })
        .collect();
    assert_eq!(
        stages,
        [
            "mcp_server_starting",
            "mcp_server_handshaked",
            "mcp_server_shutting_down",
            "mcp_server_exited"
        ],
        "{remaining}"
    );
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
        json!(["cancel", "deltas", "hooks", "tape"]),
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
fn invalid_secret_names_are_refused_without_echoing_keys_or_values() {
    for (secrets, markers) in [
        (
            json!({"": "canary-empty-1"}),
            ["canary-empty-1", "canary-equals-2"],
        ),
        (
            json!({"API=TOKEN": "canary-equals-2"}),
            ["API=TOKEN", "canary-equals-2"],
        ),
    ] {
        let output = raw_sdk_input(&[start_frame(&small_budget(), &secrets)]);
        assert_sdk_decode_refusal(&output, "start", "secrets", markers);
    }
}

#[test]
fn malformed_secrets_are_refused_without_echoing_map_entries() {
    for (secrets, markers) in [
        (
            json!({"API_TOKEN": 271_828_182_845_u64}),
            ["API_TOKEN", "271828182845"],
        ),
        (
            json!({"API_TOKEN": {"nested": "canary-object-3"}}),
            ["API_TOKEN", "canary-object-3"],
        ),
    ] {
        let output = raw_sdk_input(&[start_frame(&small_budget(), &secrets)]);
        assert_sdk_decode_refusal(&output, "start", "secrets", markers);
    }
}

#[test]
fn a_secret_cannot_also_appear_in_env() {
    let value = "canary-in-env-4";
    let mut start = start_frame(&small_budget(), &json!({"API_TOKEN": value}));
    start["env"] = json!({"API_TOKEN":"plain"});
    let refusal = refused_start(&start);
    assert!(
        refusal.stderr.contains("cannot also appear in env"),
        "{}",
        refusal.stderr
    );
    assert!(!refusal.stderr.contains(value), "{}", refusal.stderr);
    assert!(
        refusal
            .frames
            .iter()
            .all(|frame| !frame.to_string().contains(value))
    );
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
fn sdk_worker_reports_weighted_cache_hit_usage() {
    // 15k raw tokens under a 10k run budget; the 9k cache reads at a tenth of the
    // input price weigh 900, so the call spends 6.9k and is admitted.
    let mut plan = stream_plan();
    plan["budget"]["max_total_tokens"] = json!(10_000);
    plan["agents"]["helper"]["price"] = json!({
        "input_usd_per_mtok": 10.0, "output_usd_per_mtok": 20.0, "cache_read_usd_per_mtok": 1.0,
    });
    let response = json!({"content": "A cached reply", "finish_reason": "stop", "usage": {
        "input_tokens": 12_000, "output_tokens": 3_000, "total_tokens": 15_000,
        "cache_read_tokens": 9_000,
    }});

    let timeline = sdk_stream_call(&plan, &response, &json!({}), false);

    let reply = timeline
        .iter()
        .find(|frame| frame["type"] == "reply")
        .expect("the call is answered");
    assert_eq!(reply["ok"], true, "the call is admitted: {reply}");
    assert_eq!(reply["value"]["usage"]["total_tokens"], 6_900, "{reply}");
    let finished = timeline
        .iter()
        .map(|frame| &frame["event"]["event"])
        .find(|event| event["type"] == "run_finished")
        .expect("run_finished frame");
    assert_eq!(finished["ok"], true, "{finished}");
    assert_eq!(finished["usage"]["total_tokens"], 6_900, "{finished}");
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
    let response = json!({"content": "Here it is", "finish_reason": "tool_calls", "tool_calls": [
        {"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"answer": "fixturetail", "note": "public-note"}}
    ]});
    let answer = json!({"answer": "fixturetail", "note": "public-note"});
    let field = json!({"fields": [{"id": "mask-text", "pointer": "/text", "action": "redact"}]});
    let recognizer = json!({"recognizers": [{"id": "mask-serialized-answer", "kind": "regex",
        "pattern": r#""answer":"fixturetail""#, "action": "redact"}]});
    let answer_field = json!({"fields": [
        {"id": "mask-answer", "pointer": "/json/answer", "action": "redact"}
    ]});
    for (default, override_, pii_active, expected) in [
        (field.clone(), Some(json!(false)), false, Some(answer)),
        (
            answer_field.clone(),
            None,
            true,
            Some(json!({"answer": "[REDACTED:FIELD]", "note": "public-note"})),
        ),
        (
            field.clone(),
            Some(answer_field),
            true,
            Some(json!({"answer": "[REDACTED:FIELD]", "note": "public-note"})),
        ),
        (field, None, true, None),
        (json!(false), Some(recognizer), true, None),
    ] {
        let mut plan = stream_plan();
        plan["agents"]["helper"]["output_schema"] = json!({"type": "object",
            "properties": {"answer": {"type": "string"}, "note": {"type": "string"}},
            "required": ["answer", "note"]});
        plan["middleware"] = json!({"pii": default});
        if let Some(pii) = override_ {
            plan["agents"]["helper"]["middleware"] = json!({"pii": pii});
        }
        for stream in [false, true] {
            let timeline = sdk_stream_call(&plan, &response, &json!({}), stream);
            let (reply_at, reply) = only_sdk_frame(&timeline, "reply", false);
            assert_eq!(reply["id"], 41);
            assert_eq!(reply["ok"], expected.is_some());
            if let Some(answer) = &expected {
                assert_eq!(&reply["value"]["json"], answer);
                assert_eq!(reply["value"]["text"], answer.to_string());
            } else {
                assert_eq!(reply["value"]["kind"], "privacy_blocked");
                assert!(reply["value"].get("text").is_none());
            }
            if !stream || pii_active {
                assert!(timeline.iter().all(|frame| frame["type"] != "delta"));
            } else {
                assert_eq!(sdk_stream_text(&timeline).0, response["content"]);
            }
            assert_sdk_settlement(&timeline, Some(reply_at), expected.is_some());
        }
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

fn assert_sdk_settlement(timeline: &[Value], reply_at: Option<usize>, node_ok: bool) {
    let (node_at, node) = only_sdk_frame(timeline, "node_finished", true);
    let (run_at, run) = only_sdk_frame(timeline, "run_finished", true);
    let (finished_at, finished) = only_sdk_frame(timeline, "finished", false);
    assert_eq!(node["node_id"], "helper#1", "{node}");
    assert_eq!(node["ok"], node_ok, "{node}");
    if node_ok {
        assert!(node["failure"].is_null(), "{node}");
        assert_eq!(run["failed_nodes"], json!([]), "{run}");
    } else {
        assert_eq!(
            node["failure"],
            json!({"kind": "privacy_blocked"}),
            "{node}"
        );
        assert_eq!(run["failed_nodes"], json!(["helper#1"]), "{run}");
    }
    assert_eq!(run["ok"], reply_at.is_some(), "{run}");
    assert_eq!(finished["ok"], reply_at.is_some(), "{finished}");
    assert!(node_at < run_at && run_at < finished_at, "{timeline:?}");
    if let Some(reply_at) = reply_at {
        assert!(node_at < reply_at && reply_at < run_at, "{timeline:?}");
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
        let (reply_at, reply) = only_sdk_frame(&timeline, "reply", false);
        if stream {
            assert_eq!(reply["id"], 41);
            assert_eq!(reply["ok"], false);
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert_eq!(reply["value"]["node_id"], "helper#1");
            assert!(reply["value"].get("text").is_none());
        } else {
            let (deltas, reply) = sdk_stream_text(&timeline);
            assert_eq!(deltas, "");
            assert_eq!(reply, response["content"]);
        }
        assert_sdk_settlement(&timeline, Some(reply_at), !stream);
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
        assert_sdk_settlement(&timeline, None, false);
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
struct Frames(std::sync::mpsc::Receiver<Result<Option<Value>, String>>);

struct ReplyPause {
    started: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

impl Frames {
    fn read(stdout: BufReader<ChildStdout>) -> Self {
        Self::read_frames(stdout, None, |_| {})
    }

    fn next_until(&self, deadline: Instant) -> Result<Value, std::sync::mpsc::RecvTimeoutError> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(std::sync::mpsc::RecvTimeoutError::Timeout);
        }
        match self.0.recv_timeout(left)? {
            Ok(Some(frame)) => Ok(frame),
            Ok(None) => Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
            Err(error) => panic!("SDK stdout reader failed: {error}"),
        }
    }

    fn read_with(
        stdout: BufReader<ChildStdout>,
        inspect: impl FnMut(&str) + Send + 'static,
    ) -> Self {
        Self::read_frames(stdout, None, inspect)
    }

    fn read_with_pause(stdout: impl BufRead + Send + 'static, pause: Option<ReplyPause>) -> Self {
        Self::read_frames(stdout, pause, |_| {})
    }

    fn read_frames(
        mut stdout: impl BufRead + Send + 'static,
        mut pause: Option<ReplyPause>,
        mut inspect: impl FnMut(&str) + Send + 'static,
    ) -> Self {
        let (frames, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut read_frames = || {
                loop {
                    let mut line = Vec::new();
                    if pause.is_some() {
                        (&mut stdout)
                            .take(32)
                            .read_until(b'\n', &mut line)
                            .map_err(|error| format!("reading SDK frame header: {error}"))?;
                        let payload_header = line.windows(7).any(|part| part == b"\"id\":3,");
                        if let Some(pause) = pause.take_if(|_| payload_header) {
                            pause.started.send(()).map_err(|error| error.to_string())?;
                            pause.resume.recv_timeout(FRAME_WAIT).map_err(|error| {
                                format!("waiting for the host to resume reading: {error}")
                            })?;
                        }
                    }
                    if !line.ends_with(b"\n") {
                        stdout
                            .read_until(b'\n', &mut line)
                            .map_err(|error| format!("reading SDK stdout: {error}"))?;
                    }
                    if line.is_empty() {
                        return Ok(None);
                    }
                    if !line.ends_with(b"\n") {
                        return Err("unterminated SDK frame".to_owned());
                    }
                    let frame: Value = serde_json::from_slice(&line)
                        .map_err(|error| format!("invalid SDK frame: {error}"))?;
                    if !valid_native_frame(&frame) {
                        return Err(format!("invalid SDK frame fields: {frame}"));
                    }
                    inspect(
                        std::str::from_utf8(&line)
                            .map_err(|error| format!("SDK frame is not UTF-8: {error}"))?
                            .trim_end_matches('\n'),
                    );
                    if frames.send(Ok(Some(frame))).is_err() {
                        return Ok(None);
                    }
                }
            };
            drop(frames.send(read_frames()));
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
                Ok(Ok(Some(frame))) => frames.push(frame),
                Ok(Ok(None)) => return Ok(frames),
                Ok(Err(error)) => return Err(error),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err("SDK stdout reader exited before reporting EOF".into());
                },
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break,
            }
        }
        Err(format!(
            "the worker did not finish after {} frames",
            frames.len()
        ))
    }
}

fn valid_native_frame(frame: &Value) -> bool {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    let valid_id = || {
        frame["id"]
            .as_u64()
            .is_some_and(|id| (1..=MAX_SAFE_INTEGER).contains(&id))
    };
    match frame["type"].as_str() {
        Some("ready") => {
            frame["run_id"].is_string()
                && frame["version"].is_string()
                && frame.get("capabilities").is_none_or(|value| {
                    value
                        .as_array()
                        .is_some_and(|items| items.iter().all(Value::is_string))
                })
        },
        Some("refused") => frame["kind"].is_string() && frame["message"].is_string(),
        Some("started") => true,
        Some("event") => {
            let event = &frame["event"];
            event["schema_version"]
                .as_u64()
                .is_some_and(|v| v <= MAX_SAFE_INTEGER)
                && event["seq"].as_u64().is_some_and(|v| v <= MAX_SAFE_INTEGER)
                && event["timestamp"].is_string()
                && event["event"]["type"].is_string()
        },
        Some("reply") => valid_id() && frame["ok"].is_boolean() && frame.get("value").is_some(),
        Some("tool_call") => {
            valid_id()
                && frame["tool"].is_string()
                && frame["args"].is_object()
                && frame["agent_node_id"].is_string()
        },
        Some("delta") => {
            valid_id()
                && frame["node_id"].is_string()
                && frame["kind"] == "text"
                && frame["text"].is_string()
        },
        Some("hook") => {
            frame["id"].is_u64()
                && frame["hook"].is_string()
                && frame["node_id"].is_string()
                && frame["agent_name"].is_string()
                && frame["depth"].is_u64()
                && frame["iteration"].is_u64()
        },
        Some("finished") => match frame["ok"].as_bool() {
            Some(true) => true,
            Some(false) => frame["error"].is_string(),
            None => false,
        },
        _ => false,
    }
}

#[test]
fn native_frames_reject_malformed_suffix() {
    assert_native_frames_reject_suffix(b"not-json\n");
}

#[test]
fn native_frames_reject_unterminated_suffix() {
    assert_native_frames_reject_suffix(br#"{"type":"finished","ok":false}"#);
}

#[test]
fn native_frames_reject_protocol_invalid_suffix() {
    assert_native_frames_reject_suffix(b"{\"type\":\"tool_call\"}\n");
}

#[test]
fn native_frames_reject_invalid_delta_fields() {
    let delta =
        json!({"type": "delta", "id": 1, "node_id": "helper#1", "kind": "text", "text": ""});
    for field in ["id", "node_id", "kind", "text"] {
        let mut malformed = delta.clone();
        malformed
            .as_object_mut()
            .expect("delta object")
            .remove(field);
        let line = format!("{malformed}\n");
        assert_native_frames_reject_suffix(line.as_bytes());
    }
    for (field, invalid) in [
        ("id", json!(0)),
        ("id", json!(1_u64 << 53)),
        ("node_id", json!(false)),
        ("kind", json!("image")),
        ("text", json!(42)),
    ] {
        let mut malformed = delta.clone();
        malformed[field] = invalid;
        let line = format!("{malformed}\n");
        assert_native_frames_reject_suffix(line.as_bytes());
    }
}

fn assert_native_frames_reject_suffix(suffix: &[u8]) {
    let mut input = b"{\"type\":\"finished\",\"ok\":true}\n".to_vec();
    input.extend_from_slice(suffix);
    let frames = Frames::read_with_pause(std::io::Cursor::new(input), None);
    assert!(frames.rest(Instant::now() + FRAME_WAIT).is_err());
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
                && fields["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("wall_clock deadline"))),
        "a stalled stdout drain should warn at the run deadline: {stderr}"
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

fn is_cutoff_sibling_timeout(frame: &Value) -> bool {
    frame["type"] == "node_timed_out" && frame["node_id"] == "helper#1"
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

fn fail_frame() -> Value {
    json!({"type": "fail", "message": "controlled failure"})
}

fn assert_nested_cutoff_events(terminal: &Value, timeout_secs: Option<u64>, ok: bool) {
    let ended = assert_cancel_reply_precedes_cutoff_sibling(terminal, timeout_secs, true);
    let finished = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert_eq!(ended.timeline[finished]["ok"], ok, "{:?}", ended.timeline);
    assert_eq!(ended.status.success(), ok, "{:?}", ended.status);
}

const PAYLOAD_BYTES: usize = 1024 * 1024;
const PAYLOAD_GATE: &str = "ORNO_TEST_SDK_STDOUT_PAYLOAD_GATE";
const GRACE_EARLIEST_EXPIRY: Duration = Duration::from_millis(1850);
const GRACE_LATEST_EXPIRY: Duration = Duration::from_millis(2750);
const BURST_TOOL_TURNS: u64 = 70;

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

fn utc_timestamp(record: &Value) -> OffsetDateTime {
    OffsetDateTime::parse(
        record["timestamp"].as_str().expect("UTC timestamp"),
        &Rfc3339,
    )
    .expect("RFC 3339 timestamp")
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

struct HookWorker {
    sdk: StreamWorker,
    events: Vec<Value>,
}

impl HookWorker {
    fn send(&mut self, frame: &Value) {
        send(&mut self.sdk.stdin, frame);
    }

    fn send_pair(&mut self, first: &Value, second: &Value) {
        let batch = format!("{first}\n{second}\n");
        self.sdk
            .stdin
            .write_all(batch.as_bytes())
            .expect("send ordered SDK messages");
    }

    fn model_requests(&self) -> usize {
        self.events
            .iter()
            .filter(|event| event["type"] == "llm_request_started")
            .count()
    }
}

fn hook_worker(command: Command, plan: &Value, hooks: &[&str]) -> HookWorker {
    let mut start = start_frame(plan, &json!({}));
    start["hooks"] = json!(hooks);
    let mut worker = StreamWorker::spawn(command, &start, Frames::read);
    send(
        &mut worker.stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "helper",
            "payload": {"prompt": "Tell me the answer."}}),
    );
    HookWorker {
        sdk: worker,
        events: Vec::new(),
    }
}

fn next_hook_message(worker: &mut HookWorker, kind: &str) -> Value {
    let frame = worker
        .sdk
        .frames
        .next_past_events_until(&mut worker.events, Instant::now() + FRAME_WAIT)
        .unwrap_or_else(|err| {
            stop_worker(
                &mut worker.sdk.child,
                format_args!("waiting for {kind}: {err}"),
            )
        });
    if frame["type"] != kind {
        stop_worker(
            &mut worker.sdk.child,
            format_args!("expected {kind}, got {frame}"),
        );
    }
    frame
}

fn assert_hook_context(hook: &Value, kind: &str, agent: &str, depth: u32, iteration: u32) -> u64 {
    assert_eq!(hook["hook"], kind, "{hook}");
    assert_eq!(hook["node_id"], "helper#1", "{hook}");
    assert_eq!(hook["agent_name"], agent, "{hook}");
    assert_eq!(hook["depth"], depth, "{hook}");
    assert_eq!(hook["iteration"], iteration, "{hook}");
    hook["id"].as_u64().expect("hook id")
}

fn next_model_hook(worker: &mut HookWorker, agent: &str, depth: u32, iteration: u32) -> u64 {
    let hook = next_hook_message(worker, "hook");
    assert_eq!(hook["llm_call"], "turn", "{hook}");
    assert_hook_context(&hook, "before_llm_call", agent, depth, iteration)
}

fn hook_result(id: u64, abort: Option<&str>) -> Value {
    let mut result = json!({"type": "hook_result", "id": id});
    if let Some(reason) = abort {
        result["abort"] = json!(reason);
    }
    result
}

fn finish_hook_run(worker: HookWorker) -> usize {
    let requests_before_finish = worker.model_requests();
    let timeline = worker.sdk.finish(Vec::new());
    let (_, finished) = only_sdk_frame(&timeline, "finished", false);
    assert_eq!(timeline.last(), Some(finished), "{timeline:?}");
    assert_eq!(finished["ok"], true, "{finished}");
    assert!(
        timeline
            .iter()
            .all(|frame| frame["type"] == "event" || frame["type"] == "finished"),
        "unexpected message after the agent reply: {timeline:?}"
    );
    requests_before_finish
        + timeline
            .iter()
            .filter(|frame| frame["event"]["event"]["type"] == "llm_request_started")
            .count()
}

fn assert_hooked_reply(worker: &mut HookWorker, text: &str) {
    let reply = next_hook_message(worker, "reply");
    assert_eq!(reply["id"], 1, "{reply}");
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["value"]["text"], text, "{reply}");
}

fn assert_hook_abort(worker: &mut HookWorker, kind: &str, reason: &str) {
    let reply = next_hook_message(worker, "reply");
    assert_eq!(reply["id"], 1, "{reply}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "executor_error", "{reply}");
    assert_eq!(reply["value"]["node_id"], "helper#1", "{reply}");
    let message = reply["value"]["message"].as_str().expect("abort message");
    assert!(
        message.contains(&format!("hook `{kind}` aborted the agent run: {reason}")),
        "{reply}"
    );
}

fn answer_lookup(worker: &mut HookWorker) {
    let call = next_hook_message(worker, "tool_call");
    assert_eq!(call["tool"], "lookup", "{call}");
    worker.send(
        &json!({"type": "tool_result", "id": call["id"], "ok": true, "content": "found Ada"}),
    );
}

#[test]
fn sdk_hooks_allow_each_model_turn() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = hook_worker(
        callback_command(dir.path()),
        &callback_plan(None),
        &["before_llm_call"],
    );

    let first = next_model_hook(&mut worker, "helper", 0, 0);
    assert_eq!(worker.model_requests(), 0);
    worker.send(&hook_result(first, None));
    answer_lookup(&mut worker);
    let second = next_model_hook(&mut worker, "helper", 0, 1);
    assert_eq!(worker.model_requests(), 1);
    assert_ne!(first, second);
    worker.send(&hook_result(second, None));

    assert_hooked_reply(&mut worker, "done");
    assert_eq!(finish_hook_run(worker), 2);
}

#[test]
fn sdk_hooks_carry_the_assistant_turn_and_tool_result() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    plan["agents"]["helper"]["policy"]["max_iterations"] = json!(3);
    // A gate sees the signed provider payload even when normal output would redact it.
    let signature = "Bearer sdk-hook-signature-fixture";
    plan["agents"]["helper"]["headers"] = json!({"authorization": signature});
    let call = json!({"call_id": "c1", "fn_name": "callback_lookup", "fn_arguments": {"q": "ada"}});
    let reasoning = json!([{"type": "signature", "signature": signature}]);
    let raw =
        json!([{"provider": "openai", "model": "m", "data": {"provider_part": [7, "opaque"]}}]);
    let command = hook_command(
        dir.path(),
        &json!([
            {"content": "looking up Ada", "finish_reason": "tool_calls",
                "tool_calls": [call], "reasoning": reasoning, "raw_blocks": raw},
            {"content": "done", "finish_reason": "stop"}
        ]),
    );
    let mut worker = hook_worker(command, &plan, &["before_dispatch", "after_result"]);

    let dispatch = next_hook_message(&mut worker, "hook");
    let dispatch_id = assert_hook_context(&dispatch, "before_dispatch", "helper", 0, 0);
    assert_eq!(
        dispatch["turn"],
        json!({
            "content": "looking up Ada", "calls": [call], "reasoning": reasoning, "raw": raw
        })
    );
    worker.send(&hook_result(dispatch_id, None));
    answer_lookup(&mut worker);

    let after = next_hook_message(&mut worker, "hook");
    let after_id = assert_hook_context(&after, "after_result", "helper", 0, 0);
    assert_ne!(dispatch_id, after_id);
    assert_eq!(after["call"], call, "{after}");
    assert_eq!(
        after["result"],
        json!({"role": "tool_result", "call_id": "c1", "content": "found Ada"}),
        "{after}"
    );
    worker.send(&hook_result(after_id, None));
    assert_hooked_reply(&mut worker, "done");
    finish_hook_run(worker);
}

#[test]
fn sdk_hooks_abort_before_dispatch_keeps_the_callback_from_the_host() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = hook_worker(
        callback_command(dir.path()),
        &callback_plan(None),
        &["before_dispatch"],
    );

    let dispatch = next_hook_message(&mut worker, "hook");
    let id = assert_hook_context(&dispatch, "before_dispatch", "helper", 0, 0);
    assert_eq!(worker.model_requests(), 1);
    worker.send(&hook_result(id, Some("decline dispatch")));

    assert_hook_abort(&mut worker, "before_dispatch", "decline dispatch");
    assert_eq!(finish_hook_run(worker), 1);
}

#[test]
fn sdk_hooks_abort_after_result_keeps_the_next_turn_from_the_model() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = hook_worker(
        callback_command(dir.path()),
        &callback_plan(None),
        &["after_result"],
    );

    answer_lookup(&mut worker);
    let after = next_hook_message(&mut worker, "hook");
    let id = assert_hook_context(&after, "after_result", "helper", 0, 0);
    assert_eq!(after["result"]["role"], "tool_result", "{after}");
    assert_eq!(worker.model_requests(), 1);
    worker.send(&hook_result(id, Some("decline next turn")));

    assert_hook_abort(&mut worker, "after_result", "decline next turn");
    assert_eq!(finish_hook_run(worker), 1);
}

fn hook_command(dir: &std::path::Path, responses: &Value) -> Command {
    require_test_transport();
    let tape = dir.join("responses.json");
    std::fs::write(&tape, responses.to_string()).expect("write scripted hook replies");
    let mut command = sdk_command();
    command
        .current_dir(dir)
        .env_remove("OPENAI_API_KEY")
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape);
    command
}

fn pending_model_hook(dir: &std::path::Path, nested: bool) -> (HookWorker, u64) {
    let mut plan = stream_plan();
    plan["budget"]["timeout_secs"] = json!(30);
    let done = json!({"content": "done", "finish_reason": "stop"});
    let responses = if nested {
        plan["agents"]["leaf"] = plan["agents"]["helper"].clone();
        let helper = &mut plan["agents"]["helper"];
        helper["allowed_tools"] = json!(["subagent.leaf"]);
        helper["policy"]["max_iterations"] = json!(3);
        helper["policy"]["max_tool_calls"] = json!(2);
        helper["policy"]["max_subagent_depth"] = json!(1);
        json!([
            {"content": "", "finish_reason": "tool_calls", "tool_calls": [
                {"call_id": "delegate", "fn_name": "subagent_leaf",
                    "fn_arguments": {"prompt": "Find Ada"}}
            ]},
            {"content": "leaf answer", "finish_reason": "stop"},
            done
        ])
    } else {
        json!([done])
    };
    let mut worker = hook_worker(hook_command(dir, &responses), &plan, &["before_llm_call"]);
    let root = next_model_hook(&mut worker, "helper", 0, 0);
    assert_eq!(worker.model_requests(), 0);
    if nested {
        worker.send(&hook_result(root, None));
        let child = next_model_hook(&mut worker, "leaf", 1, 0);
        assert_eq!(worker.model_requests(), 1);
        assert_ne!(root, child);
        (worker, child)
    } else {
        (worker, root)
    }
}

#[test]
fn sdk_hooks_carry_descendant_context_under_the_root_call() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (mut worker, child) = pending_model_hook(dir.path(), true);
    worker.send(&hook_result(child, None));
    let second_root = next_model_hook(&mut worker, "helper", 0, 1);
    assert_eq!(worker.model_requests(), 2);
    worker.send(&hook_result(second_root, None));
    assert_hooked_reply(&mut worker, "done");
    assert_eq!(finish_hook_run(worker), 3);
}

#[test]
fn sdk_hooks_abort_the_call_and_the_host_can_finish_the_run() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (mut worker, id) = pending_model_hook(dir.path(), false);
    worker.send(&hook_result(id, Some("stop here")));
    assert_hook_abort(&mut worker, "before_llm_call", "stop here");
    assert_eq!(finish_hook_run(worker), 0);
}

#[test]
fn sdk_hooks_cancel_pending_root_and_child_waiters() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().expect("fixture directory");
        let (mut worker, id) = pending_model_hook(dir.path(), nested);
        worker.send(&cancel_frame(1));
        let reply = next_hook_message(&mut worker, "reply");
        assert_cancelled_reply(&reply);
        worker.send(&hook_result(id, Some("late")));
        finish_hook_run(worker);
    }
}

#[test]
fn sdk_hooks_cancel_then_abort_in_one_write_keeps_both_depths_cancelled() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().expect("fixture directory");
        let (mut worker, id) = pending_model_hook(dir.path(), nested);
        worker.send_pair(&cancel_frame(1), &hook_result(id, Some("late")));
        let reply = next_hook_message(&mut worker, "reply");
        assert_cancelled_reply(&reply);
        finish_hook_run(worker);
    }
}

#[test]
fn sdk_hooks_root_abort_then_cancel_in_one_write_keeps_the_abort() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (mut worker, id) = pending_model_hook(dir.path(), false);
    worker.send_pair(&hook_result(id, Some("late")), &cancel_frame(1));
    assert_hook_abort(&mut worker, "before_llm_call", "late");
    assert_eq!(finish_hook_run(worker), 0);
}

#[test]
fn sdk_hooks_send_nothing_for_unregistered_kinds() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let response = json!({"content": "done", "finish_reason": "stop"});
    let mut worker = hook_worker(
        StreamWorker::command(dir.path(), &response, None),
        &stream_plan(),
        &["after_result"],
    );

    assert_hooked_reply(&mut worker, "done");
    finish_hook_run(worker);
}

#[test]
fn sdk_hooks_host_disconnect_while_a_hook_waits_ends_the_run() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (worker, _) = pending_model_hook(dir.path(), false);
    let StreamWorker {
        mut child,
        stdin,
        frames,
    } = worker.sdk;
    drop(stdin);

    let deadline = Instant::now() + FRAME_WAIT;
    let timeline = frames
        .rest(deadline)
        .unwrap_or_else(|err| stop_worker(&mut child, err));
    assert!(
        !wait_for_worker(&mut child, deadline).success(),
        "{timeline:?}"
    );
    let (_, completed) = only_sdk_frame(&timeline, "run_finished", true);
    assert_eq!(completed["ok"], false, "{completed}");
    let (_, finished) = only_sdk_frame(&timeline, "finished", false);
    assert_eq!(finished["ok"], false, "{finished}");
}

#[test]
fn sdk_hooks_refuse_an_unknown_name_before_starting_the_run() {
    let mut start = start_frame(&small_budget(), &json!({}));
    start["hooks"] = json!(["before_dinner"]);
    let refused = refused_start(&start);
    assert!(
        refused.stderr.contains("start")
            && refused.stderr.contains("hooks")
            && !refused.stderr.contains("before_dinner"),
        "{}",
        refused.stderr
    );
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

#[cfg(unix)]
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

const U20_START_MARKERS: [&str; 2] = [
    "synthetic-start-key-placeholder",
    "synthetic-start-value-placeholder",
];
#[cfg(unix)]
const U20_CALL_MARKERS: [&str; 2] = [
    "synthetic-call-key-placeholder",
    "synthetic-call-value-placeholder",
];

#[test]
fn u20_sdk_rejects_unknown_start_fields_without_echoing_them() {
    let mut frame = start_frame(&small_budget(), &json!({}));
    frame[U20_START_MARKERS[0]] = json!(true);
    let output = u20_live_sdk_input(&frame, None, &finish_frame());
    u20_assert_bad_start(&output);
}

#[test]
fn u20_sdk_rejects_wrong_start_scalar_types_without_echoing_them() {
    let mut frame = start_frame(&small_budget(), &json!({}));
    frame["max_parallel"] = json!(U20_START_MARKERS[1]);
    let output = raw_sdk_input(&[frame, finish_frame()]);
    u20_assert_bad_start(&output);
}

fn u20_assert_bad_start(output: &std::process::Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("\"started\""), "{stdout}");
    assert_sdk_decode_refusal(output, "start", "plan", U20_START_MARKERS);
}

fn u20_live_sdk_input(start: &Value, call: Option<&Value>, finish: &Value) -> std::process::Output {
    let mut child = sdk_command()
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let stderr = StderrReader::start(&mut child);
    let raw = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = raw.clone();
    let frames = Frames::read_with(
        BufReader::new(child.stdout.take().expect("SDK stdout")),
        move |line| {
            writeln!(captured.lock().expect("SDK capture"), "{line}").expect("capture SDK frame");
        },
    );
    let deadline = Instant::now() + FRAME_WAIT;
    let ready = frames
        .next_until(deadline)
        .unwrap_or_else(|error| stop_worker(&mut child, format!("waiting for ready: {error}")));
    assert_eq!(ready["type"], "ready", "{ready}");
    send(&mut stdin, start);
    match frames.next_until(deadline) {
        Ok(frame) if frame["type"] == "refused" => {
            assert_eq!(frame["kind"], "invalid_options", "{frame}");
            frames
                .rest(deadline)
                .unwrap_or_else(|error| stop_worker(&mut child, error));
        },
        Ok(started) => {
            assert_eq!(started["type"], "started", "{started}");
            if let Some(call) = call {
                send(&mut stdin, call);
            }
            if call.is_none() || u20_call_replied(&frames, &mut child, deadline) {
                send(&mut stdin, finish);
            }
            frames
                .rest(deadline)
                .unwrap_or_else(|error| stop_worker(&mut child, error));
        },
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {},
        Err(error) => stop_worker(&mut child, format!("waiting for startup outcome: {error}")),
    }
    let status = wait_for_worker(&mut child, deadline);
    let stdout = std::mem::take(&mut *raw.lock().expect("SDK capture"));
    std::process::Output {
        status,
        stdout,
        stderr: stderr.text().into_bytes(),
    }
}

fn u20_call_replied(frames: &Frames, child: &mut Child, deadline: Instant) -> bool {
    loop {
        let frame = frames.next_until(deadline).unwrap_or_else(|error| {
            stop_worker(child, format!("waiting for call outcome: {error}"))
        });
        match frame["type"].as_str() {
            Some("reply") => return true,
            Some("finished") => return false,
            _ => {},
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn u20_sdk_rejects_unknown_post_start_fields_without_echoing_them() {
    let mut call = u20_fixture_call();
    call[U20_CALL_MARKERS[0]] = json!(true);
    u20_assert_bad_call(&call).await;
}

#[cfg(unix)]
#[tokio::test]
async fn u20_sdk_rejects_wrong_post_start_scalar_types_without_echoing_them() {
    let mut call = u20_fixture_call();
    call["stream"] = json!(U20_CALL_MARKERS[1]);
    u20_assert_bad_call(&call).await;
}

#[cfg(unix)]
fn u20_fixture_call() -> Value {
    json!({"type":"call", "id":7, "kind":"cmd", "name":"fixture", "payload":{}})
}

#[cfg(unix)]
const U20_DIAGNOSTIC_LIMIT: usize = 8 * 1024;

#[cfg(unix)]
async fn u20_read_handshake(
    stdout: &mut (impl tokio::io::AsyncBufRead + Unpin),
    captured: &mut Vec<u8>,
    expected: &str,
) -> anyhow::Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};

    let offset = captured.len();
    let available = (U20_DIAGNOSTIC_LIMIT - offset) as u64;
    stdout.take(available).read_until(b'\n', captured).await?;
    let line = &captured[offset..];
    anyhow::ensure!(line.ends_with(b"\n"), "incomplete SDK {expected} frame");
    let frame = serde_json::from_slice::<Value>(line)
        .map_err(|_| anyhow::anyhow!("malformed SDK {expected} frame"))?;
    anyhow::ensure!(frame["type"] == expected, "expected SDK {expected} frame");
    Ok(())
}

#[cfg(unix)]
struct U20Diagnostics {
    total: usize,
    captured: Vec<u8>,
}

#[cfg(unix)]
async fn u20_drain_diagnostics(
    mut reader: impl tokio::io::AsyncRead + Unpin,
    mut captured: Vec<u8>,
) -> anyhow::Result<U20Diagnostics> {
    use tokio::io::AsyncReadExt;

    let mut total = captured.len();
    let mut chunk = [0; 4096];
    loop {
        let count = reader.read(&mut chunk).await?;
        if count == 0 {
            break;
        }
        total += count;
        let remaining = U20_DIAGNOSTIC_LIMIT - captured.len();
        captured.extend_from_slice(&chunk[..count.min(remaining)]);
    }
    Ok(U20Diagnostics { total, captured })
}

#[cfg(unix)]
async fn u20_started_sdk_input(frame: &Value) -> std::process::Output {
    use tokio::io::AsyncWriteExt;

    let mut child = tokio::process::Command::from(sdk_command())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("launch Orno");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = tokio::io::BufReader::new(child.stdout.take().expect("SDK stdout"));
    let stderr = child.stderr.take().expect("SDK stderr");

    let exchange = async {
        let mut captured = Vec::new();
        u20_read_handshake(&mut stdout, &mut captured, "ready").await?;
        let start = start_frame(&small_budget(), &json!({}));
        stdin.write_all(format!("{start}\n").as_bytes()).await?;
        u20_read_handshake(&mut stdout, &mut captured, "started").await?;
        stdin
            .write_all(format!("{frame}\n{}\n", finish_frame()).as_bytes())
            .await?;
        u20_drain_diagnostics(stdout, captured).await
    };
    let result = tokio::time::timeout_at(deadline, async {
        tokio::try_join!(exchange, u20_drain_diagnostics(stderr, Vec::new()), async {
            Ok(child.wait().await?)
        })
    })
    .await;
    let (stdout, stderr, status) = match result
        .map_err(anyhow::Error::from)
        .and_then(|result| result)
    {
        Ok(output) => output,
        Err(error) => {
            drop(stdin);
            child.kill().await.expect("stop and reap the SDK worker");
            panic!("SDK worker did not exit with both streams captured: {error}");
        },
    };
    assert!(
        stdout.total < U20_DIAGNOSTIC_LIMIT,
        "oversized SDK stdout ({} bytes)",
        stdout.total
    );
    assert!(
        stderr.total < U20_DIAGNOSTIC_LIMIT,
        "oversized SDK stderr ({} bytes)",
        stderr.total
    );
    std::process::Output {
        status,
        stdout: stdout.captured,
        stderr: stderr.captured,
    }
}

#[cfg(unix)]
async fn u20_assert_bad_call(frame: &Value) {
    let output = u20_started_sdk_input(frame).await;
    assert_sdk_decode_refusal(&output, "call", "payload", U20_CALL_MARKERS);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("\"reply\""), "{stdout}");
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

#[cfg(unix)]
#[tokio::test]
async fn u20_sdk_v1_rejects_zero_and_malformed_correlation_ids() {
    let mut calls = [
        json!(0),
        json!(-1),
        json!(1.5),
        json!("7"),
        json!(null),
        serde_json::from_str("18446744073709551616").expect("parse out-of-range JSON number"),
    ]
    .map(|id| json!({"type":"call", "id":id, "kind":"cmd", "name":"fixture", "payload":{}}))
    .to_vec();
    calls.extend([
        json!({"type":"cancel", "id":0}),
        json!({"type":"tool_result", "id":0, "ok":true, "content":"fixture"}),
        json!({"type":"hook_result", "id":0}),
    ]);
    for call in calls {
        let output = u20_started_sdk_input(&call).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success(),
            "accepted {call}: {stdout}\n{stderr}"
        );
        assert!(!stdout.contains("\"type\":\"reply\""), "{stdout}");
        assert!(
            format!("{stdout}\n{stderr}").contains("invalid"),
            "{stdout}\n{stderr}"
        );
    }
}

#[test]
fn u20_sdk_v1_finish_output_appears_only_as_a_non_null_run_finished_member() {
    let start = start_frame(&small_budget(), &json!({}));
    let object = json!({"kept":[1, false, "fixture"]});
    for (finish, expected) in [
        (json!({"type":"finish"}), None),
        (json!({"type":"finish", "output":null}), None),
        (json!({"type":"finish", "output":object}), Some(&object)),
    ] {
        let output = u20_live_sdk_input(&start, None, &finish);
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 frames");
        let timeline: Vec<Value> = stdout
            .lines()
            .map(|line| serde_json::from_str(line).expect("one SDK frame per line"))
            .collect();
        let [ready, started, run_started, run_finished, finished] = timeline.as_slice() else {
            panic!("expected exactly five frames: {timeline:?}");
        };
        assert_eq!(ready["type"], "ready");
        assert_eq!(ready["protocol"], 1);
        assert_eq!(
            ready["capabilities"],
            json!(["cancel", "deltas", "hooks", "tape"])
        );
        assert!(ready["run_id"].is_string() && ready["version"].is_string());
        assert_eq!(started["type"], "started");
        for (frame, kind) in [(run_started, "run_started"), (run_finished, "run_finished")] {
            assert_eq!(frame["type"], "event");
            let envelope = &frame["event"];
            assert_eq!(envelope["event"]["type"], kind);
            assert!(envelope["schema_version"].is_u64() && envelope["seq"].is_u64());
            OffsetDateTime::parse(envelope["timestamp"].as_str().expect("timestamp"), &Rfc3339)
                .expect("RFC3339 timestamp");
        }
        let first = run_started["event"]["seq"]
            .as_u64()
            .expect("start sequence");
        assert_eq!(run_finished["event"]["seq"], first + 1);
        assert_eq!(run_finished["event"]["event"]["ok"], true);
        assert_eq!(run_finished["event"]["event"].get("output"), expected);
        assert_eq!(*finished, json!({"type":"finished", "ok":true}));
    }
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_rejects_non_object_shell_env_before_dispatch() {
    sdk_shell_payload_case(&json!({"env": []}), 7, Err("env"));
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_rejects_non_string_shell_env_value_before_dispatch() {
    sdk_shell_payload_case(&json!({"env": {"ORNO_TEST_PAYLOAD": 5}}), 7, Err("env"));
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_shell_payload_is_validated_before_command_dispatch() {
    for (payload, option) in [
        (json!({"env": {"": "fixture"}}), "env"),
        (json!({"env": {"ORNO=FIXTURE": "fixture"}}), "env"),
        (json!({"env": {"ORNO\0FIXTURE": "fixture"}}), "env"),
        (json!({"stdin": 5}), "stdin"),
        (json!({"args": "argument"}), "args"),
        (json!({"args": ["argument", 5]}), "args"),
        (json!({"timeout_secs": 0}), "timeout_secs"),
    ] {
        sdk_shell_payload_case(&payload, 7, Err(option));
    }
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_shell_payload_preserves_defaults_and_valid_overrides() {
    let wide_id = u64::from(u32::MAX) + 1;
    for (payload, id, expected) in [
        (json!({}), 7, "configured"),
        (
            json!({"env":null, "stdin":null, "args":null}),
            7,
            "configured",
        ),
        (
            json!({"env":{"ORNO_TEST_PAYLOAD":"override"}, "timeout_secs":3}),
            7,
            "override",
        ),
        (
            json!({"env":{"ORNO_TEST_PAYLOAD":"override"}, "stdin":"input", "args":["argument"]}),
            wide_id,
            "override",
        ),
    ] {
        sdk_shell_payload_case(&payload, id, Ok(expected));
    }
}

#[cfg(unix)]
fn sdk_shell_payload_case(payload: &Value, id: u64, expected: Result<&str, &str>) {
    let dir = tempfile::tempdir().expect("fixture directory");
    let sentinel = dir.path().join("dispatched");
    let (mut worker, frames) = ReapedCommandWorker::start();
    let until = Instant::now() + FRAME_WAIT;
    assert_eq!(frames.next_until(until).expect("ready")["type"], "ready");
    worker.send(&sdk_shell_start(&sentinel));
    assert_eq!(
        frames.next_until(until).expect("started")["type"],
        "started"
    );
    worker.send(&json!({
        "type":"call", "id":id, "kind":"cmd", "name":"probe", "payload":payload,
        "phase":"validate", "label":"Shell fixture"
    }));
    let mut timeline = Vec::new();
    loop {
        let frame = frames.next_until(until).expect("shell reply");
        assert_ne!(
            frame["type"], "finished",
            "session rejected call {id}: {frame}"
        );
        let is_reply = frame["type"] == "reply";
        timeline.push(frame);
        if is_reply {
            break;
        }
    }
    let (reply_at, reply) = only_sdk_frame(&timeline, "reply", false);
    assert_eq!(reply["id"], id);
    let (node_at, node) = only_sdk_frame(&timeline, "node_finished", true);
    assert!(node_at < reply_at);
    assert_eq!(node["node_id"], "probe#1");
    let (_, started) = only_sdk_frame(&timeline, "node_started", true);
    assert_eq!(started["phase"], "validate");
    assert_eq!(started["label"], "Shell fixture");
    match expected {
        Ok(value) => {
            assert_eq!(reply["ok"], true, "{reply}");
            assert_eq!(reply["value"]["stdout"], value);
            assert!(sentinel.is_file(), "command was never dispatched");
        },
        Err(option) => {
            assert!(
                !sentinel.exists(),
                "{option} reached the command: {payload}"
            );
            assert_eq!(reply["ok"], false, "{reply}");
            assert_eq!(reply["value"]["kind"], "executor_error");
            assert_eq!(node["failure"]["kind"], "executor_error");
            assert!(reply["value"].to_string().contains(option), "{reply}");
        },
    }
    worker.send(&json!({"type":"finish"}));
    assert!(worker.wait(until).success());
}

#[cfg(unix)]
fn sdk_shell_start(sentinel: &std::path::Path) -> Value {
    let mut plan = small_budget();
    plan["commands"]["probe"] = json!({
        "argv": ["sh", "-c", "printf dispatched > \"$1\"; printf '%s' \"$ORNO_TEST_PAYLOAD\"", "fixture", sentinel],
        "env": {"ORNO_TEST_PAYLOAD":"configured"}
    });
    start_frame(&plan, &json!({}))
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_non_object_shell_payload_never_reaches_the_command() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let sentinel = dir.path().join("dispatched");
    let call = json!({"type":"call", "id":7, "kind":"cmd", "name":"probe", "payload":[]});
    let output = u20_live_sdk_input(&sdk_shell_start(&sentinel), Some(&call), &finish_frame());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"type\":\"started\""), "{stdout}");
    assert!(!sentinel.exists(), "non-object payload reached the command");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() || stdout.contains("\"ok\":false"),
        "{stdout}\n{stderr}"
    );
    let diagnostic = format!("{stdout}\n{stderr}");
    assert!(
        diagnostic.contains("payload") && diagnostic.contains("object"),
        "{diagnostic}"
    );
}
