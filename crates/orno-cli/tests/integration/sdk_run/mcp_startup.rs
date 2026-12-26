//! A run that ends while its MCP servers start.

use super::*;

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

#[test]
fn sigint_during_failed_mcp_startup_drain_wins() {
    assert_host_signal_during_failed_mcp_startup_drain("-INT", 130);
}

#[test]
fn sigterm_during_failed_mcp_startup_drain_wins() {
    assert_host_signal_during_failed_mcp_startup_drain("-TERM", 143);
}

#[test]
fn stalled_file_stdout_keeps_startup_failure_exit() {
    assert_stalled_file_startup_exit(None, 1);
}

#[test]
fn stalled_file_stdout_keeps_sigint_exit() {
    assert_stalled_file_startup_exit(Some("-INT"), 130);
}

#[test]
fn stalled_file_stdout_keeps_sigterm_exit() {
    assert_stalled_file_startup_exit(Some("-TERM"), 143);
}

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
