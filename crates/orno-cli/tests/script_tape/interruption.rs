//! Recordings of runs that a signal interrupts.

mod budget;
mod calls;
mod cleanup;
mod drain_fixture;
mod fifo;
mod promise_order;
mod queue;
mod stdout;

use std::fs;
use std::future::{Future, poll_fn};
use std::io::{self, BufReader as StdBufReader};
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::task::Poll;
use std::time::{Duration, Instant};

use rustix::io::Errno;
use rustix::process::{Pid, Signal, kill_process, test_kill_process};
use serde_json::json;
use tokio::io::{AsyncBufReadExt as _, BufReader, Lines};
use tokio::process::{Child, ChildStderr, ChildStdout, Command};
use tokio::time::{Instant as TokioInstant, sleep, timeout, timeout_at};

use super::{Fixture, PROVIDER_KEY_ENVS, Value, stream};

use drain_fixture::{
    MCP, assert_fixture_peer_exited, catch_fixture_panic, isolate_git_command, mcp_drain_fixture,
    mcp_drain_plan, reap_failed_mcp_run, release_fixture_peer, report_cleanup_error, signal_child,
    wait_for_fixture_peer, write_mcp_drain_plan,
};

const STEP: Duration = Duration::from_secs(8);

fn worker() -> Command {
    let mut command = Command::new(assert_cmd::cargo::cargo_bin!("orno"));
    for key in PROVIDER_KEY_ENVS {
        command.env_remove(key);
    }
    command
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("RUST_LOG", "info")
        .env("TOKEN", "placeholder-token")
        .kill_on_drop(true);
    command
}

struct Live {
    child: Child,
    stdout: Lines<BufReader<ChildStdout>>,
    stderr: Lines<BufReader<ChildStderr>>,
    events: Vec<Value>,
}

impl Live {
    fn start(command: &mut Command) -> Self {
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let stderr = BufReader::new(child.stderr.take().unwrap()).lines();
        Self {
            child,
            stdout,
            stderr,
            events: Vec::new(),
        }
    }

    async fn through(&mut self, predicate: impl Fn(&Value) -> bool) {
        timeout(STEP, async {
            while let Some(line) = self.stdout.next_line().await.unwrap() {
                let envelope: Value = serde_json::from_str(&line).unwrap();
                let reached = predicate(&envelope["event"]);
                self.events.push(envelope);
                if reached {
                    return;
                }
            }
            let mut diagnostic = Vec::new();
            while let Some(line) = self.stderr.next_line().await.unwrap() {
                diagnostic.push(line);
            }
            panic!(
                "worker exited before the expected event: {:?}\n{diagnostic:?}",
                self.events
            );
        })
        .await
        .expect("worker reached event");
    }

    async fn diagnostic(&mut self, text: &str) {
        timeout(STEP, async {
            while let Some(line) = self.stderr.next_line().await.unwrap() {
                if line.contains(text) {
                    return;
                }
            }
            panic!("worker exited without diagnostic {text}");
        })
        .await
        .expect("worker emitted diagnostic");
    }

    fn signal(&self, signal: Signal) {
        let id = i32::try_from(self.child.id().unwrap()).unwrap();
        kill_process(Pid::from_raw(id).unwrap(), signal).unwrap();
    }

    async fn exit(mut self, code: i32) -> Vec<Value> {
        self.wait(code).await;
        self.events
    }

    async fn wait(&mut self, code: i32) {
        timeout(STEP, async {
            while let Some(line) = self.stdout.next_line().await.unwrap() {
                self.events.push(serde_json::from_str(&line).unwrap());
            }
            let status = self.child.wait().await.unwrap();
            assert_eq!(status.code(), Some(code), "{:?}", self.events);
        })
        .await
        .expect("worker exited within the test bound");
    }
}

fn event_types(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .map(|line| line["event"]["type"].as_str().unwrap())
        .collect()
}

fn terminal(events: &[Value]) -> &Value {
    let mut ends = events
        .iter()
        .map(|line| &line["event"])
        .filter(|event| event["type"] == "run_finished");
    let end = ends.next().expect("one run_finished");
    assert!(ends.next().is_none(), "{events:?}");
    end
}

fn assert_interrupted(events: &[Value]) -> &Value {
    let end = terminal(events);
    assert_eq!(end["ok"], false, "{events:?}");
    assert!(
        end.get("output").is_none() && end.get("error").is_none(),
        "{end:?}"
    );
    let failed: Vec<_> = events
        .iter()
        .map(|line| &line["event"])
        .filter(|event| event["type"] == "node_finished" && event["ok"] == false)
        .map(|event| event["node_id"].as_str().unwrap())
        .chain(std::iter::once("<interrupted>"))
        .collect();
    assert_eq!(end["failed_nodes"], json!(failed), "{events:?}");
    end
}

fn lines(path: &str) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn write_lines(path: &str, entries: &[Value]) {
    use std::io::Write as _;

    let mut file = io::BufWriter::new(fs::File::create(path).unwrap());
    for entry in entries {
        writeln!(file, "{entry}").unwrap();
    }
    file.flush().unwrap();
}

fn marker(entries: &[Value]) -> &Value {
    let mut markers = entries
        .iter()
        .filter(|value| value["type"] == "interrupted");
    let marker = markers.next().expect("durable interruption marker");
    assert!(markers.next().is_none());
    marker
}

async fn run_command(command: &mut Command, code: i32) -> Vec<Value> {
    let output = timeout(STEP, command.output())
        .await
        .expect("bounded command")
        .unwrap();
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    stream(&output.stdout)
}

async fn replay(tape: &str, code: i32) -> Vec<Value> {
    run_command(worker().args(["replay", tape]), code).await
}

async fn fixture_file(path: &str) {
    timeout(STEP, async {
        while !Path::new(path).exists() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("fixture reached its gate");
}

const PROVIDER: &str = r#"
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json, sys, time

root = Path(sys.argv[1])
class Provider(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model = request["model"]
        with (root / (model + ".requests")).open("a") as file:
            file.write("entered\n")
        mode = (root / "hold").read_text()
        tokens = int((root / "tokens").read_text())
        deadline = time.monotonic() + 30
        while mode == model and (root / "hold").read_text() == mode and time.monotonic() < deadline:
            time.sleep(0.01)
        response = json.dumps({
            "id":"fixture", "object":"chat.completion", "created":1, "model":model,
            "choices":[{"index":0, "message":{"role":"assistant", "content": model}, "finish_reason":"stop"}],
            "usage":{"prompt_tokens":tokens, "completion_tokens":1, "total_tokens":tokens + 1},
        }).encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)
        except (BrokenPipeError, ConnectionResetError):
            pass
    def log_message(self, *_):
        pass
server = ThreadingHTTPServer(("127.0.0.1", 0), Provider)
(root / "provider.port").write_text(str(server.server_port))
server.serve_forever()
"#;

fn agent(model: &str, tools: &[&str]) -> Value {
    json!({"provider": "openai", "model": model, "allowed_tools": tools,
           "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                      "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}})
}

async fn start_provider(fixture: &Fixture, held: &str, max_total_tokens: Option<u64>) -> Child {
    fs::write(fixture.file("hold"), held).unwrap();
    let prompt_tokens = if max_total_tokens.is_some() { "3" } else { "6" };
    fs::write(fixture.file("tokens"), prompt_tokens).unwrap();
    let provider = Command::new("python3")
        .args(["-c", PROVIDER, &fixture.dir.path().display().to_string()])
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let port_file = fixture.file("provider.port");
    let port = timeout(STEP, async {
        loop {
            if let Ok(port) = fs::read_to_string(&port_file)
                && let Ok(port) = port.parse::<u16>()
            {
                return port;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("fixture provider is listening");
    let tools: &[&str] = if max_total_tokens.is_some() {
        &["mcp.server.*"]
    } else {
        &[]
    };
    let mut agents = serde_json::Map::new();
    for model in ["first", "second"] {
        let mut config = agent(model, tools);
        config["base_url"] = json!(format!("http://127.0.0.1:{port}/v1"));
        agents.insert(model.to_owned(), config);
    }
    let mut plan = json!({"budget": {"max_agent_calls": 2, "timeout_secs": 30}, "agents": agents});
    if let Some(limit) = max_total_tokens {
        plan["budget"]["max_total_tokens"] = json!(limit);
        plan["mcp_servers"] = json!({
            "server": {"transport": "stdio", "effect": "read_only",
                       "command": ["python3", "-c", MCP, fixture.file("draining"), fixture.file("release")]}
        });
    }
    fs::write(
        fixture.file("plan.js"),
        format!("export function plan() {{ return {plan}; }}"),
    )
    .unwrap();
    fs::write(
        fixture.file("payload.js"),
        "export const prompt = 'original prompt';",
    )
    .unwrap();
    provider
}

const HELD_EXECUTOR: &str = r#"
import atexit, os, pathlib, time
root = pathlib.Path.cwd()
atexit.register((root / "held-exited").touch)
pid_marker = root / "held-pid.tmp"
pid_marker.write_text(str(os.getpid()))
pid_marker.replace(root / "held-pid")
(root / "held-entered").touch()
deadline = time.monotonic() + 30
while not (root / "held-stop").exists() and time.monotonic() < deadline:
    time.sleep(0.01)
"#;

fn nodes_for(events: &[Value], kind: &str) -> Vec<String> {
    events
        .iter()
        .map(|line| &line["event"])
        .filter(|event| event["type"] == kind)
        .map(|event| event["node_id"].as_str().unwrap().to_owned())
        .collect()
}

fn assert_held_call_cancelled(events: &[Value]) {
    let finished = events
        .iter()
        .map(|line| &line["event"])
        .find(|event| event["type"] == "node_finished" && event["node_id"] == "held#1")
        .expect("held call finished during cutoff");
    assert_eq!(finished["failure"]["kind"], "cancelled", "{finished:?}");
}

fn assert_queued_drain_pair<'a>(events: impl Iterator<Item = &'a Value>) {
    let lifecycle: Vec<_> = events
        .filter(|event| {
            matches!(
                event["type"].as_str(),
                Some("mcp_server_shutting_down" | "mcp_server_exited")
            )
        })
        .map(|event| {
            (
                event["type"].as_str().unwrap(),
                event["server"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        lifecycle,
        [
            ("mcp_server_shutting_down", "server"),
            ("mcp_server_exited", "server")
        ]
    );
}

fn assert_queued_lifecycle(events: &[Value]) {
    assert_queued_drain_pair(events.iter().map(|line| &line["event"]));
    assert!(event_types(events).ends_with(&[
        "mcp_server_shutting_down",
        "mcp_server_exited",
        "run_finished",
    ]));
}

async fn interrupt_queued_drain(fixture: &Fixture, tape: &str) -> Vec<Value> {
    let mut run = Live::start(
        worker()
            .current_dir(fixture.dir.path())
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
            .args([
                "run",
                &fixture.script(),
                "--record",
                tape,
                "--max-parallel",
                "1",
            ]),
    );
    let mut signal_sent = false;
    let attempt = catch_fixture_panic(async {
        run.through(|event| event["type"] == "mcp_server_shutting_down")
            .await;
        let (_, before_shutdown) = run.events.split_last().expect("shutdown event");
        assert_held_call_cancelled(before_shutdown);
        fixture_file(&fixture.file("held-entered")).await;
        fixture_file(&fixture.file("draining")).await;
        run.signal(Signal::TERM);
        signal_sent = true;
        run.diagnostic("SIGTERM received").await;
        fs::write(fixture.file("release"), "").unwrap();
        run.wait(143).await;
        assert_fixture_peer_exited(fixture, "mcp").await;
        assert_fixture_peer_exited(fixture, "held").await;
    })
    .await;
    if let Err(panic) = attempt {
        release_fixture_peer(fixture, "held-stop");
        reap_failed_mcp_run(&mut run.child, fixture, signal_sent).await;
        if let Err(error) = wait_for_fixture_peer(fixture, "held").await {
            report_cleanup_error(&error);
        }
        resume_unwind(panic);
    }
    run.events
}

fn assert_chronology_miss(events: &[Value]) {
    assert!(event_types(events).contains(&"run_started"), "{events:?}");
    let end = terminal(events);
    assert_eq!(end["ok"], false, "{events:?}");
    let error = &end["error"];
    assert_eq!(error["kind"], "replay_miss", "{events:?}");
    assert_eq!(error["node_id"], "<run>", "{events:?}");
    assert_eq!(
        error["reason"], "the recording cannot establish the call order for queued replay",
        "{events:?}"
    );
    assert_eq!(end["usage"]["total_tokens"], 0, "{events:?}");
    assert!(
        end["failed_nodes"]
            .as_array()
            .is_none_or(|nodes| !nodes.iter().any(|n| n == "<interrupted>")),
        "{events:?}"
    );
}

fn gate_terminals(events: &[Value]) -> Vec<String> {
    nodes_for(events, "node_finished")
        .into_iter()
        .filter(|node| matches!(node.as_str(), "slow#1" | "fast#1"))
        .collect()
}

fn strip_order_lines(fixture: &Fixture, tape: &str, name: &str) -> String {
    let mut entries = lines(tape);
    for entry in &mut entries {
        entry.as_object_mut().unwrap().remove("order");
    }
    let path = fixture.file(name);
    write_lines(&path, &entries);
    path
}

fn is_drain(entry: &Value) -> bool {
    entry["type"] == "run_event" && entry["phase"] == "drain"
}

/// The stripped tape with its shutdown events renumbered `0..n` in file order,
/// so it differs from the refused copy only in what the gap rule needs.
fn orderless_control(fixture: &Fixture, tape: &str, name: &str) -> String {
    let source = lines(tape);
    let smallest = source
        .iter()
        .filter(|entry| is_drain(entry))
        .map(|entry| entry["position"].as_u64().expect("recorded drain position"))
        .min()
        .expect("the control needs a shutdown event");
    assert!(smallest > 0, "a shutdown event at 0 needs no control");
    let path = strip_order_lines(fixture, tape, name);
    let mut entries = lines(&path);
    for (next, entry) in entries
        .iter_mut()
        .filter(|entry| is_drain(entry))
        .enumerate()
    {
        entry["position"] = json!(next);
    }
    write_lines(&path, &entries);
    path
}

/// Every file under the fixture with its size: what a refused replay must leave alone.
fn effects(fixture: &Fixture) -> Vec<(PathBuf, u64)> {
    let mut found = Vec::new();
    let mut pending = vec![fixture.dir.path().to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                pending.push(path);
            } else {
                found.push((path, meta.len()));
            }
        }
    }
    found.sort();
    found
}

/// Strict replay refuses the stripped tape's gap before any output or effect.
async fn assert_gap_refused(
    fixture: &Fixture,
    command: &mut Command,
    stripped: &str,
    canaries: &[&str],
) {
    let names: Vec<String> = lines(stripped)
        .iter()
        .filter_map(|entry| {
            entry["node_id"]
                .as_str()
                .or_else(|| entry["event"]["server"].as_str())
                .map(str::to_owned)
        })
        .collect();
    let before = effects(fixture);
    let output = timeout(STEP, command.output())
        .await
        .expect("bounded command")
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let refusal: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("position 0 is missing"))
        .collect();
    assert!(!refusal.is_empty(), "{stderr}");
    for line in &refusal {
        for name in &names {
            assert!(!line.contains(name.as_str()), "{line}");
        }
    }
    for canary in canaries {
        assert!(!stderr.contains(canary), "stderr exposed canary");
    }
    assert_eq!(effects(fixture), before);
}
