//! Closing HTTP sessions at the end of a run.

use std::collections::BTreeMap;
use std::future::pending;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use orno_core::agent::cancel_pair;
use orno_core::events::{Event, EventSink, InMemorySink, Redactor};
use orno_core::execution::{
    OnMiss, PreparedRun, ReplayTape, RunBindings, RunBuilder, RunCompletion, ScriptRef, ScriptTape,
    TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapePhase, TapeRecorder, new_run_id,
};
use orno_core::llm::ScriptedTransport;
use orno_core::pipeline::PipelineSpec;
use orno_core::script::{ScriptLimits, ScriptVm};
use serde_json::json;
use tokio::process::Command;
use tokio::time::{Instant, sleep, timeout};

use super::{Duration, rstest, tool_available};

const STEP: Duration = Duration::from_secs(8);
// Give lifecycle publication one second of the five-second drain grace.
const MIN_HELD_DRAIN: Duration = Duration::from_secs(4);
const SERVER: &str = r#"
import json, pathlib, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

root = pathlib.Path(sys.argv[1])
session = "fixture-stateful-session"

class Handler(BaseHTTPRequestHandler):
    def respond(self, status, body=None):
        self.send_response(status)
        if body is not None:
            data = json.dumps(body).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Mcp-Session-Id", session)
        self.end_headers()
        if body is not None:
            self.wfile.write(data)

    def do_POST(self):
        msg = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = msg["method"]
        if method == "initialize":
            # This fixture exercises stateful DELETE. MCP 2026-07-28 removed sessions.
            result = {"protocolVersion": "2025-11-25",
                      "capabilities": {"tools": {}},
                      "serverInfo": {"name": "fixture", "version": "1"}}
        else:
            assert self.headers["Mcp-Session-Id"] == session
            if method == "notifications/initialized":
                self.respond(202)
                return
            assert method == "tools/list", method
            (root / "tools-listed").touch()
            result = {"tools": []}
        self.respond(200, {"jsonrpc": "2.0", "id": msg["id"], "result": result})

    def do_GET(self):
        self.respond(405)

    def do_DELETE(self):
        assert self.headers["Mcp-Session-Id"] == session
        (root / "delete-entered").touch()
        deadline = time.monotonic() + 15
        while not (root / "release-delete").exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.send_response(204)
        (root / "delete-responding").touch()
        self.end_headers()

    def log_message(self, *_):
        pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
(root / "port").write_text(str(server.server_port))
server.serve_forever()
"#;

async fn wait_for_file(path: &Path) {
    timeout(STEP, poll_for_file(path))
        .await
        .unwrap_or_else(|_| panic!("HTTP fixture did not create {}", path.display()));
}

async fn poll_for_file(path: &Path) {
    while !path.exists() {
        sleep(Duration::from_millis(5)).await;
    }
}

fn lifecycle(event: &Event) -> Option<&'static str> {
    match event {
        Event::McpServerShuttingDown { server, .. } if server == "fixture" => Some("shutdown"),
        Event::McpServerExited { server, .. } if server == "fixture" => Some("exit"),
        Event::RunFinished { .. } => Some("terminal"),
        _ => None,
    }
}

#[derive(Default)]
struct DrainSink {
    events: InMemorySink,
    started: OnceLock<Instant>,
    exited: OnceLock<(Instant, bool)>,
    response: PathBuf,
}

#[async_trait]
impl EventSink for DrainSink {
    async fn record(&self, event: Event) {
        match lifecycle(&event) {
            Some("shutdown") => {
                self.started.get_or_init(Instant::now);
            },
            Some("exit") => {
                self.exited
                    .get_or_init(|| (Instant::now(), self.response.exists()));
            },
            _ => {},
        }
        self.events.record(event).await;
    }
}

#[rstest]
#[case::held_delete(true)]
#[case::prompt_delete(false)]
#[tokio::test]
async fn stateful_http_close_pairs_lifecycle_before_terminal(#[case] held: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let server = Command::new("python3")
        .args(["-c", SERVER])
        .arg(&root)
        .kill_on_drop(true)
        .spawn();
    let mut server = match server {
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound && !tool_available("python3") =>
        {
            eprintln!("skipping mcp_fake: python3 not available");
            return;
        },
        server => server.expect("start HTTP fixture"),
    };
    let assertions = tokio::spawn(async move { check_http_close(&root, held).await }).await;
    let cleanup = timeout(STEP, server.kill()).await;
    cleanup.expect("HTTP fixture was reaped").unwrap();
    if let Err(error) = assertions {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn check_http_close(root: &Path, held: bool) {
    wait_for_file(&root.join("port")).await;
    let port = timeout(STEP, async {
        loop {
            if let Ok(port) = std::fs::read_to_string(root.join("port"))
                .unwrap()
                .parse::<u16>()
            {
                break port;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let sink = Arc::new(DrainSink {
        response: root.join("delete-responding"),
        ..DrainSink::default()
    });
    let (run, vm) = prepare_http_run(root, port, &sink).await;
    let done = complete_http_run(root, run, &vm, held).await;
    if held {
        let started = *sink.started.get().expect("HTTP drain started");
        let exited = sink
            .exited
            .get()
            .map_or_else(Instant::now, |&(time, _)| time);
        let elapsed = exited.duration_since(started);
        assert!(
            elapsed >= MIN_HELD_DRAIN,
            "held HTTP close returned before its cutoff after {elapsed:?}"
        );
        assert!(!sink.response.exists(), "held DELETE began responding");
        std::fs::write(root.join("release-delete"), "").unwrap();
    } else {
        assert_eq!(
            sink.exited.get().map(|&(_, responding)| responding),
            Some(true),
            "HTTP exit was published before DELETE began responding",
        );
    }

    assert!(done.outcome.ok, "{done:?}");
    assert_eq!(done.outcome.output, Some(json!("done")));
    assert!(done.recording_error.is_none());
    let live = sink.events.snapshot();
    assert_eq!(
        live.iter()
            .filter_map(|item| lifecycle(&item.event))
            .collect::<Vec<_>>(),
        ["shutdown", "exit", "terminal"],
    );
    let recorded = ReplayTape::load(&root.join("http.ndjson"), OnMiss::Fail).unwrap();
    assert_eq!(
        recorded
            .run_events(TapePhase::Drain)
            .filter_map(lifecycle)
            .collect::<Vec<_>>(),
        ["shutdown", "exit"],
    );
}

fn http_plan(port: u16) -> serde_json::Value {
    json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "agents": {"worker": {
            "provider": "openai", "model": "fixture", "allowed_tools": ["mcp.fixture.*"],
            "policy": {"max_iterations": 1, "max_total_tokens": 100, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}
        }},
        "mcp_servers": {"fixture": {
            "transport": "http", "effect": "read_only", "url": format!("http://127.0.0.1:{port}/mcp")
        }}
    })
}

async fn prepare_http_run(
    root: &Path,
    port: u16,
    sink: &Arc<DrainSink>,
) -> (PreparedRun, ScriptVm) {
    let declaration = http_plan(port);
    let script = root.join("pipeline.js");
    std::fs::write(
        &script,
        format!("export function plan() {{ return {declaration}; }} export async function run() {{ return 'done'; }}"),
    )
    .unwrap();
    let vm = ScriptVm::load_async(&script, &ScriptLimits::default())
        .await
        .unwrap();
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let prep = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
        .with_transport(Arc::new(ScriptedTransport::new(vec![])))
        .preflight(&BTreeMap::new())
        .unwrap();
    let run_id = new_run_id();
    let tape = root.join("http.ndjson");
    let recorder = TapeRecorder::create(
        &tape,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "pipeline.js".to_owned(),
                blake3: vm.entry_blake3().to_owned(),
            }),
            run_id: run_id.clone(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: None,
            refused: None,
        },
        sink.clone(),
    )
    .await
    .unwrap();
    let run = timeout(
        STEP,
        prep.start(
            RunBindings {
                run_id,
                env: BTreeMap::new(),
                clock_ms: 0.0,
                started_at: Instant::now(),
                tape: ScriptTape {
                    recorder: Some(recorder),
                    replay: None,
                },
            },
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(root.join("tools-listed").exists());
    (run, vm)
}

async fn complete_http_run(
    root: &Path,
    run: PreparedRun,
    vm: &ScriptVm,
    held: bool,
) -> RunCompletion {
    let (_, signal) = cancel_pair();
    let delete_entered = root.join("delete-entered");
    // DELETE entry and completion share the five-second grace plus three seconds.
    let done = timeout(STEP, async {
        let mut completion = std::pin::pin!(run.run(vm, &signal));
        tokio::select! {
            early = &mut completion => panic!("managed run returned before DELETE release: {early:?}"),
            () = poll_for_file(&delete_entered) => {},
        }
        if !held {
            std::fs::write(root.join("release-delete"), "").unwrap();
        }
        completion.await
    })
    .await
    .expect("HTTP drain reached DELETE and completed within its deadline");
    assert!(delete_entered.exists());
    done
}
