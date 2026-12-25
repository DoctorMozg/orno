//! Resumed runs that start MCP servers only when a call needs them.

mod cutoff;
mod drain;
mod siblings;
mod startup;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use orno_core::error::{LlmError, ScriptError};
use orno_core::events::{CallMetadata, EventEnvelope, NodeFailure};
use orno_core::execution::{
    InterruptStage, ManagedHooks, OnMiss, PreparedRun, ReplayTape, RunnerConfig, ScriptRef,
    ScriptRunInputs, ScriptRunner, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeIoHooks,
    TapeRecorder,
};
use orno_core::llm::{LlmRequest, LlmTransport, OrnoChatMessage};
use orno_core::node::{CallControls, NodeRegistry};
use orno_core::script::{CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun};
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;

use super::*;

const WAIT: Duration = Duration::from_secs(10);
const GRACE_BOUND: Duration = Duration::from_secs(7);

const FAKE_MCP_PY: &str = r#"
import json, os, signal, sys, time

if os.environ.get("FAKE_IGNORE_SIGTERM") == "1":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)

spawn_log = os.environ.get("FAKE_SPAWN_LOG")
if spawn_log:
    with open(spawn_log, "a", encoding="utf-8") as fh:
        fh.write("spawn\n")
        fh.flush()

pid_file = os.environ.get("FAKE_PID_FILE")
if pid_file:
    with open(pid_file, "a", encoding="utf-8") as fh:
        fh.write(f"{os.getpid()}\n")
        fh.flush()

fail_flag = os.environ.get("FAKE_FAIL_IF_FILE")
canary = os.environ.get("FAKE_ERROR_CANARY", "")
call_log = os.environ.get("FAKE_CALL_LOG")
ready_file = os.environ.get("FAKE_TOOLS_LIST_READY")
gate_file = os.environ.get("FAKE_TOOLS_LIST_GATE")
hang_list = os.environ.get("FAKE_HANG_TOOLS_LIST") == "1"
hang_eof = os.environ.get("FAKE_HANG_ON_EOF") == "1"

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")
    if method == "initialize":
        if fail_flag and os.path.exists(fail_flag):
            sys.stderr.write(f"stderr-detail {canary}\n")
            sys.stderr.flush()
            send({"jsonrpc": "2.0", "id": mid, "error": {"code": -32000, "message": f"init failed: {canary}"}})
            sys.exit(1)
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fixture", "version": "1"},
        }})
    elif method == "tools/list":
        if ready_file:
            tmp = ready_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write("ready\n")
            os.replace(tmp, ready_file)
        if hang_list:
            time.sleep(300)
        if gate_file:
            while not os.path.exists(gate_file):
                time.sleep(0.02)
        send({"jsonrpc": "2.0", "id": mid, "result": {"tools": [{
            "name": "echo",
            "description": "Echo a message",
            "inputSchema": {
                "type": "object",
                "properties": {"message": {"type": "string"}},
                "required": ["message"],
            },
        }]}})
    elif method == "tools/call":
        args = msg.get("params", {}).get("arguments", {})
        text = args.get("message", "")
        if call_log:
            with open(call_log, "a", encoding="utf-8") as fh:
                fh.write(f"echo:{text}\n")
                fh.flush()
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "content": [{"type": "text", "text": f"echo:{text}"}],
            "isError": False,
        }})

if hang_eof:
    time.sleep(300)
"#;

struct PidCleanup {
    script: PathBuf,
    files: Vec<PathBuf>,
    disarmed: bool,
}

impl PidCleanup {
    fn new(dir: &Path) -> Self {
        let script = dir.join("fake_mcp.py");
        std::fs::write(&script, FAKE_MCP_PY).expect("write fake MCP script");
        Self {
            script,
            files: Vec::new(),
            disarmed: false,
        }
    }

    fn script(&self) -> &Path {
        &self.script
    }

    fn watch(&mut self, path: PathBuf) -> PathBuf {
        self.files.push(path.clone());
        path
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

fn pid_matches_marker(pid: u32, marker: &str) -> bool {
    #[cfg(target_os = "linux")]
    {
        std::fs::read(format!("/proc/{pid}/cmdline"))
            .is_ok_and(|bytes| String::from_utf8_lossy(&bytes).contains(marker))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let Ok(out) = std::process::Command::new("ps")
            .args(["-o", "args=", "-p", &pid.to_string()])
            .output()
        else {
            return false;
        };
        out.status.success() && String::from_utf8_lossy(&out.stdout).contains(marker)
    }
}

impl Drop for PidCleanup {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let Some(marker) = self.script.to_str() else {
            return;
        };
        for path in &self.files {
            let Ok(text) = std::fs::read_to_string(path) else {
                continue;
            };
            for line in text.lines() {
                if let Ok(pid) = line.trim().parse::<u32>()
                    && pid_matches_marker(pid, marker)
                {
                    drop(
                        std::process::Command::new("kill")
                            .args(["-9", &pid.to_string()])
                            .output(),
                    );
                }
            }
        }
    }
}

fn read_complete_pids(path: &Path) -> Vec<u32> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    text.split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
        .filter_map(|line| line.trim().parse::<u32>().ok())
        .collect()
}

fn read_all_pids(path: &Path) -> Vec<u32> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            line.trim().parse::<u32>().unwrap_or_else(|err| {
                panic!("invalid PID line {line:?} in {}: {err}", path.display())
            })
        })
        .collect()
}

fn count_lines(path: &Path) -> usize {
    match std::fs::read_to_string(path) {
        Ok(text) => text.lines().filter(|line| !line.is_empty()).count(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
        Err(err) => panic!("read {}: {err}", path.display()),
    }
}

fn clear_file(path: &Path) {
    drop(std::fs::remove_file(path));
}

async fn wait_for_file(path: &Path, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("file {} did not appear within {bound:?}", path.display());
}

async fn wait_for_pid(path: &Path, bound: Duration) -> u32 {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if let Some(&pid) = read_complete_pids(path).last() {
            return pid;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "pid file {} did not appear within {bound:?}",
        path.display()
    );
}

async fn wait_all_pids_dead(
    pid_file: &Path,
    script_path: &Path,
    expect_any: bool,
    bound: Duration,
) -> Vec<u32> {
    let pids = read_all_pids(pid_file);
    if expect_any {
        assert!(
            !pids.is_empty(),
            "expected at least one logged PID in {}",
            pid_file.display()
        );
    }
    let marker = script_path.to_str().expect("utf-8 script path");
    for &pid in &pids {
        assert_pid_dead(pid, marker, bound).await;
    }
    pids
}

async fn assert_pid_dead(pid: u32, marker: &str, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if !pid_matches_marker(pid, marker) {
            return;
        }
        let out = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .expect("ps available");
        let stat = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("process {pid} stayed alive past {bound:?}");
}

fn mcp_lifecycle(events: &[EventEnvelope]) -> Vec<(&'static str, String)> {
    events
        .iter()
        .filter_map(|env| match &env.event {
            Event::McpServerStarting { server, .. } => Some(("starting", server.clone())),
            Event::McpServerHandshaked { server, .. } => Some(("handshaked", server.clone())),
            Event::McpServerCrashed { server, .. } => Some(("crashed", server.clone())),
            Event::McpServerShuttingDown { server, .. } => Some(("shutdown", server.clone())),
            Event::McpServerExited { server, .. } => Some(("exit", server.clone())),
            _ => None,
        })
        .collect()
}

fn full_lifecycle(server: &str) -> Vec<(&'static str, String)> {
    vec![
        ("starting", server.to_owned()),
        ("handshaked", server.to_owned()),
        ("shutdown", server.to_owned()),
        ("exit", server.to_owned()),
    ]
}

fn mcp_server_cfg(script: &Path, env_pairs: &[(&str, &Path)], extras: &[(&str, &str)]) -> Value {
    let mut env = serde_json::Map::new();
    for (k, p) in env_pairs {
        env.insert((*k).to_owned(), json!(p.display().to_string()));
    }
    for (k, v) in extras {
        env.insert((*k).to_owned(), json!(v));
    }
    json!({
        "transport": "stdio",
        "effect": "read_only",
        "command": ["python3", script.display().to_string()],
        "env": env,
    })
}

fn mcp_agent(allowed_tools: &[&str], max_subagent_depth: u32) -> Value {
    json!({
        "provider": "openai",
        "model": "fixture",
        "allowed_tools": allowed_tools,
        "policy": {
            "max_iterations": 4,
            "max_total_tokens": 10_000,
            "max_tool_calls": 4,
            "max_subagent_depth": max_subagent_depth,
            "allow_mutations": false,
            "allow_network": false,
        },
        "price": {"input_usd_per_mtok": 1, "output_usd_per_mtok": 1},
    })
}

async fn create_recorder_with_hooks(
    tape: &Path,
    spec: &PipelineSpec,
    run_id: &str,
    sink: Arc<dyn EventSink>,
    hooks: TapeIoHooks,
) -> Arc<TapeRecorder> {
    TapeRecorder::create_with_hooks(
        tape,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: Some("deferred-mcp-test".to_owned()),
            script: Some(ScriptRef {
                path: "pipeline.js".to_owned(),
                blake3: "fixture".to_owned(),
            }),
            run_id: run_id.to_owned(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: TapeHeader::policy_digest(spec),
            refused: None,
        },
        sink,
        hooks,
    )
    .await
    .expect("create recorder")
}

async fn write_empty_seed(tape: &Path, spec: &PipelineSpec, run_id: &str) {
    let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
    let recorder =
        create_recorder_with_hooks(tape, spec, run_id, sink, TapeIoHooks::default()).await;
    recorder.finish().await.expect("finish empty seed");
}

struct StartParams {
    declaration: Value,
    sink: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    transport: Arc<dyn LlmTransport>,
    run_id: String,
    tape: ScriptTape,
    max_parallel: usize,
}

async fn start_prepared(params: StartParams) -> PreparedRun {
    let spec = PipelineSpec::from_plan_value(params.declaration, &[]).expect("valid plan");
    let config = RunnerConfig {
        max_parallel_calls: params.max_parallel,
        ..RunnerConfig::default()
    };
    RunBuilder::new(spec, params.sink, params.redactor)
        .with_config(config)
        .with_transport(params.transport)
        .preflight(&BTreeMap::new())
        .expect("preflight")
        .start(bindings(params.run_id, params.tape), pending())
        .await
        .expect("start prepared")
}

async fn replay_vm(
    declaration: &Value,
    script: &ScriptVm,
    tape_path: &Path,
    sink: Arc<dyn EventSink>,
    cancel: &orno_core::agent::CancelSignal,
) -> (orno_core::execution::ScriptRunOutcome, bool) {
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).expect("valid plan");
    let plan_value = spec.to_plan_value().expect("plan value");
    let replay = ReplayTape::load(tape_path, OnMiss::Fail).expect("load replay tape");
    let run_id = replay.header().run_id.clone();
    let runner = ScriptRunner::new(
        sink,
        Arc::new(NodeRegistry::new()),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id,
        spec: Arc::new(spec),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value,
        tape: ScriptTape {
            recorder: None,
            replay: Some(replay),
        },
        started_at: Instant::now(),
    };
    timeout(WAIT, runner.run_replay(script, inputs, cancel))
        .await
        .expect("strict replay timed out")
}

fn external_agent_call(
    id: u64,
    seq: u32,
    payload: Value,
    replies: &mpsc::UnboundedSender<ExternalReply>,
    controls: CallControls,
) -> HostCall {
    let request = CallRequest {
        kind: HostKind::Agent,
        name: "worker".to_owned(),
        seq,
        payload,
        metadata: CallMetadata::default(),
    };
    HostCall::external(id.try_into().unwrap(), request, replies.clone())
        .unwrap()
        .with_controls(controls)
}

fn send_agent_call(
    calls_tx: &mpsc::UnboundedSender<ScriptEvent>,
    id: u64,
    payload: Value,
    replies: &mpsc::UnboundedSender<ExternalReply>,
    controls: CallControls,
) {
    let seq = u32::try_from(id).unwrap();
    calls_tx
        .send(ScriptEvent::Call(external_agent_call(
            id, seq, payload, replies, controls,
        )))
        .unwrap();
}

struct ServerSpec<'a> {
    spawns: &'a Path,
    pid: &'a Path,
    ready: Option<&'a Path>,
    extras: &'a [(&'a str, &'a str)],
}

fn server_cfg_from_spec(script: &Path, spec: &ServerSpec<'_>) -> Value {
    let mut envs = vec![("FAKE_SPAWN_LOG", spec.spawns), ("FAKE_PID_FILE", spec.pid)];
    if let Some(ready) = spec.ready {
        envs.push(("FAKE_TOOLS_LIST_READY", ready));
    }
    mcp_server_cfg(script, &envs, spec.extras)
}

fn two_server_plan(script: &Path, alpha: &ServerSpec<'_>, beta: &ServerSpec<'_>) -> Value {
    json!({
        "budget": {"max_agent_calls": 2, "timeout_secs": 30},
        "agents": {"worker": mcp_agent(&["mcp.alpha.*", "mcp.beta.*"], 0)},
        "mcp_servers": {
            "alpha": server_cfg_from_spec(script, alpha),
            "beta": server_cfg_from_spec(script, beta),
        },
    })
}

struct TwoServerFiles {
    alpha_spawns: PathBuf,
    alpha_pid: PathBuf,
    beta_spawns: PathBuf,
    beta_pid: PathBuf,
    beta_ready: PathBuf,
}

impl TwoServerFiles {
    fn new(dir: &Path, prefix: &str, pids: &mut PidCleanup) -> Self {
        Self {
            alpha_spawns: dir.join(format!("{prefix}_alpha.spawns")),
            alpha_pid: pids.watch(dir.join(format!("{prefix}_alpha.pid"))),
            beta_spawns: dir.join(format!("{prefix}_beta.spawns")),
            beta_pid: pids.watch(dir.join(format!("{prefix}_beta.pid"))),
            beta_ready: dir.join(format!("{prefix}_beta.ready")),
        }
    }

    fn plan(
        &self,
        script: &Path,
        alpha_extras: &[(&str, &str)],
        beta_extras: &[(&str, &str)],
    ) -> Value {
        two_server_plan(
            script,
            &ServerSpec {
                spawns: &self.alpha_spawns,
                pid: &self.alpha_pid,
                ready: None,
                extras: alpha_extras,
            },
            &ServerSpec {
                spawns: &self.beta_spawns,
                pid: &self.beta_pid,
                ready: Some(&self.beta_ready),
                extras: beta_extras,
            },
        )
    }

    async fn wait_all_dead(&self, script: &Path, bound: Duration) -> (Vec<u32>, Vec<u32>) {
        let alpha = wait_all_pids_dead(&self.alpha_pid, script, true, bound).await;
        let beta = wait_all_pids_dead(&self.beta_pid, script, true, bound).await;
        (alpha, beta)
    }
}
