//! Resuming with MCP servers that start only when needed.

use super::*;

struct PidFileGuard {
    pid_file: PathBuf,
    script_marker: String,
    disarmed: bool,
}

impl PidFileGuard {
    fn new(pid_file: PathBuf, script: &Path) -> Self {
        Self {
            pid_file,
            script_marker: script.display().to_string(),
            disarmed: false,
        }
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
        let Ok(out) = Command::new("ps")
            .args(["-o", "args=", "-p", &pid.to_string()])
            .output()
        else {
            return false;
        };
        out.status.success() && String::from_utf8_lossy(&out.stdout).contains(marker)
    }
}

impl Drop for PidFileGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let Ok(text) = std::fs::read_to_string(&self.pid_file) else {
            return;
        };
        for line in text.lines() {
            if let Ok(pid) = line.trim().parse::<u32>()
                && pid_matches_marker(pid, &self.script_marker)
            {
                drop(Command::new("kill").args(["-9", &pid.to_string()]).output());
            }
        }
    }
}

fn read_all_pids_sync(path: &Path) -> Vec<u32> {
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

fn wait_file_sync(path: &Path, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("file {} did not appear within {bound:?}", path.display());
}

fn wait_all_pids_dead(
    pid_file: &Path,
    script_path: &Path,
    expect_any: bool,
    bound: Duration,
) -> Vec<u32> {
    let pids = read_all_pids_sync(pid_file);
    if expect_any {
        assert!(
            !pids.is_empty(),
            "expected at least one logged PID in {}",
            pid_file.display()
        );
    }
    let marker = script_path.to_str().expect("utf-8 script path");
    for &pid in &pids {
        assert_pid_dead_sync(pid, marker, bound);
    }
    pids
}

fn assert_pid_dead_sync(pid: u32, marker: &str, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if !pid_matches_marker(pid, marker) {
            return;
        }
        let out = Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .expect("ps available");
        let stat = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!("process {pid} stayed alive past {bound:?}");
}

fn mcp_lifecycle_from_events<'a>(events: &[&'a Value]) -> Vec<(&'a str, &'a str)> {
    events
        .iter()
        .filter_map(|e| {
            let kind = e["type"].as_str()?;
            matches!(
                kind,
                "mcp_server_starting"
                    | "mcp_server_handshaked"
                    | "mcp_server_shutting_down"
                    | "mcp_server_exited"
            )
            .then(|| (kind, e["server"].as_str().unwrap_or("")))
        })
        .collect()
}

fn write_blocked_deferred_mcp(path: &Path) {
    std::fs::write(
        path,
        r#"
import json, os, sys, time
pid_file, ready_file, block_flag = sys.argv[1], sys.argv[2], sys.argv[3]
with open(pid_file, "a", encoding="utf-8") as fh:
    fh.write(f"{os.getpid()}\n")
    fh.flush()
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")
    if method == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
               "serverInfo": {"name": "blocked", "version": "1"}}
    elif method == "tools/list":
        if os.path.exists(block_flag):
            rtmp = ready_file + ".tmp"
            with open(rtmp, "w", encoding="utf-8") as fh:
                fh.write("ready\n")
            os.replace(rtmp, ready_file)
            time.sleep(300)
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#,
    )
    .expect("write blocked deferred MCP");
}

fn record_blocked_mcp_seed(seed_path: &Path, start: &Value) {
    let (mut rec, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--record", seed_path.to_str().unwrap()]),
        start,
    );
    rec.send(&cmd_call(1, "spy", "one"));
    let mut seen = Vec::new();
    assert_eq!(
        read_until_type(&rec, "reply", &mut seen)["value"]["stdout"],
        "one\n"
    );
    rec.send(&json!({"type": "finish", "output": "seed"}));
    drop(rec.drain_all());
    assert!(rec.wait_exit(CLEANUP_WAIT).0.success());
}

fn blocked_deferred_plan(spy: (&Path, &Path), mcp: &Path, files: (&Path, &Path, &Path)) -> Value {
    let (spy_script, spy_log) = spy;
    let (pid_file, ready_file, block_flag) = files;
    json!({
        "workflow": "sdk-deferred-eof",
        "budget": {"max_agent_calls": 2, "max_cmd_calls": 2, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", spy_script, spy_log]}},
        "agents": {"worker": {
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.blocked.*"],
            "policy": {"max_iterations": 2, "max_total_tokens": 1000, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
                       "max_parse_retries": 0},
        }},
        "mcp_servers": {"blocked": {
            "transport": "stdio", "effect": "read_only",
            "command": ["python3", mcp, pid_file, ready_file, block_flag],
        }},
    })
}

fn assert_blocked_eof_interrupted(
    worker: &mut SdkWorker,
    frames: &mut Vec<Value>,
    pid_file: &Path,
    mcp_script: &Path,
    interrupted: &Path,
) {
    assert!(
        !read_all_pids_sync(pid_file).is_empty(),
        "expected spawned MCP server PID"
    );
    let eof_at = Instant::now();
    worker.close_stdin();
    frames.extend(worker.drain_all());
    let (status, stderr) = worker.wait_exit(Duration::from_secs(8));
    assert!(
        eof_at.elapsed() <= Duration::from_secs(8),
        "elapsed={:?} stderr={stderr}",
        eof_at.elapsed()
    );
    assert_eq!(status.code(), Some(1), "stderr={stderr}");
    wait_all_pids_dead(pid_file, mcp_script, true, Duration::from_secs(3));
    let lines = read_tape_lines(interrupted);
    assert!(lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "during_script"
        && l["run_started"] == true));
    assert_eq!(
        mcp_lifecycle_from_events(&event_payloads(frames)),
        vec![("mcp_server_starting", "blocked")]
    );
}

#[test]
fn sdk_resume_stdin_eof_during_blocked_deferred_mcp_handshake_cancels_and_drains() {
    let dir = TempDir::new().expect("tempdir");
    let (spy_script, spy_log) = write_spy_cmd(dir.path());
    let mcp_script = dir.path().join("blocked_mcp.py");
    write_blocked_deferred_mcp(&mcp_script);
    let pid_file = dir.path().join("server.pid");
    let mut pid_guard = PidFileGuard::new(pid_file.clone(), &mcp_script);
    let ready_file = dir.path().join("tools_list.ready");
    let block_flag = dir.path().join("block.flag");
    let seed = dir.path().join("seed.ndjson");
    let interrupted = dir.path().join("interrupted.ndjson");
    let plan = blocked_deferred_plan(
        (&spy_script, &spy_log),
        &mcp_script,
        (&pid_file, &ready_file, &block_flag),
    );
    let start = start_msg(&plan, json!({}), json!({}));
    record_blocked_mcp_seed(&seed, &start);
    wait_all_pids_dead(&pid_file, &mcp_script, true, Duration::from_secs(3));

    drop(std::fs::remove_file(&pid_file));
    drop(std::fs::remove_file(&ready_file));
    std::fs::write(&block_flag, "1").unwrap();
    let (mut worker, _) = SdkWorker::open_session(
        sdk_cmd(&[
            "--host",
            "python",
            "--resume",
            seed.to_str().unwrap(),
            "--record",
            interrupted.to_str().unwrap(),
        ]),
        &start,
    );
    let mut frames = Vec::new();
    worker.send(&cmd_call(1, "spy", "one"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "one\n"
    );
    assert!(
        !pid_file.exists(),
        "MCP started before first live agent call"
    );
    worker.send(&json!({
        "type": "call", "id": 2, "kind": "agent", "name": "worker",
        "payload": {"prompt": "trigger"},
    }));
    wait_file_sync(&ready_file, FRAME_WAIT);
    assert_blocked_eof_interrupted(
        &mut worker,
        &mut frames,
        &pid_file,
        &mcp_script,
        &interrupted,
    );
    pid_guard.disarm();
}

#[cfg(all(unix, feature = "test-transport"))]
fn write_echo_deferred_mcp(path: &Path) {
    std::fs::write(
        path,
        r#"
import json, os, sys
spawns, calls, pid_file = sys.argv[1], sys.argv[2], sys.argv[3]
with open(spawns, "a", encoding="utf-8") as fh:
    fh.write("spawn\n")
    fh.flush()
with open(pid_file, "a", encoding="utf-8") as fh:
    fh.write(f"{os.getpid()}\n")
    fh.flush()
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")
    if method == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
               "serverInfo": {"name": "fixture", "version": "1"}}
    elif method == "tools/list":
        res = {"tools": [{
            "name": "echo", "description": "Echo",
            "inputSchema": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        }]}
    elif method == "tools/call":
        text = msg.get("params", {}).get("arguments", {}).get("message", "")
        with open(calls, "a", encoding="utf-8") as fh:
            fh.write(f"echo:{text}\n")
            fh.flush()
        res = {"content": [{"type": "text", "text": f"echo:{text}"}], "isError": False}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#,
    )
    .expect("write echo deferred MCP");
}

#[cfg(all(unix, feature = "test-transport"))]
fn run_sdk_deferred_session(cmd: Command, start: &Value) -> Vec<Value> {
    let (mut worker, ready) = SdkWorker::open_session(cmd, start);
    let mut frames = vec![ready];
    worker.send(&cmd_call(1, "spy", "one"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "one\n"
    );
    worker.send(&json!({
        "type": "call", "id": 2, "kind": "agent", "name": "worker",
        "payload": {"prompt": "use-mcp"},
    }));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["text"],
        "sdk-answer"
    );
    worker.send(&json!({"type": "finish", "output": "done"}));
    frames.extend(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    frames
}

#[cfg(all(unix, feature = "test-transport"))]
fn assert_sdk_deferred_replay_parity(
    combined: &Path,
    start: &Value,
    resumed_frames: &[Value],
    logs: (&Path, &Path, &Path),
) {
    let expected_lc = vec![
        ("mcp_server_starting", "fixture"),
        ("mcp_server_handshaked", "fixture"),
        ("mcp_server_shutting_down", "fixture"),
        ("mcp_server_exited", "fixture"),
    ];
    let resumed_events = event_payloads(resumed_frames);
    assert_eq!(mcp_lifecycle_from_events(&resumed_events), expected_lc);
    let tape_lines = read_tape_lines(combined);
    let recorded_lc: Vec<(&str, &str)> = tape_lines
        .iter()
        .filter(|l| l["type"] == "run_event" && l["phase"] == "drain")
        .filter_map(|l| Some((l["event"]["type"].as_str()?, l["event"]["server"].as_str()?)))
        .collect();
    assert_eq!(recorded_lc, expected_lc);

    let (spy_log, spawns, calls) = logs;
    clear_spy_log(spy_log);
    clear_spy_log(spawns);
    clear_spy_log(calls);
    let replay_cmd = sdk_cmd(&["--host", "python", "--replay", combined.to_str().unwrap()]);
    let replayed_frames = run_sdk_deferred_session(replay_cmd, start);
    assert!(read_spy_log(spawns).is_empty(), "strict replay spawned MCP");
    assert!(read_spy_log(calls).is_empty());
    assert!(read_spy_log(spy_log).is_empty());
    let replayed_events = event_payloads(&replayed_frames);
    assert_eq!(mcp_lifecycle_from_events(&replayed_events), expected_lc);
    assert_eq!(replayed_events, resumed_events);
}

#[cfg(all(unix, feature = "test-transport"))]
#[test]
fn sdk_resume_deferred_mcp_captures_lifecycle_through_sdk_sink_and_replays() {
    let dir = TempDir::new().expect("tempdir");
    let (spy_script, spy_log) = write_spy_cmd(dir.path());
    let mcp_script = dir.path().join("echo_mcp.py");
    write_echo_deferred_mcp(&mcp_script);
    let spawns = dir.path().join("spawns.log");
    let calls = dir.path().join("calls.log");
    let pid_file = dir.path().join("server.pid");
    let mut pid_guard = PidFileGuard::new(pid_file.clone(), &mcp_script);
    let seed = dir.path().join("seed.ndjson");
    let combined = dir.path().join("combined.ndjson");
    let responses = write_scripted_responses(
        dir.path(),
        "resp.json",
        &json!([
            {"content": "", "finish_reason": "tool_calls",
             "tool_calls": [{"call_id": "c1", "fn_name": "mcp_fixture_echo", "fn_arguments": {"message": "sdk-msg"}}]},
            {"content": "sdk-answer", "finish_reason": "stop"},
        ]),
    );
    let plan = json!({
        "workflow": "sdk-deferred-capture",
        "budget": {"max_agent_calls": 2, "max_cmd_calls": 2, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", spy_script, spy_log]}},
        "agents": {"worker": base_agent_cfg(json!(["mcp.fixture.*"]))},
        "mcp_servers": {"fixture": {
            "transport": "stdio", "effect": "read_only",
            "command": ["python3", mcp_script, spawns, calls, pid_file],
        }},
    });
    let start = start_msg(&plan, json!({}), json!({}));
    record_single_spy_seed(&seed, &start);
    wait_all_pids_dead(&pid_file, &mcp_script, true, Duration::from_secs(3));

    clear_spy_log(&spy_log);
    clear_spy_log(&spawns);
    clear_spy_log(&calls);
    let resume_cmd = scripted_sdk_cmd(
        &[
            "--host",
            "python",
            "--resume",
            seed.to_str().unwrap(),
            "--record",
            combined.to_str().unwrap(),
        ],
        &responses,
    );
    let resumed_frames = run_sdk_deferred_session(resume_cmd, &start);
    assert_eq!(read_spy_log(&spawns), vec!["spawn"]);
    assert_eq!(read_spy_log(&calls), vec!["echo:sdk-msg"]);
    assert!(read_spy_log(&spy_log).is_empty());
    let live_pids = wait_all_pids_dead(&pid_file, &mcp_script, true, Duration::from_secs(3));
    assert_sdk_deferred_replay_parity(
        &combined,
        &start,
        &resumed_frames,
        (&spy_log, &spawns, &calls),
    );
    assert_eq!(read_all_pids_sync(&pid_file), live_pids);
    pid_guard.disarm();
}
