//! Resuming with MCP servers that start only when needed.

use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::{PROVIDER_KEY_ENVS, stream};

const CLI_WAIT: Duration = Duration::from_secs(25);

const FAKE_CLI_MCP: &str = r#"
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
"#;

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

struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            drop(child.kill());
            drop(child.wait());
        }
    }
}

fn spawn_pipe_reader(pipe: impl Read + Send + 'static) -> std::sync::mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        BufReader::new(pipe).read_to_end(&mut buf).unwrap();
        drop(tx.send(buf));
    });
    rx
}

fn run_orno_bounded(args: &[&str], envs: &[(&str, &str)]) -> Vec<u8> {
    let mut cmd = Command::new(assert_cmd::cargo::cargo_bin!("orno"));
    for key in PROVIDER_KEY_ENVS {
        cmd.env_remove(key);
    }
    cmd.env("TOKEN", "placeholder-token")
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn orno");
    let out_rx = spawn_pipe_reader(child.stdout.take().expect("piped stdout"));
    let err_rx = spawn_pipe_reader(child.stderr.take().expect("piped stderr"));
    let mut guard = ChildGuard(Some(child));
    let deadline = Instant::now() + CLI_WAIT;
    let status = loop {
        if let Some(status) = guard.0.as_mut().unwrap().try_wait().expect("try_wait") {
            guard.0 = None;
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "orno {args:?} did not finish within {CLI_WAIT:?}"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    let stdout = out_rx
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .unwrap_or_else(|err| {
            panic!("orno {args:?} stdout did not close within {CLI_WAIT:?}: {err}")
        });
    let stderr = err_rx
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .unwrap_or_else(|err| {
            panic!("orno {args:?} stderr did not close within {CLI_WAIT:?}: {err}")
        });
    assert!(
        status.success(),
        "orno {args:?} failed ({status}): {}",
        String::from_utf8_lossy(&stderr)
    );
    stdout
}

fn assert_all_pids_dead(pid_file: &Path, marker: &str, bound: Duration) {
    let text = std::fs::read_to_string(pid_file)
        .unwrap_or_else(|err| panic!("expected PID log {}: {err}", pid_file.display()));
    let pids: Vec<u32> = text
        .lines()
        .filter_map(|l| l.trim().parse::<u32>().ok())
        .collect();
    assert!(
        !pids.is_empty(),
        "PID log {} had no recorded PIDs",
        pid_file.display()
    );
    for pid in pids {
        let deadline = Instant::now() + bound;
        while Instant::now() < deadline && pid_matches_marker(pid, marker) {
            let out = Command::new("ps")
                .args(["-o", "stat=", "-p", &pid.to_string()])
                .output()
                .expect("ps available");
            let stat = String::from_utf8_lossy(&out.stdout);
            if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        if pid_matches_marker(pid, marker) {
            let out = Command::new("ps")
                .args(["-o", "stat=", "-p", &pid.to_string()])
                .output()
                .expect("ps available");
            let stat = String::from_utf8_lossy(&out.stdout);
            assert!(
                !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z'),
                "process {pid} stayed alive past {bound:?}"
            );
        }
    }
}

fn read_lines(path: &Path) -> Vec<String> {
    match std::fs::read_to_string(path) {
        Ok(text) => text
            .lines()
            .filter(|l| !l.is_empty())
            .map(str::to_owned)
            .collect(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(err) => panic!("read {}: {err}", path.display()),
    }
}

fn mcp_events(events: &[Value]) -> Vec<(String, String)> {
    events
        .iter()
        .filter_map(|env| {
            let kind = env["event"]["type"].as_str()?;
            matches!(
                kind,
                "mcp_server_starting"
                    | "mcp_server_handshaked"
                    | "mcp_server_shutting_down"
                    | "mcp_server_exited"
            )
            .then(|| {
                (
                    kind.to_owned(),
                    env["event"]["server"].as_str().unwrap_or("").to_owned(),
                )
            })
        })
        .collect()
}

fn write_fixture_files(dir: &Path) -> (PathBuf, PathBuf, PathBuf, PathBuf, PidFileGuard) {
    let server = dir.join("mcp.py");
    let spawns = dir.join("spawns.log");
    let calls = dir.join("calls.log");
    let pid_file = dir.join("server.pid");
    std::fs::write(&server, FAKE_CLI_MCP).unwrap();
    let script = dir.join("pipeline.js");
    let cmd_json = json!(["python3", server, spawns, calls, pid_file]);
    let js = format!(
        r#"
export const env = ["MODE"];
export function plan() {{
  return {{
    budget: {{ max_agent_calls: 2, max_cmd_calls: 2, timeout_secs: 30 }},
    commands: {{ step_a: {{ argv: ["echo"] }} }},
    agents: {{ worker: {{
      model: "m", provider: "openai", allowed_tools: ["mcp.fixture.*"],
      policy: {{ max_iterations: 4, max_total_tokens: 10000, max_tool_calls: 2,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false, max_parse_retries: 0 }},
    }} }},
    mcp_servers: {{ fixture: {{
      transport: "stdio", effect: "read_only",
      command: {cmd_json},
    }} }},
  }};
}}
export async function run(ctx) {{
  const a = (await ctx.cmd.step_a(["seed"])).stdout.trim();
  const prompt = ctx.env.MODE === "miss" ? "ask-miss" : "ask-hit";
  const w = await ctx.agent.worker(prompt);
  return {{ a, w: w.text }};
}}
"#
    );
    std::fs::write(&script, js).unwrap();
    let guard = PidFileGuard::new(pid_file.clone(), &server);
    (script, spawns, calls, pid_file, guard)
}

fn write_scripted_tape(dir: &Path, name: &str, body: &Value) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, body.to_string()).unwrap();
    path
}

fn scripted_replies(dir: &Path, name: &str, msg: &str, answer: &str) -> PathBuf {
    write_scripted_tape(
        dir,
        name,
        &json!([
            {"content": "", "finish_reason": "tool_calls",
             "tool_calls": [{"call_id": name, "fn_name": "mcp_fixture_echo", "fn_arguments": {"message": msg}}]},
            {"content": answer, "finish_reason": "stop"},
        ]),
    )
}

fn expected_mcp_lifecycle() -> Vec<(String, String)> {
    vec![
        ("mcp_server_starting".to_owned(), "fixture".to_owned()),
        ("mcp_server_handshaked".to_owned(), "fixture".to_owned()),
        ("mcp_server_shutting_down".to_owned(), "fixture".to_owned()),
        ("mcp_server_exited".to_owned(), "fixture".to_owned()),
    ]
}

fn assert_miss_resume_and_strict_replay(
    script: &Path,
    seed_tape: &Path,
    combined: &Path,
    miss_replies: &Path,
    logs: (&Path, &Path),
) {
    let (spawns, calls) = logs;
    let miss_out = run_orno_bounded(
        &[
            "run",
            script.to_str().unwrap(),
            "--resume",
            seed_tape.to_str().unwrap(),
            "--record",
            combined.to_str().unwrap(),
        ],
        &[
            ("MODE", "miss"),
            ("ORNO_TEST_LLM_TRANSPORT", "scripted"),
            ("ORNO_TEST_SCRIPTED_TAPE", miss_replies.to_str().unwrap()),
        ],
    );
    let miss_stream = stream(&miss_out);
    assert_eq!(
        miss_stream.last().unwrap()["event"]["output"],
        json!({"a": "seed", "w": "missed-answer"})
    );
    assert_eq!(read_lines(spawns).len(), 1);
    assert_eq!(read_lines(calls), ["echo:miss"]);
    assert_eq!(mcp_events(&miss_stream), expected_mcp_lifecycle());

    drop(std::fs::remove_file(spawns));
    drop(std::fs::remove_file(calls));
    let replay_out = run_orno_bounded(&["replay", combined.to_str().unwrap()], &[]);
    assert_eq!(stream(&replay_out), miss_stream);
    assert!(read_lines(spawns).is_empty(), "strict replay spawned MCP");
    assert!(read_lines(calls).is_empty());
}

#[test]
fn cli_resume_defers_mcp_on_all_hit_and_activates_on_miss_with_combined_strict_replay() {
    let dir = tempfile::tempdir().unwrap();
    let (script, spawns, calls, pid_file, mut guard) = write_fixture_files(dir.path());
    let seed_tape = dir.path().join("seed.ndjson");
    let combined = dir.path().join("combined.ndjson");
    let rec_replies = scripted_replies(dir.path(), "rec.json", "rec", "recorded-answer");
    let miss_replies = scripted_replies(dir.path(), "miss.json", "miss", "missed-answer");
    let empty_replies = write_scripted_tape(dir.path(), "empty.json", &json!([]));

    let rec_out = run_orno_bounded(
        &[
            "run",
            script.to_str().unwrap(),
            "--record",
            seed_tape.to_str().unwrap(),
        ],
        &[
            ("MODE", "hit"),
            ("ORNO_TEST_LLM_TRANSPORT", "scripted"),
            ("ORNO_TEST_SCRIPTED_TAPE", rec_replies.to_str().unwrap()),
        ],
    );
    assert_eq!(
        stream(&rec_out).last().unwrap()["event"]["output"],
        json!({"a": "seed", "w": "recorded-answer"})
    );
    assert_eq!(read_lines(&spawns).len(), 1);
    assert_eq!(read_lines(&calls), ["echo:rec"]);

    drop(std::fs::remove_file(&spawns));
    drop(std::fs::remove_file(&calls));
    let hit_out = run_orno_bounded(
        &[
            "run",
            script.to_str().unwrap(),
            "--resume",
            seed_tape.to_str().unwrap(),
        ],
        &[
            ("MODE", "hit"),
            ("ORNO_TEST_LLM_TRANSPORT", "scripted"),
            ("ORNO_TEST_SCRIPTED_TAPE", empty_replies.to_str().unwrap()),
        ],
    );
    let hit_stream = stream(&hit_out);
    assert_eq!(
        hit_stream.last().unwrap()["event"]["output"],
        json!({"a": "seed", "w": "recorded-answer"})
    );
    assert!(read_lines(&spawns).is_empty(), "all-hit resume spawned MCP");
    assert!(read_lines(&calls).is_empty());
    assert!(mcp_events(&hit_stream).is_empty());

    assert_miss_resume_and_strict_replay(
        &script,
        &seed_tape,
        &combined,
        &miss_replies,
        (&spawns, &calls),
    );
    assert_all_pids_dead(&pid_file, &guard.script_marker, Duration::from_secs(3));
    guard.disarm();
}
