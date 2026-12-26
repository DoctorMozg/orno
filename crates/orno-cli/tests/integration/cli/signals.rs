//! Runs stopped by a signal.

use super::*;

/// Spawns `orno <args>` and blocks until a stdout line contains
/// `"type":"<event_type>"`. Returns the child, the stdout read so far (the
/// matching line included), and a reader thread that yields the whole of
/// stdout once the child closes it. Kills the child and panics after `limit`
/// or when stdout ends without the event.
fn spawn_until_event(
    args: &[&str],
    event_type: &str,
    limit: std::time::Duration,
) -> (std::process::Child, String, std::thread::JoinHandle<String>) {
    use std::io::BufRead as _;
    use std::process::{Command as StdCommand, Stdio};

    let mut cmd = StdCommand::new(assert_cmd::cargo::cargo_bin("orno"));
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    let mut child = cmd
        .args(args)
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn orno");
    let stdout = child.stdout.take().expect("piped stdout");
    let needle = format!(r#""type":"{event_type}""#);
    let (seen_tx, seen_rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut lines = std::io::BufReader::new(stdout).lines();
        let mut head = String::new();
        for line in lines.by_ref() {
            let line = line.expect("read orno stdout");
            head.push_str(&line);
            head.push('\n');
            if line.contains(&needle) {
                drop(seen_tx.send(head.clone()));
                break;
            }
        }
        let rest: String = lines
            .map(|line| line.expect("read orno stdout") + "\n")
            .collect();
        head + &rest
    });

    match seen_rx.recv_timeout(limit) {
        Ok(head) => (child, head, reader),
        Err(err) => {
            drop(child.kill());
            drop(child.wait());
            let stdout = reader.join().unwrap_or_default();
            panic!("orno never emitted `{event_type}` within {limit:?} ({err}): stdout=\n{stdout}");
        },
    }
}

/// Delivers `signal` (e.g. `-INT`) via the platform `kill` binary, avoiding
/// a `nix` / `libc` dev-dep.
fn send_signal(child: &std::process::Child, signal: &str) {
    let status = std::process::Command::new("kill")
        .args([signal, &child.id().to_string()])
        .status()
        .expect("invoke kill");
    assert!(status.success(), "kill {signal} must succeed");
}

/// Polls `child` until it exits; kills it and panics after `limit`.
fn wait_for_exit(
    child: &mut std::process::Child,
    limit: std::time::Duration,
) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        if std::time::Instant::now() >= deadline {
            drop(child.kill());
            panic!("orno did not exit within {limit:?} of the signal");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Pid file written by a command or a test MCP server. Dropping it
/// SIGKILLs that pid, so nothing outlives the test if orno leaked it.
struct PidFile(std::path::PathBuf);

impl PidFile {
    /// Waits until the process has written its pid; kills `orno` and panics
    /// after `limit`.
    fn wait_written(&self, orno: &mut std::process::Child, limit: std::time::Duration) {
        let deadline = std::time::Instant::now() + limit;
        while !std::fs::read_to_string(&self.0).is_ok_and(|pid| pid.ends_with('\n')) {
            if std::time::Instant::now() >= deadline {
                drop(orno.kill());
                panic!("process never wrote its pid to {}", self.0.display());
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

impl Drop for PidFile {
    fn drop(&mut self) {
        if let Ok(pid) = std::fs::read_to_string(&self.0) {
            drop(
                std::process::Command::new("kill")
                    .args(["-KILL", pid.trim()])
                    .stderr(std::process::Stdio::null())
                    .status(),
            );
        }
    }
}

#[test]
fn run_sigterm_exits_143_and_emits_run_finished() {
    // CI runners and container runtimes stop jobs with SIGTERM, so it must
    // take the same drain path as SIGINT and exit 128 + 15.
    use std::time::Duration;

    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = PidFile(dir.path().join("sleep.pid"));
    let spec = json!({
        "budget": budget(),
        "commands": { "nap": { "argv": [
            "sh", "-c", format!("echo $$ > '{}'; exec sleep 30", pid_file.0.display())
        ] } },
    });
    let (_script_dir, path) = write_script(&[], &spec, "await ctx.cmd.nap(); return 1;");
    let (mut child, head, rest) =
        spawn_until_event(&["run", &path], "node_started", Duration::from_secs(10));
    // `node_started` precedes the spawn; the pid proves the command is running.
    pid_file.wait_written(&mut child, Duration::from_secs(5));

    send_signal(&child, "-TERM");

    let exit_status = wait_for_exit(&mut child, Duration::from_secs(10));
    let stdout = rest.join().expect("stdout reader thread");

    assert_eq!(
        exit_status.code(),
        Some(143),
        "expected exit 143 on SIGTERM, got {exit_status:?}: head=\n{head}\nstdout=\n{stdout}",
    );
    let last = stdout.lines().last().expect("events after the signal");
    let end: Value = serde_json::from_str(last).expect("event envelope");
    assert_eq!(end["event"]["type"], "run_finished", "{end}");
    assert_eq!(end["event"]["ok"], false, "{end}");
    assert_eq!(
        end["event"]["failed_nodes"],
        json!(["nap#1", "<interrupted>"]),
        "{end}"
    );
}

/// Stdio MCP server that writes its pid to `argv[1]`, ignores SIGTERM, and
/// lingers for 60s after stdin closes, so a graceful MCP drain always stalls.
const STUBBORN_MCP: &str = r#"
import sys, json, os, signal, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
with open(sys.argv[1], "w") as f:
    f.write(f"{os.getpid()}\n")
for raw in sys.stdin:
    msg = json.loads(raw)
    m, mid = msg.get("method", ""), msg.get("id")
    if m == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {}, "serverInfo": {"name": "f", "version": "0"}}
    elif m == "tools/list":
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
time.sleep(60)
"#;

/// Waits until the file `orno` writes to contains `needle`; kills `orno` and panics after 10 s.
fn wait_for_output(orno: &mut std::process::Child, path: &std::path::Path, needle: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let output = std::fs::read_to_string(path).expect("read orno output");
        if output.contains(needle) {
            return;
        }
        if std::time::Instant::now() >= deadline {
            drop(orno.kill());
            panic!("orno never wrote `{needle}`: {output}");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn second_signal_skips_graceful_drain() {
    use std::time::Duration;

    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("stubborn.py");
    std::fs::write(&script, STUBBORN_MCP).expect("write script");
    let mcp_pid = PidFile(dir.path().join("mcp.pid"));
    let sleep_pid = PidFile(dir.path().join("sleep.pid"));
    let spec = json!({
        "budget": budget(),
        "agents": { "user": mcp_user("stubborn") },
        "mcp_servers": { "stubborn": {
            "transport": "stdio", "command": ["python3", script, mcp_pid.0],
        } },
        "commands": { "nap": { "argv": [
            "sh", "-c", format!("echo $$ > '{}'; exec sleep 30", sleep_pid.0.display())
        ] } },
    });
    let (_script_dir, path) = write_script(&[], &spec, "await ctx.cmd.nap(); return 1;");
    let stdout_path = dir.path().join("stdout.ndjson");
    let stderr_path = dir.path().join("stderr.ndjson");
    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("orno"))
        .args(["run", &path])
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .env("RUST_LOG", "warn")
        .stdout(std::fs::File::create(&stdout_path).expect("stdout file"))
        .stderr(std::fs::File::create(&stderr_path).expect("stderr file"))
        .spawn()
        .expect("spawn orno");
    mcp_pid.wait_written(&mut child, Duration::from_secs(5));
    sleep_pid.wait_written(&mut child, Duration::from_secs(5));

    send_signal(&child, "-INT");
    wait_for_output(&mut child, &stdout_path, "mcp_server_shutting_down");
    send_signal(&child, "-INT");
    let exit_status = wait_for_exit(&mut child, Duration::from_secs(15));
    let stdout = std::fs::read_to_string(&stdout_path).expect("read stdout");
    let stderr = std::fs::read_to_string(&stderr_path).expect("read stderr");

    assert_eq!(
        exit_status.code(),
        Some(130),
        "expected exit 130, got {exit_status:?}: {stdout}\n{stderr}",
    );
    assert!(stderr.contains("second signal"), "{stderr}");
    assert!(
        !stdout.contains("mcp_server_exited"),
        "the second SIGINT must skip the MCP drain: {stdout}"
    );
}
