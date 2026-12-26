//! A host that stops reading, or a closed stdout.

use super::*;

// Most tests here are unix-only: they rely on EPIPE from a closed pipe, `sh` and `kill`.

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
