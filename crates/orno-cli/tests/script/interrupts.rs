//! Signals and deadlines that stop a running script.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use rustix::process::{Pid, Signal, kill_process};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::timeout;

use super::{PROVIDER_KEY_ENVS, envelopes, last_event, record_fixture, write_script};

const STEP_TIMEOUT: Duration = Duration::from_secs(5);
type EventLines = Lines<BufReader<ChildStdout>>;

fn orno_child(command: &str, path: &Path) -> Command {
    let mut cmd = Command::new(assert_cmd::cargo::cargo_bin!("orno"));
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    cmd.arg(command)
        .arg(path)
        .env("TOKIO_WORKER_THREADS", "2")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    cmd
}

fn interrupt(child: &Child, signal: Signal) {
    let id = i32::try_from(child.id().expect("orno is running")).expect("child PID fits i32");
    kill_process(Pid::from_raw(id).expect("nonzero child PID"), signal).expect("signal orno");
}

#[cfg(target_os = "linux")]
async fn wait_for_kernel_signal_delivery(child: &Child, signal: Signal) {
    let path = format!("/proc/{}/status", child.id().expect("orno is running"));
    let bit = 1_u64 << (signal.as_raw() - 1);
    timeout(STEP_TIMEOUT, async {
        loop {
            let status = std::fs::read_to_string(&path).expect("read orno process status");
            let mask = |field| {
                let entry = status
                    .lines()
                    .find_map(|line| line.strip_prefix(field))
                    .expect("signal mask in process status");
                u64::from_str_radix(entry.trim(), 16).expect("hex signal mask")
            };
            assert_ne!(
                mask("SigCgt:") & bit,
                0,
                "orno has a handler for {signal:?}"
            );
            if mask("ShdPnd:") & bit == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("orno did not dequeue the process-directed signal");
}

async fn read_event(lines: &mut EventLines) -> Option<Value> {
    lines
        .next_line()
        .await
        .expect("read the event stream")
        .map(|line| serde_json::from_str(&line).expect("expected an NDJSON event"))
}

async fn assert_interrupted(
    child: &mut Child,
    mut lines: EventLines,
    mut events: Vec<Value>,
    exit_code: i32,
) {
    let status = timeout(STEP_TIMEOUT, async {
        while let Some(event) = read_event(&mut lines).await {
            events.push(event);
        }
        child.wait().await.expect("wait for orno")
    })
    .await
    .expect("orno did not exit after the interrupt");
    assert_eq!(status.code(), Some(exit_code), "{events:?}");
    let lifecycle: Vec<_> = events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "run_started" || event["type"] == "run_finished")
        .collect();
    assert_eq!(lifecycle.len(), 2, "{events:?}");
    assert_eq!(lifecycle[0]["type"], "run_started", "{events:?}");
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished", "{events:?}");
    assert_eq!(end["run_id"], lifecycle[0]["run_id"], "{events:?}");
    assert_eq!(end["ok"], false, "{events:?}");
    let failed_in_order: Vec<_> = events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "node_finished" && event["ok"] == false)
        .map(|event| event["node_id"].as_str().expect("failed node id"))
        .chain(std::iter::once("<interrupted>"))
        .collect();
    assert_eq!(end["failed_nodes"], serde_json::json!(failed_in_order));
}

#[tokio::test(flavor = "current_thread")]
async fn run_and_replay_signals_close_a_started_run_exactly_once() {
    let (dir, path) = write_script(
        "pipeline.js",
        r#"
            import { file } from "orno";
            export function plan() {
                return {
                    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
                    commands: { nap: { argv: ["sleep", "30"] } },
                };
            }
            export async function run(ctx) {
                const mode = file("mode.txt");
                if (mode === "live") await ctx.cmd.nap();
                if (mode === "replay") await new Promise(() => {});
                return 1;
            }
            "#,
    );
    let mode = dir.path().join("mode.txt");
    std::fs::write(&mode, "record").expect("allow the recording to complete");
    record_fixture(dir.path(), &path);
    let recording = dir.path().join("recording.ndjson");

    for (command, target, pending_mode, marker) in [
        ("run", &path, "live", "node_started"),
        ("replay", &recording, "replay", "run_started"),
    ] {
        std::fs::write(&mode, pending_mode).expect("keep the invocation pending");
        for (signal, exit_code) in [(Signal::INT, 130), (Signal::TERM, 143)] {
            let mut child = orno_child(command, target).spawn().expect("spawn orno");
            let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
            let events = timeout(STEP_TIMEOUT, async {
                let mut events = Vec::new();
                while let Some(event) = read_event(&mut lines).await {
                    let reached_marker = event["event"]["type"] == marker;
                    events.push(event);
                    if reached_marker {
                        return events;
                    }
                }
                panic!("{command} closed before {marker}: {events:?}");
            })
            .await
            .expect("orno did not start");
            interrupt(&child, signal);
            assert_interrupted(&mut child, lines, events, exit_code).await;
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn run_sigint_during_terminal_write_keeps_published_outcome() {
    assert_published_outcome("run", Signal::INT).await;
}

#[tokio::test(flavor = "current_thread")]
async fn run_sigterm_during_terminal_write_keeps_published_outcome() {
    assert_published_outcome("run", Signal::TERM).await;
}

#[tokio::test(flavor = "current_thread")]
async fn replay_signals_during_terminal_write_keep_published_outcome() {
    for signal in [Signal::INT, Signal::TERM] {
        assert_published_outcome("replay", signal).await;
    }
}

async fn read_blocked_terminal_prefix(
    stdout: &mut BufReader<ChildStdout>,
    output_bytes: usize,
) -> Vec<u8> {
    let mut started = String::new();
    let mut prefix = [0; 512];
    timeout(STEP_TIMEOUT, async {
        stdout
            .read_line(&mut started)
            .await
            .expect("read run_started");
        stdout
            .read_exact(&mut prefix)
            .await
            .expect("read terminal prefix");
    })
    .await
    .expect("orno did not start writing the terminal event");
    assert_eq!(
        last_event(&envelopes(started.as_bytes()))["type"],
        "run_started"
    );
    let terminal_prefix = std::str::from_utf8(&prefix).expect("ASCII terminal prefix");
    assert!(terminal_prefix.contains(r#""type":"run_finished""#));
    assert!(terminal_prefix.contains(r#""ok":true"#));
    assert!(!terminal_prefix.contains('\n'));

    // The rest of the envelope exceeds the pipe capacity. Signal before draining it.
    let unread =
        usize::try_from(rustix::io::ioctl_fionread(stdout.get_ref()).expect("inspect stdout pipe"))
            .expect("pipe byte count fits usize");
    assert!(prefix.len() + stdout.buffer().len() + unread < output_bytes);
    let mut output = started.into_bytes();
    output.extend_from_slice(&prefix);
    output
}

async fn assert_published_outcome(command: &str, signal: Signal) {
    const OUTPUT_BYTES: usize = 2 * 1024 * 1024;
    let (dir, path) = write_script(
        "pipeline.js",
        &format!(
            r#"
                export function plan() {{ return {{ budget: {{ max_agent_calls: 1, timeout_secs: 30 }} }}; }}
                export function run() {{ return "x".repeat({OUTPUT_BYTES}); }}
                "#,
        ),
    );
    let target = if command == "replay" {
        record_fixture(dir.path(), &path);
        dir.path().join("recording.ndjson")
    } else {
        path
    };
    let mut child = orno_child(command, &target).spawn().expect("spawn orno");
    let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
    let mut output = read_blocked_terminal_prefix(&mut stdout, OUTPUT_BYTES).await;
    assert!(child.try_wait().expect("check orno status").is_none());
    interrupt(&child, signal);
    #[cfg(target_os = "linux")]
    wait_for_kernel_signal_delivery(&child, signal).await;
    // Keep stdout blocked while Tokio's signal driver publishes the notification.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(child.try_wait().expect("check orno status").is_none());
    let status = timeout(STEP_TIMEOUT, async {
        stdout.read_to_end(&mut output).await.expect("drain stdout");
        child.wait().await.expect("wait for orno")
    })
    .await
    .expect("orno did not exit after stdout was drained");

    let stream = envelopes(&output);
    let lifecycle: Vec<_> = stream
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "run_started" || event["type"] == "run_finished")
        .collect();
    assert_eq!(lifecycle.len(), 2);
    assert_eq!(lifecycle[0]["type"], "run_started");
    let finished = last_event(&stream);
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["run_id"], lifecycle[0]["run_id"]);
    assert_eq!(finished["ok"], true);
    let payload = finished["output"].as_str().expect("terminal output");
    assert_eq!(payload.len(), OUTPUT_BYTES);
    assert!(payload.bytes().all(|byte| byte == b'x'));
    assert_eq!(status.code(), Some(0), "{command} received {signal:?}");
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "current_thread")]
async fn sigint_closes_the_run_while_waiting_for_env_file_eof() {
    use std::fs::OpenOptions;
    use std::os::unix::fs::OpenOptionsExt as _;

    use rustix::fs::{CWD, Mode, OFlags, mkfifoat};
    use rustix::io::Errno;

    let (dir, path) = write_script(
        "pipeline.js",
        r#"
            export const env = ["ORNO_FIFO_INPUT"];
            export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 60 } }; }
            export function run() { return 1; }
            "#,
    );
    let fifo = dir.path().join("input.env");
    mkfifoat(CWD, &fifo, Mode::RUSR | Mode::WUSR).expect("create an owner-only env FIFO");
    let mut child = orno_child("run", &path)
        .arg("--env-file")
        .arg(&fifo)
        .spawn()
        .expect("spawn orno");
    let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();

    // A nonblocking writer opens only after the CLI has tried to read the FIFO.
    let mut open_writer = OpenOptions::new();
    open_writer
        .write(true)
        .custom_flags(OFlags::NONBLOCK.bits().cast_signed());
    let writer = timeout(STEP_TIMEOUT, async {
        loop {
            match open_writer.open(&fifo) {
                Ok(writer) => break writer,
                Err(error) if error.raw_os_error() == Some(Errno::NXIO.raw_os_error()) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                },
                Err(error) => panic!("open env FIFO writer: {error}"),
            }
        }
    })
    .await
    .expect("orno never opened the env FIFO");
    interrupt(&child, Signal::INT);
    let interrupted = timeout(STEP_TIMEOUT, async {
        let started = read_event(&mut lines).await.expect("run_started event");
        let finished = read_event(&mut lines).await.expect("run_finished event");
        vec![started, finished]
    })
    .await;
    // The CLI may wait for its blocking file task during runtime shutdown.
    drop(writer);
    let events =
        interrupted.expect("orno did not close its event stream while the env file was pending");
    assert_interrupted(&mut child, lines, events, 130).await;
}
