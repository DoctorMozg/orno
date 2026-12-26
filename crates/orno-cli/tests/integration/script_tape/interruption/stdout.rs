//! Exiting while stdout is stalled, paused or closed.

use super::*;

#[tokio::test]
async fn stalled_file_stdout_exits_after_committed_drain_on_sigint() {
    assert_stalled_file_stdout_exit(Signal::INT, "SIGINT received", 130).await;
}

#[tokio::test]
async fn stalled_file_stdout_exits_after_committed_drain_on_sigterm() {
    assert_stalled_file_stdout_exit(Signal::TERM, "SIGTERM received", 143).await;
}

enum PausedReader {
    Resume,
    SignalThenResume,
    SignalAndStayPaused(Signal),
    Close,
}

const STREAM_WRITE_FAILED: &str =
    "event stream write failed (downstream closed?); run output is incomplete";

#[tokio::test]
async fn paused_file_stdout_resumes() {
    assert_paused_file_stdout(PausedReader::Resume).await;
}

#[tokio::test]
async fn paused_file_stdout_resumes_after_sigterm() {
    assert_paused_file_stdout(PausedReader::SignalThenResume).await;
}

#[tokio::test]
async fn paused_file_stdout_stays_paused_after_sigint() {
    assert_paused_file_stdout(PausedReader::SignalAndStayPaused(Signal::INT)).await;
}

#[tokio::test]
async fn paused_file_stdout_stays_paused_after_sigterm() {
    assert_paused_file_stdout(PausedReader::SignalAndStayPaused(Signal::TERM)).await;
}

#[tokio::test]
async fn paused_file_stdout_reader_closes() {
    assert_paused_file_stdout(PausedReader::Close).await;
}

async fn assert_paused_file_stdout(reader: PausedReader) {
    let fixture = Fixture::new(r#"await ctx.cmd.echo(); return "x".repeat(300000);"#);
    let tape = fixture.file("paused.ndjson");
    let mut command = worker();
    command.args(["run", &fixture.script()]);
    if matches!(reader, PausedReader::SignalThenResume) {
        command.args(["--record", &tape]);
    }
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let mut diagnostics = Vec::new();
    let attempt = catch_fixture_panic(async {
        let mut receive = await_stdout_pause(&mut child, stderr, &mut diagnostics).await;

        match reader {
            PausedReader::Resume | PausedReader::SignalThenResume => {
                if matches!(reader, PausedReader::SignalThenResume) {
                    let sent_at = TokioInstant::now();
                    signal_child(&child, Signal::TERM).unwrap();
                    await_paused_diagnostic(&mut receive, &mut diagnostics, "SIGTERM received")
                        .await;
                    assert_alive_during_signal_grace(&mut child, sent_at).await;
                }
                assert_complete_stdout(&mut child, &mut stdout).await;
                if matches!(reader, PausedReader::SignalThenResume) {
                    assert_uninterrupted_tape(&tape);
                }
            },
            PausedReader::SignalAndStayPaused(_) | PausedReader::Close => {
                let sent_at = if let PausedReader::SignalAndStayPaused(signal) = reader {
                    let sent_at = TokioInstant::now();
                    signal_child(&child, signal).unwrap();
                    assert_alive_during_signal_grace(&mut child, sent_at).await;
                    Some(sent_at)
                } else {
                    drop(stdout);
                    None
                };
                let status = wait_for_failed_stdout_exit(&mut child, sent_at).await;
                await_paused_diagnostic(&mut receive, &mut diagnostics, STREAM_WRITE_FAILED).await;
                assert_eq!(status.code(), Some(1), "{diagnostics:#?}");
            },
        }
    })
    .await;
    if let Err(panic) = attempt {
        match timeout(STEP, child.kill()).await {
            Ok(Ok(())) => {},
            Ok(Err(error)) => report_cleanup_error(&format!("reaping the CLI: {error}")),
            Err(error) => report_cleanup_error(&format!("reaping the CLI: {error}")),
        }
        resume_unwind(panic);
    }
}

fn assert_uninterrupted_tape(tape: &str) {
    assert!(lines(tape).iter().all(|line| line["type"] != "interrupted"));
}

async fn assert_alive_during_signal_grace(child: &mut Child, sent_at: TokioInstant) {
    tokio::time::sleep_until(sent_at + Duration::from_secs(1)).await;
    let status = child.try_wait().unwrap();
    assert!(
        status.is_none(),
        "worker exited during the signal grace: {status:?}"
    );
}

async fn wait_for_failed_stdout_exit(
    child: &mut Child,
    sent_at: Option<TokioInstant>,
) -> std::process::ExitStatus {
    let deadline = sent_at.unwrap_or_else(TokioInstant::now) + Duration::from_secs(5);
    let status = timeout_at(deadline, child.wait())
        .await
        .expect("bounded exit with stdout blocked or closed")
        .unwrap();
    if let Some(sent_at) = sent_at {
        let elapsed = sent_at.elapsed();
        assert!(
            elapsed >= Duration::from_secs(2),
            "worker exited after {elapsed:?} with {status}, before the signal grace elapsed"
        );
    }
    status
}

async fn await_stdout_pause(
    child: &mut Child,
    stderr: ChildStderr,
    diagnostics: &mut Vec<String>,
) -> tokio::sync::mpsc::UnboundedReceiver<String> {
    let mut stderr = BufReader::new(stderr).lines();
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let stderr_task = tokio::spawn(async move {
        while let Some(line) = stderr.next_line().await.unwrap() {
            if send.send(line).is_err() {
                break;
            }
        }
    });
    await_paused_diagnostic(&mut receive, diagnostics, "run finished").await;
    sleep(Duration::from_secs(3)).await;
    let status = child.try_wait().unwrap();
    if status.is_some() {
        timeout(STEP, stderr_task)
            .await
            .expect("bounded stderr drain after exit")
            .unwrap();
        while let Ok(line) = receive.try_recv() {
            diagnostics.push(line);
        }
        panic!(
            "worker exited during the 3-second stdout pause: {status:?}
{diagnostics:#?}"
        );
    }
    receive
}

async fn assert_complete_stdout(child: &mut Child, stdout: &mut ChildStdout) {
    use tokio::io::AsyncReadExt as _;

    let mut bytes = Vec::new();
    timeout(STEP, stdout.read_to_end(&mut bytes))
        .await
        .expect("bounded stdout drain")
        .unwrap();
    let status = timeout(STEP, child.wait())
        .await
        .expect("bounded successful exit")
        .unwrap();
    assert_eq!(status.code(), Some(0));
    let events = stream(&bytes);
    let end = terminal(&events);
    assert_eq!(end, &events.last().unwrap()["event"]);
    assert_eq!(end["ok"], true);
    assert_eq!(end["output"], "x".repeat(300_000));
}

async fn await_paused_diagnostic(
    receive: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    diagnostics: &mut Vec<String>,
    expected: &str,
) {
    timeout(STEP, async {
        while let Some(line) = receive.recv().await {
            let matched = line.contains(expected);
            diagnostics.push(line);
            if matched {
                return;
            }
        }
        panic!("worker exited without {expected:?}: {diagnostics:#?}");
    })
    .await
    .unwrap_or_else(|_| panic!("worker did not emit {expected:?}: {diagnostics:#?}"));
}

fn start_stalled_mcp_run(fixture: &Fixture, tape: &str, writer: &UnixStream) -> Child {
    use std::os::fd::OwnedFd;

    let stdout = Stdio::from(OwnedFd::from(writer.try_clone().unwrap()));
    let mut command = worker();
    isolate_git_command(command.as_std_mut(), fixture.dir.path());
    command
        .current_dir(fixture.dir.path())
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
        .args(["run", &fixture.script(), "--record", tape])
        .stdout(stdout)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

async fn assert_stalled_file_stdout_exit(signal: Signal, diagnostic: &str, code: i32) {
    let fixture = mcp_drain_fixture(None);
    let tape = fixture.file("stalled.ndjson");
    let (reader, mut writer) = UnixStream::pair().unwrap();
    let mut child = start_stalled_mcp_run(&fixture, &tape, &writer);
    let mut reader = StdBufReader::new(reader);
    let mut signal_sent = false;
    let attempt = catch_fixture_panic(async {
        let mut stderr = BufReader::new(child.stderr.take().unwrap()).lines();
        let worktree = read_worktree_before_mcp_shutdown(&mut reader);
        assert!(worktree.is_dir());
        fixture_file(&fixture.file("draining")).await;

        fill_stdout(&mut writer);
        // Five seconds for drain, two for terminal publication and three for scheduling.
        let deadline = TokioInstant::now() + Duration::from_secs(10);
        signal_child(&child, signal).unwrap();
        signal_sent = true;
        await_stalled_signal(&mut stderr, diagnostic, deadline).await;
        fs::write(fixture.file("release"), "").unwrap();

        let status = timeout_at(deadline, child.wait())
            .await
            .expect("committed signal exit hung with stdout full and open")
            .unwrap();
        assert!(
            TokioInstant::now() <= deadline,
            "committed signal exit exceeded the stalled stdout deadline"
        );
        assert_eq!(status.code(), Some(code));
        assert_fixture_peer_exited(&fixture, "mcp").await;
        worktree
    })
    .await;
    drop(reader);
    drop(writer);
    let worktree = match attempt {
        Ok(worktree) => worktree,
        Err(panic) => {
            reap_failed_mcp_run(&mut child, &fixture, signal_sent).await;
            resume_unwind(panic);
        },
    };

    assert!(
        worktree.is_dir(),
        "committed interruption retains the worktree"
    );
    let entries = lines(&tape);
    assert_eq!(marker(&entries)["stage"], "after_script");
    assert_eq!(marker(&entries)["run_started"], true);
    let offline = replay(&tape, 1).await;
    let end = assert_interrupted(&offline);
    assert_eq!(end["usage"]["total_tokens"], 7);
    assert_eq!(end["failed_nodes"], json!(["failure#1", "<interrupted>"]));
}

async fn await_stalled_signal(
    stderr: &mut Lines<BufReader<ChildStderr>>,
    diagnostic: &str,
    deadline: TokioInstant,
) {
    timeout_at(deadline, async {
        while let Some(line) = stderr.next_line().await.unwrap() {
            if line.contains(diagnostic) {
                assert!(
                    TokioInstant::now() <= deadline,
                    "first signal was acknowledged after the stalled stdout deadline"
                );
                return;
            }
        }
        panic!("worker exited without acknowledging {diagnostic}");
    })
    .await
    .expect("first signal was not acknowledged before the stalled stdout deadline");
}

fn read_worktree_before_mcp_shutdown(reader: &mut StdBufReader<UnixStream>) -> PathBuf {
    let mut worktree = None;
    let deadline = Instant::now() + STEP;
    loop {
        let line = read_stdout_frame(reader, deadline);
        let envelope: Value = serde_json::from_slice(&line).unwrap();
        assert!(
            Instant::now() < deadline,
            "bounded wait for MCP shutdown event"
        );
        let event = &envelope["event"];
        match event["type"].as_str().unwrap() {
            "worktree_created" => {
                worktree = Some(PathBuf::from(event["path"].as_str().unwrap()));
            },
            "mcp_server_shutting_down" => break,
            _ => {},
        }
    }
    worktree.expect("managed worktree created before the drain")
}

fn read_stdout_frame(reader: &mut StdBufReader<UnixStream>, deadline: Instant) -> Vec<u8> {
    use std::io::BufRead as _;

    let mut frame = Vec::new();
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .expect("bounded wait for MCP shutdown event");
        reader.get_ref().set_read_timeout(Some(remaining)).unwrap();
        let buf = reader
            .fill_buf()
            .expect("bounded wait for MCP shutdown event");
        assert!(!buf.is_empty(), "early stdout EOF");
        let newline = buf.iter().position(|&byte| byte == b'\n');
        let used = newline.map_or(buf.len(), |index| index + 1);
        frame.extend_from_slice(&buf[..used]);
        reader.consume(used);
        if newline.is_some() {
            return frame;
        }
    }
}

fn fill_stdout(writer: &mut UnixStream) {
    use std::io::Write as _;

    writer.set_nonblocking(true).unwrap();
    loop {
        match writer.write(&[b' '; 8192]) {
            Ok(bytes) => assert!(bytes > 0),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("could not fill stdout: {error}"),
        }
    }
    writer.set_nonblocking(false).unwrap();
}
