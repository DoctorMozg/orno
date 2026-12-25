//! Frames that break the protocol.

use super::*;

const U20_START_MARKERS: [&str; 2] = [
    "synthetic-start-key-placeholder",
    "synthetic-start-value-placeholder",
];
#[cfg(unix)]
const U20_CALL_MARKERS: [&str; 2] = [
    "synthetic-call-key-placeholder",
    "synthetic-call-value-placeholder",
];

#[test]
fn u20_sdk_rejects_unknown_start_fields_without_echoing_them() {
    let mut frame = start_frame(&small_budget(), &json!({}));
    frame[U20_START_MARKERS[0]] = json!(true);
    let output = u20_live_sdk_input(&frame, None, &finish_frame());
    u20_assert_bad_start(&output);
}

#[test]
fn u20_sdk_rejects_wrong_start_scalar_types_without_echoing_them() {
    let mut frame = start_frame(&small_budget(), &json!({}));
    frame["max_parallel"] = json!(U20_START_MARKERS[1]);
    let output = raw_sdk_input(&[frame, finish_frame()]);
    u20_assert_bad_start(&output);
}

fn u20_assert_bad_start(output: &std::process::Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("\"started\""), "{stdout}");
    assert_sdk_decode_refusal(output, "start", "plan", U20_START_MARKERS);
}

fn u20_live_sdk_input(start: &Value, call: Option<&Value>, finish: &Value) -> std::process::Output {
    let mut child = sdk_command()
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let stderr = StderrReader::start(&mut child);
    let raw = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = raw.clone();
    let frames = Frames::read_with(
        BufReader::new(child.stdout.take().expect("SDK stdout")),
        move |line| {
            writeln!(captured.lock().expect("SDK capture"), "{line}").expect("capture SDK frame");
        },
    );
    let deadline = Instant::now() + FRAME_WAIT;
    let ready = frames
        .next_until(deadline)
        .unwrap_or_else(|error| stop_worker(&mut child, format!("waiting for ready: {error}")));
    assert_eq!(ready["type"], "ready", "{ready}");
    send(&mut stdin, start);
    match frames.next_until(deadline) {
        Ok(frame) if frame["type"] == "refused" => {
            assert_eq!(frame["kind"], "invalid_options", "{frame}");
            frames
                .rest(deadline)
                .unwrap_or_else(|error| stop_worker(&mut child, error));
        },
        Ok(started) => {
            assert_eq!(started["type"], "started", "{started}");
            if let Some(call) = call {
                send(&mut stdin, call);
            }
            if call.is_none() || u20_call_replied(&frames, &mut child, deadline) {
                send(&mut stdin, finish);
            }
            frames
                .rest(deadline)
                .unwrap_or_else(|error| stop_worker(&mut child, error));
        },
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {},
        Err(error) => stop_worker(&mut child, format!("waiting for startup outcome: {error}")),
    }
    let status = wait_for_worker(&mut child, deadline);
    let stdout = std::mem::take(&mut *raw.lock().expect("SDK capture"));
    std::process::Output {
        status,
        stdout,
        stderr: stderr.text().into_bytes(),
    }
}

fn u20_call_replied(frames: &Frames, child: &mut Child, deadline: Instant) -> bool {
    loop {
        let frame = frames.next_until(deadline).unwrap_or_else(|error| {
            stop_worker(child, format!("waiting for call outcome: {error}"))
        });
        match frame["type"].as_str() {
            Some("reply") => return true,
            Some("finished") => return false,
            _ => {},
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn u20_sdk_rejects_unknown_post_start_fields_without_echoing_them() {
    let mut call = u20_fixture_call();
    call[U20_CALL_MARKERS[0]] = json!(true);
    u20_assert_bad_call(&call).await;
}

#[cfg(unix)]
#[tokio::test]
async fn u20_sdk_rejects_wrong_post_start_scalar_types_without_echoing_them() {
    let mut call = u20_fixture_call();
    call["stream"] = json!(U20_CALL_MARKERS[1]);
    u20_assert_bad_call(&call).await;
}

#[cfg(unix)]
fn u20_fixture_call() -> Value {
    json!({"type":"call", "id":7, "kind":"cmd", "name":"fixture", "payload":{}})
}

#[cfg(unix)]
const U20_DIAGNOSTIC_LIMIT: usize = 8 * 1024;

#[cfg(unix)]
async fn u20_read_handshake(
    stdout: &mut (impl tokio::io::AsyncBufRead + Unpin),
    captured: &mut Vec<u8>,
    expected: &str,
) -> anyhow::Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};

    let offset = captured.len();
    let available = (U20_DIAGNOSTIC_LIMIT - offset) as u64;
    stdout.take(available).read_until(b'\n', captured).await?;
    let line = &captured[offset..];
    anyhow::ensure!(line.ends_with(b"\n"), "incomplete SDK {expected} frame");
    let frame = serde_json::from_slice::<Value>(line)
        .map_err(|_| anyhow::anyhow!("malformed SDK {expected} frame"))?;
    anyhow::ensure!(frame["type"] == expected, "expected SDK {expected} frame");
    Ok(())
}

#[cfg(unix)]
struct U20Diagnostics {
    total: usize,
    captured: Vec<u8>,
}

#[cfg(unix)]
async fn u20_drain_diagnostics(
    mut reader: impl tokio::io::AsyncRead + Unpin,
    mut captured: Vec<u8>,
) -> anyhow::Result<U20Diagnostics> {
    use tokio::io::AsyncReadExt;

    let mut total = captured.len();
    let mut chunk = [0; 4096];
    loop {
        let count = reader.read(&mut chunk).await?;
        if count == 0 {
            break;
        }
        total += count;
        let remaining = U20_DIAGNOSTIC_LIMIT - captured.len();
        captured.extend_from_slice(&chunk[..count.min(remaining)]);
    }
    Ok(U20Diagnostics { total, captured })
}

#[cfg(unix)]
async fn u20_started_sdk_input(frame: &Value) -> std::process::Output {
    use tokio::io::AsyncWriteExt;

    let mut child = tokio::process::Command::from(sdk_command())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("launch Orno");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = tokio::io::BufReader::new(child.stdout.take().expect("SDK stdout"));
    let stderr = child.stderr.take().expect("SDK stderr");

    let exchange = async {
        let mut captured = Vec::new();
        u20_read_handshake(&mut stdout, &mut captured, "ready").await?;
        let start = start_frame(&small_budget(), &json!({}));
        stdin.write_all(format!("{start}\n").as_bytes()).await?;
        u20_read_handshake(&mut stdout, &mut captured, "started").await?;
        stdin
            .write_all(format!("{frame}\n{}\n", finish_frame()).as_bytes())
            .await?;
        u20_drain_diagnostics(stdout, captured).await
    };
    let result = tokio::time::timeout_at(deadline, async {
        tokio::try_join!(exchange, u20_drain_diagnostics(stderr, Vec::new()), async {
            Ok(child.wait().await?)
        })
    })
    .await;
    let (stdout, stderr, status) = match result
        .map_err(anyhow::Error::from)
        .and_then(|result| result)
    {
        Ok(output) => output,
        Err(error) => {
            drop(stdin);
            child.kill().await.expect("stop and reap the SDK worker");
            panic!("SDK worker did not exit with both streams captured: {error}");
        },
    };
    assert!(
        stdout.total < U20_DIAGNOSTIC_LIMIT,
        "oversized SDK stdout ({} bytes)",
        stdout.total
    );
    assert!(
        stderr.total < U20_DIAGNOSTIC_LIMIT,
        "oversized SDK stderr ({} bytes)",
        stderr.total
    );
    std::process::Output {
        status,
        stdout: stdout.captured,
        stderr: stderr.captured,
    }
}

#[cfg(unix)]
async fn u20_assert_bad_call(frame: &Value) {
    let output = u20_started_sdk_input(frame).await;
    assert_sdk_decode_refusal(&output, "call", "payload", U20_CALL_MARKERS);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("\"reply\""), "{stdout}");
}

#[cfg(unix)]
#[tokio::test]
async fn u20_sdk_v1_rejects_zero_and_malformed_correlation_ids() {
    let mut calls = [
        json!(0),
        json!(-1),
        json!(1.5),
        json!("7"),
        json!(null),
        serde_json::from_str("18446744073709551616").expect("parse out-of-range JSON number"),
    ]
    .map(|id| json!({"type":"call", "id":id, "kind":"cmd", "name":"fixture", "payload":{}}))
    .to_vec();
    calls.extend([
        json!({"type":"cancel", "id":0}),
        json!({"type":"tool_result", "id":0, "ok":true, "content":"fixture"}),
        json!({"type":"hook_result", "id":0}),
    ]);
    for call in calls {
        let output = u20_started_sdk_input(&call).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success(),
            "accepted {call}: {stdout}\n{stderr}"
        );
        assert!(!stdout.contains("\"type\":\"reply\""), "{stdout}");
        let refusal = format!(
            "invalid SDK run request (Data): {} frame",
            call["type"].as_str().expect("frame type")
        );
        assert!(stderr.contains(&refusal), "{call}: {stderr}");
    }
}

#[test]
fn u20_sdk_v1_finish_output_appears_only_as_a_non_null_run_finished_member() {
    let start = start_frame(&small_budget(), &json!({}));
    let object = json!({"kept":[1, false, "fixture"]});
    for (finish, expected) in [
        (json!({"type":"finish"}), None),
        (json!({"type":"finish", "output":null}), None),
        (json!({"type":"finish", "output":object}), Some(&object)),
    ] {
        let output = u20_live_sdk_input(&start, None, &finish);
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 frames");
        let timeline: Vec<Value> = stdout
            .lines()
            .map(|line| serde_json::from_str(line).expect("one SDK frame per line"))
            .collect();
        let [ready, started, run_started, run_finished, finished] = timeline.as_slice() else {
            panic!("expected exactly five frames: {timeline:?}");
        };
        assert_eq!(ready["type"], "ready");
        assert_eq!(ready["protocol"], 1);
        assert_eq!(
            ready["capabilities"],
            json!(["cancel", "deltas", "hooks", "tape"])
        );
        assert!(ready["run_id"].is_string() && ready["version"].is_string());
        assert_eq!(started["type"], "started");
        for (frame, kind) in [(run_started, "run_started"), (run_finished, "run_finished")] {
            assert_eq!(frame["type"], "event");
            let envelope = &frame["event"];
            assert_eq!(envelope["event"]["type"], kind);
            assert!(envelope["schema_version"].is_u64() && envelope["seq"].is_u64());
            OffsetDateTime::parse(envelope["timestamp"].as_str().expect("timestamp"), &Rfc3339)
                .expect("RFC3339 timestamp");
        }
        let first = run_started["event"]["seq"]
            .as_u64()
            .expect("start sequence");
        assert_eq!(run_finished["event"]["seq"], first + 1);
        assert_eq!(run_finished["event"]["event"]["ok"], true);
        assert_eq!(run_finished["event"]["event"].get("output"), expected);
        assert_eq!(*finished, json!({"type":"finished", "ok":true}));
    }
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_rejects_non_object_shell_env_before_dispatch() {
    sdk_shell_payload_case(&json!({"env": []}), 7, Err("env"));
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_rejects_non_string_shell_env_value_before_dispatch() {
    sdk_shell_payload_case(&json!({"env": {"ORNO_TEST_PAYLOAD": 5}}), 7, Err("env"));
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_shell_payload_is_validated_before_command_dispatch() {
    for (payload, option) in [
        (json!({"env": {"": "fixture"}}), "env"),
        (json!({"env": {"ORNO=FIXTURE": "fixture"}}), "env"),
        (json!({"env": {"ORNO\0FIXTURE": "fixture"}}), "env"),
        (json!({"stdin": 5}), "stdin"),
        (json!({"args": "argument"}), "args"),
        (json!({"args": ["argument", 5]}), "args"),
        (json!({"timeout_secs": 0}), "timeout_secs"),
    ] {
        sdk_shell_payload_case(&payload, 7, Err(option));
    }
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_shell_payload_preserves_defaults_and_valid_overrides() {
    let wide_id = u64::from(u32::MAX) + 1;
    for (payload, id, expected) in [
        (json!({}), 7, "configured"),
        (
            json!({"env":null, "stdin":null, "args":null}),
            7,
            "configured",
        ),
        (
            json!({"env":{"ORNO_TEST_PAYLOAD":"override"}, "timeout_secs":3}),
            7,
            "override",
        ),
        (
            json!({"env":{"ORNO_TEST_PAYLOAD":"override"}, "stdin":"input", "args":["argument"]}),
            wide_id,
            "override",
        ),
    ] {
        sdk_shell_payload_case(&payload, id, Ok(expected));
    }
}

#[cfg(unix)]
fn sdk_shell_payload_case(payload: &Value, id: u64, expected: Result<&str, &str>) {
    let dir = tempfile::tempdir().expect("fixture directory");
    let sentinel = dir.path().join("dispatched");
    let (mut worker, frames) = ReapedCommandWorker::start();
    let until = Instant::now() + FRAME_WAIT;
    assert_eq!(frames.next_until(until).expect("ready")["type"], "ready");
    worker.send(&sdk_shell_start(&sentinel));
    assert_eq!(
        frames.next_until(until).expect("started")["type"],
        "started"
    );
    worker.send(&json!({
        "type":"call", "id":id, "kind":"cmd", "name":"probe", "payload":payload,
        "phase":"validate", "label":"Shell fixture"
    }));
    let mut timeline = Vec::new();
    loop {
        let frame = frames.next_until(until).expect("shell reply");
        assert_ne!(
            frame["type"], "finished",
            "session rejected call {id}: {frame}"
        );
        let is_reply = frame["type"] == "reply";
        timeline.push(frame);
        if is_reply {
            break;
        }
    }
    let (reply_at, reply) = only_sdk_frame(&timeline, "reply", false);
    assert_eq!(reply["id"], id);
    let (node_at, node) = only_sdk_frame(&timeline, "node_finished", true);
    assert!(node_at < reply_at);
    assert_eq!(node["node_id"], "probe#1");
    let (_, started) = only_sdk_frame(&timeline, "node_started", true);
    assert_eq!(started["phase"], "validate");
    assert_eq!(started["label"], "Shell fixture");
    match expected {
        Ok(value) => {
            assert_eq!(reply["ok"], true, "{reply}");
            assert_eq!(reply["value"]["stdout"], value);
            assert!(sentinel.is_file(), "command was never dispatched");
        },
        Err(option) => {
            assert!(
                !sentinel.exists(),
                "{option} reached the command: {payload}"
            );
            assert_eq!(reply["ok"], false, "{reply}");
            assert_eq!(reply["value"]["kind"], "executor_error");
            assert_eq!(node["failure"]["kind"], "executor_error");
            assert!(reply["value"].to_string().contains(option), "{reply}");
        },
    }
    worker.send(&json!({"type":"finish"}));
    assert!(worker.wait(until).success());
}

#[cfg(unix)]
fn sdk_shell_start(sentinel: &std::path::Path) -> Value {
    let mut plan = small_budget();
    plan["commands"]["probe"] = json!({
        "argv": ["sh", "-c", "printf dispatched > \"$1\"; printf '%s' \"$ORNO_TEST_PAYLOAD\"", "fixture", sentinel],
        "env": {"ORNO_TEST_PAYLOAD":"configured"}
    });
    start_frame(&plan, &json!({}))
}

#[cfg(unix)]
#[test]
fn u20_raw_sdk_non_object_shell_payload_never_reaches_the_command() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let sentinel = dir.path().join("dispatched");
    let call = json!({"type":"call", "id":7, "kind":"cmd", "name":"probe", "payload":[]});
    let output = u20_live_sdk_input(&sdk_shell_start(&sentinel), Some(&call), &finish_frame());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"type\":\"started\""), "{stdout}");
    assert!(!sentinel.exists(), "non-object payload reached the command");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() || stdout.contains("\"ok\":false"),
        "{stdout}\n{stderr}"
    );
    let diagnostic = format!("{stdout}\n{stderr}");
    assert!(
        diagnostic.contains("payload") && diagnostic.contains("object"),
        "{diagnostic}"
    );
}
