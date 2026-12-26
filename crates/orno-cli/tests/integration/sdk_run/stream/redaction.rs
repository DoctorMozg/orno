//! Secrets in streamed deltas and whole replies.

use super::*;

#[test]
fn sdk_stream_command_ignores_a_same_named_agent_schema() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = stream_plan();
    plan["agents"]["helper"]["output_schema"] = json!({"type": "object"});
    plan["commands"] = json!({"helper": {"argv": ["printf", "fixturetail"]}});
    let response = json!({"content": "", "finish_reason": "stop"});
    let mut worker = StreamWorker::start(dir.path(), &plan, &response, &json!({}), None);
    send(
        &mut worker.stdin,
        &json!({"type": "call", "id": 41, "kind": "cmd", "name": "helper", "payload": {}}),
    );
    let mut timeline = Vec::new();
    worker.read_through_reply(&mut timeline);
    let timeline = worker.finish(timeline);
    let reply = timeline
        .iter()
        .find(|frame| frame["type"] == "reply")
        .unwrap();
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["stdout"], "fixturetail");
}

#[test]
fn sdk_stream_redacts_overlapping_secrets_across_frames() {
    let response = json!({"content": "before abc-XYZ-def after", "finish_reason": "stop"});
    let secrets = json!({"FIRST": "abc-XYZ", "SECOND": "XYZ-def"});
    let timeline = sdk_stream_call(&stream_plan(), &response, &secrets, true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, "before *** after");
    assert_eq!(deltas, reply);
    for frame in &timeline {
        let text = frame.to_string();
        for fragment in ["abc-", "XYZ", "-def"] {
            assert!(!text.contains(fragment), "{frame}");
        }
    }
}

#[test]
fn sdk_stream_redacts_a_secret_the_marker_would_complete() {
    let response = json!({"content": "x placeholderfake-token-suffix y", "finish_reason": "stop"});
    let secrets = json!({"FIRST": "placeholder", "SECOND": "***fake-token-suffix"});
    let timeline = sdk_stream_call(&stream_plan(), &response, &secrets, true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, reply);
    assert!(
        deltas.starts_with("x ") && deltas.ends_with(" y"),
        "{deltas:?}"
    );
    assert!(!deltas.contains("***fake-token-suffix"), "{deltas:?}");
    for frame in &timeline {
        let text = frame.to_string();
        assert!(!text.contains("placeholder"), "{frame}");
        assert!(!text.contains("***fake-token-suffix"), "{frame}");
    }
}

#[test]
fn sdk_stream_and_whole_replies_do_not_form_secrets_in_raw_json() {
    let secret = r#"***\"suffix"#;
    let content = format!("before placeholder\"suffix {}after", "safe ".repeat(20));
    let response = json!({"content": content, "finish_reason": "stop"});
    let secrets = json!({"RAW": "placeholder", "ESCAPED_EDGE": secret});
    let leaks = [false, true].map(|stream| {
        let (raw, lines) = std::sync::mpsc::channel();
        let dir = tempfile::tempdir().expect("fixture directory");
        let cmd = StreamWorker::command(dir.path(), &response, None);
        let mut worker =
            StreamWorker::spawn(cmd, &start_frame(&stream_plan(), &secrets), |stdout| {
                Frames::read_with(stdout, move |line| raw.send(line.to_owned()).unwrap())
            });
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        let (deltas, reply) = sdk_stream_text(&timeline);
        assert!(reply.starts_with("before ") && reply.ends_with("after"));
        assert_eq!(deltas, if stream { reply } else { "" });
        let lines: Vec<_> = lines.try_iter().collect();
        assert_eq!(lines.len(), timeline.len() + 2);
        lines.iter().any(|line| line.contains(secret))
    });
    assert_eq!(leaks, [false, false], "credential in SDK stdout");
}

#[test]
fn sdk_stream_and_whole_replies_repair_a_marker_at_a_json_delimiter() {
    assert_sdk_marker_delimiter_is_safe(&[], true);
}

#[test]
fn sdk_stream_withholds_a_delta_with_a_secret_in_its_decoded_type() {
    let canary = "elta";
    let response = json!({"content": "A clean reply", "finish_reason": "stop"});
    for stream in [false, true] {
        let (_dir, mut worker, raw) =
            capture_metadata_worker(&response, &json!({"CANARY": canary}));
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        assert_metadata_wire_safe(&raw, canary, timeline.len());
        assert!(timeline.iter().all(|frame| frame["type"] != "delta"));
        let (reply_at, reply) = only_sdk_frame(&timeline, "reply", false);
        if stream {
            assert_eq!(reply["id"], 41);
            assert_eq!(reply["ok"], false);
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert_eq!(reply["value"]["node_id"], "helper#1");
            assert!(reply["value"].get("text").is_none());
        } else {
            let (deltas, reply) = sdk_stream_text(&timeline);
            assert_eq!(deltas, "");
            assert_eq!(reply, response["content"]);
        }
        assert_sdk_settlement(&timeline, Some(reply_at), !stream);
    }
}

#[test]
fn sdk_stream_and_whole_replies_withhold_a_colliding_integer_id() {
    let canary = "41";
    let response = json!({"content": "A clean reply", "finish_reason": "stop"});
    for stream in [false, true] {
        let (_dir, mut worker, raw) =
            capture_metadata_worker(&response, &json!({"CANARY": canary}));
        worker.call_helper(stream);
        let deadline = Instant::now() + FRAME_WAIT;
        let mut timeline = Vec::new();
        loop {
            let frame = worker
                .frames
                .next_until(deadline)
                .unwrap_or_else(|err| stop_worker(&mut worker.child, err));
            let replied = frame["type"] == "reply";
            let finished = frame["type"] == "finished";
            timeline.push(frame);
            if replied {
                timeline = worker.finish(timeline);
                break;
            }
            if finished {
                drop(worker.stdin);
                timeline.extend(
                    worker
                        .frames
                        .rest(deadline)
                        .unwrap_or_else(|err| stop_worker(&mut worker.child, err)),
                );
                assert!(!wait_for_worker(&mut worker.child, deadline).success());
                break;
            }
        }
        assert_metadata_wire_safe(&raw, canary, timeline.len());
        assert!(
            timeline
                .iter()
                .all(|frame| !matches!(frame["type"].as_str(), Some("delta" | "reply")))
        );
        assert_eq!(timeline.last().unwrap()["ok"], false);
        assert_sdk_settlement(&timeline, None, false);
    }
}

fn capture_metadata_worker(
    response: &Value,
    secrets: &Value,
) -> (
    tempfile::TempDir,
    StreamWorker,
    std::sync::mpsc::Receiver<String>,
) {
    let (raw, lines) = std::sync::mpsc::channel();
    let dir = tempfile::tempdir().expect("fixture directory");
    let cmd = StreamWorker::command(dir.path(), response, None);
    let worker = StreamWorker::spawn(cmd, &start_frame(&stream_plan(), secrets), |stdout| {
        Frames::read_with(stdout, move |line| raw.send(line.to_owned()).unwrap())
    });
    (dir, worker, lines)
}

fn assert_metadata_wire_safe(
    raw: &std::sync::mpsc::Receiver<String>,
    canary: &str,
    timeline_len: usize,
) {
    let lines: Vec<_> = raw.try_iter().collect();
    assert_eq!(lines.len(), timeline_len + 2);
    for line in lines {
        let frame: Value = serde_json::from_str(&line).expect("raw SDK frame");
        if matches!(frame["type"].as_str(), Some("delta" | "reply")) {
            assert!(
                !line.contains(canary),
                "wire metadata canary reached stdout"
            );
        }
    }
}

#[test]
fn sdk_stream_and_whole_replies_repair_a_marker_when_the_lowercase_escape_collides() {
    assert_sdk_marker_delimiter_is_safe(&[r"\u002a"], true);
}

#[test]
fn sdk_stream_and_whole_replies_withhold_an_unsafe_marker_encoding() {
    assert_sdk_marker_delimiter_is_safe(&[r"\u002a", r"\u002A"], false);
}

fn assert_sdk_marker_delimiter_is_safe(blocked_escapes: &[&str], expect_success: bool) {
    let edge = "***\"";
    let prefix = "before ".repeat(8);
    let response = json!({"content": format!("{prefix}placeholder"), "finish_reason": "stop"});
    let mut secrets = json!({"RAW": "placeholder", "DELIMITER_EDGE": edge});
    for (index, escape) in blocked_escapes.iter().enumerate() {
        secrets[format!("BLOCKED_ESCAPE_{index}")] = json!(escape);
    }
    let mut start = start_frame(&stream_plan(), &secrets);
    // Keep the event excerpt inside the clean prefix to isolate delta and reply framing.
    start["excerpt_bytes"] = json!(16);
    for stream in [false, true] {
        let (raw, lines) = std::sync::mpsc::channel();
        let dir = tempfile::tempdir().expect("fixture directory");
        let cmd = StreamWorker::command(dir.path(), &response, None);
        let mut worker = StreamWorker::spawn(cmd, &start, |stdout| {
            Frames::read_with(stdout, move |line| raw.send(line.to_owned()).unwrap())
        });
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        let reply = timeline
            .iter()
            .find(|frame| frame["type"] == "reply")
            .unwrap();
        if expect_success {
            let (deltas, reply) = sdk_stream_text(&timeline);
            assert_eq!(reply, format!("{prefix}***"));
            assert_eq!(deltas, if stream { reply } else { "" });
        } else {
            assert_eq!(reply["ok"], false);
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert_eq!(reply["value"]["node_id"], "helper#1");
            assert!(stream || timeline.iter().all(|frame| frame["type"] != "delta"));
            let joined: String = timeline
                .iter()
                .filter(|frame| frame["type"] == "delta")
                .map(|frame| frame["text"].as_str().expect("delta text"))
                .collect();
            assert!(prefix.starts_with(&joined));
        }
        let lines: Vec<_> = lines.try_iter().collect();
        assert_eq!(lines.len(), timeline.len() + 2);
        assert!(lines.iter().all(|line| !line.contains("placeholder")));
        let matched_frames: Vec<_> = lines
            .iter()
            .filter(|line| line.contains(edge))
            .map(|line| {
                let frame: Value = serde_json::from_str(line).expect("raw SDK frame");
                (
                    frame["type"].clone(),
                    frame["event"]["event"]["type"].clone(),
                )
            })
            .collect();
        assert!(matched_frames.is_empty(), "{matched_frames:?}");
        for &escape in blocked_escapes {
            assert!(lines.iter().all(|line| !line.contains(escape)));
        }
    }
}

#[test]
fn sdk_stream_marker_is_stable_in_whole_replies_and_deltas() {
    let response = json!({"content": "before placeholder after", "finish_reason": "stop"});
    for stream in [false, true] {
        for unused in ["unused-value", "unused*value"] {
            let secrets = json!({"RAW": "placeholder", "UNUSED": unused});
            let timeline = sdk_stream_call(&stream_plan(), &response, &secrets, stream);
            let (deltas, reply) = sdk_stream_text(&timeline);
            assert_eq!(reply, "before *** after");
            assert_eq!(deltas, if stream { reply } else { "" });
        }
    }
}

#[test]
fn sdk_stream_suppresses_an_unsafe_marker_and_blocks_the_invalid_structured_reply() {
    let mut plan = stream_plan();
    plan["agents"]["helper"]["output_schema"] = json!({"type": "object",
        "properties": {"answer": {"type": "string", "minLength": 1}}, "required": ["answer"]});
    let response = json!({"content": "placeholder", "finish_reason": "tool_calls", "tool_calls": [
        {"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"answer": "placeholder"}}
    ]});
    let secrets = json!({"RAW": "placeholder", "MARKER": "***"});
    let timeline = sdk_stream_call(&plan, &response, &secrets, true);
    assert!(timeline.iter().all(|frame| frame["type"] != "delta"));
    let reply = timeline
        .iter()
        .find(|frame| frame["type"] == "reply")
        .unwrap();
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["value"]["kind"], "privacy_blocked");
    for frame in timeline {
        let wire = frame.to_string();
        assert!(!wire.contains("placeholder"));
        assert!(!wire.contains("***"));
    }
}

macro_rules! sdk_metadata_cases {
    ($($name:ident: $canary:literal),+ $(,)?) => {
        $(
            #[test]
            fn $name() {
                assert_sdk_repairs_wire_only_metadata($canary);
            }
        )+
    };
}

sdk_metadata_cases! {
    sdk_stream_repairs_delta_id: r#"41,"kind""#,
    sdk_stream_repairs_delta_kind: r#":"text","#,
    sdk_stream_repairs_delta_node_id: r#":"helper#1""#,
    sdk_stream_repairs_delta_text_key: r#","text":"#,
    sdk_stream_repairs_delta_type: r#":"delta""#,
    sdk_stream_repairs_reply_id: r#"41,"ok""#,
    sdk_stream_repairs_reply_ok: r#"true,"type""#,
    sdk_stream_repairs_reply_type: r#":"reply""#,
    sdk_stream_repairs_reply_value_key: r#","value":"#,
}

fn assert_sdk_repairs_wire_only_metadata(canary: &str) {
    let response = json!({"content": "A clean reply with enough text.", "finish_reason": "stop"});
    for stream in [false, true] {
        let (_dir, mut worker, raw) =
            capture_metadata_worker(&response, &json!({"CANARY": canary}));
        worker.call_helper(stream);
        let mut timeline = Vec::new();
        worker.read_through_reply(&mut timeline);
        let timeline = worker.finish(timeline);
        assert_metadata_wire_safe(&raw, canary, timeline.len());
        let (deltas, reply) = sdk_stream_text(&timeline);
        assert_eq!(reply, response["content"]);
        assert_eq!(deltas, if stream { reply } else { "" });
    }
}
