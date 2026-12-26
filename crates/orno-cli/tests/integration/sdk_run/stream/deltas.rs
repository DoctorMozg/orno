//! When deltas are sent, and what they carry.

use super::*;

#[test]
fn sdk_stream_plain_text_is_opt_in() {
    let response = json!({"content": "A plain reply", "finish_reason": "stop"});
    for (stream, expected) in [(true, "A plain reply"), (false, "")] {
        let timeline = sdk_stream_call(&stream_plan(), &response, &json!({}), stream);
        let (deltas, reply) = sdk_stream_text(&timeline);
        assert_eq!(deltas, expected);
        assert_eq!(reply, "A plain reply");
    }
}

#[test]
fn sdk_worker_reports_weighted_cache_hit_usage() {
    // 15k raw tokens under a 10k run budget; the 9k cache reads at a tenth of the
    // input price weigh 900, so the call spends 6.9k and is admitted.
    let mut plan = stream_plan();
    plan["budget"]["max_total_tokens"] = json!(10_000);
    plan["agents"]["helper"]["price"] = json!({
        "input_usd_per_mtok": 10.0, "output_usd_per_mtok": 20.0, "cache_read_usd_per_mtok": 1.0,
    });
    let response = json!({"content": "A cached reply", "finish_reason": "stop", "usage": {
        "input_tokens": 12_000, "output_tokens": 3_000, "total_tokens": 15_000,
        "cache_read_tokens": 9_000,
    }});

    let timeline = sdk_stream_call(&plan, &response, &json!({}), false);

    let reply = timeline
        .iter()
        .find(|frame| frame["type"] == "reply")
        .expect("the call is answered");
    assert_eq!(reply["ok"], true, "the call is admitted: {reply}");
    assert_eq!(reply["value"]["usage"]["total_tokens"], 6_900, "{reply}");
    let finished = timeline
        .iter()
        .map(|frame| &frame["event"]["event"])
        .find(|event| event["type"] == "run_finished")
        .expect("run_finished frame");
    assert_eq!(finished["ok"], true, "{finished}");
    assert_eq!(finished["usage"]["total_tokens"], 6_900, "{finished}");
}

#[test]
fn sdk_stream_does_not_open_a_gate_for_a_nonstreaming_call() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let response = json!({"content": "No stream", "finish_reason": "stop"});
    let mut worker = StreamWorker::start(
        dir.path(),
        &stream_plan(),
        &response,
        &json!({}),
        Some("invalid-test-address"),
    );
    worker.call_helper(false);
    let mut timeline = Vec::new();
    worker.read_through_reply(&mut timeline);
    let timeline = worker.finish(timeline);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert!(deltas.is_empty());
    assert_eq!(reply, "No stream");
}

#[test]
fn sdk_stream_structured_output_only_streams_the_model_text() {
    let mut plan = stream_plan();
    plan["agents"]["helper"]["output_schema"] = json!({"type": "object",
        "properties": {"answer": {"type": "string"}}, "required": ["answer"]});
    let response = json!({"content": "Here it is", "finish_reason": "tool_calls", "tool_calls": [
        {"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"answer": "done"}}
    ]});
    let timeline = sdk_stream_call(&plan, &response, &json!({}), true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, "Here it is");
    assert_eq!(reply, r#"{"answer":"done"}"#);
}

#[test]
fn sdk_stream_structured_reply_preserves_resolved_pii_policy() {
    let response = json!({"content": "Here it is", "finish_reason": "tool_calls", "tool_calls": [
        {"call_id": "respond", "fn_name": "Respond", "fn_arguments": {"answer": "fixturetail", "note": "public-note"}}
    ]});
    let answer = json!({"answer": "fixturetail", "note": "public-note"});
    let field = json!({"fields": [{"id": "mask-text", "pointer": "/text", "action": "redact"}]});
    let recognizer = json!({"recognizers": [{"id": "mask-serialized-answer", "kind": "regex",
        "pattern": r#""answer":"fixturetail""#, "action": "redact"}]});
    let answer_field = json!({"fields": [
        {"id": "mask-answer", "pointer": "/json/answer", "action": "redact"}
    ]});
    for (default, override_, pii_active, expected) in [
        (field.clone(), Some(json!(false)), false, Some(answer)),
        (
            answer_field.clone(),
            None,
            true,
            Some(json!({"answer": "[REDACTED:FIELD]", "note": "public-note"})),
        ),
        (
            field.clone(),
            Some(answer_field),
            true,
            Some(json!({"answer": "[REDACTED:FIELD]", "note": "public-note"})),
        ),
        (field, None, true, None),
        (json!(false), Some(recognizer), true, None),
    ] {
        let mut plan = stream_plan();
        plan["agents"]["helper"]["output_schema"] = json!({"type": "object",
            "properties": {"answer": {"type": "string"}, "note": {"type": "string"}},
            "required": ["answer", "note"]});
        plan["middleware"] = json!({"pii": default});
        if let Some(pii) = override_ {
            plan["agents"]["helper"]["middleware"] = json!({"pii": pii});
        }
        for stream in [false, true] {
            let timeline = sdk_stream_call(&plan, &response, &json!({}), stream);
            let (reply_at, reply) = only_sdk_frame(&timeline, "reply", false);
            assert_eq!(reply["id"], 41);
            assert_eq!(reply["ok"], expected.is_some());
            if let Some(answer) = &expected {
                assert_eq!(&reply["value"]["json"], answer);
                assert_eq!(reply["value"]["text"], answer.to_string());
            } else {
                assert_eq!(reply["value"]["kind"], "privacy_blocked");
                assert!(reply["value"].get("text").is_none());
            }
            if !stream || pii_active {
                assert!(timeline.iter().all(|frame| frame["type"] != "delta"));
            } else {
                assert_eq!(sdk_stream_text(&timeline).0, response["content"]);
            }
            assert_sdk_settlement(&timeline, Some(reply_at), expected.is_some());
        }
    }
}

#[test]
fn sdk_stream_is_disabled_under_pii_middleware() {
    let mut plan = stream_plan();
    plan["middleware"] = json!({"pii": {"recognizers": [
        {"id": "email", "kind": "email", "action": "redact"}
    ]}});
    let response = json!({"content": "A plain reply", "finish_reason": "stop"});
    let timeline = sdk_stream_call(&plan, &response, &json!({}), true);
    let (deltas, reply) = sdk_stream_text(&timeline);
    assert!(deltas.is_empty());
    assert_eq!(reply, "A plain reply");
}

#[test]
fn sdk_stream_rejects_command_calls() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut events = Vec::new();
    let mut next = || {
        frames
            .next_past_events_until(&mut events, Instant::now() + FRAME_WAIT)
            .unwrap_or_else(|err| {
                stop_worker(&mut child, format_args!("waiting for SDK frame: {err}"))
            })
    };
    assert_eq!(next()["type"], "ready");
    let mut plan = small_budget();
    plan["commands"] = json!({"measure": {"argv": ["echo"]}});
    send(&mut stdin, &start_frame(&plan, &json!({})));
    assert_eq!(next()["type"], "started");
    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "cmd", "name": "measure",
        "stream": true, "payload": {"args": []}}),
    );
    let frame = next();
    assert_eq!(frame["type"], "finished", "{frame}");
    assert_eq!(frame["ok"], false, "{frame}");
    assert!(
        frame["error"]
            .as_str()
            .is_some_and(|error| error.contains("only agent calls stream")),
        "{frame}"
    );
    drop(stdin);
    assert!(!child.wait().expect("wait for Orno").success());
}

/// The scripted model connects to the gate before its first delta and holds its
/// answer until the host writes one byte, so the host can see deltas arrive mid-answer.
#[test]
fn sdk_stream_delivers_deltas_before_the_model_finishes() {
    let content = "Streaming before the gate opens";
    let response = json!({"content": content, "finish_reason": "stop"});
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the stream gate");
    gate.set_nonblocking(true).expect("nonblocking gate");
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = StreamWorker::start(
        dir.path(),
        &stream_plan(),
        &response,
        &json!({}),
        Some(&gate.local_addr().expect("gate address").to_string()),
    );
    worker.call_helper(true);

    let mut timeline = Vec::new();
    loop {
        let frame = worker.next();
        assert_ne!(frame["type"], "reply", "replied before any delta: {frame}");
        assert_ne!(frame["type"], "finished", "{frame}");
        let is_delta = frame["type"] == "delta";
        timeline.push(frame);
        if is_delta {
            break;
        }
    }
    // The model connected before its first delta, so the connection is already queued.
    let (mut held, _) = gate
        .accept()
        .expect("the model never reached the stream gate");
    held.set_nonblocking(false).expect("blocking gate stream");
    held.write_all(b"1").expect("release the stream gate");
    worker.read_through_reply(&mut timeline);
    let timeline = worker.finish(timeline);

    let (deltas, reply) = sdk_stream_text(&timeline);
    assert_eq!(deltas, content);
    assert_eq!(reply, content);
}

/// The next frame, also appended to `timeline`.
fn record_next(
    frames: &Frames,
    child: &mut Child,
    deadline: Instant,
    timeline: &mut Vec<Value>,
) -> Value {
    let frame = frames
        .next_until(deadline)
        .unwrap_or_else(|err| stop_worker(child, format_args!("waiting for an SDK frame: {err}")));
    timeline.push(frame.clone());
    frame
}

/// The next `reply` frame, with everything up to it appended to `timeline`.
fn record_through_reply(
    frames: &Frames,
    child: &mut Child,
    deadline: Instant,
    timeline: &mut Vec<Value>,
) -> Value {
    loop {
        let frame = record_next(frames, child, deadline, timeline);
        if frame["type"] == "reply" {
            return frame;
        }
    }
}

fn record_through_held_callback(
    frames: &Frames,
    child: &mut Child,
    deadline: Instant,
    timeline: &mut Vec<Value>,
) -> String {
    let mut early = String::new();
    loop {
        let frame = record_next(frames, child, deadline, timeline);
        if frame["type"] == "reply" {
            stop_worker(child, "agent replied before the held callback");
        }
        if frame["type"] == "delta" {
            let Some(text) = frame["text"].as_str() else {
                stop_worker(child, "early delta had no text");
            };
            early.push_str(text);
        }
        if frame["type"] == "tool_call" {
            return early;
        }
    }
}

#[test]
fn sdk_stream_cancel_keeps_deltas_before_the_active_reply_and_none_for_a_queued_call() {
    let secret = "hidden-fixture";
    let prefix = "Looking up ada now. ";
    let tail = " safe cancellation tail.";
    let content = format!("{prefix}{secret}{tail}");
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut child = scripted_lookup_command(dir.path(), &content)
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut timeline = Vec::new();
    let deadline = Instant::now() + FRAME_WAIT;
    let ready = record_next(&frames, &mut child, deadline, &mut timeline);
    let mut start = start_frame(&callback_plan(None), &json!({"TEST_TOKEN": secret}));
    start["max_parallel"] = json!(1);
    send(&mut stdin, &start);
    let started = record_next(&frames, &mut child, deadline, &mut timeline);
    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "helper",
            "stream": true, "payload": {"prompt": "who is ada?"}}),
    );
    let early = record_through_held_callback(&frames, &mut child, deadline, &mut timeline);
    let after_callback = timeline.len();

    let mut queued = queued_agent_frame(2);
    queued["stream"] = json!(true);
    send(&mut stdin, &queued);
    send(&mut stdin, &cancel_frame(2));
    let queued_reply = record_through_reply(&frames, &mut child, deadline, &mut timeline);
    let after_queued = timeline.len();
    send(&mut stdin, &cancel_frame(1));
    let active_reply = record_through_reply(&frames, &mut child, deadline, &mut timeline);
    send(&mut stdin, &finish_frame());
    let deadline = Instant::now() + FRAME_WAIT;
    let rest = frames
        .rest(deadline)
        .unwrap_or_else(|err| stop_worker(&mut child, err));
    timeline.extend(rest);
    drop(stdin);
    assert!(
        wait_for_worker(&mut child, deadline).success(),
        "{timeline:?}"
    );

    assert_eq!(ready["type"], "ready");
    assert_eq!(started["type"], "started");
    assert_eq!(early, format!("{prefix}***"));
    assert_eq!(queued_reply["id"], 2, "{queued_reply}");
    assert_eq!(queued_reply["value"]["kind"], "cancelled", "{queued_reply}");
    assert_cancelled_reply(&active_reply);
    assert_no_delta_during_queued_cancellation(
        &timeline[after_callback..],
        after_queued - after_callback,
    );
    assert_cancelled_stream(&timeline, &format!("{early}{tail}"), secret);
}

fn assert_no_delta_during_queued_cancellation(timeline: &[Value], after_queued: usize) {
    assert!(
        timeline[..after_queued]
            .iter()
            .all(|frame| frame["type"] != "delta")
    );
    let after_queued = &timeline[after_queued..];
    let active_settlement = after_queued
        .iter()
        .position(|frame| {
            let event = &frame["event"]["event"];
            frame["type"] == "event"
                && event["type"] == "node_finished"
                && event["node_id"] == "helper#1"
                && event["failure"]["kind"] == "cancelled"
        })
        .expect("active cancelled settlement");
    assert!(
        after_queued[..active_settlement]
            .iter()
            .all(|frame| frame["type"] != "delta"),
        "tail left the worker before the active cancellation settled"
    );
}

fn assert_cancelled_stream(timeline: &[Value], expected: &str, secret: &str) {
    let active_reply_at = timeline
        .iter()
        .position(|frame| frame["type"] == "reply" && frame["id"] == 1)
        .expect("active reply");
    let mut joined = String::new();
    for (at, frame) in timeline.iter().enumerate() {
        if frame["type"] == "delta" {
            assert_eq!(frame["id"], 1, "only the active call streamed");
            assert!(at < active_reply_at, "delta after the active reply");
            joined.push_str(frame["text"].as_str().expect("delta text"));
        }
        assert!(!frame.to_string().contains(secret));
    }
    assert_eq!(joined, expected);
}
