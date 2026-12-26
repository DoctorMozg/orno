//! Streamed text deltas.

use super::*;

#[test]
fn streamed_call_flushes_its_redacted_tail_before_the_reply() {
    use orno_core::llm::{StreamDelta, StreamObserver};

    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "KEY".into(),
        "abc".into(),
    )])));
    let call = prepare_test_agent(&out, &redactor, true);
    let deltas = call
        .agent
        .as_ref()
        .unwrap()
        .deltas
        .as_ref()
        .expect("stream observer");
    for text in ["ab", "c tail", ""] {
        deltas.on_delta(&StreamDelta::Text { text: text.into() });
    }

    let mut in_flight = InFlight::default();
    in_flight.calls.insert(fixture_id(41), call);
    in_flight
        .queue_reply(
            &out,
            &redactor,
            ExternalReply {
                id: fixture_id(41),
                ok: true,
                value: json!({"text": "*** tail"}),
            },
        )
        .expect("reply");
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);

    let bytes = captured.0.lock().unwrap();
    let frames: Vec<Value> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).expect("SDK frame"))
        .collect();
    assert_eq!(
        frames,
        [
            json!({"type": "delta", "id": 41, "node_id": "helper#1", "kind": "text", "text": "***"}),
            json!({"type": "delta", "id": 41, "node_id": "helper#1", "kind": "text", "text": " tail"}),
            json!({"type": "reply", "id": 41, "ok": true, "value": {"text": "*** tail"}}),
        ]
    );
}

#[test]
fn sdk_delta_admission_rechecks_the_node_id_after_registration() {
    use orno_core::llm::{StreamDelta, StreamObserver};

    for (late_token, wire_only) in [("helper#1", false), ("helper#1\"", true)] {
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let redactor = Arc::new(Redactor::default());
        let call = prepare_test_agent(&out, &redactor, true);
        let deltas = call
            .agent
            .as_ref()
            .unwrap()
            .deltas
            .as_ref()
            .expect("stream observer");
        deltas.on_delta(&StreamDelta::Text {
            text: "first safe chunk".into(),
        });
        redactor.register(late_token);
        deltas.on_delta(&StreamDelta::Text {
            text: "another safe chunk ".repeat(4),
        });

        let mut in_flight = InFlight::default();
        in_flight.calls.insert(fixture_id(41), call);
        in_flight
            .queue_reply(
                &out,
                &redactor,
                ExternalReply {
                    id: fixture_id(41),
                    ok: true,
                    value: json!({"text": "safe reply", "state": {}}),
                },
            )
            .expect("reply");
        let frames = drain_captured_frames(&out, &captured);
        assert_eq!(frames[0]["type"], "delta");
        assert_eq!(frames[0]["text"], "first safe chunk");
        assert_eq!(frames[0]["node_id"], "helper#1");
        let reply = frames.last().unwrap();
        assert_eq!(reply["type"], "reply");
        if wire_only {
            assert_eq!(reply["ok"], true);
            let mut joined = String::new();
            for delta in &frames[1..frames.len() - 1] {
                assert_eq!(delta["type"], "delta");
                assert_eq!(delta["node_id"], "helper#1");
                joined.push_str(delta["text"].as_str().unwrap());
            }
            assert_eq!(joined, "another safe chunk ".repeat(4));
        } else {
            assert_eq!(frames.len(), 2);
            assert_eq!(reply["ok"], false);
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert!(reply["value"].get("node_id").is_none());
        }
        let bytes = captured.0.lock().unwrap();
        let mut lines = std::str::from_utf8(&bytes).unwrap().lines();
        assert!(lines.next().unwrap().contains(late_token));
        assert!(lines.all(|line| !line.contains(late_token)));
    }
}

// Reasoning delta filtering tests begin.
/// Feeds `deltas` to a streamed agent call's SDK observer, settles it, and returns the frames.
fn sdk_frames_for(deltas: &[orno_core::llm::StreamDelta]) -> Vec<Value> {
    use orno_core::llm::StreamObserver;

    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let redactor = Arc::new(Redactor::default());
    let call = prepare_test_agent(&out, &redactor, true);
    let observer = call
        .agent
        .as_ref()
        .unwrap()
        .deltas
        .as_ref()
        .expect("stream observer");
    for delta in deltas {
        observer.on_delta(delta);
    }
    let mut in_flight = InFlight::default();
    in_flight.calls.insert(fixture_id(41), call);
    in_flight
        .queue_reply(
            &out,
            &redactor,
            ExternalReply {
                id: fixture_id(41),
                ok: true,
                value: json!({"text": "visible answer", "state": {}}),
            },
        )
        .expect("reply");
    drain_captured_frames(&out, &captured)
}

fn joined_delta_text(frames: &[Value]) -> String {
    frames
        .iter()
        .filter(|frame| frame["type"] == "delta")
        .inspect(|frame| assert_eq!(frame["kind"], "text", "{frame}"))
        .map(|frame| frame["text"].as_str().expect("delta text").to_owned())
        .collect()
}

#[test]
fn sdk_deltas_ignore_reasoning() {
    use orno_core::llm::StreamDelta;

    let frames = sdk_frames_for(&[
        StreamDelta::Reasoning {
            text: "hidden chain of thought".into(),
        },
        StreamDelta::Text {
            text: "visible ".into(),
        },
        StreamDelta::Reasoning {
            text: "more hidden thought".into(),
        },
        StreamDelta::Text {
            text: "answer".into(),
        },
    ]);

    assert_eq!(joined_delta_text(&frames), "visible answer");
    let wire = Value::Array(frames.clone()).to_string();
    assert!(!wire.contains("hidden"), "{wire}");
    assert_eq!(frames.last().unwrap()["type"], "reply");
}

#[test]
fn sdk_deltas_forward_text_only_streams_unchanged() {
    use orno_core::llm::StreamDelta;

    let frames = sdk_frames_for(&[
        StreamDelta::Text {
            text: "visible ".into(),
        },
        StreamDelta::Text {
            text: "answer".into(),
        },
    ]);

    assert_eq!(joined_delta_text(&frames), "visible answer");
    assert_eq!(frames.last().unwrap()["type"], "reply");
}
