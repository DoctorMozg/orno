//! Streamed text deltas.

mod deltas;
mod redaction;

use super::*;

fn sdk_stream_call(plan: &Value, response: &Value, secrets: &Value, stream: bool) -> Vec<Value> {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = StreamWorker::start(dir.path(), plan, response, secrets, None);
    worker.call_helper(stream);
    let mut timeline = Vec::new();
    worker.read_through_reply(&mut timeline);
    worker.finish(timeline)
}

fn sdk_stream_text(timeline: &[Value]) -> (String, &str) {
    let reply_idx = timeline
        .iter()
        .position(|frame| frame["type"] == "reply")
        .unwrap();
    let reply = &timeline[reply_idx];
    assert_eq!(reply["id"], 41, "{reply}");
    assert_eq!(reply["ok"], true, "{reply}");
    let mut joined = String::new();
    for (idx, frame) in timeline
        .iter()
        .enumerate()
        .filter(|(_, frame)| frame["type"] == "delta")
    {
        assert!(idx < reply_idx, "delta came after reply: {frame}");
        assert_eq!(frame["id"], 41, "{frame}");
        assert_eq!(frame["node_id"], "helper#1", "{frame}");
        assert_eq!(frame["kind"], "text", "{frame}");
        let text = frame["text"].as_str().expect("delta text");
        assert!(!text.is_empty(), "{frame}");
        joined.push_str(text);
    }
    (joined, reply["value"]["text"].as_str().expect("reply text"))
}

fn assert_sdk_settlement(timeline: &[Value], reply_at: Option<usize>, node_ok: bool) {
    let (node_at, node) = only_sdk_frame(timeline, "node_finished", true);
    let (run_at, run) = only_sdk_frame(timeline, "run_finished", true);
    let (finished_at, finished) = only_sdk_frame(timeline, "finished", false);
    assert_eq!(node["node_id"], "helper#1", "{node}");
    assert_eq!(node["ok"], node_ok, "{node}");
    if node_ok {
        assert!(node["failure"].is_null(), "{node}");
        assert_eq!(run["failed_nodes"], json!([]), "{run}");
    } else {
        assert_eq!(
            node["failure"],
            json!({"kind": "privacy_blocked"}),
            "{node}"
        );
        assert_eq!(run["failed_nodes"], json!(["helper#1"]), "{run}");
    }
    assert_eq!(run["ok"], reply_at.is_some(), "{run}");
    assert_eq!(finished["ok"], reply_at.is_some(), "{finished}");
    assert!(node_at < run_at && run_at < finished_at, "{timeline:?}");
    if let Some(reply_at) = reply_at {
        assert!(node_at < reply_at && reply_at < run_at, "{timeline:?}");
    }
}
