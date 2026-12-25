//! Cancelling one call.

use super::*;

/// The cancelled call kept its own reason, closed before the run did, and the run succeeded.
fn assert_cancelled_before_a_good_finish(ended: &Ended) {
    let (at, node_finished) = ended.helper_finished();
    assert_eq!(
        node_finished["failure"],
        json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
        "{node_finished}"
    );
    assert!(at < ended.run_finished_at(), "{:?}", ended.timeline);
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_ends_a_held_agent_call_as_cancelled_and_the_run_goes_on() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());

    send(&mut held.stdin, &cancel_frame(1));
    let reply = held.next_reply();

    assert_cancelled_reply(&reply);
    let node_finished = held
        .events
        .iter()
        .find(|event| event["type"] == "node_finished" && event["node_id"] == "helper#1")
        .expect("helper#1 finished before its reply");
    assert_eq!(
        node_finished["failure"]["kind"], "cancelled",
        "{node_finished}"
    );
    let ended = held.end_with(&[finish_frame()]);
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_settles_a_queued_agent_while_the_worker_slot_is_held() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());
    send(&mut held.stdin, &queued_agent_frame(2));
    send(&mut held.stdin, &cancel_frame(2));

    let reply = held.next_reply();
    assert_eq!(reply["type"], "reply", "{reply}");
    assert_eq!(reply["id"], 2, "{reply}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "cancelled", "{reply}");
    assert_eq!(reply["value"]["node_id"], "helper#2", "{reply}");
    assert_queued_cancel_lifecycle(&held.events, "helper#2");

    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let holder_reply = held.next_reply();
    assert_eq!(holder_reply["id"], 1, "{holder_reply}");
    assert_eq!(holder_reply["ok"], true, "{holder_reply}");
    let ended = held.end_with(&[finish_frame()]);
    assert_eq!(
        ended
            .timeline
            .iter()
            .filter(|event| event["node_id"] == "helper#2")
            .count(),
        2,
        "{:?}",
        ended.timeline
    );
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_reply_survives_immediate_finish_with_a_large_queue() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    let last_id = 16_001;
    plan["budget"]["max_agent_calls"] = json!(last_id);
    let held = HeldCall::with_plan(dir.path(), &plan);
    let node_id = format!("helper#{last_id}");
    let frames: Vec<_> = (2..=last_id)
        .map(queued_agent_frame)
        .chain([cancel_frame(last_id), finish_frame()])
        .collect();

    let ended = held.end_with(&frames);

    assert!(ended.status.success(), "{:?}", ended.status);
    let final_frame = ended
        .timeline
        .last()
        .expect("the worker sent no final frame");
    assert_eq!(final_frame["type"], "finished");
    assert_eq!(final_frame["ok"], true, "{final_frame}");
    let finished_at = assert_queued_cancel_lifecycle(&ended.timeline, &node_id);
    let replies: Vec<_> = ended
        .timeline
        .iter()
        .enumerate()
        .filter(|(_, frame)| frame["type"] == "reply" && frame["id"] == last_id)
        .collect();
    let [(reply_at, reply)] = replies.as_slice() else {
        panic!(
            "{node_id} finished at frame {finished_at}; expected one reply to call {last_id}, got {} in {} frames",
            replies.len(),
            ended.timeline.len(),
        );
    };
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "cancelled", "{reply}");
    assert_eq!(reply["value"]["node_id"], node_id, "{reply}");
    assert_eq!(
        reply["value"]["reason"], "cancelled by the embedder",
        "{reply}"
    );
    let holder_at = ended
        .timeline
        .iter()
        .position(|event| event["type"] == "node_finished" && event["node_id"] == "helper#1")
        .expect("the holder did not finish");
    assert!(
        finished_at < *reply_at && *reply_at < holder_at,
        "expected {node_id} finish, reply, then holder finish; got frames {finished_at}, {reply_at}, {holder_at}"
    );
    assert!(
        ended
            .timeline
            .iter()
            .all(|event| event["type"] != "llm_request_started" || event["node_id"] != node_id),
        "{node_id} made an LLM request"
    );
}

#[test]
fn cancel_applies_the_same_privacy_rule_to_queued_and_running_calls() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    plan["agents"]["helper"]["middleware"]["pii"]["fields"] = json!([
        {"id": "private-reason", "pointer": "/reason", "action": "block"}
    ]);
    let mut held = HeldCall::with_plan(dir.path(), &plan);
    send(&mut held.stdin, &queued_agent_frame(2));
    send(&mut held.stdin, &cancel_frame(2));
    let queued_reply = held.next_reply();
    send(&mut held.stdin, &cancel_frame(1));
    let running_reply = held.next_reply();
    let ended = held.end_with(&[finish_frame()]);

    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
    for (reply, id, node_id) in [
        (running_reply, 1, "helper#1"),
        (queued_reply, 2, "helper#2"),
    ] {
        assert_eq!(reply["type"], "reply", "{reply}");
        assert_eq!(reply["id"], id, "{reply}");
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(
            reply["value"],
            json!({
                "kind": "privacy_blocked",
                "message": "agent blocked by privacy policy",
                "node_id": node_id,
            }),
        );
        let lifecycle: Vec<_> = ended
            .timeline
            .iter()
            .enumerate()
            .filter(|(_, event)| event["type"] == "node_finished" && event["node_id"] == node_id)
            .collect();
        let [(at, finished)] = lifecycle.as_slice() else {
            panic!("expected one node_finished for {node_id}: {lifecycle:?}");
        };
        assert!(*at < ended.run_finished_at(), "{:?}", ended.timeline);
        assert_eq!(finished["ok"], false, "{finished}");
        assert_eq!(finished["failure"], json!({"kind": "privacy_blocked"}));
        assert!(
            ended
                .timeline
                .iter()
                .all(|frame| frame["type"] != "reply" || frame["id"] != id),
            "worker replied again to call {id}"
        );
    }
}

/// Debug records on the worker's stderr that name SDK call `id` and say it was cancelled.
fn cancel_diagnostics(stderr: &str, id: u64) -> Vec<Value> {
    stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|record| {
            let fields = &record["fields"];
            fields["sdk.call_id"] == id
                && fields["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("cancelled"))
        })
        .collect()
}

/// A callback worker that logs at debug level, with its stderr read to the end on a thread.
fn debug_callback_worker(dir: &std::path::Path) -> (Child, std::thread::JoinHandle<String>) {
    let mut cmd = callback_command(dir);
    cmd.env("RUST_LOG", "debug").stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("launch Orno");
    let mut stderr = child.stderr.take().expect("SDK stderr");
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        stderr.read_to_string(&mut text).expect("read SDK stderr");
        text
    });
    (child, reader)
}

/// The blocked call got one `privacy_blocked` reply and finish under one refusal ID.
fn assert_one_identity_refusal(ended: &Ended, reply: &Value, id: u64) {
    assert_eq!(reply["type"], "reply", "{reply}");
    assert_eq!(reply["id"], id, "{reply}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "privacy_blocked", "{reply}");
    let refusal_id = reply["value"]["node_id"]
        .as_str()
        .expect("the blocked reply names its node");
    assert!(refusal_id.starts_with("privacy-refusal:"), "{reply}");
    let lifecycle: Vec<_> = ended
        .timeline
        .iter()
        .filter(|event| event["type"] == "node_finished" && event["node_id"] == refusal_id)
        .collect();
    let [finished] = lifecycle.as_slice() else {
        panic!(
            "expected one node_finished for {refusal_id}: {:?}",
            ended.timeline
        );
    };
    assert_eq!(finished["failure"], json!({"kind": "privacy_blocked"}));
    assert!(
        ended
            .timeline
            .iter()
            .all(|frame| frame["type"] != "reply" || frame["id"] != id),
        "worker replied again to call {id}: {:?}",
        ended.timeline
    );
}

/// Only the holder `helper#1` reached the model or the host.
fn assert_only_the_holder_left_the_worker(ended: &Ended) {
    for event in &ended.timeline {
        let llm = event["type"]
            .as_str()
            .is_some_and(|kind| kind.starts_with("llm_"));
        assert!(
            !llm || event["node_id"] == "helper#1",
            "the blocked agent reached the model: {event}"
        );
        assert!(
            event["type"] != "tool_call" || event["agent_node_id"] == "helper#1",
            "the blocked agent sent a host callback: {event}"
        );
    }
}

#[test]
fn cancel_of_an_identity_blocked_agent_keeps_its_name_out_of_diagnostics() {
    // Synthetic value: the secret doubles as the blocked agent's name.
    let secret = "orno_probe_q7Zr4kLm";
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    plan["agents"][secret] = plan["agents"]["helper"].clone();
    let (child, stderr_reader) = debug_callback_worker(dir.path());
    let mut held = HeldCall::from_worker(child, &plan, &json!({"PROBE_TOKEN": secret}));
    let held_tool_call = held.tool_call.clone();

    // Call 1 holds the only slot, so call 2 is still queued when its cancel arrives.
    let blocked_call = json!({"type": "call", "id": 2, "kind": "agent", "name": secret,
        "payload": {"prompt": "queued"}});
    let together = format!("{blocked_call}\n{}\n", cancel_frame(2));
    held.stdin
        .write_all(together.as_bytes())
        .and_then(|()| held.stdin.flush())
        .expect("send the call and its cancel in one write");
    let blocked_reply = held.next_reply();
    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let holder_reply = held.next_reply();
    let ended = held.end_with(&[finish_frame()]);
    let stderr = stderr_reader.join().expect("stderr reader thread");

    assert_eq!(holder_reply["id"], 1, "{holder_reply}");
    assert_eq!(holder_reply["ok"], true, "{holder_reply}");
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
    assert_one_identity_refusal(&ended, &blocked_reply, 2);
    assert_only_the_holder_left_the_worker(&ended);
    assert!(
        !cancel_diagnostics(&stderr, 2).is_empty(),
        "no debug record of cancelling SDK call 2 was captured"
    );
    for frame in ended
        .timeline
        .iter()
        .chain([&held_tool_call, &blocked_reply, &holder_reply])
    {
        assert!(!frame.to_string().contains(secret), "{frame}");
    }
    let leaks: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains(secret))
        .collect();
    assert!(
        leaks.is_empty(),
        "the blocked agent's name reached stderr: {leaks:#?}"
    );
}

#[test]
fn cancel_for_an_unknown_id_leaves_the_held_call_running() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());

    send(&mut held.stdin, &cancel_frame(99));
    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let reply = held.next_reply();

    assert_eq!(reply["type"], "reply", "{reply}");
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["value"]["text"], "done", "{reply}");
    let ended = held.end_with(&[finish_frame()]);
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_for_an_answered_call_changes_nothing() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());
    send(
        &mut held.stdin,
        &json!({"type": "tool_result", "id": held.tool_call["id"], "ok": true, "content": "ada"}),
    );
    let reply = held.next_reply();
    assert_eq!(reply["ok"], true, "{reply}");

    let ended = held.end_with(&[cancel_frame(1), finish_frame()]);

    assert!(
        ended
            .timeline
            .iter()
            .all(|frame| frame["type"] != "reply" && frame["type"] != "tool_call"),
        "{:?}",
        ended.timeline
    );
    assert_eq!(ended.finished()["ok"], true, "{}", ended.finished());
    assert!(ended.status.success(), "{:?}", ended.status);
}

#[test]
fn cancel_and_finish_in_one_write_still_end_the_call_as_cancelled() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let held = HeldCall::new(dir.path());

    let ended = held.end_with(&[cancel_frame(1), finish_frame()]);

    assert_cancelled_before_a_good_finish(&ended);
    let reply_at = ended.position("reply to call 1", |frame| {
        frame["type"] == "reply" && frame["id"] == 1
    });
    assert_cancelled_reply(&ended.timeline[reply_at]);
    let finished_at = ended.position("finished frame", |frame| frame["type"] == "finished");
    assert!(reply_at < finished_at, "{:?}", ended.timeline);
}

#[test]
fn finish_after_the_cancelled_reply_keeps_the_cancel_reason() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut held = HeldCall::new(dir.path());
    send(&mut held.stdin, &cancel_frame(1));
    let reply = held.next_reply();
    assert_cancelled_reply(&reply);

    let ended = held.end_with(&[finish_frame()]);

    assert_cancelled_before_a_good_finish(&ended);
}

#[test]
fn finish_with_a_held_call_never_cancelled_tears_it_down_without_the_grace_wait() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let held = HeldCall::new(dir.path());

    let ended = held.end_with(&[finish_frame()]);

    let (at, node_finished) = ended.helper_finished();
    let failure = &node_finished["failure"];
    // Closing the callback hub at finish races the runner's own teardown; either may end the call.
    let torn_down = *failure
        == json!({"kind": "cancelled", "reason": "run() returned while the call was in flight"})
        || (failure["kind"] == "executor_error"
            && failure["error"]
                .as_str()
                .is_some_and(|error| error.contains("disconnected")));
    assert!(torn_down, "{node_finished}");
    assert!(at < ended.run_finished_at(), "{:?}", ended.timeline);
    assert!(
        ended.elapsed < Duration::from_millis(1500),
        "only cancelled calls get the 2 s settle grace: {:?}",
        ended.elapsed
    );
}
