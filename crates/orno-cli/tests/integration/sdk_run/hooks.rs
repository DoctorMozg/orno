//! Hooks served by the host.

use super::*;

struct HookWorker {
    sdk: StreamWorker,
    events: Vec<Value>,
}

impl HookWorker {
    fn send(&mut self, frame: &Value) {
        send(&mut self.sdk.stdin, frame);
    }

    fn send_pair(&mut self, first: &Value, second: &Value) {
        let batch = format!("{first}\n{second}\n");
        self.sdk
            .stdin
            .write_all(batch.as_bytes())
            .expect("send ordered SDK messages");
    }

    fn model_requests(&self) -> usize {
        self.events
            .iter()
            .filter(|event| event["type"] == "llm_request_started")
            .count()
    }
}

fn hook_worker(command: Command, plan: &Value, hooks: &[&str]) -> HookWorker {
    let mut start = start_frame(plan, &json!({}));
    start["hooks"] = json!(hooks);
    let mut worker = StreamWorker::spawn(command, &start, Frames::read);
    send(
        &mut worker.stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "helper",
            "payload": {"prompt": "Tell me the answer."}}),
    );
    HookWorker {
        sdk: worker,
        events: Vec::new(),
    }
}

fn next_hook_message(worker: &mut HookWorker, kind: &str) -> Value {
    let frame = worker
        .sdk
        .frames
        .next_past_events_until(&mut worker.events, Instant::now() + FRAME_WAIT)
        .unwrap_or_else(|err| {
            stop_worker(
                &mut worker.sdk.child,
                format_args!("waiting for {kind}: {err}"),
            )
        });
    if frame["type"] != kind {
        stop_worker(
            &mut worker.sdk.child,
            format_args!("expected {kind}, got {frame}"),
        );
    }
    frame
}

fn assert_hook_context(hook: &Value, kind: &str, agent: &str, depth: u32, iteration: u32) -> u64 {
    assert_eq!(hook["hook"], kind, "{hook}");
    assert_eq!(hook["node_id"], "helper#1", "{hook}");
    assert_eq!(hook["agent_name"], agent, "{hook}");
    assert_eq!(hook["depth"], depth, "{hook}");
    assert_eq!(hook["iteration"], iteration, "{hook}");
    hook["id"].as_u64().expect("hook id")
}

fn next_model_hook(worker: &mut HookWorker, agent: &str, depth: u32, iteration: u32) -> u64 {
    let hook = next_hook_message(worker, "hook");
    assert_eq!(hook["llm_call"], "turn", "{hook}");
    assert_hook_context(&hook, "before_llm_call", agent, depth, iteration)
}

fn hook_result(id: u64, abort: Option<&str>) -> Value {
    let mut result = json!({"type": "hook_result", "id": id});
    if let Some(reason) = abort {
        result["abort"] = json!(reason);
    }
    result
}

fn finish_hook_run(worker: HookWorker) -> usize {
    let requests_before_finish = worker.model_requests();
    let timeline = worker.sdk.finish(Vec::new());
    let (_, finished) = only_sdk_frame(&timeline, "finished", false);
    assert_eq!(timeline.last(), Some(finished), "{timeline:?}");
    assert_eq!(finished["ok"], true, "{finished}");
    assert!(
        timeline
            .iter()
            .all(|frame| frame["type"] == "event" || frame["type"] == "finished"),
        "unexpected message after the agent reply: {timeline:?}"
    );
    requests_before_finish
        + timeline
            .iter()
            .filter(|frame| frame["event"]["event"]["type"] == "llm_request_started")
            .count()
}

fn assert_hooked_reply(worker: &mut HookWorker, text: &str) {
    let reply = next_hook_message(worker, "reply");
    assert_eq!(reply["id"], 1, "{reply}");
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["value"]["text"], text, "{reply}");
}

fn assert_hook_abort(worker: &mut HookWorker, kind: &str, reason: &str) {
    let reply = next_hook_message(worker, "reply");
    assert_eq!(reply["id"], 1, "{reply}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["value"]["kind"], "executor_error", "{reply}");
    assert_eq!(reply["value"]["node_id"], "helper#1", "{reply}");
    let message = reply["value"]["message"].as_str().expect("abort message");
    assert!(
        message.contains(&format!("hook `{kind}` aborted the agent run: {reason}")),
        "{reply}"
    );
}

fn answer_lookup(worker: &mut HookWorker) {
    let call = next_hook_message(worker, "tool_call");
    assert_eq!(call["tool"], "lookup", "{call}");
    worker.send(
        &json!({"type": "tool_result", "id": call["id"], "ok": true, "content": "found Ada"}),
    );
}

#[test]
fn sdk_hooks_allow_each_model_turn() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = hook_worker(
        callback_command(dir.path()),
        &callback_plan(None),
        &["before_llm_call"],
    );

    let first = next_model_hook(&mut worker, "helper", 0, 0);
    assert_eq!(worker.model_requests(), 0);
    worker.send(&hook_result(first, None));
    answer_lookup(&mut worker);
    let second = next_model_hook(&mut worker, "helper", 0, 1);
    assert_eq!(worker.model_requests(), 1);
    assert_ne!(first, second);
    worker.send(&hook_result(second, None));

    assert_hooked_reply(&mut worker, "done");
    assert_eq!(finish_hook_run(worker), 2);
}

#[test]
fn sdk_hooks_carry_the_assistant_turn_and_tool_result() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut plan = callback_plan(None);
    plan["agents"]["helper"]["policy"]["max_iterations"] = json!(3);
    // A gate sees the signed provider payload even when normal output would redact it.
    let signature = "Bearer sdk-hook-signature-fixture";
    plan["agents"]["helper"]["headers"] = json!({"authorization": signature});
    let call = json!({"call_id": "c1", "fn_name": "callback_lookup", "fn_arguments": {"q": "ada"}});
    let reasoning = json!([{"type": "signature", "signature": signature}]);
    let raw =
        json!([{"provider": "openai", "model": "m", "data": {"provider_part": [7, "opaque"]}}]);
    let command = hook_command(
        dir.path(),
        &json!([
            {"content": "looking up Ada", "finish_reason": "tool_calls",
                "tool_calls": [call], "reasoning": reasoning, "raw_blocks": raw},
            {"content": "done", "finish_reason": "stop"}
        ]),
    );
    let mut worker = hook_worker(command, &plan, &["before_dispatch", "after_result"]);

    let dispatch = next_hook_message(&mut worker, "hook");
    let dispatch_id = assert_hook_context(&dispatch, "before_dispatch", "helper", 0, 0);
    assert_eq!(
        dispatch["turn"],
        json!({
            "content": "looking up Ada", "calls": [call], "reasoning": reasoning, "raw": raw
        })
    );
    worker.send(&hook_result(dispatch_id, None));
    answer_lookup(&mut worker);

    let after = next_hook_message(&mut worker, "hook");
    let after_id = assert_hook_context(&after, "after_result", "helper", 0, 0);
    assert_ne!(dispatch_id, after_id);
    assert_eq!(after["call"], call, "{after}");
    assert_eq!(
        after["result"],
        json!({"role": "tool_result", "call_id": "c1", "content": "found Ada"}),
        "{after}"
    );
    worker.send(&hook_result(after_id, None));
    assert_hooked_reply(&mut worker, "done");
    finish_hook_run(worker);
}

#[test]
fn sdk_hooks_abort_before_dispatch_keeps_the_callback_from_the_host() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = hook_worker(
        callback_command(dir.path()),
        &callback_plan(None),
        &["before_dispatch"],
    );

    let dispatch = next_hook_message(&mut worker, "hook");
    let id = assert_hook_context(&dispatch, "before_dispatch", "helper", 0, 0);
    assert_eq!(worker.model_requests(), 1);
    worker.send(&hook_result(id, Some("decline dispatch")));

    assert_hook_abort(&mut worker, "before_dispatch", "decline dispatch");
    assert_eq!(finish_hook_run(worker), 1);
}

#[test]
fn sdk_hooks_abort_after_result_keeps_the_next_turn_from_the_model() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let mut worker = hook_worker(
        callback_command(dir.path()),
        &callback_plan(None),
        &["after_result"],
    );

    answer_lookup(&mut worker);
    let after = next_hook_message(&mut worker, "hook");
    let id = assert_hook_context(&after, "after_result", "helper", 0, 0);
    assert_eq!(after["result"]["role"], "tool_result", "{after}");
    assert_eq!(worker.model_requests(), 1);
    worker.send(&hook_result(id, Some("decline next turn")));

    assert_hook_abort(&mut worker, "after_result", "decline next turn");
    assert_eq!(finish_hook_run(worker), 1);
}

fn hook_command(dir: &std::path::Path, responses: &Value) -> Command {
    require_test_transport();
    let tape = dir.join("responses.json");
    std::fs::write(&tape, responses.to_string()).expect("write scripted hook replies");
    let mut command = sdk_command();
    command
        .current_dir(dir)
        .env_remove("OPENAI_API_KEY")
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape);
    command
}

fn pending_model_hook(dir: &std::path::Path, nested: bool) -> (HookWorker, u64) {
    let mut plan = stream_plan();
    plan["budget"]["timeout_secs"] = json!(30);
    let done = json!({"content": "done", "finish_reason": "stop"});
    let responses = if nested {
        plan["agents"]["leaf"] = plan["agents"]["helper"].clone();
        let helper = &mut plan["agents"]["helper"];
        helper["allowed_tools"] = json!(["subagent.leaf"]);
        helper["policy"]["max_iterations"] = json!(3);
        helper["policy"]["max_tool_calls"] = json!(2);
        helper["policy"]["max_subagent_depth"] = json!(1);
        json!([
            {"content": "", "finish_reason": "tool_calls", "tool_calls": [
                {"call_id": "delegate", "fn_name": "subagent_leaf",
                    "fn_arguments": {"prompt": "Find Ada"}}
            ]},
            {"content": "leaf answer", "finish_reason": "stop"},
            done
        ])
    } else {
        json!([done])
    };
    let mut worker = hook_worker(hook_command(dir, &responses), &plan, &["before_llm_call"]);
    let root = next_model_hook(&mut worker, "helper", 0, 0);
    assert_eq!(worker.model_requests(), 0);
    if nested {
        worker.send(&hook_result(root, None));
        let child = next_model_hook(&mut worker, "leaf", 1, 0);
        assert_eq!(worker.model_requests(), 1);
        assert_ne!(root, child);
        (worker, child)
    } else {
        (worker, root)
    }
}

#[test]
fn sdk_hooks_carry_descendant_context_under_the_root_call() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (mut worker, child) = pending_model_hook(dir.path(), true);
    worker.send(&hook_result(child, None));
    let second_root = next_model_hook(&mut worker, "helper", 0, 1);
    assert_eq!(worker.model_requests(), 2);
    worker.send(&hook_result(second_root, None));
    assert_hooked_reply(&mut worker, "done");
    assert_eq!(finish_hook_run(worker), 3);
}

#[test]
fn sdk_hooks_abort_the_call_and_the_host_can_finish_the_run() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (mut worker, id) = pending_model_hook(dir.path(), false);
    worker.send(&hook_result(id, Some("stop here")));
    assert_hook_abort(&mut worker, "before_llm_call", "stop here");
    assert_eq!(finish_hook_run(worker), 0);
}

#[test]
fn sdk_hooks_cancel_pending_root_and_child_waiters() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().expect("fixture directory");
        let (mut worker, id) = pending_model_hook(dir.path(), nested);
        worker.send(&cancel_frame(1));
        let reply = next_hook_message(&mut worker, "reply");
        assert_cancelled_reply(&reply);
        worker.send(&hook_result(id, Some("late")));
        finish_hook_run(worker);
    }
}

#[test]
fn sdk_hooks_cancel_then_abort_in_one_write_keeps_both_depths_cancelled() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().expect("fixture directory");
        let (mut worker, id) = pending_model_hook(dir.path(), nested);
        worker.send_pair(&cancel_frame(1), &hook_result(id, Some("late")));
        let reply = next_hook_message(&mut worker, "reply");
        assert_cancelled_reply(&reply);
        finish_hook_run(worker);
    }
}

#[test]
fn sdk_hooks_root_abort_then_cancel_in_one_write_keeps_the_abort() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (mut worker, id) = pending_model_hook(dir.path(), false);
    worker.send_pair(&hook_result(id, Some("late")), &cancel_frame(1));
    assert_hook_abort(&mut worker, "before_llm_call", "late");
    assert_eq!(finish_hook_run(worker), 0);
}

#[test]
fn sdk_hooks_send_nothing_for_unregistered_kinds() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let response = json!({"content": "done", "finish_reason": "stop"});
    let mut worker = hook_worker(
        StreamWorker::command(dir.path(), &response, None),
        &stream_plan(),
        &["after_result"],
    );

    assert_hooked_reply(&mut worker, "done");
    finish_hook_run(worker);
}

#[test]
fn sdk_hooks_host_disconnect_while_a_hook_waits_ends_the_run() {
    let dir = tempfile::tempdir().expect("fixture directory");
    let (worker, _) = pending_model_hook(dir.path(), false);
    let StreamWorker {
        mut child,
        stdin,
        frames,
    } = worker.sdk;
    drop(stdin);

    let deadline = Instant::now() + FRAME_WAIT;
    let timeline = frames
        .rest(deadline)
        .unwrap_or_else(|err| stop_worker(&mut child, err));
    assert!(
        !wait_for_worker(&mut child, deadline).success(),
        "{timeline:?}"
    );
    let (_, completed) = only_sdk_frame(&timeline, "run_finished", true);
    assert_eq!(completed["ok"], false, "{completed}");
    let (_, finished) = only_sdk_frame(&timeline, "finished", false);
    assert_eq!(finished["ok"], false, "{finished}");
}

#[test]
fn sdk_hooks_refuse_an_unknown_name_before_starting_the_run() {
    let mut start = start_frame(&small_budget(), &json!({}));
    start["hooks"] = json!(["before_dinner"]);
    let refused = refused_start(&start);
    assert!(
        refused.stderr.contains("start")
            && refused.stderr.contains("hooks")
            && !refused.stderr.contains("before_dinner"),
        "{}",
        refused.stderr
    );
}
