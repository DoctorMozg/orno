//! Chat history passed to an agent call.

use super::*;

const HISTORY_JS: &str =
    r#"[{ role: "user", content: "earlier" }, { role: "assistant", content: "noted" }]"#;

#[tokio::test]
async fn history_from_the_script_reaches_the_agent_executor() {
    let s = script(
        &spec_json(&budget(4, 30)),
        &format!(
            "await ctx.agent.lens(\"go on\", {{ history: {HISTORY_JS} }});\n\
             await ctx.agent.lens(\"fresh\");\n\
             return 1;"
        ),
    );
    let agent = Arc::new(CapturingAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let requests = agent.requests.lock().expect("lock");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].initial_prompt, "go on");
    assert_eq!(
        json!(requests[0].history),
        json!([
            { "role": "user", "content": "earlier" },
            { "role": "assistant", "content": "noted" },
        ])
    );
    assert!(requests[1].history.is_empty(), "{:?}", requests[1].history);
}

#[tokio::test]
async fn history_text_is_redacted_before_the_agent_executor() {
    let mut spec = spec_json(&budget(1, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(
        &spec,
        r#"return (await ctx.agent.lens("go on", { history: [
            { role: "user", content: "mail a@b.com" },
            { role: "assistant", content: "ok" },
        ] })).text;"#,
    );
    let agent = Arc::new(CapturingAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let requests = agent.requests.lock().expect("lock");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        json!(requests[0].history),
        json!([
            { "role": "user", "content": "mail [REDACTED:EMAIL]" },
            { "role": "assistant", "content": "ok" },
        ])
    );
    assert!(!json!(done.events).to_string().contains("a@b.com"));
}

#[tokio::test]
async fn a_field_rule_that_breaks_history_shape_blocks_the_call() {
    let mut spec = spec_json(&budget(1, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "history-role", "pointer": "/history/0/role", "action": "redact" }
    ]);
    let s = script(
        &spec,
        &format!(
            "try {{\n\
                 await ctx.agent.lens(\"go on\", {{ history: {HISTORY_JS} }});\n\
                 return \"dispatched\";\n\
             }} catch (error) {{\n\
                 return [error.name, error.kind];\n\
             }}"
        ),
    );
    let agent = Arc::new(CapturingAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert!(
        agent.requests.lock().expect("lock").is_empty(),
        "a history with a redacted role reached the executor"
    );
}

async fn recorded_request_hash(body: &str) -> String {
    let s = script(&spec_json(&budget(1, 30)), body);
    let recording = s.dir.path().join("hash.ndjson");
    let setup = TapeSetup {
        record_to: Some(recording.clone()),
        ..TapeSetup::default()
    };
    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;
    assert!(done.outcome.ok, "{body}: {:?}", done.outcome);
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    entry["request_hash"]
        .as_str()
        .expect("request hash")
        .to_string()
}

#[tokio::test]
async fn history_is_part_of_the_request_hash() {
    let plain = recorded_request_hash("return (await ctx.agent.lens(\"go on\")).text;").await;
    let seeded = recorded_request_hash(&format!(
        "return (await ctx.agent.lens(\"go on\", {{ history: {HISTORY_JS} }})).text;"
    ))
    .await;
    let other = recorded_request_hash(&format!(
        "return (await ctx.agent.lens(\"go on\", {{ history: {} }})).text;",
        HISTORY_JS.replace("noted", "changed")
    ))
    .await;

    assert_ne!(plain, seeded, "history must change the request hash");
    assert_ne!(seeded, other, "a changed history is a different request");
}

/// Queue `payload` as the SDK bridge's only agent call; the task ends the script once
/// the call is answered and yields the reply.
fn queue_sdk_call(
    payload: Value,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
    tokio::task::JoinHandle<ExternalReply>,
) {
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel::<ExternalReply>();
    let call = HostCall::external(
        fixture_id(1),
        CallRequest {
            kind: HostKind::Agent,
            name: "lens".to_string(),
            seq: 1,
            payload,
            metadata: CallMetadata::default(),
        },
        replies,
    )
    .expect("an SDK call");
    events.send(ScriptEvent::Call(call)).expect("send call");
    let caller = tokio::spawn(async move {
        let answer = reply.recv().await.expect("the call is answered");
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("send finish");
        answer
    });
    (receiver, caller)
}

/// Send one agent call the way the SDK bridge does, skipping the prelude, and return
/// the caller's reply plus the run's events; `setup` may add a redactor or a recording.
async fn sdk_agent_call(
    s: &Script,
    agent: Arc<CapturingAgent>,
    payload: Value,
    setup: TapeSetup,
) -> (ExternalReply, Finished) {
    let setup = TapeSetup {
        agent_executor: Some(agent),
        ..setup
    };
    let (run, inputs) =
        TestRun::new(s, FakeTransport::echo(), RunnerConfig::default(), setup).await;
    let (receiver, caller) = queue_sdk_call(payload);

    let outcome = run
        .runner
        .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
        .await;
    assert!(outcome.ok, "{outcome:?}");
    let finished = run.finish(s, outcome).await;
    let reply = caller.await.expect("caller task");
    (reply, finished)
}

#[rstest::rstest]
#[case::not_an_array(json!(5), None)]
#[case::bogus_role(json!([{ "role": "user", "content": "hi" }, { "role": "bogus" }]), Some(1))]
#[case::tool_result_without_call_id(json!([{ "role": "tool_result", "content": "x" }]), Some(0))]
#[tokio::test]
async fn sdk_history_that_is_not_chat_messages_is_rejected_before_dispatch(
    #[case] history: Value,
    #[case] bad_index: Option<usize>,
) {
    let s = script(&spec_json(&budget(4, 30)), "return 1;");
    let agent = Arc::new(CapturingAgent::default());

    let (reply, _) = sdk_agent_call(
        &s,
        agent.clone(),
        json!({ "prompt": "go on", "history": history }),
        TapeSetup::default(),
    )
    .await;

    assert!(!reply.ok, "{:?}", reply.value);
    assert_eq!(reply.value["kind"], "executor_error", "{:?}", reply.value);
    let message = reply.value["message"].as_str().expect("message");
    assert!(message.contains("history"), "{message}");
    if let Some(index) = bad_index {
        let item = format!("history[{index}]");
        assert!(
            message.contains(&item),
            "the message must name {item}: {message}"
        );
    }
    assert!(
        agent.requests.lock().expect("lock").is_empty(),
        "a malformed history reached the executor"
    );
}

/// One SDK agent call under `guard`, recorded, with structured `input` when asked.
struct GuardedSdkCall {
    agent: Arc<CapturingAgent>,
    reply: ExternalReply,
    done: Finished,
    recording: String,
}

impl GuardedSdkCall {
    async fn send(guard: Option<Guard>, history: Option<Value>, structured_input: bool) -> Self {
        let mut spec = spec_json(&budget(4, 30));
        let mut setup = TapeSetup::default();
        if let Some(guard) = guard {
            guard.install(&mut spec, &mut setup);
        }
        let s = script(&spec, "return 1;");
        let path = s.dir.path().join("history.ndjson");
        setup.record_to = Some(path.clone());
        let mut payload = json!({ "prompt": "go on" });
        if let Some(history) = history {
            payload["history"] = history;
        }
        // Structured input under the email recognizer takes the field-rule admission path.
        if structured_input {
            payload["input"] = json!({ "note": "kept" });
        }
        let agent = Arc::new(CapturingAgent::default());
        let (reply, done) = sdk_agent_call(&s, agent.clone(), payload, setup).await;
        let recording = std::fs::read_to_string(&path).expect("read recording");
        Self {
            agent,
            reply,
            done,
            recording,
        }
    }

    fn assert_rejected_without_quoting(&self, message: &str, canary: &str) {
        assert!(!self.reply.ok, "{:?}", self.reply.value);
        assert_eq!(
            self.reply.value["kind"], "executor_error",
            "{:?}",
            self.reply.value
        );
        assert_eq!(
            self.reply.value["message"], message,
            "{:?}",
            self.reply.value
        );
        assert_eq!(
            dispatched(&self.agent),
            0,
            "a malformed history was dispatched"
        );
        assert!(
            self.done.events.iter().any(|envelope| {
                envelope["event"]["type"] == "node_finished"
                    && envelope["event"]["failure"]["kind"] == "executor_error"
            }),
            "{:?}",
            self.done.events
        );
        for (surface, text) in [
            ("reply", self.reply.value.to_string()),
            ("events", json!(self.done.events).to_string()),
            ("recording", self.recording.clone()),
        ] {
            assert!(
                !text.contains(canary),
                "the {surface} quotes {canary}: {text}"
            );
        }
    }
}

#[rstest::rstest]
#[case::string_item(1, |c: &str| json!([{ "role": "user", "content": "hi" }, c]))]
#[case::unknown_role(0, |c: &str| json!([{ "role": c, "content": "hi" }]))]
#[case::missing_call_id(0, |c: &str| json!([{ "role": "tool_result", "content": c }]))]
#[tokio::test]
async fn sdk_malformed_history_item_is_rejected_before_privacy_without_quoting_it(
    #[case] bad_index: usize,
    #[case] history: fn(&str) -> Value,
    #[values(None, Some(Guard::Redactor), Some(Guard::Pii))] guard: Option<Guard>,
    #[values(false, true)] structured_input: bool,
) {
    let canary = guard.map_or(ITEM_CANARY, Guard::canary);

    let call = GuardedSdkCall::send(guard, Some(history(canary)), structured_input).await;

    call.assert_rejected_without_quoting(
        &format!("`history[{bad_index}]` is not a chat message"),
        canary,
    );
}

#[rstest::rstest]
#[tokio::test]
async fn sdk_history_that_is_not_an_array_is_rejected_without_quoting_it(
    #[values(None, Some(Guard::Redactor), Some(Guard::Pii))] guard: Option<Guard>,
    #[values(false, true)] structured_input: bool,
) {
    let canary = guard.map_or(ITEM_CANARY, Guard::canary);

    let call = GuardedSdkCall::send(guard, Some(json!(canary)), structured_input).await;

    call.assert_rejected_without_quoting("`history` must be an array of chat messages", canary);
}

#[rstest::rstest]
#[case::absent(None)]
#[case::null(Some(Value::Null))]
#[tokio::test]
async fn sdk_absent_or_null_history_is_dispatched_under_any_guard(
    #[case] history: Option<Value>,
    #[values(None, Some(Guard::Redactor), Some(Guard::Pii))] guard: Option<Guard>,
) {
    let call = GuardedSdkCall::send(guard, history, false).await;

    assert!(call.reply.ok, "{:?}", call.reply.value);
    assert_eq!(dispatched(&call.agent), 1);
    assert_eq!(history_of(&call.agent, 0), json!([]));
}

// Only the JS path can send input the PII guard cannot inspect; SDK input is plain JSON.
#[tokio::test]
async fn js_malformed_history_beats_the_refusal_of_uninspectable_input() {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Pii.install(&mut spec, &mut setup);
    let s = script(
        &spec,
        &format!(
            "try {{\n\
                 await ctx.agent.lens(\"go\", {{\n\
                     input: {{ toJSON() {{ return {{ a: 1 }}; }} }},\n\
                     history: [{{ role: \"tool_result\", content: \"{EMAIL}\" }}],\n\
                 }});\n\
                 return \"dispatched\";\n\
             }} catch (error) {{\n\
                 return [error.name, error.kind, error.message];\n\
             }}"
        ),
    );
    let recording = s.dir.path().join("history.ndjson");
    setup.record_to = Some(recording.clone());
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!([
            "OrnoError",
            "executor_error",
            "`history[0]` is not a chat message"
        ]))
    );
    assert_eq!(dispatched(&agent), 0, "a malformed history was dispatched");
    assert_no_leak(&done, &recording);
}

#[rstest::rstest]
#[tokio::test]
async fn sdk_valid_history_a_field_rule_breaks_stays_privacy_blocked(
    #[values(false, true)] structured_input: bool,
) {
    let s = script(&spec_with_field_rule("/history/0/role"), "return 1;");
    let agent = Arc::new(CapturingAgent::default());
    let mut payload = json!({
        "prompt": "go on",
        "history": [{ "role": "user", "content": "earlier" }],
    });
    if structured_input {
        payload["input"] = json!({ "note": "kept" });
    }

    let (reply, _) = sdk_agent_call(&s, agent.clone(), payload, TapeSetup::default()).await;

    assert!(!reply.ok, "{:?}", reply.value);
    assert_eq!(reply.value["kind"], "privacy_blocked", "{:?}", reply.value);
    assert_eq!(
        dispatched(&agent),
        0,
        "a history with a redacted role was dispatched"
    );
}

/// Caller content in a malformed history item that no privacy rule touches.
const ITEM_CANARY: &str = "opaque-history-item";
