//! Replays of a recorded SDK run.

use super::*;

struct StaticAgentExecutor;

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for StaticAgentExecutor {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        _request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        Ok(orno_core::node::NodeResponse {
            node_id: id.into(),
            output: json!({"output": "clean answer", "finish_reason": "stop"}),
        })
    }
}

async fn run_privacy_failure_live_and_replay(
    defaults: Value,
    agent_policy: Value,
    max_output_bytes: usize,
) -> (String, String, String) {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape_path = dir.path().join("privacy-failure.ndjson");
    let spec = reply_fixture_plan(None, &defaults, &agent_policy);
    let plan_value = spec.to_plan_value().expect("plan value");
    let config = RunnerConfig {
        max_output_bytes,
        ..RunnerConfig::default()
    };
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([
        ("CANARY".to_owned(), "reply".to_owned()),
        ("ID_CANARY".to_owned(), "41".to_owned()),
    ])));
    let live_msg =
        record_privacy_failure_live(&tape_path, &spec, &plan_value, &redactor, config.clone())
            .await;
    let call_line = wait_for_tape_call_line(&tape_path);
    let tape_msg = call_line["result"]["protocol_failure"]["message"]
        .as_str()
        .expect("tape CallResult::ProtocolFailure.message")
        .to_owned();
    let replay_msg =
        replay_privacy_failure_strict(&tape_path, &spec, &plan_value, &redactor, config).await;
    (live_msg, tape_msg, replay_msg)
}

async fn record_privacy_failure_live(
    tape_path: &std::path::Path,
    spec: &PipelineSpec,
    plan_value: &Value,
    redactor: &Arc<Redactor>,
    config: RunnerConfig,
) -> String {
    let header = external_tape_header("run_priv", None, spec);
    let recorder = orno_core::execution::TapeRecorder::create_external(tape_path, header)
        .await
        .expect("create tape");
    let out = SdkOut::new(CapturedFrames::default(), 16 * 1024).expect("writer");
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(redactor)));
    sink.attach_recorder(Arc::clone(&recorder));
    let (mut session, requests) = session_with_output(out.clone());
    session.set_structured_replies(spec, config.max_output_bytes);
    let (script, bridge) = session
        .start_managed(Arc::clone(redactor), Arc::clone(&sink))
        .expect("start managed");
    requests
        .try_send(frame_from_value(json!({
            "type": "call", "id": 41, "kind": "agent", "name": "helper",
            "payload": {"prompt": "hi"}
        })))
        .expect("send call");
    let mut registry = NodeRegistry::new();
    registry.register("agent", Arc::new(StaticAgentExecutor));
    let runner = ScriptRunner::new(sink, Arc::new(registry), Arc::clone(redactor), config);
    let inputs = ScriptRunInputs {
        run_id: "run_priv".to_owned(),
        spec: Arc::new(spec.clone()),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan_value.clone(),
        tape: ScriptTape {
            recorder: Some(Arc::clone(&recorder)),
            replay: None,
        },
        started_at: tokio::time::Instant::now(),
    };
    let outcome = tokio::time::timeout(STEP_BOUND, runner.run_with(inputs, |_| Ok(script)))
        .await
        .expect("live run ends");
    bridge.drain().await;
    recorder.finish().await.expect("finish tape");
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);
    match outcome.error {
        Some(RunFailure::Internal { message }) => message,
        other => panic!("expected RunFailure::Internal, got {other:?}"),
    }
}

async fn replay_privacy_failure_strict(
    tape_path: &std::path::Path,
    spec: &PipelineSpec,
    plan_value: &Value,
    redactor: &Arc<Redactor>,
    config: RunnerConfig,
) -> String {
    let tape =
        orno_core::execution::ReplayTape::load(tape_path, orno_core::execution::OnMiss::Fail)
            .expect("load tape");
    let out = SdkOut::new(CapturedFrames::default(), 16 * 1024).expect("writer");
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(redactor)));
    let (mut session, requests) = session_with_output(out.clone());
    session.set_structured_replies(spec, config.max_output_bytes);
    let (script, bridge) = session
        .start_managed(Arc::clone(redactor), Arc::clone(&sink))
        .expect("start managed");
    requests
        .try_send(frame_from_value(json!({
            "type": "call", "id": 41, "kind": "agent", "name": "helper", "payload": {"prompt": "hi"}
        })))
        .expect("send call");
    let runner = ScriptRunner::new(
        sink,
        Arc::new(NodeRegistry::new()),
        Arc::clone(redactor),
        config,
    );
    let inputs = replay_inputs("run_priv", spec, plan_value.clone(), tape);
    let (_cancel_handle, cancel_signal) = cancel_pair();
    let (mut script, mut bridge) = (Some(script), Some(bridge));
    let hooks = orno_core::execution::ReplayHooks {
        before_run_started: || Ok(()),
        start: move |_| Ok(script.take().unwrap()),
        before_terminal: move || async move {
            if let Some(b) = bridge.take() {
                b.drain().await;
            }
        },
    };
    let (outcome, cancelled) = tokio::time::timeout(
        STEP_BOUND,
        runner.run_replay_with(inputs, &cancel_signal, hooks),
    )
    .await
    .expect("strict replay ends");
    assert!(!cancelled && out.shutdown() == sdk_out::Drain::Clean);
    match outcome.error {
        Some(RunFailure::Internal { message }) => message,
        other => panic!("expected replay RunFailure::Internal, got {other:?}"),
    }
}

#[tokio::test]
async fn sdk_event_only_privacy_failure_matches_live_tape_and_replay_across_all_pii_and_excerpt_limits()
 {
    let pii_rule = json!({"pii": {"recognizers": [
        {"id": "mask-blocked", "kind": "regex", "pattern": "blocked", "action": "redact"}
    ]}});
    let default_limit = RunnerConfig::default().max_output_bytes;

    let (live, tape, replay) =
        run_privacy_failure_live_and_replay(pii_rule.clone(), json!({}), default_limit).await;
    assert_eq!(live, tape);
    assert_eq!(tape, replay);
    assert!(!live.starts_with("JS engine error: "), "{live}");
    assert!(
        !live.contains("reply") && !live.contains("41") && !live.contains("blocked"),
        "diagnostic leaked secret or PII: {live}"
    );

    let (live, tape, replay) =
        run_privacy_failure_live_and_replay(json!({}), pii_rule, default_limit).await;
    assert_eq!(live, "script diagnostic details omitted by privacy policy");
    assert_eq!(tape, live);
    assert_eq!(replay, live);

    let (live, tape, replay) = run_privacy_failure_live_and_replay(json!({}), json!({}), 24).await;
    let expected = orno_core::events::truncate_excerpt("SDK *** blocked by privacy rules", 24);
    assert_eq!(live, expected);
    assert_eq!(tape, expected);
    assert_eq!(replay, expected);
    assert!(!live.starts_with("JS engine error: "), "{live}");
}

#[tokio::test(start_paused = true)]
async fn offline_replay_session_ignores_incoming_cancel() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (cb_call, _cb_invoke) = queued_call(&handler, &bash_env, &mut calls).await;
    let out = SdkOut::new(CapturedFrames::default(), 4096).expect("start writer");
    let (mut session, requests) = session_with_output(out.clone());
    session.callbacks = Arc::clone(&hub);
    session.callback_calls = calls;
    session.set_offline_replay();

    requests
        .try_send(frame_from_value(json!({
            "type": "call", "id": 1, "kind": "agent", "name": "helper",
            "payload": {"prompt": "hello"}
        })))
        .expect("send call");
    let (mut script, handle) = start_bridge(session, &Arc::new(Redactor::default()));
    let _call = next_call(&mut script).await;

    requests
        .try_send(Ok(Incoming::Cancel { id: fixture_id(1) }))
        .expect("send cancel");
    wait_until_read(&requests, &mut script).await;
    assert!(
        hub.is_pending(cb_call.id),
        "offline replay cancel must not cancel in-flight callbacks"
    );

    let finish_at = tokio::time::Instant::now();
    requests
        .try_send(Ok(Incoming::Finish { output: None }))
        .expect("send finish");
    let result = bridge_result(script, handle)
        .await
        .expect("bridge ends cleanly");
    assert!(result.is_none());
    assert!(
        finish_at.elapsed() < CANCEL_SETTLE_GRACE,
        "offline replay must leave in_flight.cancelled empty and skip cancel grace: {:?}",
        finish_at.elapsed()
    );
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);
}
