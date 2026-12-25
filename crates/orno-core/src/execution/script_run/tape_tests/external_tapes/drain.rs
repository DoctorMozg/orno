//! Drain events and controls that are already cancelled.

use super::*;
use crate::node::CallControls;

#[tokio::test]
async fn strict_replay_ignores_pre_cancelled_controls_and_preserves_recorded_drain() {
    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (handle, signal) = cancel_pair();
    handle.cancel();

    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let call =
        external_agent_call(1, PRIVATE_FIRST, 1, "check", reply_to).with_controls(CallControls {
            cancel: Some(signal),
            ..CallControls::default()
        });
    let (hash, _) = hashes_for_call(&runner, &inputs, &call);
    let recorded_lines = [
        synthetic_simple_call(
            &format!("{PRIVATE_FIRST}#1"),
            &hash,
            json!({ "resolved": { "text": "recorded-ok" } }),
            None,
            Some(vec![0, 1]),
        ),
        drain_line(2),
        json!({ "type": "interrupted", "stage": "during_script", "run_started": true }),
    ];
    let tape_path = write_json_tape(dir.path(), "pre-cancelled-replay.ndjson", &recorded_lines);
    inputs.tape.replay = Some(ReplayTape::load(&tape_path, OnMiss::Fail).unwrap());

    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(call)).unwrap();
    let outcome = tokio::time::timeout(
        SETTLE,
        runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
    )
    .await
    .expect("strict replay settles");
    drop(events);

    let reply = replies.try_recv().expect("recorded resolved reply");
    assert!(reply.ok);
    assert_eq!(reply.value, json!({ "text": "recorded-ok" }));
    assert_eq!(count_probe_drain_events(&sink), 1);
    assert!(outcome.failed_nodes.iter().any(|n| n == "<interrupted>"));
}

#[tokio::test]
async fn live_pre_dispatch_cancel_settles_cancelled_without_running_executor() {
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (runner, inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (handle, signal) = cancel_pair();
    handle.cancel();

    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let call = external_agent_call(2, PRIVATE_FIRST, 1, "never-run", reply_to).with_controls(
        CallControls {
            cancel: Some(signal),
            ..CallControls::default()
        },
    );
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(call)).unwrap();
    let reply_task = tokio::spawn(async move {
        let reply = replies.recv().await.expect("cancelled reply");
        drop(events.send(ScriptEvent::Finished(Ok(None))));
        reply
    });

    let outcome = tokio::time::timeout(
        SETTLE,
        runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
    )
    .await
    .expect("live run settles");
    let reply = reply_task.await.unwrap();

    assert!(!reply.ok);
    assert_eq!(reply.value["kind"], "cancelled");
    assert!(outcome.ok, "{outcome:?}");
    let finished = sink.snapshot().into_iter().find_map(|env| match env.event {
        Event::NodeFinished {
            node_id,
            ok,
            failure,
            ..
        } if node_id == format!("{PRIVATE_FIRST}#1") => Some((ok, failure)),
        _ => None,
    });
    assert!(matches!(
        finished,
        Some((false, Some(NodeFailure::Cancelled { .. })))
    ));
}
