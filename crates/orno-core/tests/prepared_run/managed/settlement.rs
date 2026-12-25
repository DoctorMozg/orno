//! The order in which calls settle and terminal events are published.

use super::*;

#[tokio::test]
async fn prepared_run_refuses_strict_replay_before_mcp_startup() {
    use orno_core::execution::RunPreparationError;

    let dir = tempfile::tempdir().unwrap();
    let mut declaration = plan(&agent("openai", &["mcp.fixture.*"]));
    declaration["mcp_servers"] = json!({
        "fixture": {"transport":"stdio", "command":["false"], "effect":"read_only"},
    });
    let sink = Arc::new(InMemorySink::new());
    let run_id = new_run_id();
    let tape = dir.path().join("offline.ndjson");
    TapeRecorder::create(
        &tape,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "pipeline.js".into(),
                blake3: "fixture".into(),
            }),
            run_id: run_id.clone(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: None,
            refused: None,
        },
        sink.clone(),
    )
    .await
    .unwrap()
    .finish()
    .await
    .unwrap();
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let result = RunBuilder::new(spec, sink.clone(), Arc::default())
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(
            bindings(
                run_id,
                ScriptTape {
                    recorder: None,
                    replay: Some(ReplayTape::load(&tape, OnMiss::Fail).unwrap()),
                },
            ),
            pending(),
        )
        .await;
    assert!(matches!(result, Err(RunPreparationError::Setup { message })
        if message.contains("ScriptRunner::run_replay")));
    assert!(sink.snapshot().is_empty());
}

struct NoReplySink {
    events: InMemorySink,
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl EventSink for NoReplySink {
    async fn record(&self, event: Event) {
        if matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "local#1") {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.events.record(event).await;
    }
}

fn publish_terminal(candidate: orno_core::script::ExternalSettlement, sink: &InMemorySink) {
    use std::future::Future;
    use std::task::{Context, Waker};

    use orno_core::script::SettlementDisposition;

    let disposition = SettlementDisposition::Original;
    assert!(
        candidate
            .commit(|candidate| {
                let event = candidate.node_finished(disposition);
                let mut publish = std::pin::pin!(sink.record(event));
                assert!(
                    publish
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_ready()
                );
                Ok::<_, std::convert::Infallible>(disposition)
            })
            .unwrap()
    );
}

fn send_settlement_calls(
    calls: &tokio::sync::mpsc::UnboundedSender<orno_core::script::ScriptEvent>,
    publish: &tokio::sync::mpsc::UnboundedSender<orno_core::script::ExternalSettlement>,
) {
    use orno_core::events::CallMetadata;
    use orno_core::script::{CallRequest, HostCall, HostKind, ScriptEvent};

    for seq in [1, 2] {
        let request = CallRequest {
            kind: HostKind::Cmd,
            name: "local".into(),
            seq,
            payload: json!({"args": []}),
            metadata: CallMetadata::default(),
        };
        let call = HostCall::external_with_settlement(
            u64::from(seq).try_into().unwrap(),
            request,
            publish.clone(),
        )
        .unwrap();
        calls.send(ScriptEvent::Call(call)).unwrap();
    }
}

async fn prepare_settlement_run() -> (PreparedRun, Arc<NoReplySink>) {
    let mut declaration = plan(&agent("openai", &[]));
    declaration["commands"] = json!({"local": {"argv": ["false"]}});
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let sink = Arc::new(NoReplySink {
        events: InMemorySink::new(),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let run = RunBuilder::new(spec, sink.clone(), Arc::default())
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .unwrap();
    (run, sink)
}

#[tokio::test]
async fn managed_failures_follow_terminal_publication_order() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    use orno_core::script::{ScriptEvent, ScriptRun};
    use tokio::sync::mpsc::unbounded_channel;

    let (run, sink) = prepare_settlement_run().await;
    let (calls, events) = unbounded_channel();
    let (publish, mut settlements) = unbounded_channel();
    let (_, signal) = cancel_pair();
    let mut completion =
        std::pin::pin!(run.run_with(|_| Ok(ScriptRun::external(events)), &signal, || {}));
    send_settlement_calls(&calls, &publish);
    let mut candidates = Vec::new();
    while candidates.len() < 2 {
        tokio::select! {
            result = &mut completion => panic!("run ended before settlement: {result:?}"),
            candidate = timeout(STEP, settlements.recv()) => candidates.push(candidate.unwrap().unwrap()),
        }
    }
    candidates.sort_by(|a, b| a.node_id().cmp(b.node_id()));
    let admitted = candidates.pop().unwrap();
    drop(candidates);
    assert!(
        poll_fn(|cx| Poll::Ready(completion.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    publish_terminal(admitted, &sink.events);
    sink.release.notify_one();
    calls.send(ScriptEvent::Finished(Ok(None))).unwrap();
    let result = timeout(STEP, completion).await.unwrap();
    let mut published = Vec::new();
    for envelope in sink.events.snapshot() {
        match envelope.event {
            Event::NodeFinished {
                node_id, ok: false, ..
            } => published.push(node_id),
            Event::RunFinished { failed_nodes, .. } => assert_eq!(failed_nodes, published),
            _ => {},
        }
    }
    assert_eq!(published, ["local#2", "local#1"]);
    assert_eq!(result.outcome.failed_nodes, published);
}

#[tokio::test]
async fn managed_cancellation_retires_settlements_while_publication_waits() {
    use orno_core::script::ScriptRun;
    use tokio::sync::mpsc::unbounded_channel;

    let (run, sink) = prepare_settlement_run().await;
    let (calls, events) = unbounded_channel();
    let (publish, mut settlements) = unbounded_channel();
    let (cancel, signal) = cancel_pair();
    let (stop, stopped) = oneshot::channel();
    let mut completion = std::pin::pin!(run.run_with(
        |_| Ok(ScriptRun::external(events)),
        &signal,
        || stop.send(()).expect("stop receiver alive"),
    ));
    send_settlement_calls(&calls, &publish);
    let mut candidates = Vec::new();
    while candidates.len() < 2 {
        tokio::select! {
            result = &mut completion => panic!("run ended before settlement: {result:?}"),
            candidate = timeout(STEP, settlements.recv()) => candidates.push(candidate.unwrap().unwrap()),
        }
    }
    candidates.sort_by(|a, b| a.node_id().cmp(b.node_id()));
    let held = candidates.pop().unwrap();
    drop(candidates);
    tokio::select! {
        result = &mut completion => panic!("run ended before sink waited: {result:?}"),
        entered = timeout(STEP, sink.entered.notified()) => entered.unwrap(),
    }
    cancel.cancel();
    tokio::select! {
        result = &mut completion => panic!("run ended before sink released: {result:?}"),
        stopped = timeout(STEP, stopped) => stopped.unwrap().unwrap(),
    }
    assert!(
        !held
            .commit(|_| -> Result<_, std::convert::Infallible> {
                panic!("retired settlement must not publish a reply")
            })
            .unwrap()
    );
    sink.release.notify_one();
    let result = timeout(STEP, completion).await.unwrap();
    assert_eq!(result.interrupt_stage, Some(InterruptStage::DuringScript));
    assert_eq!(
        result.outcome.failed_nodes,
        ["local#1", "local#2", "<interrupted>"]
    );
}
