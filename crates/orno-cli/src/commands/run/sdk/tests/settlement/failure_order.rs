//! The order in which failed calls are published.

use super::*;

struct HoldRunnerFinish {
    sink: Arc<SdkEventSink>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    published: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl EventSink for HoldRunnerFinish {
    async fn record(&self, event: Event) {
        let held = matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "failed#1");
        if held {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.sink.record(event).await;
        if held {
            self.published.notify_one();
        }
    }
}

#[tokio::test]
async fn sdk_settlement_orders_failed_nodes_by_mixed_publication() {
    assert_mixed_publication(false).await;
}

#[tokio::test]
async fn sdk_settlement_preserves_runner_first_failure_order() {
    assert_mixed_publication(true).await;
}

async fn assert_mixed_publication(runner_first: bool) {
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let sink = Arc::new(HoldRunnerFinish {
        sink: event_sink(out.clone()),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        published: tokio::sync::Notify::new(),
    });
    let redactor = Arc::new(Redactor::default());
    let (runner, inputs) = budgeted_settlement_runner(
        sink.clone(),
        redactor.clone(),
        &json!({"max_agent_calls": 1, "timeout_secs": 10}),
        Arc::new(SettlementShellFixture),
    );
    let (events, incoming) = mpsc::unbounded_channel();
    let (first, mut retired) = mpsc::unbounded_channel();
    let (second, mut admitted) = mpsc::unbounded_channel();
    let (first_call, _) = prepare_failed_command(41, 1, first);
    let (second_call, mut in_flight) = prepare_failed_command(42, 2, second);
    events
        .send(ScriptEvent::Call(first_call))
        .expect("send first call");
    events
        .send(ScriptEvent::Call(second_call))
        .expect("send second call");

    let mut run =
        std::pin::pin!(runner.run_with(inputs, |_| { Ok(ScriptRun::external(incoming)) }));
    let first = beside(run.as_mut(), "run", retired.recv())
        .await
        .expect("first candidate");
    let second = beside(run.as_mut(), "run", admitted.recv())
        .await
        .expect("second candidate");
    drop(first);
    beside(run.as_mut(), "run", sink.entered.notified()).await;
    if runner_first {
        sink.release.notify_one();
        beside(run.as_mut(), "run", sink.published.notified()).await;
    }
    let slot = settlement_slot(&sink.sink).await;
    in_flight
        .commit_reply(slot, &redactor, second)
        .expect("admit the second command");
    wait_for_settlement_reply(&mut in_flight).await;
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish after reply");
    if !runner_first {
        sink.release.notify_one();
    }
    let outcome = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("finish run");

    assert!(outcome.ok, "{outcome:?}");
    assert_mixed_publication_frames(&drain_captured_frames(&out, &captured), runner_first);
}

fn assert_mixed_publication_frames(frames: &[Value], runner_first: bool) {
    let terminal = terminal_frames(frames);
    let terminal = terminal.as_slice();
    let ([earlier, later], reply, summary) = match terminal {
        [earlier, later, reply, summary] if runner_first => ([earlier, later], reply, summary),
        [earlier, reply, later, summary] => ([earlier, later], reply, summary),
        _ => {
            panic!("expected two node finishes, one reply and one run summary: {terminal:?}");
        },
    };
    let published: Vec<_> = [earlier, later]
        .into_iter()
        .map(|frame| {
            let node = &frame["event"]["event"];
            assert_eq!(node["type"], "node_finished");
            assert_eq!(node["failure"]["kind"], "node_payload_failure");
            node["node_id"].as_str().expect("published node id")
        })
        .collect();
    assert_eq!(
        published,
        if runner_first {
            ["failed#1", "failed#2"]
        } else {
            ["failed#2", "failed#1"]
        },
        "fixture controls the publication order"
    );
    assert_eq!(reply["type"], "reply");
    assert_eq!(reply["id"], 42);
    assert_eq!(reply["value"]["exit_code"], 3);
    let summary = &summary["event"]["event"];
    assert_eq!(summary["type"], "run_finished");
    assert_eq!(summary["ok"], true);
    assert_eq!(summary["failed_nodes"], json!(published));
}
