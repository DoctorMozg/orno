//! Protocol failures in live runs, replays and resumes.

use super::*;

fn protocol_failure_call(node_id: &str, hash: &str, order: Option<Vec<u64>>) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id,
        request_hash: hash,
        result: json!({ "protocol_failure": { "message": "wire privacy blocked" } }),
        failure: Some(json!({ "kind": "privacy_blocked" })),
        usage: CallUsage {
            total_tokens: 11,
            input_tokens: 6,
            output_tokens: 5,
            ..CallUsage::default()
        },
        events: Vec::new(),
        order,
    })
}

fn sibling_unsettled_call(hash: &str, order: Vec<u64>) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id: "echo#1",
        request_hash: hash,
        result: json!("unsettled"),
        failure: Some(json!({ "kind": "cancelled", "reason": "cutoff" })),
        usage: CallUsage {
            total_tokens: 4,
            input_tokens: 2,
            output_tokens: 2,
            ..CallUsage::default()
        },
        events: Vec::new(),
        order: Some(order),
    })
}

fn node_finished_summary(sink: &InMemorySink) -> Vec<(String, bool, &'static str)> {
    sink.snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::NodeFinished {
                node_id,
                ok,
                failure,
                ..
            } => {
                let kind = match failure {
                    Some(NodeFailure::PrivacyBlocked) => "privacy_blocked",
                    Some(NodeFailure::Cancelled { .. }) => "cancelled",
                    Some(_) => "other",
                    None => "none",
                };
                Some((node_id, ok, kind))
            },
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn ordered_protocol_failure_replays_a_started_sibling_and_drain() {
    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 30),
        sink.clone(),
        Arc::new(AdmissionExecutor::default()),
        Arc::default(),
    );
    let (r_sib_tx, mut r_sib_rx) = tokio::sync::mpsc::unbounded_channel();
    let (r_help_tx, mut r_help_rx) = tokio::sync::mpsc::unbounded_channel();
    let sibling = external_cmd_call(1, 1, "wait", r_sib_tx);
    let helper = external_agent_call(2, "a", 1, "check", r_help_tx);
    let (h_sib, _) = hashes_for_call(&runner, &inputs, &sibling);
    let (h_help, _) = hashes_for_call(&runner, &inputs, &helper);
    let path = write_json_tape(
        dir.path(),
        "proto-ordered.ndjson",
        &[
            sibling_unsettled_call(&h_sib, vec![0, 3]),
            protocol_failure_call("a#1", &h_help, Some(vec![1, 2])),
            drain_line(4),
        ],
    );
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(sibling)).unwrap();
    events.send(ScriptEvent::Call(helper)).unwrap();
    let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
    drop(events);
    assert!(r_sib_rx.try_recv().is_err() && r_help_rx.try_recv().is_err());
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::Internal { ref message }) if message == "wire privacy blocked"
        ),
        "{outcome:?}"
    );
    assert_eq!(
        node_finished_summary(&sink),
        vec![
            ("a#1".to_owned(), false, "privacy_blocked"),
            ("echo#1".to_owned(), false, "cancelled"),
        ]
    );
    assert_eq!(run_finished_usage(&sink).total_tokens, 15);
    assert_eq!(count_probe_drain_events(&sink), 1);
}

#[tokio::test]
async fn unstarted_sibling_withholds_drain_on_protocol_failure() {
    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 30),
        sink.clone(),
        executor,
        Arc::default(),
    );
    let (r_sib_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (r_help_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let sibling = external_cmd_call(1, 1, "wait", r_sib_tx);
    let helper = external_agent_call(2, "a", 1, "check", r_help_tx);
    let (h_sib, _) = hashes_for_call(&runner, &inputs, &sibling);
    let (h_help, _) = hashes_for_call(&runner, &inputs, &helper);
    let path = write_json_tape(
        dir.path(),
        "proto-unstarted.ndjson",
        &[
            protocol_failure_call("a#1", &h_help, Some(vec![0, 1])),
            sibling_unsettled_call(&h_sib, vec![2, 3]),
            drain_line(4),
        ],
    );
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(helper)).unwrap();
    let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
    drop(events);
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::Internal { ref message }) if message == "wire privacy blocked"
        ),
        "{outcome:?}"
    );
    assert_eq!(count_probe_drain_events(&sink), 0);
}

struct LiveAgentExecutor(AtomicUsize);

#[async_trait::async_trait]
impl NodeExecutor for LiveAgentExecutor {
    async fn execute(
        &self,
        _: &str,
        node_id: &str,
        _: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(NodeResponse {
            node_id: node_id.to_owned(),
            output: json!({ "output": "live-ok", "finish_reason": "stop" }),
        })
    }
}

/// A tape whose only entry is `a#1` ending in a protocol failure.
fn protocol_failure_tape(dir: &Path, runner: &ScriptRunner, inputs: &ScriptRunInputs) -> PathBuf {
    let (reply_to, _) = tokio::sync::mpsc::unbounded_channel();
    let call = external_agent_call(2, "a", 1, "check", reply_to);
    let (hash, _) = hashes_for_call(runner, inputs, &call);
    write_json_tape(
        dir,
        "proto-block.ndjson",
        &[protocol_failure_call("a#1", &hash, None)],
    )
}

#[tokio::test]
async fn call_block_protocol_failure_ends_the_replay() {
    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 30),
        sink.clone(),
        executor,
        Arc::default(),
    );
    let (r_tx, mut r_rx) = tokio::sync::mpsc::unbounded_channel();
    let helper = external_agent_call(2, "a", 1, "check", r_tx);
    let path = protocol_failure_tape(dir.path(), &runner, &inputs);
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(helper)).unwrap();
    let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
    drop(events);
    assert!(r_rx.try_recv().is_err());
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::Internal { ref message }) if message == "wire privacy blocked"
        ),
        "{outcome:?}"
    );
    assert_eq!(run_finished_usage(&sink).total_tokens, 11);
}

#[tokio::test]
async fn resume_runs_a_protocol_failure_call_live() {
    let dir = tmp();
    let live_exec = Arc::new(LiveAgentExecutor(AtomicUsize::new(0)));
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 30),
        Arc::new(InMemorySink::new()),
        live_exec.clone(),
        Arc::default(),
    );
    let path = protocol_failure_tape(dir.path(), &runner, &inputs);
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::GoLive).unwrap());
    let (r_tx, mut r_rx) = tokio::sync::mpsc::unbounded_channel();
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Call(external_agent_call(
            2, "a", 1, "check", r_tx,
        )))
        .unwrap();
    let finisher = tokio::spawn(async move {
        let reply = r_rx.recv().await.expect("live reply on resume miss");
        drop(events.send(ScriptEvent::Finished(Ok(Some(reply.value.clone())))));
        reply
    });
    let resumed = runner
        .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
        .await;
    let reply = finisher.await.unwrap();
    assert!(resumed.ok, "{resumed:?}");
    assert!(reply.ok);
    assert_eq!(live_exec.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn live_protocol_failure_maps_without_engine_prefix() {
    let (runner, inputs) = two_agent_runner(
        two_agent_budget_plan(100, 30),
        Arc::new(InMemorySink::new()),
        Arc::new(AdmissionExecutor::default()),
        Arc::default(),
    );
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Finished(Err(ScriptError::ProtocolFailure {
            message: "live wire block".to_owned(),
        })))
        .unwrap();
    let live_fail = runner
        .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
        .await;
    assert!(
        matches!(
            live_fail.error,
            Some(RunFailure::Internal { ref message }) if message == "live wire block"
        ),
        "{live_fail:?}"
    );
}
