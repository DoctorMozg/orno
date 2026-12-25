//! Runs whose stdout breaks.

use super::*;

fn session_with_queue_cap(cap: usize) -> (Session, mpsc::Sender<anyhow::Result<Incoming>>) {
    session_with_output(SdkOut::new(io::sink(), cap).expect("start writer"))
}

#[tokio::test]
async fn idle_bridge_returns_engine_error_after_one_stdout_write_failure() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailingWriter(Arc<AtomicUsize>);

    impl Write for FailingWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes == STARTED_LINE {
                return Ok(bytes.len());
            }
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::from(io::ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let writes = Arc::new(AtomicUsize::new(0));
    let out = SdkOut::new(FailingWriter(Arc::clone(&writes)), 1024).expect("start writer");
    let (session, requests) = session_with_output(out.clone());
    let (mut script, handle) = start_bridge(session, &Arc::new(Redactor::default()));
    wait_until_read(&requests, &mut script).await;
    assert_no_event(&mut script).await;

    out.enqueue(br#"{"type":"event"}"#.to_vec());
    let result = bridge_result(script, handle).await;
    drop(requests);

    assert!(matches!(result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED));
    assert_eq!(writes.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn settling_a_terminal_request_checks_the_latch_even_without_cancelled_calls() {
    let (mut session, _requests) = session_with_queue_cap(1);
    session.out.enqueue(b"too wide".to_vec());
    assert!(session.out.is_broken());
    let (_replies, mut replies) = mpsc::unbounded_channel();

    let result = settle(
        &mut InFlight::default(),
        &mut session,
        &mut replies,
        &Redactor::default(),
    )
    .await;

    assert!(matches!(result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED));
}

#[tokio::test]
async fn a_finish_queued_after_stdout_breaks_leaves_the_runner_failed() {
    let (session, requests) = session_with_queue_cap(STARTED_LINE.len());
    let (out, run_id) = (session.out.clone(), session.run_id.clone());
    let (script, _handle) = start_bridge(session, &Arc::new(Redactor::default()));
    out.enqueue(vec![b'x'; STARTED_LINE.len()]);
    assert!(out.is_broken());
    requests
        .try_send(Ok(Incoming::Finish { output: None }))
        .expect("queue finish");

    let plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 5}});
    let inputs = ScriptRunInputs {
        run_id,
        spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape: ScriptTape::default(),
        started_at: tokio::time::Instant::now(),
    };
    let runner = ScriptRunner::new(
        Arc::new(InMemorySink::new()),
        Arc::new(NodeRegistry::new()),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    let outcome = runner.run_with(inputs, |_| Ok(script)).await;

    let expected = ScriptError::Engine(STDOUT_STOPPED.to_string()).to_string();
    assert!(!outcome.ok, "{outcome:?}");
    assert!(
        matches!(&outcome.error, Some(RunFailure::Internal { message }) if message == &expected),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn last_cancelled_reply_breaking_stdout_overrides_either_terminal_request() {
    for terminal in [
        Incoming::Finish {
            output: Some(json!({"done": true})),
        },
        Incoming::Fail {
            message: "host error".to_string(),
            error_type: String::new(),
            stack: String::new(),
        },
    ] {
        // Room for the started frame, but not for the reply.
        let (session, requests) = session_with_queue_cap(STARTED_LINE.len());
        let call = serde_json::from_value(json!({
            "type": "call", "id": 1, "kind": "agent", "name": "helper",
            "payload": {"prompt": "who is ada?"},
        }))
        .expect("agent call");
        requests.try_send(Ok(call)).expect("queue call");
        requests
            .try_send(Ok(Incoming::Cancel { id: fixture_id(1) }))
            .expect("queue cancel");
        requests
            .try_send(Ok(terminal))
            .expect("queue terminal request");

        let out = session.out.clone();
        let handler = lookup(&session.callbacks);
        let bash_env = BashEnv::default();
        let sibling = ToolInvocation::new("run_test", "sibling#1", "c1", &bash_env);
        let mut callback = handler.invoke(sibling, json!({"q": "ada"}));
        queue(&mut callback).await;
        let (mut script, handle) = start_bridge(session, &Arc::new(Redactor::default()));
        let call = next_call(&mut script).await;
        // Settlement refuses the callback, so from here only the reply can trip the latch.
        {
            let ended = std::pin::pin!(script.next());
            assert_run_ended(&beside(ended, "the bridge", callback).await);
        }
        assert_no_event(&mut script).await;
        assert!(!out.is_broken(), "stdout broke before the cancelled reply");
        call.reject(&json!({"kind": "cancelled"}));

        let result = bridge_result(script, handle).await;

        assert!(
            matches!(&result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED),
            "{result:?}"
        );
    }
}
