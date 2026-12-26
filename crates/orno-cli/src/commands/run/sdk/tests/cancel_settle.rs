//! Replies and callbacks while cancelled calls settle.

use super::*;

async fn write_callback(out: &SdkOut, hub: &Arc<CallbackHub>, call: CallbackCall) {
    let mut in_flight = InFlight::default();
    in_flight
        .queue_callback(out, hub, call)
        .expect("queue callback");
    assert!(in_flight.wait_written().await.expect("write callback"));
}

#[tokio::test]
async fn failed_reply_drain_waits_only_for_accepted_publication() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (sent, waiting) = queued_call(&handler, &bash_env, &mut calls).await;
    hub.mark_sent(sent.id);
    let (mut session, _frames) = session(&hub, calls);
    let (_replies, mut replies) = mpsc::unbounded_channel();
    let (flush, flushed) = oneshot::channel();
    let mut in_flight = InFlight::default();
    drop(in_flight.writing.replace(BridgeWrite {
        reply_id: None,
        flushed,
    }));
    let redactor = Redactor::default();
    let mut settle = std::pin::pin!(settle(
        &mut in_flight,
        &mut session,
        &mut replies,
        &redactor
    ));
    assert!(
        settle
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );

    let accepted = handler
        .invoke(invocation(&bash_env), json!({"q": "accepted"}))
        .await;
    assert_run_ended(&accepted);
    flush
        .send(Err(io::Error::other("stdout failed")))
        .expect("reply flush waiter");
    assert!(
        settle
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );

    let sent = tokio::time::timeout(STEP_BOUND, waiting)
        .await
        .expect("sent callback is refused during settlement");
    let late = handler
        .invoke(invocation(&bash_env), json!({"q": "late"}))
        .await;
    assert_run_ended(&sent);
    assert_run_ended(&late);
    drop(accepted);
    let result = settle
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(
        matches!(&result, Poll::Ready(Err(ScriptError::Engine(message)))
            if message == "writing an SDK run response"),
        "{result:?}"
    );
}

/// Ends the bridge with `terminal` while call 1 is cancelled and its reply is held, and
/// checks sibling callbacks are refused before that reply ends settlement.
async fn end_with_a_held_cancelled_reply(terminal: Value) -> Result<Option<Value>, ScriptError> {
    let (hub, calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (session, frames) = session(&hub, calls);
    let (mut script, handle) = start_bridge(session, &Arc::new(Redactor::default()));
    frames
        .send(frame(json!({"type": "call", "id": 1, "kind": "agent",
            "name": "drafter", "payload": {"prompt": "draft"}})))
        .await
        .expect("the bridge reads frames");
    let cancelled = next_call(&mut script).await;
    frames
        .send(frame(json!({"type": "cancel", "id": 1})))
        .await
        .expect("the bridge reads frames");
    let mut sibling = handler.invoke(invocation(&bash_env), json!({"q": "ada"}));
    queue(&mut sibling).await;

    frames
        .send(frame(terminal))
        .await
        .expect("the bridge reads frames");
    let terminal_sent = Instant::now();

    {
        let mut ended = std::pin::pin!(script.next());
        assert_run_ended(&beside(ended.as_mut(), "the bridge", &mut sibling).await);
        let late = handler.invoke(invocation(&bash_env), json!({"q": "grace"}));
        assert_run_ended(&beside(ended.as_mut(), "the bridge", late).await);
    }
    assert_no_event(&mut script).await;
    cancelled.reject(&json!({"kind": "cancelled", "reason": "cancelled by the embedder"}));
    let ended = bridge_result(script, handle).await;
    assert!(
        terminal_sent.elapsed() < CANCEL_SETTLE_GRACE,
        "the {CANCEL_SETTLE_GRACE:?} grace, not the cancelled reply, ended settlement"
    );
    ended
}

#[tokio::test]
async fn finish_refuses_sibling_callbacks_while_a_cancelled_call_settles() {
    let ended = end_with_a_held_cancelled_reply(json!({"type": "finish", "output": "done"})).await;

    assert_eq!(ended.expect("finish ends the run"), Some(json!("done")));
}

#[tokio::test]
async fn fail_refuses_sibling_callbacks_while_a_cancelled_call_settles() {
    let ended = end_with_a_held_cancelled_reply(
        json!({"type": "fail", "message": "boom", "error_type": "RuntimeError"}),
    )
    .await;

    let Err(ScriptError::Exception { message, .. }) = ended else {
        panic!("fail ends the run with the script's exception, got {ended:?}");
    };
    assert_eq!(message, "RuntimeError: boom");
}

const CANCEL_PROGRESS_CHILD: &str = "ORNO_TEST_SDK_CANCEL_PROGRESS_CHILD";
const CANCEL_PROGRESS_MARKER: &str = "pending callback retired";

#[derive(Default)]
struct MarkRetirement(tokio::sync::Notify);

impl Wake for MarkRetirement {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        writeln!(io::stdout().lock(), "{CANCEL_PROGRESS_MARKER}")
            .expect("mark cancellation amid the wire replies");
        self.0.notify_one();
    }
}

#[tokio::test]
async fn inbound_cancel_progresses_during_repeated_reply_bursts() {
    if std::env::var_os(CANCEL_PROGRESS_CHILD).is_some() {
        // Libtest leaves its serial progress prefix on the current stdout line.
        writeln!(io::stdout().lock()).expect("separate the test harness from SDK replies");
        cancel_with_a_reply_backlog().await;
        return;
    }

    let (_, test_module) = module_path!().split_once("::").expect("test module name");
    let output = capture_cancel_progress(
        Command::new(std::env::current_exe().expect("current test binary"))
            .args([
                "--exact",
                &format!("{test_module}::inbound_cancel_progresses_during_repeated_reply_bursts"),
                "--nocapture",
            ])
            .env(CANCEL_PROGRESS_CHILD, "1"),
    );
    let stdout = String::from_utf8(output.stdout).expect("UTF-8 bridge output");
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (before, after) = stdout
        .split_once(CANCEL_PROGRESS_MARKER)
        .expect("cancellation retired the pending callback");
    assert!(!after.contains(CANCEL_PROGRESS_MARKER));
    let command_replies = |part: &str| {
        part.lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter_map(|frame| {
                (frame["type"] == "reply")
                    .then(|| frame["id"].as_u64())
                    .flatten()
            })
            .filter(|&id| id != 1)
            .collect::<Vec<_>>()
    };
    let before_replies = command_replies(before);
    let after_replies = command_replies(after);
    let (before_count, after_count) = (before_replies.len(), after_replies.len());
    let mut reply_ids: Vec<_> = before_replies.into_iter().chain(after_replies).collect();
    reply_ids.sort_unstable();
    assert_eq!(reply_ids, (10..74).collect::<Vec<_>>(), "{stdout}");
    assert!(
        before_count > 0 && after_count > 0,
        "a ready backlog of 64 command replies should straddle the cancellation, got {before_count} before and {after_count} after"
    );
}

fn capture_cancel_progress(command: &mut Command) -> std::process::Output {
    use std::io::Read;

    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start bridge subprocess");
    let mut stdout = child.stdout.take().expect("subprocess stdout");
    let mut stderr = child.stderr.take().expect("subprocess stderr");
    std::thread::scope(|scope| {
        let replies = scope.spawn(|| {
            let mut bytes = Vec::new();
            stdout.read_to_end(&mut bytes).expect("read bridge replies");
            bytes
        });
        let diagnostics = scope.spawn(|| {
            let mut bytes = Vec::new();
            stderr
                .read_to_end(&mut bytes)
                .expect("read bridge diagnostics");
            bytes
        });
        let deadline = Instant::now() + STEP_BOUND;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                },
                result => {
                    drop(child.kill());
                    child.wait().expect("reap bridge subprocess");
                    panic!("bridge subprocess did not finish within {STEP_BOUND:?}: {result:?}");
                },
            }
        };
        std::process::Output {
            status,
            stdout: replies.join().expect("reply reader"),
            stderr: diagnostics.join().expect("diagnostics reader"),
        }
    })
}

/// The process stdout, reporting the reply frames it has accepted.
struct ObservedStdout<W> {
    stdout: W,
    frames: NotifyingFrames,
}

impl<W: Write> Write for ObservedStdout<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.stdout.write(bytes)?;
        self.frames.write_all(&bytes[..written])?;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stdout.flush()
    }
}

async fn cancel_with_a_reply_backlog() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (pending, mut invocation) = queued_call(&handler, &bash_env, &mut calls).await;
    let (mut session, frames) = session(&hub, calls);
    let written = NotifyingFrames::default();
    let stdout = ObservedStdout {
        stdout: open_stdout().expect("SDK stdout"),
        frames: written.clone(),
    };
    session.out = SdkOut::new(stdout, sdk_out::SDK_OUT_MAX_QUEUED_BYTES).expect("start writer");
    let (mut script, handle) = start_bridge(session, &Arc::new(Redactor::default()));
    frames
        .try_send(frame(json!({"type": "call", "id": 1, "kind": "agent",
            "name": "helper", "payload": {"prompt": "draft"}})))
        .expect("submit the cancellable agent");
    let agent = next_call(&mut script).await;

    enqueue_reply_backlog(&frames, &mut script, &written).await;
    frames
        .try_send(frame(json!({"type": "cancel", "id": 1})))
        .expect("submit the cancel during reply traffic");
    // Record the hub wake inside the bridge poll, before polling the waiter again.
    let retired = Arc::new(MarkRetirement::default());
    let waker = Waker::from(Arc::clone(&retired));
    assert!(
        invocation
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    {
        let ended = std::pin::pin!(script.next());
        beside(ended, "the bridge", retired.0.notified()).await;
    }
    let result = tokio::time::timeout(STEP_BOUND, invocation)
        .await
        .expect("retirement wakes the callback waiter");
    let Err(ToolError::Invocation { source, .. }) = result else {
        panic!("expected retirement for the pending callback, got {result:?}");
    };
    assert_eq!(
        source.to_string(),
        "callback retired because its agent call was cancelled"
    );
    assert!(!hub.is_pending(pending.id));
    agent.reject(&json!({"kind": "cancelled", "reason": "cancelled by the embedder"}));
    frames
        .try_send(frame(json!({"type": "finish", "output": "done"})))
        .expect("submit finish");
    let result = bridge_result(script, handle)
        .await
        .expect("successful finish");
    assert_eq!(result, Some(json!("done")));
}

async fn enqueue_reply_backlog(
    frames: &mpsc::Sender<anyhow::Result<Incoming>>,
    script: &mut ScriptRun,
    written: &NotifyingFrames,
) {
    let mut commands = Vec::new();
    for burst in 0..8 {
        for index in 0..8 {
            let id = 10 + burst * 8 + index;
            frames
                .try_send(frame(json!({"type": "call", "id": id, "kind": "cmd",
                    "name": "command", "payload": {}})))
                .expect("fill the inbound queue");
        }
        for _ in 0..8 {
            commands.push(next_call(script).await);
        }
    }
    // Establish reply traffic before racing the remaining backlog with the inbound cancel.
    let mut commands = commands.into_iter();
    commands
        .next()
        .expect("first command")
        .resolve(&json!({"ok":true,"stdout":"done","stderr":""}));
    tokio::time::timeout(STEP_BOUND, written.wait_for_reply_ids(&[10]))
        .await
        .expect("the first reply reaches stdout before the cancel");
    for command in commands {
        command.resolve(&json!({"ok":true,"stdout":"done","stderr":""}));
    }
}

#[tokio::test]
async fn settle_drains_replies_only_and_leaves_queued_callbacks_unsent() {
    let (hub, calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (mut session, _frames) = session(&hub, calls);
    let mut in_flight = InFlight::default();
    register_agent(&mut in_flight, "drafter#1");
    in_flight.cancel(fixture_id(1), &hub, None);
    let mut sibling = handler.invoke(invocation(&bash_env), json!({"q": "ada"}));
    queue(&mut sibling).await;
    let (reply_tx, mut replies) = mpsc::unbounded_channel();

    {
        let redactor = Redactor::default();
        let settle = settle(&mut in_flight, &mut session, &mut replies, &redactor);
        tokio::pin!(settle);
        assert_run_ended(&beside(settle.as_mut(), "settlement", &mut sibling).await);
        let late = handler.invoke(invocation(&bash_env), json!({"q": "grace"}));
        assert_run_ended(&beside(settle.as_mut(), "settlement", late).await);
        reply_tx
            .send(ExternalReply {
                id: fixture_id(1),
                ok: false,
                value: json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
            })
            .expect("settlement reads replies");
        tokio::time::timeout(STEP_BOUND, settle)
            .await
            .expect("settlement ends once the cancelled call replied")
            .expect("the cancelled reply is written");
    }

    assert!(
        in_flight.cancelled.is_empty(),
        "the cancelled reply was written"
    );
    let queued = session
        .callback_calls
        .try_recv()
        .expect("settlement took the queued sibling callback for dispatch");
    assert_eq!(queued.agent_node_id, "helper#1");
    assert!(!hub.is_pending(queued.id));
    assert!(
        session.callback_calls.try_recv().is_err(),
        "the refused late callback was queued for the host"
    );
}

#[tokio::test]
async fn settle_keeps_a_sent_callback_pending_until_the_cancelled_reply_is_written() {
    let (hub, calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (mut session, _frames) = session(&hub, calls);
    let (holder_call, mut holder) =
        queued_call(&handler, &bash_env, &mut session.callback_calls).await;
    let holder_id = holder_call.id;
    write_callback(&session.out, &hub, holder_call).await;
    assert!(hub.is_pending(holder_id), "sent callback is pending");
    let mut in_flight = InFlight::default();
    register_agent(&mut in_flight, "drafter#1");
    in_flight.cancel(fixture_id(1), &hub, None);
    let (reply_tx, mut replies) = mpsc::unbounded_channel();

    let redactor = Redactor::default();
    let mut settle = Box::pin(settle(
        &mut in_flight,
        &mut session,
        &mut replies,
        &redactor,
    ));
    for round in 0..3 {
        assert!(
            poll_once(&mut settle).await.is_pending(),
            "settlement ended in round {round} while the cancel was unanswered"
        );
        if let Poll::Ready(ended) = poll_once(&mut holder).await {
            panic!(
                "the host-sent callback ended before the cancelled reply was written: {ended:?}"
            );
        }
        tokio::task::yield_now().await;
    }
    reply_tx
        .send(ExternalReply {
            id: fixture_id(1),
            ok: false,
            value: json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
        })
        .expect("settlement reads replies");
    assert!(
        poll_once(&mut holder).await.is_pending(),
        "the holder ended before settlement wrote the cancelled reply"
    );
    tokio::time::timeout(CANCEL_SETTLE_GRACE / 2, async {
        let (settled, ()) = tokio::join!(&mut settle, async { assert_run_ended(&holder.await) });
        settled
    })
    .await
    .expect("settlement ends when the cancelled reply is written")
    .expect("the cancelled reply is written");
    drop(settle);

    assert!(
        in_flight.cancelled.is_empty(),
        "the cancelled reply was written"
    );
    assert!(
        session.callback_calls.try_recv().is_err(),
        "settlement queued a callback for dispatch"
    );
}

#[tokio::test]
async fn settle_releases_a_sent_callback_with_the_terminal_error_when_the_grace_expires() {
    let (hub, calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (mut session, _frames) = session(&hub, calls);
    let (holder_call, holder) = queued_call(&handler, &bash_env, &mut session.callback_calls).await;
    write_callback(&session.out, &hub, holder_call).await;
    let mut in_flight = InFlight::default();
    register_agent(&mut in_flight, "drafter#1");
    in_flight.cancel(fixture_id(1), &hub, None);
    // The sender stays alive, so only the grace can end the wait for call 1's reply.
    let (_reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
    let started = Instant::now();

    tokio::pin!(holder);
    {
        let redactor = Redactor::default();
        let settle = settle(&mut in_flight, &mut session, &mut replies, &redactor);
        tokio::pin!(settle);
        let settled = beside(settle.as_mut(), "settlement", async {
            tokio::time::sleep(CANCEL_SETTLE_GRACE / 2).await;
        });
        beside(holder.as_mut(), "the sent callback", settled).await;
        let (settled, ()) = tokio::time::timeout(STEP_BOUND, async {
            tokio::join!(settle, async { assert_run_ended(&holder.await) })
        })
        .await
        .expect("the grace ends settlement and the sent callback");
        settled.expect("settlement ends without a protocol error");
    }

    assert!(
        started.elapsed() >= CANCEL_SETTLE_GRACE,
        "settlement ended after {:?}, before the {CANCEL_SETTLE_GRACE:?} grace",
        started.elapsed()
    );
    assert!(
        in_flight.cancelled.contains(&fixture_id(1)),
        "call 1 never replied, yet settlement recorded its reply"
    );
    assert!(
        session.callback_calls.try_recv().is_err(),
        "settlement queued a callback for dispatch"
    );
}
