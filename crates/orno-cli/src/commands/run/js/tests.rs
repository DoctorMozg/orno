use std::future::{Future, poll_fn};
use std::io::{self, Write};
use std::process::Command;
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;

use orno_core::agent::loop_agent::{HookContext, LlmCallKind, LoopHooks};
use orno_core::error::ToolError;
use orno_core::events::EventSink;
use orno_core::execution::sdk_protocol::{HookKind, StartRequest};
use orno_core::execution::{RunBindings, RunBuilder, ScriptTape, TapeHeader, TapeHost};
use orno_core::pipeline::BashEnv;
use orno_core::tool::{CallbackHub, ToolHandler};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::host::{RunHost, SdkRuntime};
use super::managed::{Prepared, commit_cli_completion};
use super::*;
use crate::commands::run::sdk::tests::{
    CapturedFrames, drain_captured_frames, invocation, lookup, signal_fixture_session,
};
use crate::commands::run::sdk_hooks::SdkHooks;
use crate::commands::run::sdk_out::{Drain, DrainGuard, SdkOut};
use crate::commands::run::shared::STDOUT_DRAIN_GRACE;
use crate::commands::{Interrupted, ShutdownRequest};

const STEP_BOUND: Duration = Duration::from_secs(5);

#[tokio::test]
async fn sigterm_retires_a_completed_sdk_call_while_the_candidate_is_held() {
    assert_sigterm_with_completed_call(InterruptFixture::CandidateHeld).await;
}

#[tokio::test]
async fn sigterm_seals_hook_admission_before_publishing_the_terminal_event() {
    if !in_sigterm_child().await {
        return;
    }
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let drain = DrainGuard::new(out.clone());
    let (callbacks, calls) = CallbackHub::new();
    let (mut session, _connection, mut held) =
        signal_fixture_session(out.clone(), callbacks.clone(), calls, true);
    let hooks = Arc::new(SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone()));
    session.hooks = Some(hooks.clone());
    let (mut prepared, flags) = failed_command_fixture(callbacks);
    prepared.hooks = Some(hooks.clone());
    let mut run = Box::pin(run_prepared(
        ShutdownSignals::install(),
        RunHost::Sdk(SdkRuntime::for_test(session)),
        prepared,
        flags,
    ));
    let _candidate = timeout(STEP_BOUND, async {
        tokio::select! {
            result = &mut run => panic!("run ended before the candidate arrived: {result:?}"),
            candidate = held.recv() => candidate.expect("completed candidate"),
        }
    })
    .await
    .expect("command finishes before SIGTERM");
    let context = HookContext {
        run_id: "run_test",
        node_id: "helper#1",
        agent_name: "helper",
        depth: 0,
        iteration: 0,
    };
    let mut late_hook = hooks.before_llm_call(&context, LlmCallKind::Turn);
    send_sigterm();
    let interrupted = timeout(STEP_BOUND, run)
        .await
        .expect("interrupt finishes with the candidate still held");
    // Poll before yielding to the bridge task's asynchronous teardown.
    let late_result = poll_fn(|cx| Poll::Ready(late_hook.as_mut().poll(cx))).await;
    finish_sigterm(drain, interrupted).await;
    assert!(
        matches!(late_result, Poll::Ready(Err(_))),
        "the interrupt must refuse late hook admission: {late_result:?}"
    );
    assert_interrupt_frames(&drain_captured_frames(&out, &captured), false);
    write_child_evidence();
}

#[tokio::test]
async fn sigterm_cuts_off_queued_callbacks_and_preserves_the_admitted_reply() {
    assert_sigterm_with_completed_call(InterruptFixture::FlushHeld).await;
}

#[tokio::test]
async fn sigterm_preserves_an_admitted_sdk_reply_while_flush_is_held() {
    assert_sigterm_with_completed_call(InterruptFixture::Admitted).await;
}

#[tokio::test]
async fn sigterm_with_an_admitted_sdk_reply_blocked_bounds_stdout_drain() {
    assert_sigterm_with_completed_call(InterruptFixture::FlushStalled).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InterruptFixture {
    CandidateHeld,
    Admitted,
    FlushHeld,
    FlushStalled,
}

async fn assert_sigterm_with_completed_call(fixture: InterruptFixture) {
    if !in_sigterm_child().await {
        return;
    }
    let captured = CapturedFrames::default();
    let (at_reply, reply_held) = oneshot::channel();
    let (resume, held) = mpsc::channel();
    let gating_writer = HoldReplyFlush {
        captured: captured.clone(),
        gate: Some((at_reply, held)),
        wrote_reply: false,
    };
    let out = SdkOut::new(gating_writer, 4096).expect("start writer");
    let drain = DrainGuard::new(out.clone());
    let (hub, calls) = CallbackHub::new();
    let hold_candidate = fixture == InterruptFixture::CandidateHeld;
    let (session, _connection, mut held) =
        signal_fixture_session(out.clone(), hub.clone(), calls, hold_candidate);
    let (prepared, flags) = failed_command_fixture(hub.clone());
    let signals = ShutdownSignals::install();
    let run = Box::pin(run_prepared(
        signals,
        RunHost::Sdk(SdkRuntime::for_test(session)),
        prepared,
        flags,
    ));
    if hold_candidate {
        assert_sigterm_retires_held_candidate(run, &mut held, drain, &out, &captured).await;
        write_child_evidence();
        return;
    }

    let writer = HeldReplyWriter {
        out,
        captured,
        drain,
        resume,
    };
    assert_sigterm_after_admission(fixture, run, writer, hub, reply_held).await;
    write_child_evidence();
}

const CHILD_EVIDENCE: &str = "completed SDK SIGTERM fixture";

async fn in_sigterm_child() -> bool {
    const CHILD: &str = "ORNO_TEST_SIGTERM_RETIRES_HELD_CANDIDATE";
    if std::env::var_os(CHILD).is_some() {
        return true;
    }
    let thread = std::thread::current();
    let mut child =
        tokio::process::Command::new(std::env::current_exe().expect("current test binary"));
    child
        .args(["--exact", thread.name().expect("test name"), "--nocapture"])
        .env(CHILD, "1")
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .kill_on_drop(true);
    let result = timeout(
        Duration::from_secs(4 * STEP_BOUND.as_secs()),
        child.output(),
    )
    .await
    .expect("the isolated signal fixture exits within its test bound")
    .expect("run signal test in isolation");
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        result.status.success() && stderr.lines().any(|line| line == CHILD_EVIDENCE),
        "{stderr}\n{}",
        String::from_utf8_lossy(&result.stdout)
    );
    false
}

fn write_child_evidence() {
    writeln!(io::stderr().lock(), "{CHILD_EVIDENCE}").expect("write test evidence");
}

struct HeldReplyWriter {
    out: SdkOut,
    captured: CapturedFrames,
    drain: DrainGuard,
    resume: mpsc::Sender<()>,
}

async fn assert_sigterm_after_admission(
    fixture: InterruptFixture,
    mut run: std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
    writer: HeldReplyWriter,
    hub: Arc<CallbackHub>,
    reply_held: oneshot::Receiver<()>,
) {
    timeout(STEP_BOUND, async {
        tokio::select! {
            result = &mut run => panic!("run ended before the reply reached the writer: {result:?}"),
            held = reply_held => held.expect("admitted reply reached flush"),
        }
    })
    .await
    .expect("admit command before SIGTERM");
    let callback = lookup(&hub);
    let bash_env = BashEnv::default();
    let mut queued = callback.invoke(invocation(&bash_env), json!({"q": "ada"}));
    if fixture == InterruptFixture::FlushHeld {
        assert!(
            poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert!(hub.is_pending(1), "callback queued at the hub");
    }
    send_sigterm();
    let interrupted = timeout(STEP_BOUND, run)
        .await
        .expect("interrupt does not wait for the admitted receipt");
    let cutoff = if fixture == InterruptFixture::FlushHeld {
        Some(poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx))).await)
    } else {
        None
    };
    let pending = hub.is_pending(1);
    if fixture != InterruptFixture::FlushStalled {
        writer.resume.send(()).expect("resume admitted reply");
    }
    finish_sigterm(writer.drain, interrupted).await;
    if fixture == InterruptFixture::FlushStalled {
        assert_eq!(
            writer.out.shutdown_with_grace(Duration::ZERO),
            Drain::TimedOut
        );
        writer.resume.send(()).expect("release stalled reply");
    } else {
        assert_interrupt_frames(&drain_captured_frames(&writer.out, &writer.captured), true);
    }
    if let Some(cutoff) = cutoff {
        assert_callback_cutoff(&cutoff, pending);
    }
}

fn assert_callback_cutoff(cutoff: &Poll<Result<String, ToolError>>, pending: bool) {
    assert!(
        matches!(cutoff, Poll::Ready(Err(ToolError::Invocation { source, .. }))
            if source.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::BrokenPipe))
            && !pending,
        "shutdown must retire the queued callback while the reply is held: {cutoff:?}"
    );
}

struct HoldReplyFlush {
    captured: CapturedFrames,
    gate: Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>,
    wrote_reply: bool,
}

impl Write for HoldReplyFlush {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.wrote_reply =
            serde_json::from_slice::<Value>(bytes).is_ok_and(|frame| frame["type"] == "reply");
        self.captured.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.wrote_reply
            && let Some((entered, release)) = self.gate.take()
        {
            entered.send(()).expect("test is waiting for the reply");
            let _ = release.recv();
        }
        Ok(())
    }
}

async fn assert_sigterm_retires_held_candidate(
    mut run: std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
    held: &mut tokio::sync::mpsc::UnboundedReceiver<orno_core::script::ExternalSettlement>,
    drain: DrainGuard,
    out: &SdkOut,
    captured: &CapturedFrames,
) {
    let candidate = timeout(STEP_BOUND, async {
        tokio::select! {
            result = &mut run => panic!("run ended before the candidate arrived: {result:?}"),
            candidate = held.recv() => candidate.expect("completed candidate"),
        }
    })
    .await
    .expect("command finishes before SIGTERM");
    assert_eq!(candidate.node_id(), "failed#1");
    assert_eq!(candidate.reply().id, std::num::NonZeroU64::new(41).unwrap());
    assert_eq!(candidate.reply().value["exit_code"], 3);
    send_sigterm();
    let interrupted = timeout(STEP_BOUND, run)
        .await
        .expect("interrupt finishes with the candidate still held");
    finish_sigterm(drain, interrupted).await;
    assert_interrupt_frames(&drain_captured_frames(out, captured), false);
    let committed = candidate
        .commit::<io::Error>(|_| panic!("candidate can still admit after the interrupt"))
        .expect("check retirement");
    assert!(!committed);
}

fn send_sigterm() {
    assert!(
        Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .expect("invoke kill")
            .success()
    );
}

async fn finish_sigterm(drain: DrainGuard, run: Result<()>) {
    let interrupted = timeout(STDOUT_DRAIN_GRACE + STEP_BOUND, drain.finish(run))
        .await
        .expect("interrupt drain observes the grace bound")
        .expect_err("SIGTERM interrupts the run");
    let signal = interrupted
        .downcast_ref::<Interrupted>()
        .expect("typed interrupt")
        .0;
    assert_eq!(signal.exit_code(), 143);
}

fn failed_command_fixture(hub: Arc<CallbackHub>) -> (Prepared, RunFlags) {
    let request: StartRequest = serde_json::from_value(json!({
        "plan": {
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "commands": {"failed": {"argv": ["sh", "-c", "printf 'sigterm fixture' >&2; exit 3"]}},
            "callback_tools": {"lookup": {
                "description": "Look a user up by name.",
                "input_schema": {"type": "object"},
                "effect": "read_only"
            }}
        },
        "env": {},
        "secrets": {},
    }))
    .expect("SDK fixture start request");
    let flags = sdk::run_flags(&request).expect("SDK fixture run limits");
    let plan = PipelineSpec::from_plan_value(request.plan, &[]).expect("run plan");
    (
        Prepared {
            plan,
            env: request.env,
            secrets: request.secrets,
            redactor: Arc::new(Redactor::default()),
            callbacks: Some(hub),
            hooks: None,
            clock_ms: None,
        },
        flags,
    )
}

fn assert_interrupt_frames(frames: &[Value], admitted: bool) {
    assert!(frames.iter().all(|frame| frame["type"] != "tool_call"));
    let terminal: Vec<_> = frames
        .iter()
        .filter(|frame| {
            matches!(frame["type"].as_str(), Some("reply" | "finished"))
                || matches!(
                    frame["event"]["event"]["type"].as_str(),
                    Some("node_finished" | "run_finished")
                )
        })
        .collect();
    let (node, summary) = match terminal.as_slice() {
        [node, reply, summary] if admitted => {
            assert_eq!(reply["type"], "reply");
            assert_eq!(reply["id"], 41);
            assert_eq!(reply["ok"], true);
            assert_eq!(reply["value"]["ok"], false);
            assert_eq!(reply["value"]["exit_code"], 3);
            assert_eq!(reply["value"]["stderr"], "sigterm fixture");
            (node, summary)
        },
        [node, summary] if !admitted => (node, summary),
        _ => panic!("completed node must finish before the interrupt: {terminal:?}"),
    };
    let node = &node["event"]["event"];
    assert_eq!(node["type"], "node_finished");
    assert_eq!(node["node_id"], "failed#1");
    assert_eq!(node["ok"], false);
    assert_eq!(node["failure"]["kind"], "node_payload_failure");
    assert_eq!(node["failure"]["exit_code"], 3);
    assert_eq!(node["failure"]["stderr_tail"], "sigterm fixture");
    let summary = &summary["event"]["event"];
    assert_eq!(summary["type"], "run_finished");
    assert_eq!(summary["ok"], false);
    assert_eq!(
        summary["failed_nodes"],
        json!(["failed#1", "<interrupted>"])
    );
    assert_eq!(
        &frames.last().expect("wire terminal")["event"]["event"],
        summary
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cli_recording_finalization_waits_for_durable_sync_and_redacts_its_failure() {
    for (boundary, fail_sync) in [
        (SyncSignal::None, false),
        (SyncSignal::Before, false),
        (SyncSignal::Before, true),
        (SyncSignal::During, false),
        (SyncSignal::None, true),
    ] {
        Box::pin(assert_cli_recording_finalization(boundary, fail_sync)).await;
    }
}

use orno_core::execution::TapeRecorder;

const SYNC_FIXTURE_CANARY: &str = "private-sync-fixture-value";

async fn recorder_at_sync_gate(
    path: &Path,
    fail_sync: bool,
    sink: Arc<dyn EventSink>,
    entered: tokio::sync::mpsc::UnboundedSender<()>,
    blocked: mpsc::Receiver<()>,
) -> Arc<TapeRecorder> {
    use orno_core::execution::{ScriptRef, TAPE_FORMAT_VERSION, TapeIoHooks};

    let blocked = std::sync::Mutex::new(blocked);
    let recorder = TapeRecorder::create_with_hooks(
        path,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "pipeline.js".to_string(),
                blake3: "0".repeat(64),
            }),
            run_id: "run_fixture".to_string(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: None,
            refused: None,
        },
        sink,
        TapeIoHooks {
            before_sync: Some(Arc::new(move || {
                entered.send(()).expect("report sync has started");
                blocked
                    .lock()
                    .expect("sync gate")
                    .recv_timeout(STEP_BOUND)
                    .map_err(io::Error::other)?;
                if fail_sync {
                    return Err(io::Error::other(format!(
                        "sync failed for {SYNC_FIXTURE_CANARY}"
                    )));
                }
                Ok(())
            })),
            ..TapeIoHooks::default()
        },
    )
    .await
    .expect("open recording");
    recorder
        .record(orno_core::events::Event::McpServerHandshaked {
            run_id: "run_fixture".to_string(),
            server: "fixture".to_string(),
            tool_count: 0,
        })
        .await;

    recorder
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SyncSignal {
    None,
    Before,
    During,
}

fn signal_recording(shutdown: &ShutdownRequest) {
    shutdown.trigger(crate::commands::ShutdownSignal::Terminate);
}

async fn recording_fixture(
    sink: Arc<dyn EventSink>,
    recorder: Arc<TapeRecorder>,
) -> orno_core::execution::PreparedRun {
    use orno_core::events::Usage;
    use orno_core::llm::{LlmResponse, ScriptedTransport};

    let redactor = Arc::new(Redactor::default());
    redactor.register(SYNC_FIXTURE_CANARY);
    let spec = PipelineSpec::from_plan_value(
        json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {"worker": {
                "model": "m", "provider": "openai",
                "policy": {"max_iterations": 1, "max_total_tokens": 100,
                           "max_tool_calls": 0, "max_subagent_depth": 0,
                           "allow_mutations": false, "allow_network": false}
            }},
        }),
        &[],
    )
    .unwrap();
    let mut reply = LlmResponse::text("complete");
    reply.usage = Some(Usage {
        input_tokens: 5,
        output_tokens: 2,
        total_tokens: 7,
        ..Usage::default()
    });
    RunBuilder::new(spec, sink, redactor)
        .with_transport(Arc::new(ScriptedTransport::new(vec![reply])))
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(
            RunBindings {
                run_id: "run_fixture".to_owned(),
                env: BTreeMap::new(),
                clock_ms: 0.0,
                started_at: tokio::time::Instant::now(),
                tape: ScriptTape {
                    recorder: Some(recorder),
                    replay: None,
                },
            },
            std::future::pending(),
        )
        .await
        .unwrap()
}

#[expect(
    clippy::too_many_lines,
    reason = "compare public outcomes and tape bytes across the durable write barrier"
)]
async fn assert_cli_recording_finalization(boundary: SyncSignal, fail_sync: bool) {
    use orno_core::events::{Event, InMemorySink};
    use orno_core::execution::{InterruptStage, OnMiss, ReplayTape};
    use orno_core::script::{CallRequest, HostCall, HostKind, ScriptEvent, ScriptRun};

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("terminal.ndjson");
    let (entered, mut sync_started) = tokio::sync::mpsc::unbounded_channel();
    let (release, blocked) = mpsc::channel();
    let sink = Arc::new(InMemorySink::new());
    let recorder = recorder_at_sync_gate(&path, fail_sync, sink.clone(), entered, blocked).await;
    let public_sink: Arc<dyn EventSink> = sink.clone();
    let prepared = recording_fixture(public_sink.clone(), recorder).await;
    let (events, script) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut answered) = tokio::sync::mpsc::unbounded_channel();
    let call = HostCall::external(
        std::num::NonZeroU64::MIN,
        CallRequest {
            kind: HostKind::Agent,
            name: "worker".to_owned(),
            seq: 1,
            payload: json!({"prompt": "charge usage"}),
            metadata: Default::default(),
        },
        replies,
    )
    .expect("agent call");
    events.send(ScriptEvent::Call(call)).unwrap();
    let shutdown = ShutdownRequest::new();
    let mut finishing =
        Box::pin(prepared.run_with(|_| Ok(ScriptRun::external(script)), &shutdown.signal, || {}));
    tokio::select! {
        result = &mut finishing => panic!("finished before the agent reply: {result:?}"),
        reply = timeout(STEP_BOUND, answered.recv()) => assert!(reply.unwrap().unwrap().ok),
    }
    let interrupted = boundary == SyncSignal::Before;
    if interrupted {
        signal_recording(&shutdown);
    } else {
        events
            .send(ScriptEvent::Finished(Ok(Some(json!("complete")))))
            .unwrap();
    }
    tokio::select! {
        result = &mut finishing => panic!("finished before the durable sync acknowledgment: {result:?}"),
        started = timeout(STEP_BOUND, sync_started.recv()) => {
            assert_eq!(started.expect("sync entered"), Some(()));
        },
    }
    if boundary == SyncSignal::During {
        signal_recording(&shutdown);
    }
    let readable = std::fs::read_to_string(&path).expect("lines are already in the page cache");
    let persisted = ReplayTape::load(&path, OnMiss::Fail).expect("complete tape in the page cache");
    assert_eq!(
        persisted.interrupt_stage(),
        interrupted.then_some(InterruptStage::DuringScript)
    );
    assert!(
        sink.snapshot()
            .iter()
            .all(|item| !matches!(item.event, Event::RunFinished { .. }))
    );
    assert!(
        poll_fn(|cx| Poll::Ready(finishing.as_mut().poll(cx)))
            .await
            .is_pending()
    );

    release.send(()).expect("release durable sync");
    let result = timeout(STEP_BOUND, finishing)
        .await
        .expect("adapter returns");
    assert_eq!(result.outcome.ok, !(fail_sync || interrupted));
    assert_eq!(result.outcome.output.is_none(), fail_sync || interrupted);
    assert_eq!(result.recording_error.is_some(), fail_sync);
    if let Some(error) = &result.recording_error {
        assert!(error.to_string().contains("sync failed for"));
        assert!(!error.to_string().contains(SYNC_FIXTURE_CANARY));
    }
    let events = sink.snapshot();
    assert_eq!(
        events
            .iter()
            .filter(|item| matches!(item.event, Event::RunFinished { .. }))
            .count(),
        1
    );
    assert!(matches!(&events.last().unwrap().event,
        Event::RunFinished { usage, error, .. } if usage.total_tokens == 7 && error.is_some() == (fail_sync && !interrupted)));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), readable);

    let cli_result = commit_cli_completion(result, &shutdown, &public_sink, "run_fixture").await;
    if interrupted {
        let error = cli_result.unwrap_err();
        assert_eq!(
            error.downcast_ref::<Interrupted>().unwrap().0.exit_code(),
            143
        );
    } else if fail_sync {
        let error = cli_result.unwrap_err();
        assert!(error.is::<orno_core::execution::RunRecordingError>());
    } else {
        check_run_outcome(&cli_result.unwrap()).unwrap();
    }
}
