//! In-process unit tests for `RunHost` identity selection and startup abort races.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::Arc;

use orno_core::events::{InMemorySink, Redactor};
use orno_core::execution::{
    OnMiss, ReplayTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder,
};
use tokio::sync::oneshot;

use super::host::{RunHost, SdkRuntime, StartupAbort};
use crate::commands::run::sdk::tests::{CapturedFrames, session_with_output};
use crate::commands::run::sdk_out::SdkOut;
use crate::commands::run::stdout_frame::{FrameGate, StdoutFrame};
use crate::commands::{ShutdownRequest, ShutdownSignal};

async fn minimal_tape(run_id: &str, clock_ms: f64) -> ReplayTape {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("identity.ndjson");
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Python,
        workflow: None,
        script: None,
        run_id: run_id.to_owned(),
        clock_ms,
        env: BTreeMap::new(),
        policy_digest: None,
        refused: None,
    };
    let recorder = TapeRecorder::create(&path, header, Arc::new(InMemorySink::new()))
        .await
        .expect("create tape");
    recorder.finish().await.expect("finish tape");
    ReplayTape::load(&path, OnMiss::GoLive).expect("load tape")
}

#[tokio::test]
async fn run_identity_uses_resume_header_over_host_and_pinned_clock() {
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured, 4096).expect("start writer");
    let (session, _requests) = session_with_output(out);
    let host = RunHost::Sdk(SdkRuntime::for_test(session));

    assert_eq!(
        host.run_identity(None, Some(1_700_000_000_000.0)),
        ("run_test".to_owned(), 1_700_000_000_000.0)
    );

    let tape = minimal_tape("run_resumed", 42_000.0).await;
    assert_eq!(
        host.run_identity(Some(&tape), Some(1_700_000_000_000.0)),
        ("run_resumed".to_owned(), 42_000.0)
    );
}

#[tokio::test]
async fn startup_abort_selects_signal_disconnected_or_broken_output_with_priority() {
    let redactor = Arc::new(Redactor::default());

    // 1. Disconnected wins when stdin drops before signal or broken output.
    {
        let out = SdkOut::new(CapturedFrames::default(), 4096).expect("writer");
        let (mut session, _requests) = session_with_output(out);
        let (conn, disconnected) = oneshot::channel();
        session.disconnected = disconnected;
        let shutdown = ShutdownRequest::new();
        let mut active = RunHost::Sdk(SdkRuntime::for_test(session))
            .activate(&shutdown, &redactor, false)
            .expect("activate");
        let abort = Cell::new(None);
        drop(conn);
        active.wait_startup_abort(&shutdown, &abort).await;
        assert_eq!(abort.get(), Some(StartupAbort::Disconnected));
    }

    // 2. BrokenOutput wins when stdout overflows its byte cap.
    {
        let out = SdkOut::new(CapturedFrames::default(), 64).expect("writer");
        let (mut session, _requests) = session_with_output(out.clone());
        let (_conn, disconnected) = oneshot::channel();
        session.disconnected = disconnected;
        let shutdown = ShutdownRequest::new();
        let mut active = RunHost::Sdk(SdkRuntime::for_test(session))
            .activate(&shutdown, &redactor, false)
            .expect("activate");
        let abort = Cell::new(None);
        drop(out.enqueue_line(StdoutFrame::new(vec![b'x'; 128], FrameGate::None)));
        active.wait_startup_abort(&shutdown, &abort).await;
        assert_eq!(abort.get(), Some(StartupAbort::BrokenOutput));
    }

    // 3. Biased priority: Signal beats both Disconnected and BrokenOutput when all are ready.
    {
        let out = SdkOut::new(CapturedFrames::default(), 64).expect("writer");
        let (mut session, _requests) = session_with_output(out.clone());
        let (conn, disconnected) = oneshot::channel();
        session.disconnected = disconnected;
        let shutdown = ShutdownRequest::new();
        let mut active = RunHost::Sdk(SdkRuntime::for_test(session))
            .activate(&shutdown, &redactor, false)
            .expect("activate");
        let abort = Cell::new(None);
        shutdown.trigger(ShutdownSignal::Terminate);
        drop(conn);
        drop(out.enqueue_line(StdoutFrame::new(vec![b'x'; 128], FrameGate::None)));
        active.wait_startup_abort(&shutdown, &abort).await;
        assert_eq!(abort.get(), Some(StartupAbort::Signal));
    }
}
