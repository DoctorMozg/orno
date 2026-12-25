use std::future::{Future, ready};
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;

use orno_core::agent::loop_agent::{HookAbort, HookContext, LlmCallKind, LoopHooks};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::{HookKind, NonZeroU64, SdkHooks};
use crate::commands::run::sdk::tests::{CapturedFrames, drain_captured_frames};
use crate::commands::run::sdk_out::{Drain, SdkOut};

const ROOT: HookContext<'static> = HookContext {
    run_id: "run_test",
    node_id: "helper#1",
    agent_name: "helper",
    depth: 0,
    iteration: 0,
};
const DISCONNECTED: &str = "the SDK host disconnected";
type HookWaiter<'a> = Pin<Box<dyn Future<Output = Result<(), HookAbort>> + Send + 'a>>;

async fn poll_hook(waiter: &mut HookWaiter<'_>) -> Poll<Result<(), HookAbort>> {
    tokio::select! {
        biased;
        result = waiter => Poll::Ready(result),
        () = ready(()) => Poll::Pending,
    }
}

fn fixture() -> (SdkHooks, SdkOut, CapturedFrames) {
    let capture = CapturedFrames::default();
    let out = SdkOut::new(capture.clone(), 4096).expect("start SDK writer");
    let hooks = SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone());
    (hooks, out, capture)
}

fn hook_id(frame: &Value) -> NonZeroU64 {
    assert_eq!(frame["type"], "hook", "{frame}");
    frame["id"]
        .as_u64()
        .and_then(NonZeroU64::new)
        .expect("hook id")
}

#[tokio::test]
async fn unregistered_kind_allows_without_writing_a_frame() {
    let capture = CapturedFrames::default();
    let out = SdkOut::new(capture.clone(), 4096).expect("start SDK writer");
    let hooks = SdkHooks::new(vec![HookKind::AfterResult], out.clone());
    let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);

    assert_eq!(poll_hook(&mut waiter).await, Poll::Ready(Ok(())));
    assert!(drain_captured_frames(&out, &capture).is_empty());
}

#[tokio::test]
async fn resolves_allow_and_abort_and_ignores_an_unknown_id() {
    let (hooks, out, capture) = fixture();
    let mut turn = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
    let mut summary = hooks.before_llm_call(&ROOT, LlmCallKind::Summary);
    assert_eq!(poll_hook(&mut turn).await, Poll::Pending);
    assert_eq!(poll_hook(&mut summary).await, Poll::Pending);
    let frames = drain_captured_frames(&out, &capture);
    let [turn_frame, summary_frame] = frames.as_slice() else {
        panic!("expected the turn and summary hooks: {frames:?}");
    };
    assert_eq!(turn_frame["llm_call"], "turn");
    assert_eq!(summary_frame["llm_call"], "summary");

    hooks.resolve(NonZeroU64::MAX, Some("unknown".to_owned()));
    assert_eq!(poll_hook(&mut turn).await, Poll::Pending);
    assert_eq!(poll_hook(&mut summary).await, Poll::Pending);
    hooks.resolve(hook_id(turn_frame), None);
    hooks.resolve(hook_id(summary_frame), Some("stop here".to_owned()));

    assert_eq!(poll_hook(&mut turn).await, Poll::Ready(Ok(())));
    assert_eq!(
        poll_hook(&mut summary).await,
        Poll::Ready(Err(HookAbort::new("stop here")))
    );
}

#[tokio::test]
async fn close_aborts_pending_and_future_hooks() {
    let (hooks, out, capture) = fixture();
    let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
    assert_eq!(poll_hook(&mut waiter).await, Poll::Pending);
    hooks.close();

    let closed = || Poll::Ready(Err(HookAbort::new(DISCONNECTED)));
    assert_eq!(poll_hook(&mut waiter).await, closed());
    let mut after_close = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
    assert_eq!(poll_hook(&mut after_close).await, closed());
    assert_eq!(drain_captured_frames(&out, &capture).len(), 1);
}

#[tokio::test]
async fn settling_holds_both_admitted_and_late_hooks_until_teardown() {
    let (hooks, out, capture) = fixture();
    let mut admitted = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
    assert_eq!(poll_hook(&mut admitted).await, Poll::Pending);
    hooks.stop_dispatch();
    let mut late = hooks.before_llm_call(&ROOT, LlmCallKind::Summary);
    assert_eq!(poll_hook(&mut late).await, Poll::Pending);

    hooks.close();
    assert_eq!(poll_hook(&mut admitted).await, Poll::Pending);
    assert_eq!(poll_hook(&mut late).await, Poll::Pending);
    let frames = drain_captured_frames(&out, &capture);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0]["llm_call"], "turn");

    drop(admitted);
    drop(late);
    assert_eq!(hooks.waiter_count(), 0);
}

#[tokio::test]
async fn a_hook_that_cannot_enqueue_its_frame_fails_closed() {
    let out = SdkOut::new(io::sink(), 1).expect("start SDK writer");
    let hooks = SdkHooks::new(vec![HookKind::BeforeLlmCall], out);
    let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);

    assert_eq!(
        poll_hook(&mut waiter).await,
        Poll::Ready(Err(HookAbort::new(DISCONNECTED)))
    );
}

#[tokio::test]
async fn dropping_an_active_or_cancelled_waiter_removes_its_entry() {
    let (hooks, _out, _capture) = fixture();
    let mut active = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
    let child = HookContext {
        node_id: "other#1",
        ..ROOT
    };
    let mut cancelled = hooks.before_llm_call(&child, LlmCallKind::Turn);
    assert_eq!(poll_hook(&mut active).await, Poll::Pending);
    assert_eq!(poll_hook(&mut cancelled).await, Poll::Pending);
    assert_eq!(hooks.waiter_count(), 2);

    hooks.cancel_node(child.node_id);
    assert_eq!(hooks.waiter_count(), 2);

    drop(active);
    assert_eq!(hooks.waiter_count(), 1);
    drop(cancelled);
    assert_eq!(hooks.waiter_count(), 0);
}

#[tokio::test]
async fn cancel_then_answer_leaves_the_node_pending_even_on_close() {
    let (hooks, out, capture) = fixture();
    let descendant = HookContext {
        agent_name: "leaf",
        depth: 1,
        ..ROOT
    };
    let sibling = HookContext {
        node_id: "helper#2",
        ..ROOT
    };
    let mut child_waiter = hooks.before_llm_call(&descendant, LlmCallKind::Turn);
    let mut sibling_waiter = hooks.before_llm_call(&sibling, LlmCallKind::Turn);
    assert_eq!(poll_hook(&mut child_waiter).await, Poll::Pending);
    assert_eq!(poll_hook(&mut sibling_waiter).await, Poll::Pending);
    let frames = drain_captured_frames(&out, &capture);
    let [child_frame, sibling_frame] = frames.as_slice() else {
        panic!("expected the cancelled node and sibling hooks: {frames:?}");
    };

    hooks.cancel_node(ROOT.node_id);
    hooks.resolve(hook_id(child_frame), Some("late".to_owned()));
    assert_eq!(poll_hook(&mut child_waiter).await, Poll::Pending);
    hooks.resolve(hook_id(sibling_frame), None);
    assert_eq!(poll_hook(&mut sibling_waiter).await, Poll::Ready(Ok(())));
    hooks.close();
    assert_eq!(poll_hook(&mut child_waiter).await, Poll::Pending);
}

struct HeldReceipt {
    frame: Option<oneshot::Sender<NonZeroU64>>,
    release: mpsc::Receiver<()>,
}

impl Write for HeldReceipt {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let frame = serde_json::from_slice(bytes).expect("SDK frame");
        self.frame
            .take()
            .expect("one hook frame")
            .send(hook_id(&frame))
            .expect("receive the hook id");
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.release
            .recv()
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }
}

#[tokio::test]
async fn an_answer_is_ready_while_the_stdout_receipt_is_held() {
    let (frame, written) = oneshot::channel();
    let (resume, release) = mpsc::channel();
    let out = SdkOut::new(
        HeldReceipt {
            frame: Some(frame),
            release,
        },
        4096,
    )
    .expect("start SDK writer");
    let hooks = SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone());
    let mut waiter = hooks.before_llm_call(&ROOT, LlmCallKind::Turn);
    assert_eq!(poll_hook(&mut waiter).await, Poll::Pending);
    let id = timeout(Duration::from_secs(5), written)
        .await
        .expect("write the hook frame")
        .expect("receive the hook id");

    hooks.resolve(id, Some("stop before flush".to_owned()));
    assert_eq!(
        poll_hook(&mut waiter).await,
        Poll::Ready(Err(HookAbort::new("stop before flush")))
    );
    resume.send(()).expect("release the write receipt");
    assert_eq!(out.shutdown(), Drain::Clean);
}
