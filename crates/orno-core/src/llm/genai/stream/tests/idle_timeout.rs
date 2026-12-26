//! Bounds on the wait for the first and the next event.

use std::collections::VecDeque;
use std::future::Future;
use std::io::{BufRead, BufReader, Read, Write as _};
use std::net::{TcpListener, TcpStream};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::thread;
use std::time::{Duration, Instant};

use futures_core::Stream;
use genai::ModelIden;
use genai::adapter::AdapterKind;
use genai::chat::{ChatStreamEvent, StreamChunk, StreamEnd};
use tokio::time::Sleep;

use super::super::{
    LLM_STREAM_IDLE_TIMEOUT, StreamTimeouts, exec_chat_stream_with_timeouts, read_stream,
};
use super::retry_policy::{FAST, mount_reply, requests};
use super::*;

// Real clock at ms scale: GAP is at most 1/4 of SHORT, MID sits 200ms from both bounds.
const GAP: Duration = Duration::from_millis(50);
const SHORT: Duration = Duration::from_millis(200);
const MID: Duration = Duration::from_millis(400);
const LONG: Duration = Duration::from_millis(600);
const STALL: Duration = Duration::from_millis(1200);
// Production shape: reasoning models may think long before the first event.
const TIMEOUTS: StreamTimeouts = StreamTimeouts {
    first_event: LONG,
    idle: SHORT,
};
const MIRRORED: StreamTimeouts = StreamTimeouts {
    first_event: SHORT,
    idle: LONG,
};
// Loose enough that connect and parse on a loaded runner never trip it.
const GENEROUS: StreamTimeouts = StreamTimeouts {
    first_event: Duration::from_secs(5),
    idle: Duration::from_secs(5),
};
// Spaced GAP apart, this many deltas span over 3x the longest bound.
const LONG_REPLY_DELTAS: usize = 40;

type Paced = Vec<(Duration, ChatStreamEvent)>;

/// Yields each queued event after its gap, then ends; the gap timer lives in the struct.
struct PacedStream {
    events: VecDeque<(Duration, ChatStreamEvent)>,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl Stream for PacedStream {
    type Item = Result<ChatStreamEvent, genai::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(&(gap, _)) = this.events.front() else {
            return Poll::Ready(None);
        };
        let sleep = this
            .sleep
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(gap)));
        if sleep.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        this.sleep = None;
        Poll::Ready(this.events.pop_front().map(|(_, event)| Ok(event)))
    }
}

fn text(content: &str) -> ChatStreamEvent {
    ChatStreamEvent::Chunk(StreamChunk {
        content: content.into(),
    })
}

fn reasoning(content: &str) -> ChatStreamEvent {
    ChatStreamEvent::ReasoningChunk(StreamChunk {
        content: content.into(),
    })
}

fn end() -> ChatStreamEvent {
    ChatStreamEvent::End(StreamEnd::default())
}

fn deltas(count: usize) -> Vec<String> {
    (0..count).map(|i| format!("d{i}")).collect()
}

fn long_text_stream(count: usize) -> Paced {
    let mut events = vec![(GAP, ChatStreamEvent::Start)];
    events.extend(deltas(count).iter().map(|d| (GAP, text(d))));
    events.push((GAP, end()));
    events
}

/// Text deltas framed by `filler` events, so only the filler keeps the stream alive.
fn filler_stream(filler: fn() -> ChatStreamEvent) -> Paced {
    let mut events = vec![(GAP, text("before"))];
    events.extend((0..20).map(|_| (GAP, filler())));
    events.push((GAP, text("after")));
    events.push((GAP, end()));
    events
}

fn slow_start() -> Paced {
    vec![(MID, text("a")), (GAP, text("b")), (GAP, end())]
}

fn slow_gap() -> Paced {
    vec![(GAP, text("a")), (MID, text("b")), (GAP, end())]
}

// genai yields Start on its first poll, before the reply head, so it cannot end the
// first-event wait.
fn start_then_slow_text() -> Paced {
    let mut events = vec![(Duration::ZERO, ChatStreamEvent::Start)];
    events.extend(slow_start());
    events
}

struct Outcome {
    result: Result<Result<StreamEnd, genai::Error>, LlmError>,
    texts: Vec<String>,
    forwarded: bool,
    elapsed: Duration,
}

async fn drive_paced(timeouts: StreamTimeouts, events: Paced) -> Outcome {
    let mut stream = PacedStream {
        events: events.into(),
        sleep: None,
    };
    let observer = RecordingObserver::default();
    let mut forwarded = false;
    let model_iden = ModelIden::new(AdapterKind::Anthropic, "m");
    let started = Instant::now();
    let result = read_stream(
        &mut stream,
        timeouts,
        &observer,
        &mut forwarded,
        &model_iden,
    )
    .await;
    Outcome {
        result,
        texts: observer.texts(),
        forwarded,
        elapsed: started.elapsed(),
    }
}

fn timeout_message(err: &LlmError) -> String {
    let LlmError::Transport(source) = err else {
        panic!("expected Transport, got {err:?}");
    };
    let io = source
        .downcast_ref::<std::io::Error>()
        .expect("the timeout is an io error");
    assert_eq!(io.kind(), std::io::ErrorKind::TimedOut);
    io.to_string()
}

fn assert_idle_timeout(err: &LlmError) {
    let message = timeout_message(err);
    assert!(message.contains("no stream event within"), "{message}");
}

// The idle message names a gap between events, so a first-event miss must not use it.
fn assert_first_event_timeout(err: &LlmError) {
    let message = timeout_message(err);
    assert!(message.contains("within"), "{message}");
    assert!(!message.contains("no stream event"), "{message}");
}

#[derive(Debug)]
enum Expect {
    Finishes(&'static [&'static str]),
    FirstEventMissed,
    IdleMissed(&'static [&'static str]),
}

#[test]
fn stream_idle_defaults_are_five_minutes() {
    assert_eq!(LLM_STREAM_IDLE_TIMEOUT, Duration::from_mins(5));
    assert_eq!(StreamTimeouts::DEFAULT.first_event, Duration::from_mins(5));
    assert_eq!(StreamTimeouts::DEFAULT.idle, Duration::from_mins(5));
}

// Only silence between events may cut a stream, however long the whole reply runs.
#[tokio::test]
async fn stream_idle_long_healthy_stream_outlives_both_bounds() {
    let outcome = drive_paced(TIMEOUTS, long_text_stream(LONG_REPLY_DELTAS)).await;

    let inner = outcome.result.expect("no wait was missed");
    inner.expect("the stream ended with End");
    assert_eq!(outcome.texts, deltas(LONG_REPLY_DELTAS));
    assert!(outcome.forwarded);
    assert!(outcome.elapsed > LONG * 3, "{:?}", outcome.elapsed);
}

#[rstest]
#[case::slow_start_within_first_event(TIMEOUTS, slow_start(), Expect::Finishes(&["a", "b"]))]
#[case::slow_start_past_short_first_event(MIRRORED, slow_start(), Expect::FirstEventMissed)]
#[case::slow_gap_within_long_idle(MIRRORED, slow_gap(), Expect::Finishes(&["a", "b"]))]
#[case::slow_gap_past_short_idle(TIMEOUTS, slow_gap(), Expect::IdleMissed(&["a"]))]
#[case::start_keeps_first_event_bound(TIMEOUTS, start_then_slow_text(), Expect::Finishes(&["a", "b"]))]
#[tokio::test]
async fn stream_idle_each_wait_uses_its_own_bound(
    #[case] timeouts: StreamTimeouts,
    #[case] events: Paced,
    #[case] expect: Expect,
) {
    let outcome = drive_paced(timeouts, events).await;

    match expect {
        Expect::Finishes(texts) => {
            let inner = outcome.result.expect("no wait was missed");
            inner.expect("the stream ended with End");
            assert_eq!(outcome.texts, texts);
        },
        Expect::FirstEventMissed => {
            assert_first_event_timeout(&outcome.result.expect_err("first event late"));
            assert!(outcome.texts.is_empty());
        },
        Expect::IdleMissed(texts) => {
            assert_idle_timeout(&outcome.result.expect_err("the idle gap is missed"));
            assert_eq!(outcome.texts, texts);
        },
    }
    assert_eq!(outcome.forwarded, !outcome.texts.is_empty());
}

#[rstest]
#[case::heartbeat(|| ChatStreamEvent::Heartbeat)]
#[case::reasoning(|| reasoning("thinking"))]
#[case::empty_text(|| text(""))]
#[tokio::test]
async fn stream_idle_wait_is_reset_by_any_event(#[case] filler: fn() -> ChatStreamEvent) {
    let outcome = drive_paced(TIMEOUTS, filler_stream(filler)).await;

    let inner = outcome.result.expect("every event counts as activity");
    inner.expect("the stream ended with End");
    assert_eq!(outcome.texts, ["before", "after"]);
    assert!(outcome.elapsed > LONG, "{:?}", outcome.elapsed);
}

#[rstest]
#[case::start_late(ChatStreamEvent::Start)]
#[case::text_late(text("late"))]
#[tokio::test]
async fn stream_idle_first_event_past_its_bound_times_out(#[case] first: ChatStreamEvent) {
    let outcome = drive_paced(TIMEOUTS, vec![(STALL, first), (GAP, end())]).await;

    assert_first_event_timeout(&outcome.result.expect_err("the first event is too late"));
    assert!(outcome.texts.is_empty());
    assert!(!outcome.forwarded);
}

#[tokio::test]
async fn stream_idle_stream_ending_without_end_event_is_an_inner_error() {
    let events = vec![(GAP, ChatStreamEvent::Start), (GAP, text("cut"))];
    let outcome = drive_paced(TIMEOUTS, events).await;

    let inner = outcome.result.expect("no wait was missed");
    assert!(
        matches!(inner, Err(genai::Error::NoChatResponse { .. })),
        "{inner:?}"
    );
    assert_eq!(outcome.texts, ["cut"]);
}

/// Drives `req` the way `GenAiTransport::stream` does, with injected bounds.
async fn exec_with(
    mut req: LlmRequest,
    timeouts: StreamTimeouts,
) -> (Result<LlmResponse, LlmError>, Vec<String>) {
    req.retry = FAST;
    let t = transport();
    let client = t.client_for(&req).expect("anthropic is registered");
    let options = t.chat_options(&client, &req, None).await;
    let observer = RecordingObserver::default();
    let result =
        exec_chat_stream_with_timeouts(&client, &req, options, &observer, &t.redactor, timeouts)
            .await;
    (result, observer.texts())
}

#[tokio::test]
async fn stream_idle_first_byte_within_first_event_bound_is_accepted() {
    let server = MockServer::start().await;
    mount_reply(&server, sse_reply(hello_stream()).set_delay(MID), None).await;

    let (result, texts) = exec_with(request(&server), TIMEOUTS).await;

    assert_eq!(
        result.expect("the first byte is in time").content,
        "Goodbye"
    );
    assert_eq!(texts, ["Good", "bye"]);
    assert_eq!(requests(&server).await, 1);
}

#[tokio::test]
async fn stream_idle_slow_first_byte_fails_one_attempt_without_retry() {
    let server = MockServer::start().await;
    mount_reply(&server, sse_reply(hello_stream()).set_delay(STALL), None).await;

    let (result, texts) = exec_with(request(&server), TIMEOUTS).await;

    assert_first_event_timeout(&result.expect_err("the first byte is too late"));
    assert!(texts.is_empty());
    assert_eq!(requests(&server).await, 1);
}

#[tokio::test]
async fn stream_idle_quick_reply_passes_injected_bounds_end_to_end() {
    let server = MockServer::start().await;
    mount_stream(&server, hello_stream(), 1).await;

    let (result, texts) = exec_with(request(&server), GENEROUS).await;

    assert_eq!(result.expect("the reply is quick").content, "Goodbye");
    assert_eq!(texts, ["Good", "bye"]);
}

/// An Anthropic SSE frame and the pause before it is written.
type Frame = (Duration, (&'static str, Value));

/// Loopback HTTP/1.1 server that paces SSE frames, which wiremock's fixed bodies cannot.
struct PacedServer {
    port: u16,
    connections: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
}

impl PacedServer {
    fn start(frames: Vec<Frame>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        // Polled so the accept thread can see `stop` and exit with the test.
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let connections = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (count, stopped) = (Arc::clone(&connections), Arc::clone(&stop));
        thread::spawn(move || {
            while !stopped.load(Ordering::SeqCst) {
                let Ok((conn, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                count.fetch_add(1, Ordering::SeqCst);
                let frames = frames.clone();
                thread::spawn(move || serve_paced(conn, &frames));
            }
        });
        Self {
            port,
            connections,
            stop,
        }
    }

    fn request(&self) -> LlmRequest {
        let mut request = LlmRequest::from_prompt("anthropic", MODEL, "hi");
        request.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("http://127.0.0.1:{}/v1", self.port)),
            headers: BTreeMap::new(),
        }));
        request
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

impl Drop for PacedServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

fn serve_paced(conn: TcpStream, frames: &[Frame]) {
    // An error means the client hung up, as a timed-out attempt does; the script just ends.
    write_paced(conn, frames).ok();
}

fn write_paced(mut conn: TcpStream, frames: &[Frame]) -> std::io::Result<()> {
    conn.set_nonblocking(false)?;
    // Draining the body first keeps the final close a FIN, not a reset that drops frames.
    consume_request(&conn)?;
    conn.write_all(
        b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
    )?;
    conn.flush()?;
    for (pause, frame) in frames {
        thread::sleep(*pause);
        conn.write_all(sse(std::slice::from_ref(frame)).as_bytes())?;
        conn.flush()?;
    }
    Ok(())
}

fn consume_request(conn: &TcpStream) -> std::io::Result<()> {
    let mut reader = BufReader::new(conn);
    let mut length = 0;
    let mut line = String::new();
    while reader.read_line(&mut line)? > 0 && !line.trim_end().is_empty() {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
        line.clear();
    }
    reader.read_exact(&mut vec![0; length])
}

/// One text block of `deltas` after a ping (a Heartbeat, so later silence is idle).
/// genai yields nothing for the other frames, so they carry no pause of their own.
fn paced_reply(deltas: &[(Duration, &str)]) -> Vec<Frame> {
    let usage = json!({"input_tokens": 4, "output_tokens": 1});
    let mut frames = vec![
        (GAP, message_start(usage)),
        (Duration::ZERO, ("ping", json!({"type": "ping"}))),
        (
            Duration::ZERO,
            block_start(0, json!({"type": "text", "text": ""})),
        ),
    ];
    frames.extend(deltas.iter().map(|&(pause, delta)| {
        let delta = json!({"type": "text_delta", "text": delta});
        (pause, block_delta(0, delta))
    }));
    frames.push((GAP, block_stop(0)));
    let tail = message_end("end_turn", json!({"output_tokens": 2}));
    frames.extend(tail.into_iter().map(|frame| (Duration::ZERO, frame)));
    frames
}

// The bug at transport level: a reply streaming past every bound must arrive whole.
#[tokio::test]
async fn stream_idle_long_healthy_sse_reply_arrives_whole() {
    let names = deltas(LONG_REPLY_DELTAS);
    let paced: Vec<_> = names.iter().map(|name| (GAP, name.as_str())).collect();
    let server = PacedServer::start(paced_reply(&paced));
    let started = Instant::now();

    let (result, texts) = exec_with(server.request(), TIMEOUTS).await;

    let reply = result.expect("a stream that keeps talking is never cut");
    assert_eq!(reply.content, names.concat());
    assert_eq!(texts, names);
    assert!(started.elapsed() > LONG * 3, "{:?}", started.elapsed());
    assert_eq!(server.connections(), 1);
}

#[rstest]
#[case::after_a_forwarded_delta(&[(GAP, "one"), (STALL, "two")], &["one"])]
#[case::before_any_delta(&[(STALL, "late")], &[])]
#[tokio::test]
async fn stream_idle_sse_stall_fails_one_attempt_without_retry(
    #[case] paced: &[(Duration, &str)],
    #[case] delivered: &[&str],
) {
    let server = PacedServer::start(paced_reply(paced));

    let (result, texts) = exec_with(server.request(), TIMEOUTS).await;

    assert_idle_timeout(&result.expect_err("the stall outlasts the idle bound"));
    assert_eq!(texts, delivered);
    assert_eq!(server.connections(), 1);
}

/// A reply that stalls after its `message_delta` usage frame, before `message_stop`.
/// genai yields no event for either frame, so the usage lands in a pending poll.
fn stall_after_the_final_usage() -> Vec<Frame> {
    let mut frames = paced_reply(&[(GAP, "one")]);
    frames.last_mut().expect("message_stop ends the reply").0 = STALL;
    frames
}

#[rstest]
#[case::after_a_delta(paced_reply(&[(GAP, "one"), (STALL, "two")]), (4, 1, 5))]
#[case::after_a_usage_only_frame(stall_after_the_final_usage(), (4, 2, 6))]
#[tokio::test]
async fn stream_idle_stall_after_a_usage_frame_reports_that_usage(
    #[case] frames: Vec<Frame>,
    #[case] last_usage: (u32, u32, u32),
) {
    let server = PacedServer::start(frames);
    let mut req = server.request();
    req.retry = FAST;
    let t = transport();
    let client = t.client_for(&req).expect("anthropic is registered");
    let options = t.chat_options(&client, &req, None).await;
    let observer = MeteringObserver::default();

    let result =
        exec_chat_stream_with_timeouts(&client, &req, options, &observer, &t.redactor, TIMEOUTS)
            .await;

    assert_idle_timeout(&result.expect_err("the stall outlasts the idle bound"));
    assert_eq!(
        observer.last_usage_per_attempt(),
        [Some(last_usage)],
        "{:?}",
        observer.seen()
    );
    assert_eq!(observer.deltas.texts(), ["one"]);
}
