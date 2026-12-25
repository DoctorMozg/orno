//! What a recording must look like to load, and how it is read.

use super::*;
#[cfg(unix)]
use crate::util::tape::{REPLAY_LOAD_PROBE, ReplayLoadCheckpoint, ReplayLoadProbe};

fn write(dir: &Path, text: &str) -> PathBuf {
    let path = dir.join("r.ndjson");
    std::fs::write(&path, text).expect("write");
    path
}

fn header_line() -> String {
    json!({
        "type": "header", "format_version": TAPE_FORMAT_VERSION, "host": "cli",
        "script": { "path": "p.js", "blake3": "ab" },
        "run_id": "run_x", "clock_ms": 1.0, "env": {},
    })
    .to_string()
}

fn call_line(node_id: &str) -> String {
    json!({
        "type": "call", "node_id": node_id, "request_hash": "h", "failure": null,
        "result": { "resolved": 1 }, "usage": { "total_tokens": 0, "input_tokens": 0, "output_tokens": 0 },
        "events": [],
    })
    .to_string()
}

#[test]
fn a_torn_last_line_is_dropped() {
    let dir = tmp();
    let text = format!(
        "{}\n{}\n{{\"type\":\"call\",\"nod",
        header_line(),
        call_line("a#1")
    );
    let tape = ReplayTape::load(&write(dir.path(), &text), OnMiss::Fail).expect("loads");
    assert_eq!(tape.unused(), 1);
}

#[test]
fn a_file_without_a_header_is_refused() {
    let dir = tmp();
    let err = ReplayTape::load(&write(dir.path(), &call_line("a#1")), OnMiss::Fail)
        .expect_err("no header");
    assert!(matches!(err, TapeError::Header { .. }), "{err}");
}

#[test]
fn another_format_version_is_refused() {
    let dir = tmp();
    let version = format!("\"format_version\":{TAPE_FORMAT_VERSION}");
    for (replacement, shown) in [("99", "99"), ("\"x\"", "unknown")] {
        let text = header_line().replace(&version, &format!("\"format_version\":{replacement}"));
        let err = ReplayTape::load(&write(dir.path(), &text), OnMiss::Fail).expect_err("version");
        let TapeError::Header { reason, .. } = &err else {
            panic!("expected a header refusal, got {err:?}");
        };
        assert_eq!(
            reason,
            &format!("it is version {shown}; record the run again with this build")
        );
        assert!(err.to_string().contains("not a version 2"), "{err}");
    }
}

/// The format a refused header asks for, and why it was refused.
fn header_refusal(text: &str) -> (u32, String) {
    let dir = tmp();
    let err = ReplayTape::load(&write(dir.path(), text), OnMiss::Fail)
        .expect_err("header must be refused");
    let TapeError::Header {
        expected, reason, ..
    } = err
    else {
        panic!("expected a header refusal, got {err:?}");
    };
    (expected, reason)
}

fn header_reason(text: &str) -> String {
    let (expected, reason) = header_refusal(text);
    assert_eq!(expected, 2);
    reason
}

fn not_a_header() -> [String; 2] {
    let torn = header_line();
    [
        format!("{}\n", call_line("a#1")),
        torn[..torn.len() - 3].to_owned(),
    ]
}

#[test]
fn header_h1_cases_stay_refused() {
    for text in not_a_header() {
        let (expected, reason) = header_refusal(&text);
        assert_eq!(expected, TAPE_FORMAT_VERSION, "{text}");
        assert_eq!(reason, "the first line is not a header", "{text}");
    }

    let dir = tmp();
    let tape = ReplayTape::load(&write(dir.path(), &header_line()), OnMiss::Fail)
        .expect("a whole header without a newline loads");
    assert_eq!(tape.unused(), 0);
}

#[test]
fn a_line_that_is_not_a_header_asks_for_format_2() {
    for text in not_a_header() {
        assert_eq!(header_refusal(&text).0, 2, "{text}");
    }
}

#[test]
fn format_2_header_rules_are_enforced() {
    let header = || -> Value { serde_json::from_str(&header_line()).expect("header JSON") };
    let mut cases = Vec::new();
    for host in ["python", "node"] {
        let mut line = header();
        line["host"] = json!(host);
        cases.push((line, format!("a {host} recording must not name a script")));
    }
    let mut bad_name = header();
    bad_name["workflow"] = json!("bad name");
    cases.push((bad_name, "its workflow name is not valid".to_owned()));
    let mut no_host = header();
    no_host
        .as_object_mut()
        .expect("header object")
        .remove("host");
    cases.push((no_host, "its header is malformed".to_owned()));
    let mut ruby = header();
    ruby["host"] = json!("ruby");
    cases.push((ruby, "its header is malformed".to_owned()));
    let mut scriptless = header();
    scriptless
        .as_object_mut()
        .expect("header object")
        .remove("script");
    cases.push((
        scriptless,
        "a cli recording must name its script".to_owned(),
    ));

    for (line, expected) in cases {
        let text = format!("{line}\n{}\n", call_line("a#1"));
        let reason = header_reason(&text);
        assert_eq!(reason, expected, "{line}");
        assert!(!reason.contains("ruby"), "{reason}");
    }
}

#[test]
fn a_format_1_header_with_a_torn_tail_is_refused_at_its_header() {
    let v1 = json!({
        "type": "header", "format_version": 1,
        "script": { "path": "p.js", "blake3": "ab" },
        "run_id": "run_x", "clock_ms": 1.0, "env": {},
    });
    let reason = header_reason(&format!("{v1}\n{{\"type\":\"call\",\"nod"));
    assert_eq!(
        reason,
        "it is version 1; record the run again with this build"
    );
}

#[test]
fn two_entries_for_one_call_are_refused() {
    let dir = tmp();
    let text = format!(
        "{}\n{}\n{}\n",
        header_line(),
        call_line("a#1"),
        call_line("a#1")
    );
    let err = ReplayTape::load(&write(dir.path(), &text), OnMiss::Fail).expect_err("dup");
    assert!(matches!(err, TapeError::DuplicateCall { .. }), "{err}");
}

/// A pipeline and the recording orno 2.3.0 made of it, from `fixtures/<name>/`.
fn recorded_fixture(name: &str) -> (Script, PathBuf) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/execution/script_run/fixtures")
        .join(name);
    let vm = ScriptVm::load(
        &dir.join("pipeline.js"),
        &crate::script::ScriptLimits::default(),
    )
    .expect("fixture script loads");
    let plan = vm.plan(BTreeMap::new()).expect("plan() runs");
    let spec = PipelineSpec::from_plan_value(plan, &[]).expect("valid spec");
    let script = Script {
        dir: tmp(),
        vm,
        spec,
    };
    (script, dir.join("tape.ndjson"))
}

#[test]
fn a_2_3_0_tape_is_refused_at_its_header() {
    // Recorded by orno 2.3.0; format 2 keeps no reader for it.
    let (_, tape) = recorded_fixture("tape_2_3_0");

    let err = ReplayTape::load(&tape, OnMiss::Fail).expect_err("format 1 is refused");

    let TapeError::Header { reason, .. } = &err else {
        panic!("expected a header refusal, got {err:?}");
    };
    assert!(reason.contains("it is version 1"), "{err}");
    assert!(reason.contains("record the run again"), "{err}");
    let resume = ReplayTape::load(&tape, OnMiss::GoLive).expect_err("resume refuses it too");
    assert!(matches!(resume, TapeError::Header { .. }), "{resume}");
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn async_replay_tape_load_keeps_the_scheduler_ticking() {
    let fixture = script(
        &spec_json(&budget(1, 10)),
        "return (await ctx.agent.lens('hello')).text;",
    );
    let (mut reference, bytes, truncated_line) = crash_tail_fixture(&fixture).await;
    let fifo = make_fifo(&fixture.dir.path().join("slow.ndjson"));
    let (opened_rx, release, writer) = spawn_held_fifo_writer(fifo.clone(), bytes);

    let scheduler_thread = std::thread::current().id();
    let ReplayLoadFixture {
        probe,
        mut decode,
        release_decoder,
        schedule,
    } = replay_load_probe();
    let mut load =
        std::pin::pin!(REPLAY_LOAD_PROBE.scope(probe, ReplayTape::load_async(&fifo, OnMiss::Fail)));
    let opened = tokio::time::timeout(Duration::from_secs(5), opened_rx);
    ahead_of_load(&mut load, opened, "a complete tape was available")
        .await
        .expect("reader started")
        .expect("writer started");
    let mut ticks = tokio::time::interval(Duration::from_millis(10));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick_while_load_pending(&mut load, &mut ticks, "writer").await;
    release
        .send(())
        .expect("scheduler released writer before its deadline");
    let tail_seen = tokio::time::timeout(Duration::from_secs(5), decode.recv());
    let (decoder, line) = ahead_of_load(&mut load, tail_seen, "the decoder checkpoint")
        .await
        .expect("decoder reached the crash tail")
        .expect("decode observation");
    assert_ne!(
        decoder, scheduler_thread,
        "tape decoded on the scheduler thread"
    );
    assert_eq!(
        usize::try_from(line).expect("tape line number"),
        truncated_line
    );
    ticks.reset();
    tick_while_load_pending(&mut load, &mut ticks, "decoder").await;
    release_decoder
        .send(())
        .expect("scheduler released decoder before its deadline");
    let mut replay = tokio::time::timeout(Duration::from_secs(5), load)
        .await
        .expect("load completes")
        .expect("complete tape records survive the crash tail");
    assert!(writer.join().expect("join writer"));
    assert_eq!(replay.header().run_id, reference.header().run_id);
    let replay_script = replay.header().script.as_ref().expect("cli recording");
    let reference_script = reference.header().script.as_ref().expect("cli recording");
    assert_eq!(replay_script.blake3, reference_script.blake3);
    assert_eq!(replay.unused(), 1);

    let count = off_scheduler_schedule_length(&schedule, scheduler_thread);
    assert_eq!(reference.take_publications().len(), count);
    assert_eq!(replay.take_publications().len(), count);
}

#[cfg(unix)]
fn make_fifo(fifo: &Path) -> PathBuf {
    assert!(
        std::process::Command::new("mkfifo")
            .arg(fifo)
            .status()
            .expect("create FIFO")
            .success()
    );
    fifo.to_path_buf()
}

/// Returns the observed schedule length after checking it was built off `scheduler`.
#[cfg(unix)]
fn off_scheduler_schedule_length(
    schedule: &std::sync::mpsc::Receiver<ThreadObservation<usize>>,
    scheduler: std::thread::ThreadId,
) -> usize {
    let (worker, count) = schedule
        .try_recv()
        .expect("load built its publication schedule");
    assert_ne!(
        worker, scheduler,
        "publication scheduled on the scheduler thread"
    );
    assert!(count > 0, "fixture must build a publication schedule");
    count
}

/// Records a regular tape and returns its replay, its bytes plus a crash tail, and the tail's line.
#[cfg(unix)]
async fn crash_tail_fixture(fixture: &Script) -> (ReplayTape, Vec<u8>, usize) {
    let valid = fixture.dir.path().join("regular.ndjson");
    let initial = record(fixture, FakeTransport::echo(), &valid).await;
    assert!(initial.outcome.ok);
    let mut bytes = std::fs::read(&valid).expect("read completed fixture");
    assert!(bytes.ends_with(b"\n"));
    let truncated_line = bytes.split_inclusive(|byte| *byte == b'\n').count() + 1;
    bytes.extend_from_slice(br#"{"type":"call""#);
    let reference = ReplayTape::load(&valid, OnMiss::Fail).expect("load regular control");
    let torn = fixture.dir.path().join("torn.ndjson");
    std::fs::write(&torn, &bytes).expect("write torn fixture");
    ReplayTape::load(&torn, OnMiss::Fail).expect("complete records survive the crash tail");
    (reference, bytes, truncated_line)
}

/// Opens the FIFO for writing and holds `bytes` back until released or three seconds pass.
#[cfg(unix)]
fn spawn_held_fifo_writer(
    fifo: PathBuf,
    bytes: Vec<u8>,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
    std::thread::JoinHandle<bool>,
) {
    use std::io::Write;

    let (opened, opened_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(fifo)
            .expect("tape reader opened the pipe");
        opened.send(()).expect("writer opened");
        let released = release_rx.recv_timeout(Duration::from_secs(3)).is_ok();
        file.write_all(&bytes)
            .expect("write fixture and crash tail");
        released
    });
    (opened_rx, release, writer)
}

#[cfg(unix)]
type ThreadObservation<T> = (std::thread::ThreadId, T);

#[cfg(unix)]
struct ReplayLoadFixture {
    probe: ReplayLoadProbe,
    decode: tokio::sync::mpsc::Receiver<ThreadObservation<u64>>,
    release_decoder: std::sync::mpsc::SyncSender<()>,
    schedule: std::sync::mpsc::Receiver<ThreadObservation<usize>>,
}

#[cfg(unix)]
fn replay_load_probe() -> ReplayLoadFixture {
    let (decoded_tail, decode) = tokio::sync::mpsc::channel(1);
    let (release_decoder, decoder_release) = std::sync::mpsc::sync_channel(1);
    let (scheduled, schedule) = std::sync::mpsc::channel();
    let decoder_release = std::sync::Mutex::new(decoder_release);
    let probe = Arc::new(move |checkpoint| {
        let thread = std::thread::current().id();
        match checkpoint {
            ReplayLoadCheckpoint::CrashTail(line) => {
                decoded_tail
                    .try_send((thread, line))
                    .expect("report the decoder's crash-tail line");
                decoder_release
                    .lock()
                    .expect("decoder gate")
                    .recv_timeout(Duration::from_secs(3))
                    .expect("scheduler released the waiting decoder");
            },
            ReplayLoadCheckpoint::Scheduled(count) => {
                scheduled
                    .send((thread, count))
                    .expect("report the load's publication schedule");
            },
        }
    });
    ReplayLoadFixture {
        probe,
        decode,
        release_decoder,
        schedule,
    }
}

/// Drives `step` to completion, failing if `load` finishes first.
#[cfg(unix)]
async fn ahead_of_load<L, T>(load: &mut L, step: T, pending: &str) -> T::Output
where
    L: Future + Unpin,
    L::Output: std::fmt::Debug,
    T: Future,
{
    tokio::select! {
        result = load => panic!("load completed before {pending}: {result:?}"),
        output = step => output,
    }
}

/// Lets four ticks fire while `load` stays pending behind the `held` gate.
#[cfg(unix)]
async fn tick_while_load_pending<L>(load: &mut L, ticks: &mut tokio::time::Interval, held: &str)
where
    L: Future + Unpin,
    L::Output: std::fmt::Debug,
{
    for _ in 0..4 {
        tokio::select! {
            result = &mut *load => panic!("load completed while {held} was held: {result:?}"),
            _ = ticks.tick() => {},
        }
    }
}
