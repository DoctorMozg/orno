//! Loading and planning on the VM thread.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::io::{self, Write};
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::pipeline::PipelineSpec;
use orno_core::script::{ScriptEntry, ScriptLimits, ScriptVm};
use rstest::rstest;
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::{Notify, oneshot};
use tracing::instrument::WithSubscriber;

use super::write_bytes;

const FIXTURE_TIMEOUT: Duration = Duration::from_secs(5);
const SCHEDULER_TICK: Duration = Duration::from_millis(10);
const MAX_SCHEDULER_GAP: Duration = Duration::from_millis(200);
const WATCHDOG_COMPLETION_TOLERANCE: Duration = Duration::from_millis(350);

struct SchedulerHeartbeat {
    done: oneshot::Sender<Instant>,
    monitor: tokio::task::JoinHandle<(Duration, u32)>,
}

impl SchedulerHeartbeat {
    fn start() -> Self {
        Self::start_with_blocking_probe(false)
    }

    fn start_with_blocking_probe(probe_blocking_pool: bool) -> Self {
        let mut last_tick = Instant::now();
        let (done, mut finished) = oneshot::channel();
        let monitor = tokio::spawn(async move {
            let mut max_gap = Duration::ZERO;
            let mut ticks = 0u32;
            loop {
                tokio::select! {
                    biased;
                    finished = &mut finished => {
                        let final_gap = finished.map_or(max_gap, |at: Instant| {
                            max_gap.max(at.duration_since(last_tick))
                        });
                        return (final_gap, ticks);
                    }
                    () = async {
                        tokio::time::sleep(SCHEDULER_TICK).await;
                        if probe_blocking_pool {
                            tokio::task::spawn_blocking(|| ())
                                .await
                                .expect("blocking probe finished");
                        }
                    } => {
                        let now = Instant::now();
                        max_gap = max_gap.max(now.duration_since(last_tick));
                        last_tick = now;
                        ticks += 1;
                    }
                }
            }
        });
        Self { done, monitor }
    }

    async fn assert_responsive(self) {
        self.assert_responsive_with_ticks(0).await;
    }

    async fn assert_responsive_with_ticks(self, min_ticks: u32) {
        self.done.send(Instant::now()).expect("heartbeat running");
        let (max_gap, ticks) = bounded(self.monitor).await.expect("heartbeat finished");
        assert!(
            ticks >= min_ticks,
            "only {ticks} scheduler ticks observed, expected at least {min_ticks}"
        );
        assert!(
            max_gap < MAX_SCHEDULER_GAP,
            "scheduler paused for {max_gap:?}"
        );
    }
}

async fn observe_scheduler_progress(operation: Pin<&mut impl Future>) {
    tokio::select! {
        biased;
        _ = operation => panic!("operation completed before the fixture released it"),
        () = scheduler_ticks() => {}
    }
}

async fn scheduler_ticks() {
    for _ in 0..3 {
        tokio::time::sleep(SCHEDULER_TICK).await;
    }
}

async fn bounded<F: Future>(operation: F) -> F::Output {
    tokio::time::timeout(FIXTURE_TIMEOUT, operation)
        .await
        .expect("fixture made no progress before its deadline")
}

fn assert_watchdog_window(phase: &str, elapsed: Duration, deadline: Duration) {
    let minimum = deadline
        .checked_sub(Duration::from_millis(50))
        .expect("watchdog deadline exceeds its early tolerance");
    let maximum = deadline + WATCHDOG_COMPLETION_TOLERANCE;
    assert!(
        (minimum..=maximum).contains(&elapsed),
        "{phase} timeout arrived after {elapsed:?}, expected {minimum:?} to {maximum:?}"
    );
}

async fn load_async(
    path: &Path,
    entry: Option<ScriptEntry>,
    limits: &ScriptLimits,
) -> Result<ScriptVm, ScriptError> {
    if let Some(entry) = entry {
        ScriptVm::load_entry_async(entry, limits).await
    } else {
        ScriptVm::load_async(path, limits).await
    }
}

fn single_blocking_slot_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .expect("current-thread runtime")
}

async fn occupy_blocking_slot() -> (mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let (occupied, started) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        occupied.send(()).expect("test is waiting");
        wait.recv_timeout(FIXTURE_TIMEOUT)
            .expect("release blocking slot");
    });
    bounded(started).await.expect("blocking slot occupied");
    (release, blocker)
}

#[test]
fn read_async_waits_for_blocking_capacity_without_stalling_tokio() {
    let dir = TempDir::new().expect("tempdir");
    let source = b"export function plan() { return { ok: true }; }\r\n";
    let path = dir.path().join("pipeline.js");
    single_blocking_slot_runtime().block_on(async {
        let (release, blocker) = occupy_blocking_slot().await;

        let read = ScriptEntry::read_async(&path);
        tokio::pin!(read);
        let heartbeat = SchedulerHeartbeat::start();
        observe_scheduler_progress(read.as_mut()).await;
        write_bytes(dir.path(), "pipeline.js", source);
        release.send(()).expect("blocking slot still occupied");
        let entry = bounded(read).await;
        heartbeat.assert_responsive().await;
        let entry = entry.expect("async read");
        assert_eq!(entry.blake3(), blake3::hash(source).to_hex().as_str());
        bounded(blocker).await.expect("blocking fixture finished");
    });
}

#[rstest]
#[case::from_path(false)]
#[case::from_entry(true)]
fn async_load_waits_for_blocking_capacity_without_stalling_tokio(#[case] pre_read: bool) {
    let dir = TempDir::new().expect("tempdir");
    let source = b"export function plan() { return { ok: true }; }\n";
    let path = dir.path().join("pipeline.js");
    let entry = pre_read.then(|| {
        write_bytes(dir.path(), "pipeline.js", source);
        ScriptEntry::read(&path).expect("pre-read entry")
    });
    single_blocking_slot_runtime().block_on(async {
        let limits = ScriptLimits::default();
        let (release, blocker) = occupy_blocking_slot().await;
        let load = load_async(&path, entry, &limits);
        tokio::pin!(load);
        let heartbeat = SchedulerHeartbeat::start();
        observe_scheduler_progress(load.as_mut()).await;
        if !pre_read {
            write_bytes(dir.path(), "pipeline.js", source);
        }
        release.send(()).expect("blocking slot still occupied");
        let vm = bounded(load).await;
        heartbeat.assert_responsive().await;
        let vm = vm.expect("load after setup is released");
        assert_eq!(vm.entry_blake3(), blake3::hash(source).to_hex().as_str());
        assert_eq!(
            bounded(vm.plan_async(BTreeMap::new())).await.expect("plan"),
            json!({ "ok": true })
        );
        bounded(blocker).await.expect("blocking fixture finished");
    });
}

#[rstest]
#[case::from_path(false)]
#[case::from_entry(true)]
fn async_load_leaves_tokio_responsive_during_module_evaluation(#[case] pre_read: bool) {
    let dir = TempDir::new().expect("tempdir");
    write_bytes(
        dir.path(),
        "pipeline.js",
        br"
            let total = 0;
            for (let i = 0; i < 1_000_000_000; i++) { total += i % 7; }
            export function plan() { return { total }; }
        ",
    );
    let path = dir.path().join("pipeline.js");
    let entry = pre_read.then(|| ScriptEntry::read(&path).expect("pre-read entry"));
    let limits = ScriptLimits {
        load_deadline: Duration::from_millis(400),
        ..ScriptLimits::default()
    };
    let runtime = single_blocking_slot_runtime();
    runtime.block_on(async {
        let heartbeat = SchedulerHeartbeat::start();
        // The sole blocking worker should be free while the VM thread bootstraps.
        let blocking_pool_heartbeat = SchedulerHeartbeat::start_with_blocking_probe(true);
        let started = Instant::now();
        let result = bounded(load_async(&path, entry, &limits)).await;
        let elapsed = started.elapsed();
        heartbeat.assert_responsive_with_ticks(5).await;
        blocking_pool_heartbeat.assert_responsive_with_ticks(5).await;

        assert_watchdog_window("module", elapsed, limits.load_deadline);
        let error = result.err().expect("module watchdog interrupts the arithmetic loop");
        assert!(
            matches!(error, ScriptError::Timeout { phase: "module load", limit } if limit == limits.load_deadline),
            "expected configured module load timeout, got {error:?}"
        );
    });
    let shutdown_started = Instant::now();
    runtime.shutdown_timeout(FIXTURE_TIMEOUT);
    let shutdown_elapsed = shutdown_started.elapsed();
    assert!(
        shutdown_elapsed < Duration::from_secs(1),
        "VM thread did not exit promptly after module watchdog timeout ({shutdown_elapsed:?})"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn load_entry_async_preserves_pre_read_bytes_and_digest() {
    let dir = TempDir::new().expect("tempdir");
    let source = b"export function plan() { return { version: 'original' }; }\r\n";
    let path = dir.path().join("pipeline.js");
    write_bytes(dir.path(), "pipeline.js", source);
    let entry = bounded(ScriptEntry::read_async(&path))
        .await
        .expect("read entry");
    write_bytes(
        dir.path(),
        "pipeline.js",
        b"throw new Error('changed entry');",
    );

    let vm = bounded(ScriptVm::load_entry_async(entry, &ScriptLimits::default()))
        .await
        .expect("load pre-read bytes");
    assert_eq!(vm.entry_blake3(), blake3::hash(source).to_hex().as_str());
    assert_eq!(
        bounded(vm.plan_async(BTreeMap::new())).await.expect("plan"),
        json!({ "version": "original" })
    );
}

#[tokio::test(flavor = "current_thread")]
async fn plan_async_leaves_tokio_responsive_during_plan_evaluation() {
    let dir = TempDir::new().expect("tempdir");
    write_bytes(
        dir.path(),
        "pipeline.js",
        br#"
            import { file } from "orno";
            export const env = ["ITEM"];
            export function plan(ctx) {
                for (let attempts = 0; attempts < 100_000; attempts++) {
                    if (file("release.txt") === "ready") return { item: ctx.env.ITEM };
                }
                throw new Error("plan fixture was never released");
            }
        "#,
    );
    write_bytes(dir.path(), "release.txt", b"wait");
    let path = dir.path().join("pipeline.js");
    let vm = bounded(ScriptVm::load_async(&path, &ScriptLimits::default()))
        .await
        .expect("load module");
    let plan = vm.plan_async(BTreeMap::from([("ITEM".into(), "fixture".into())]));
    tokio::pin!(plan);
    let heartbeat = SchedulerHeartbeat::start();
    observe_scheduler_progress(plan.as_mut()).await;
    write_bytes(dir.path(), "release.txt", b"ready");
    let plan = bounded(plan).await;
    heartbeat.assert_responsive().await;
    assert_eq!(plan.expect("plan"), json!({ "item": "fixture" }));
}

#[tokio::test(flavor = "current_thread")]
async fn plan_async_leaves_tokio_responsive_through_plan_watchdog_timeout() {
    let dir = TempDir::new().expect("tempdir");
    write_bytes(
        dir.path(),
        "pipeline.js",
        br#"
            export const env = ["MODE"];
            export function plan(ctx) {
                if (ctx.env.MODE === "quick") {
                    return { recovered: true };
                }
                let total = 0;
                for (let i = 0; i < 1_000_000_000; i++) { total += i % 7; }
                return { total };
            }
        "#,
    );
    let path = dir.path().join("pipeline.js");
    let limits = ScriptLimits {
        plan_deadline: Duration::from_millis(400),
        ..ScriptLimits::default()
    };
    let vm = bounded(ScriptVm::load_async(&path, &limits))
        .await
        .expect("load module");

    let plan = vm.plan_async(BTreeMap::from([("MODE".into(), "slow".into())]));
    tokio::pin!(plan);
    let heartbeat = SchedulerHeartbeat::start();
    let started = Instant::now();
    observe_scheduler_progress(plan.as_mut()).await;
    let result = bounded(plan).await;
    let elapsed = started.elapsed();

    assert_watchdog_window("plan", elapsed, limits.plan_deadline);
    let error = result.expect_err("plan watchdog interrupts the arithmetic loop");
    assert!(
        matches!(error, ScriptError::Timeout { phase: "plan()", limit } if limit == limits.plan_deadline),
        "expected configured plan() timeout, got {error:?}"
    );

    let recovery_started = Instant::now();
    let recovered = tokio::time::timeout(
        limits.plan_deadline,
        vm.plan_async(BTreeMap::from([("MODE".into(), "quick".into())])),
    )
    .await
    .expect("follow-up plan finished promptly after watchdog interruption")
    .expect("VM evaluates follow-up plan after watchdog interruption");
    assert_eq!(recovered, json!({ "recovered": true }));
    let recovery_elapsed = recovery_started.elapsed();
    assert!(
        recovery_elapsed < limits.plan_deadline,
        "follow-up plan took {recovery_elapsed:?} after watchdog interruption"
    );
    heartbeat.assert_responsive_with_ticks(5).await;
}

struct ConsoleGate {
    started: oneshot::Receiver<()>,
    release: mpsc::Sender<()>,
    plan_written: Arc<Notify>,
    output: Arc<Mutex<Vec<u8>>>,
}

struct ConsoleRelease {
    started: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
    vm_exit: Option<oneshot::Sender<()>>,
}

thread_local! {
    static VM_EXIT: Cell<Option<oneshot::Sender<()>>> = const { Cell::new(None) };
}

#[derive(Clone, Copy)]
enum ConsoleGatePoint {
    FirstRecord,
    FinalPlanRecord,
    AdmissionDiagnostic,
}

struct GatedConsoleWriter {
    gate: Arc<Mutex<Option<ConsoleRelease>>>,
    pause_at: ConsoleGatePoint,
    plan_written: Arc<Notify>,
    output: Arc<Mutex<Vec<u8>>>,
}

impl Write for GatedConsoleWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // The formatter writes each complete record to this full-write sink.
        let plan_record = bytes.ends_with(b"\n")
            && bytes
                .windows(b"plan fixture".len())
                .any(|part| part == b"plan fixture");
        let pause = match self.pause_at {
            ConsoleGatePoint::FirstRecord => true,
            ConsoleGatePoint::FinalPlanRecord => plan_record,
            ConsoleGatePoint::AdmissionDiagnostic => {
                let message = b"pipeline module loaded";
                bytes.ends_with(b"\n") && bytes.windows(message.len()).any(|part| part == message)
            },
        };
        if pause {
            let gate = self.gate.lock().expect("gate lock").take();
            if let Some(gate) = gate {
                if let Some(exit) = gate.vm_exit {
                    // The VM's thread-local sender survives the console write and closes on exit.
                    VM_EXIT.with(|slot| assert!(slot.replace(Some(exit)).is_none()));
                }
                gate.started
                    .send(())
                    .expect("awaiting gated console record");
                gate.release
                    .recv_timeout(FIXTURE_TIMEOUT)
                    .expect("Tokio scheduler did not release console output");
            }
        }
        self.output
            .lock()
            .expect("output lock")
            .extend_from_slice(bytes);
        if plan_record {
            self.plan_written.notify_one();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn gated_console(
    pause_at: ConsoleGatePoint,
    vm_exit: Option<oneshot::Sender<()>>,
) -> (tracing::Dispatch, ConsoleGate) {
    let (entered, started) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let gate = Arc::new(Mutex::new(Some(ConsoleRelease {
        started: entered,
        release: wait,
        vm_exit,
    })));
    let plan_written = Arc::new(Notify::new());
    let output = Arc::new(Mutex::new(Vec::new()));
    let level = if matches!(pause_at, ConsoleGatePoint::AdmissionDiagnostic) {
        tracing::Level::DEBUG
    } else {
        tracing::Level::WARN
    };
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(level)
        .with_writer({
            let plan_written = Arc::clone(&plan_written);
            let output = Arc::clone(&output);
            move || GatedConsoleWriter {
                gate: Arc::clone(&gate),
                pause_at,
                plan_written: Arc::clone(&plan_written),
                output: Arc::clone(&output),
            }
        })
        .finish();
    (
        crate::scoped_dispatch::scoped_dispatch(subscriber),
        ConsoleGate {
            started,
            release,
            plan_written,
            output,
        },
    )
}

async fn planned_console_vm(path: &Path) -> (ScriptVm, PipelineSpec, Arc<Redactor>) {
    std::fs::write(
        path,
        br#"
        console.warn("startup fixture credential-value");
        export function plan() {
            console.warn("plan fixture");
            return {
                budget: { max_agent_calls: 1, timeout_secs: 5 },
                commands: { fixture: { argv: ["fixture"], env: { TOKEN: "credential-value" } } },
            };
        }
    "#,
    )
    .expect("write console fixture");
    let vm = bounded(ScriptVm::load_async(path, &ScriptLimits::default()))
        .await
        .expect("load console fixture");
    let plan = bounded(vm.plan_async(BTreeMap::new())).await.expect("plan");
    let spec = PipelineSpec::from_plan_value(plan, &vm.declared().secrets).expect("valid spec");
    let redactor = Arc::new(Redactor::new(&spec.literal_credentials()));
    (vm, spec, redactor)
}

#[tokio::test(flavor = "current_thread")]
async fn admit_console_async_leaves_tokio_responsive_until_ordered_flush() {
    let dir = TempDir::new().expect("tempdir");
    let (dispatch, mut gate) = gated_console(ConsoleGatePoint::FinalPlanRecord, None);
    let (vm, spec, redactor) = planned_console_vm(&dir.path().join("pipeline.js"))
        .with_subscriber(dispatch.clone())
        .await;
    assert!(gate.output.lock().expect("output lock").is_empty());

    let admit = vm
        .admit_console_async(&spec, &redactor)
        .with_subscriber(dispatch);
    tokio::pin!(admit);
    let heartbeat = SchedulerHeartbeat::start();
    tokio::select! {
        biased;
        () = admit.as_mut() => panic!("admission returned before flushing the deferred console"),
        result = bounded(&mut gate.started) => result.expect("admission reached final console write"),
    }
    {
        let bytes = gate.output.lock().expect("output lock");
        let logs = std::str::from_utf8(&bytes).expect("UTF-8 console output");
        assert_eq!(logs.matches("startup fixture ***").count(), 1, "{logs}");
        assert!(!logs.contains("plan fixture"), "{logs}");
    }
    observe_scheduler_progress(admit.as_mut()).await;
    gate.release.send(()).expect("console flush still waiting");
    bounded(admit).await;
    {
        let bytes = gate.output.lock().expect("output lock");
        let logs = std::str::from_utf8(&bytes).expect("UTF-8 console output");
        assert!(!logs.contains("credential-value"), "{logs}");
        assert_eq!(logs.matches("startup fixture ***").count(), 1, "{logs}");
        assert_eq!(logs.matches("plan fixture").count(), 1, "{logs}");
        let startup = logs
            .find("startup fixture ***")
            .expect("startup log admitted with redacted credential");
        let plan = logs.find("plan fixture").expect("plan log admitted");
        assert!(startup < plan, "{logs}");
    }
    heartbeat.assert_responsive_with_ticks(2).await;
}

#[tokio::test(flavor = "current_thread")]
async fn admit_console_async_leaves_tokio_responsive_during_admission_diagnostic() {
    let dir = TempDir::new().expect("tempdir");
    let (dispatch, mut gate) = gated_console(ConsoleGatePoint::AdmissionDiagnostic, None);
    let (vm, spec, redactor) = planned_console_vm(&dir.path().join("credential-value.js"))
        .with_subscriber(dispatch.clone())
        .await;

    let admit = vm
        .admit_console_async(&spec, &redactor)
        .with_subscriber(dispatch);
    tokio::pin!(admit);
    tokio::select! {
        biased;
        () = admit.as_mut() => panic!("admission returned before writing its diagnostic"),
        result = bounded(&mut gate.started) => result.expect("admission reached its diagnostic"),
    }
    bounded(gate.plan_written.notified()).await;
    observe_scheduler_progress(admit.as_mut()).await;
    gate.release.send(()).expect("diagnostic still waiting");
    bounded(admit).await;

    let bytes = gate.output.lock().expect("output lock");
    let logs = std::str::from_utf8(&bytes).expect("UTF-8 console output");
    let mut diagnostics = logs
        .lines()
        .filter(|line| line.contains("pipeline module loaded"));
    let diagnostic = diagnostics.next().expect("admission diagnostic written");
    assert!(diagnostics.next().is_none(), "{logs}");
    assert!(diagnostic.contains("***.js"), "{diagnostic}");
    assert!(!diagnostic.contains("credential-value"), "{diagnostic}");
}

#[test]
fn dropping_vm_leaves_tokio_responsive_while_console_is_still_flushing() {
    let (running, stopped) = mpsc::channel::<()>();
    let worker = std::thread::spawn(move || {
        let _running = running;
        let dir = TempDir::new().expect("tempdir");
        single_blocking_slot_runtime().block_on(assert_responsive_vm_shutdown(dir.path()));
    });
    // The wall-clock deadline keeps advancing even if Drop stalls Tokio.
    assert_eq!(
        stopped.recv_timeout(4 * FIXTURE_TIMEOUT),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "VM shutdown fixture exceeded its wall-clock deadline"
    );
    worker.join().expect("VM shutdown fixture failed");
}

async fn assert_responsive_vm_shutdown(dir: &Path) {
    let (vm_exit, exited) = oneshot::channel();
    let (dispatch, mut gate) = gated_console(ConsoleGatePoint::FirstRecord, Some(vm_exit));
    let (vm, spec, redactor) = planned_console_vm(&dir.join("pipeline.js")).await;
    {
        let admit = vm
            .admit_console_async(&spec, &redactor)
            .with_subscriber(dispatch);
        tokio::pin!(admit);
        tokio::select! {
            biased;
            () = admit => panic!("admission returned before flushing the deferred console"),
            result = bounded(&mut gate.started) => result.expect("admission started console flush"),
        }
    }

    let heartbeat = SchedulerHeartbeat::start();
    drop(vm);
    scheduler_ticks().await;
    gate.release
        .send(())
        .expect("VM drop stalled the scheduler until the writer timed out");
    bounded(gate.plan_written.notified()).await;
    bounded(exited)
        .await
        .expect_err("the VM thread drops the sender on exit");
    heartbeat.assert_responsive().await;
}
