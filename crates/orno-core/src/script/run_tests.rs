//! The VM side of `run()`: calls out, promises, limits. What the host does
//! with a call is tested in `execution::script_run`.

mod calls;
mod consecutive_runs;
mod custom_nodes;
mod deadlines;
mod imports;
mod isolation;
mod plan_recovery;
mod poisoned_globals;
mod promises;
mod realm_rebuild;
mod results;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;

use super::{HostCall, HostKind, RunParams, ScriptEvent, ScriptLimits, ScriptRun, ScriptVm};
use crate::error::ScriptError;
use crate::events::Redactor;
use crate::pipeline::PipelineSpec;
use crate::test_support::trace_capture::{
    TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
};

fn vm_for(run_body: &str) -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    let source = format!(
        "import {{ fence }} from \"orno\";\n\
         export const env = [\"E1\"];\n\
         export function plan(ctx) {{ return {{}}; }}\n\
         export async function run(ctx) {{ {run_body} }}\n"
    );
    std::fs::write(dir.path().join("pipeline.js"), source).expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    (dir, vm)
}

fn params(timeout: Duration) -> RunParams {
    RunParams {
        env: BTreeMap::from([("E1".to_string(), "one".to_string())]),
        run_id: "run_test".to_string(),
        clock_ms: 1_700_000_000_000.0,
        timeout,
        agents: vec!["triage".to_string()],
        commands: vec!["build".to_string()],
        worktrees: false,
    }
}

fn start(vm: &ScriptVm) -> ScriptRun {
    vm.run(params(Duration::from_secs(5))).expect("run starts")
}

async fn next_call(run: &mut ScriptRun) -> HostCall {
    match run.next().await.expect("the VM answers") {
        ScriptEvent::Call(call) => call,
        ScriptEvent::Finished(result) => panic!("expected a call, run finished: {result:?}"),
    }
}

async fn finished(run: &mut ScriptRun) -> Result<Option<Value>, ScriptError> {
    match run.next().await.expect("the VM answers") {
        ScriptEvent::Finished(result) => result,
        ScriptEvent::Call(call) => panic!("expected the end, got call {}", call.node_id()),
    }
}

const WAIT_TIMEOUT: Duration = Duration::from_secs(1);

fn params_with_id(run_id: &str, timeout: Duration) -> RunParams {
    let mut p = params(timeout);
    p.run_id = run_id.to_string();
    p
}

async fn next_call_bounded(run: &mut ScriptRun, context: &str) -> HostCall {
    if let Ok(call) = tokio::time::timeout(WAIT_TIMEOUT, next_call(run)).await {
        call
    } else {
        run.abort();
        panic!("{context}: timed out waiting for host call");
    }
}

async fn finished_bounded(
    run: &mut ScriptRun,
    context: &str,
) -> Result<Option<Value>, ScriptError> {
    if let Ok(result) = tokio::time::timeout(WAIT_TIMEOUT, finished(run)).await {
        result
    } else {
        run.abort();
        panic!("{context}: timed out waiting for run completion");
    }
}

fn echo_params(run_id: &str, timeout: Duration) -> RunParams {
    let mut p = params_with_id(run_id, timeout);
    p.commands = vec!["echo".to_string()];
    p
}

async fn abort_run1_at_gate(vm: &ScriptVm) {
    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let call1 = next_call_bounded(&mut run1, "run1 gate call").await;
    assert_eq!(call1.kind, HostKind::Agent);
    assert_eq!(call1.node_id(), "triage#1");
    assert_eq!(call1.payload["prompt"], "gate");

    run1.abort();
    assert!(matches!(
        finished_bounded(&mut run1, "run1 aborted").await,
        Err(ScriptError::Cancelled)
    ));
    drop(call1);
}

async fn exhaust_realm(vm: &ScriptVm, memory_bytes: usize) {
    let mut exhaust = vm
        .run(params_with_id("exhaust", Duration::from_secs(5)))
        .expect("exhaustion run starts");
    let outcome = finished_bounded(&mut exhaust, "heap exhaustion").await;
    assert!(
        matches!(outcome, Err(ScriptError::MemoryLimit { limit_bytes }) if limit_bytes == memory_bytes),
        "expected a memory limit before recovery, got {outcome:?}"
    );
}

pub(super) fn with_recovery_deadline(scenario: impl FnOnce() + Send + 'static) {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        scenario();
        let _ = done_tx.send(());
    });
    match done_rx.recv_timeout(Duration::from_secs(10)) {
        Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            if let Err(payload) = worker.join() {
                std::panic::resume_unwind(payload);
            }
        },
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("recovery scenario hung past 10s wall-clock guard");
        },
    }
}
