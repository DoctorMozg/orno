//! Deadlines, aborts and scripts that never answer.

use super::*;

#[tokio::test]
async fn a_busy_loop_is_interrupted_at_the_run_deadline() {
    let (_dir, vm) = vm_for("while (true) {}");
    let mut run = vm.run(params(Duration::from_millis(200))).expect("starts");

    match finished(&mut run).await.expect_err("deadline") {
        ScriptError::Timeout { phase, limit } => {
            assert_eq!(phase, "run()");
            assert_eq!(limit, Duration::from_millis(200));
        },
        other => panic!("expected Timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn aborting_stops_a_script_that_waits_for_a_call() {
    let (_dir, vm) = vm_for("await ctx.agent.triage(\"x\");");
    let mut run = start(&vm);
    let pending = next_call(&mut run).await;

    run.abort();

    assert!(matches!(
        finished(&mut run).await,
        Err(ScriptError::Cancelled)
    ));
    drop(pending);
}

#[tokio::test]
async fn dropping_the_vm_with_an_unanswered_call_does_not_hang() {
    let (_dir, vm) = vm_for("await ctx.agent.triage(\"x\");");
    let mut run = start(&vm);
    let pending = next_call(&mut run).await;

    drop(vm);

    drop(pending);
    drop(run);
}

#[tokio::test]
async fn a_pipeline_without_run_fails_the_run_not_the_load() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "export function plan() { return {}; }\n",
    )
    .expect("write");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("plan-only module loads");
    let mut run = start(&vm);

    assert!(matches!(
        finished(&mut run).await,
        Err(ScriptError::MissingExport { name: "run" })
    ));
}

#[tokio::test]
async fn idle_pending_promise_times_out_at_run_deadline() {
    let (_dir, vm) = vm_for("await new Promise(() => {});");
    let limit = Duration::from_millis(150);
    let mut run = vm.run(params(limit)).expect("starts");

    match finished_bounded(&mut run, "idle promise timeout")
        .await
        .expect_err("idle promise must time out")
    {
        ScriptError::Timeout {
            phase,
            limit: actual,
        } => {
            assert_eq!(phase, "run()");
            assert_eq!(actual, limit);
        },
        other => panic!("expected Timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn unanswered_host_call_times_out_at_run_deadline() {
    let (_dir, vm) = vm_for("await ctx.agent.triage(\"x\");");
    let limit = Duration::from_millis(150);
    let mut run = vm.run(params(limit)).expect("starts");
    let pending = next_call_bounded(&mut run, "unanswered host call dispatch").await;

    match finished_bounded(&mut run, "unanswered host call timeout")
        .await
        .expect_err("unanswered host call must time out")
    {
        ScriptError::Timeout {
            phase,
            limit: actual,
        } => {
            assert_eq!(phase, "run()");
            assert_eq!(actual, limit);
        },
        other => panic!("expected Timeout, got {other:?}"),
    }
    drop(pending);
}
