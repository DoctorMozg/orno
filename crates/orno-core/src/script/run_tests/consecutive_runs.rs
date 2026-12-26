//! One VM used for several runs, including after an abort.

use super::*;

#[tokio::test]
async fn sequential_runs_reset_per_name_node_ids_to_one() {
    let (_dir, vm) =
        vm_for("const r = await ctx.agent.triage(ctx.run.id); return { got: r.text };");

    let mut run1 = vm
        .run(params_with_id("run_1", Duration::from_secs(5)))
        .expect("run 1 starts");
    let call1 = next_call_bounded(&mut run1, "run 1 call").await;
    assert_eq!(call1.node_id(), "triage#1");
    call1.resolve(&json!({ "text": "first" }));
    assert_eq!(
        finished_bounded(&mut run1, "run 1 finish")
            .await
            .expect("run 1 ok"),
        Some(json!({ "got": "first" }))
    );

    let mut run2 = vm
        .run(params_with_id("run_2", Duration::from_secs(5)))
        .expect("run 2 starts");
    let call2 = next_call_bounded(&mut run2, "run 2 call").await;
    assert_eq!(call2.node_id(), "triage#1");
    call2.resolve(&json!({ "text": "second" }));
    assert_eq!(
        finished_bounded(&mut run2, "run 2 finish")
            .await
            .expect("run 2 ok"),
        Some(json!({ "got": "second" }))
    );
}

#[tokio::test]
async fn aborting_and_dropping_retained_unconsumed_run1_handle_does_not_cancel_run2() {
    let (_dir, vm) =
        vm_for("const r = await ctx.agent.triage(ctx.run.id); return { got: r.text };");

    let mut run1 = vm
        .run(params_with_id("run_1", Duration::from_secs(5)))
        .expect("run 1 starts");
    let call1 = next_call_bounded(&mut run1, "run 1 call").await;
    assert_eq!(call1.node_id(), "triage#1");
    call1.resolve(&json!({ "text": "from-run-1" }));

    // Intentionally leave `run1`'s `ScriptEvent::Finished` unconsumed so
    // `run1.finished` remains `false` when we start run 2.
    let mut run2 = vm
        .run(params_with_id("run_2", Duration::from_secs(5)))
        .expect("run 2 starts");
    let call2 = next_call_bounded(&mut run2, "run 2 call").await;
    assert!(
        call2.node_id().starts_with("triage#"),
        "{}",
        call2.node_id()
    );
    assert_eq!(call2.payload["prompt"], "run_2");

    run1.abort();
    drop(run1);

    call2.resolve(&json!({ "text": "from-run-2" }));
    assert_eq!(
        finished_bounded(&mut run2, "run 2 finish")
            .await
            .expect("run 2 must remain uncancelled"),
        Some(json!({ "got": "from-run-2" }))
    );
}

#[tokio::test]
async fn dropping_retained_unconsumed_run1_handle_without_abort_does_not_cancel_run2() {
    let (_dir, vm) =
        vm_for("const r = await ctx.agent.triage(ctx.run.id); return { got: r.text };");

    let mut run1 = vm
        .run(params_with_id("run_1", Duration::from_secs(5)))
        .expect("run 1 starts");
    let call1 = next_call_bounded(&mut run1, "run 1 call").await;
    assert_eq!(call1.payload["prompt"], "run_1");
    call1.resolve(&json!({ "text": "from-run-1" }));

    // Leave `run1`'s `ScriptEvent::Finished` unconsumed so dropping `run1`
    // exercises `Drop` without an explicit `abort()` call while `run2` runs.
    let mut run2 = vm
        .run(params_with_id("run_2", Duration::from_secs(5)))
        .expect("run 2 starts");
    let call2 = next_call_bounded(&mut run2, "run 2 call").await;
    assert!(
        call2.node_id().starts_with("triage#"),
        "{}",
        call2.node_id()
    );
    assert_eq!(call2.payload["prompt"], "run_2");

    drop(run1);

    call2.resolve(&json!({ "text": "from-run-2" }));
    assert_eq!(
        finished_bounded(&mut run2, "run 2 finish")
            .await
            .expect("run 2 must remain uncancelled"),
        Some(json!({ "got": "from-run-2" }))
    );
}

#[tokio::test]
async fn stale_reply_and_abort_from_aborted_run1_do_not_affect_run2() {
    let (_dir, vm) =
        vm_for("const r = await ctx.agent.triage(ctx.run.id); return { got: r.text };");

    let mut run1 = vm
        .run(params_with_id("run_1", Duration::from_secs(5)))
        .expect("run 1 starts");
    let call1 = next_call_bounded(&mut run1, "run 1 call").await;
    assert_eq!(call1.node_id(), "triage#1");

    run1.abort();
    assert!(matches!(
        finished_bounded(&mut run1, "run 1 aborted").await,
        Err(ScriptError::Cancelled)
    ));

    let mut run2 = vm
        .run(params_with_id("run_2", Duration::from_secs(5)))
        .expect("run 2 starts");
    let call2 = next_call_bounded(&mut run2, "run 2 call").await;
    assert!(
        call2.node_id().starts_with("triage#"),
        "{}",
        call2.node_id()
    );
    assert_eq!(call2.payload["prompt"], "run_2");

    call1.resolve(&json!({ "text": "STALE-FROM-RUN-1" }));
    run1.abort();
    drop(run1);

    call2.resolve(&json!({ "text": "FRESH-FROM-RUN-2" }));
    assert_eq!(
        finished_bounded(&mut run2, "run 2 finish")
            .await
            .expect("run 2 must ignore stale run 1 reply and abort"),
        Some(json!({ "got": "FRESH-FROM-RUN-2" }))
    );
}

#[tokio::test]
async fn unconsumed_aborted_run1_with_unanswered_call_drop_and_late_reply_does_not_affect_run2() {
    let (_dir, vm) =
        vm_for("const r = await ctx.agent.triage(ctx.run.id); return { got: r.text };");

    let mut run1 = vm
        .run(params_with_id("run_1", Duration::from_secs(5)))
        .expect("run 1 starts");
    let call1 = next_call_bounded(&mut run1, "run 1 call").await;
    assert_eq!(call1.node_id(), "triage#1");
    assert_eq!(call1.payload["prompt"], "run_1");

    // Abort run 1 without consuming its terminal `ScriptEvent::Finished` and
    // leave `call1` unanswered so `run1.finished` remains `false`.
    run1.abort();

    let mut run2 = vm
        .run(params_with_id("run_2", Duration::from_secs(5)))
        .expect("run 2 starts");
    let call2 = next_call_bounded(&mut run2, "run 2 call").await;
    assert_eq!(call2.node_id(), "triage#1");
    assert_eq!(call2.payload["prompt"], "run_2");

    run1.abort();
    drop(run1);
    call1.resolve(&json!({ "text": "LATE-FROM-RUN-1" }));

    call2.resolve(&json!({ "text": "FRESH-FROM-RUN-2" }));
    assert_eq!(
        finished_bounded(&mut run2, "run 2 finish")
            .await
            .expect("run 2 must remain uncancelled and ignore late reply from run 1"),
        Some(json!({ "got": "FRESH-FROM-RUN-2" }))
    );
}

#[tokio::test]
async fn active_run_abort_interrupts_busy_loop_and_leaves_vm_reusable() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"busy\") { while (true) {} }\n\
         const r = await ctx.agent.triage(ctx.run.id);\n\
         return { ok: r.text };",
    );

    let mut run1 = vm
        .run(params_with_id("busy", Duration::from_secs(5)))
        .expect("busy run starts");
    tokio::time::sleep(Duration::from_millis(50)).await;
    run1.abort();
    assert!(matches!(
        finished_bounded(&mut run1, "busy run aborted").await,
        Err(ScriptError::Cancelled)
    ));

    let mut run2 = vm
        .run(params_with_id("reuse", Duration::from_secs(5)))
        .expect("reuse run starts");
    let call2 = next_call_bounded(&mut run2, "reuse run call").await;
    assert_eq!(call2.node_id(), "triage#1");
    assert_eq!(call2.payload["prompt"], "reuse");
    call2.resolve(&json!({ "text": "reuse-ok" }));
    assert_eq!(
        finished_bounded(&mut run2, "reuse run finish")
            .await
            .expect("VM must remain reusable after active run.abort()"),
        Some(json!({ "ok": "reuse-ok" }))
    );
}

#[tokio::test]
async fn vm_wide_cancel_remains_terminal_for_subsequent_runs() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"first\") { while (true) {} }\n\
         return { ok: true };",
    );

    let mut run1 = vm
        .run(params_with_id("first", Duration::from_secs(5)))
        .expect("first run starts");
    tokio::time::sleep(Duration::from_millis(50)).await;
    vm.cancel();
    assert!(matches!(
        finished_bounded(&mut run1, "first run vm-cancelled").await,
        Err(ScriptError::Cancelled)
    ));

    let mut run2 = vm
        .run(params_with_id("second", Duration::from_secs(5)))
        .expect("second run starts");
    assert!(matches!(
        finished_bounded(&mut run2, "second run after vm.cancel()").await,
        Err(ScriptError::Cancelled)
    ));
}

fn retained_ctx_vm() -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "export function plan() { return {}; }\n\
         let savedCtx;\n\
         export async function run(ctx) {\n\
           if (ctx.run.id === \"run1\") {\n\
             savedCtx = ctx;\n\
             return await ctx.cmd.echo([\"run1\"]);\n\
           }\n\
           let staleError = null;\n\
           try {\n\
             await savedCtx.cmd.echo([\"stale\"]);\n\
           } catch (e) {\n\
             staleError = e instanceof Error ? e.message : String(e);\n\
           }\n\
           const fresh = await ctx.cmd.echo([\"run2\"]);\n\
           return { staleError, fresh };\n\
         }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    (dir, vm)
}

async fn assert_run2_rejects_retained_ctx(vm: &ScriptVm) {
    let mut run2 = vm
        .run(echo_params("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let call2 = next_call_bounded(&mut run2, "run2 call").await;
    assert_eq!(call2.kind, HostKind::Cmd);
    assert_eq!(call2.node_id(), "echo#1");
    assert_eq!(call2.payload["args"], json!(["run2"]));
    call2.resolve(&json!("r2"));

    let result = finished_bounded(&mut run2, "run2 finish")
        .await
        .expect("run2 ok")
        .expect("run2 value");
    assert_eq!(result["fresh"], json!("r2"));
    let stale_error = result["staleError"]
        .as_str()
        .expect("stale savedCtx.cmd.echo must reject with an error");
    assert!(!stale_error.is_empty(), "{result}");
}

#[tokio::test]
async fn leftover_microtask_after_run_abort_does_not_leak_into_next_run() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"run1\") {\n\
           Promise.resolve()\n\
             .then(() => Promise.resolve())\n\
             .then(() => ctx.cmd.echo([\"leaked-from-run1\"]));\n\
           ctx.cmd.echo([\"gate\"]);\n\
           while (true) {}\n\
         }\n\
         return await ctx.cmd.echo([\"from-run2\"]);",
    );

    let mut run1 = vm
        .run(echo_params("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let gate = next_call_bounded(&mut run1, "run1 gate call").await;
    assert_eq!(gate.kind, HostKind::Cmd);
    assert_eq!(gate.node_id(), "echo#1");
    assert_eq!(gate.payload["args"], json!(["gate"]));

    run1.abort();
    assert!(matches!(
        finished_bounded(&mut run1, "run1 aborted").await,
        Err(ScriptError::Cancelled)
    ));
    drop(gate);

    let mut run2 = vm
        .run(echo_params("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let call2 = next_call_bounded(&mut run2, "run2 call").await;
    assert_eq!(call2.kind, HostKind::Cmd);
    assert_eq!(call2.node_id(), "echo#1");
    assert_eq!(call2.payload["args"], json!(["from-run2"]));
    call2.resolve(&json!({ "reply": "run2-ok" }));

    assert_eq!(
        finished_bounded(&mut run2, "run2 finish")
            .await
            .expect("run2 must finish cleanly without leaked microtask calls"),
        Some(json!({ "reply": "run2-ok" }))
    );
}

#[tokio::test]
async fn retained_module_scope_ctx_from_completed_run_rejects_in_next_run() {
    let (_dir, vm) = retained_ctx_vm();

    let mut run1 = vm
        .run(echo_params("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let call1 = next_call_bounded(&mut run1, "run1 call").await;
    assert_eq!(call1.node_id(), "echo#1");
    assert_eq!(call1.payload["args"], json!(["run1"]));
    call1.resolve(&json!("r1"));
    assert_eq!(
        finished_bounded(&mut run1, "run1 finish")
            .await
            .expect("run1 ok"),
        Some(json!("r1"))
    );

    assert_run2_rejects_retained_ctx(&vm).await;
}

#[tokio::test]
async fn retained_module_scope_ctx_from_aborted_run_rejects_in_next_run() {
    let (_dir, vm) = retained_ctx_vm();

    let mut run1 = vm
        .run(echo_params("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let call1 = next_call_bounded(&mut run1, "run1 call").await;
    assert_eq!(call1.node_id(), "echo#1");
    assert_eq!(call1.payload["args"], json!(["run1"]));

    run1.abort();
    assert!(matches!(
        finished_bounded(&mut run1, "run1 aborted").await,
        Err(ScriptError::Cancelled)
    ));
    drop(call1);

    assert_run2_rejects_retained_ctx(&vm).await;
}

#[test]
fn cancelled_vm_rejects_plan_deterministically() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "export function plan() { return []; }\n\
         export async function run() { return \"ok\"; }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    vm.cancel();

    let err = vm
        .plan(BTreeMap::new())
        .expect_err("cancelled VM must reject plan()");
    assert!(matches!(err, ScriptError::Cancelled), "got {err:?}");
}
