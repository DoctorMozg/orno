//! Rebuilding a dirty realm, and the startup snapshot it uses.

use super::*;

#[tokio::test]
async fn cleanup_bound_exhaustion_preserves_vm_reuse() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"run1\") {\n\
           const h = {};\n\
           const p = new Proxy(() => {}, h);\n\
           h.apply = queueMicrotask.bind(null, p);\n\
           for (let i = 0; i < 16384; i++) {\n\
             queueMicrotask(p);\n\
           }\n\
           await ctx.agent.triage(\"gate\");\n\
           return \"unreachable\";\n\
         }\n\
         const r = await ctx.agent.triage(ctx.run.id);\n\
         return { ok: r.text };",
    );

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

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let call2 = next_call_bounded(&mut run2, "run2 call").await;
    assert_eq!(call2.kind, HostKind::Agent);
    assert_eq!(call2.node_id(), "triage#1");
    assert_eq!(call2.payload["prompt"], "run2");
    call2.resolve(&json!({ "text": "run2-ok" }));
    assert_eq!(
        finished_bounded(&mut run2, "run2 finish")
            .await
            .expect("VM must stay reusable after drain bound exhaustion"),
        Some(json!({ "ok": "run2-ok" }))
    );
}

#[tokio::test]
async fn abandoned_microtask_backlog_rebuilds_before_the_next_run() {
    let (_dir, vm) = vm_for(
        "const state = globalThis.retiredState ??= { count: 0 };\n\
         if (ctx.run.id === 'retired') {\n\
           state.count = 1;\n\
           for (let i = 0; i < 16_384; i++) {\n\
             queueMicrotask(() => { state.count++; });\n\
           }\n\
           ctx.agent.triage('backlog queued');\n\
           while (true) {}\n\
         }\n\
         return state.count;",
    );
    let mut retired = vm
        .run(params_with_id("retired", Duration::from_secs(5)))
        .expect("retiring run starts");
    let gate = next_call_bounded(&mut retired, "backlog is queued").await;
    assert_eq!(gate.payload["prompt"], "backlog queued");
    retired.abort();
    assert!(matches!(
        finished_bounded(&mut retired, "retirement completes with a backlog").await,
        Err(ScriptError::Cancelled)
    ));

    let mut next = start(&vm);
    assert_eq!(
        finished_bounded(&mut next, "run on the recovered realm")
            .await
            .expect("the VM recovers"),
        Some(json!(0))
    );
}

enum HelperDiskMutation {
    Overwrite,
    Delete,
}

fn setup_cached_helper_vm() -> (TempDir, std::path::PathBuf, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    let helper_path = dir.path().join("helper.js");
    std::fs::write(&helper_path, "export const tag = \"v1\";\n").expect("write helper");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "import { tag } from \"./helper.js\";\n\
         export const env = [\"E1\"];\n\
         export function plan() { return { tag }; }\n\
         export async function run(ctx) {\n\
           if (ctx.run.id === \"run1\") {\n\
             const h = {};\n\
             const p = new Proxy(() => {}, h);\n\
             h.apply = queueMicrotask.bind(null, p);\n\
             for (let i = 0; i < 16384; i++) {\n\
               queueMicrotask(p);\n\
             }\n\
             await ctx.agent.triage(\"gate\");\n\
             return \"unreachable\";\n\
           }\n\
           const r = await ctx.agent.triage(ctx.run.id);\n\
           return { tag, ok: r.text };\n\
         }\n",
    )
    .expect("write pipeline");

    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    (dir, helper_path, vm)
}

async fn assert_dirty_rebuild_replays_initial_helper(mutation: HelperDiskMutation) {
    let (_dir, helper_path, vm) = setup_cached_helper_vm();
    let plan_env = BTreeMap::from([("E1".to_string(), "one".to_string())]);
    assert_eq!(
        vm.plan(plan_env.clone()).expect("initial plan ok"),
        json!({ "tag": "v1" })
    );

    match mutation {
        HelperDiskMutation::Overwrite => {
            std::fs::write(&helper_path, "export const tag = \"tampered\";\n")
                .expect("overwrite helper");
        },
        HelperDiskMutation::Delete => {
            std::fs::remove_file(&helper_path).expect("delete helper");
        },
    }

    abort_run1_at_gate(&vm).await;

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let call2 = next_call_bounded(&mut run2, "run2 call after rebuild").await;
    assert_eq!(call2.kind, HostKind::Agent);
    assert_eq!(call2.node_id(), "triage#1");
    assert_eq!(call2.payload["prompt"], "run2");
    call2.resolve(&json!({ "text": "run2-ok" }));

    let out2 = finished_bounded(&mut run2, "run2 finish after rebuild")
        .await
        .expect("run2 must succeed with cached initial helper")
        .expect("run2 value");
    assert_eq!(out2["tag"], json!("v1"));
    assert_eq!(out2["ok"], json!("run2-ok"));
    assert_eq!(
        vm.plan(plan_env)
            .expect("plan() after rebuild must replay initial helper"),
        json!({ "tag": "v1" })
    );
}

#[tokio::test]
async fn dirty_realm_rebuild_replays_cached_helper_after_disk_overwrite() {
    assert_dirty_rebuild_replays_initial_helper(HelperDiskMutation::Overwrite).await;
}

#[tokio::test]
async fn dirty_realm_rebuild_replays_cached_helper_after_disk_deletion() {
    assert_dirty_rebuild_replays_initial_helper(HelperDiskMutation::Delete).await;
}

#[test]
fn startup_snapshot_rejects_aggregate_module_source_bytes() {
    let dir = TempDir::new().expect("tempdir");
    let source = format!("/*{}*/\nexport const tag = 1;", "x".repeat(768 * 1024));
    for helper in ["a.js", "b.js"] {
        std::fs::write(dir.path().join(helper), &source).expect("write helper");
    }
    let entry = dir.path().join("pipeline.js");
    let limits = ScriptLimits {
        memory_bytes: 1024 * 1024,
        ..ScriptLimits::default()
    };
    let single = "import { tag } from './a.js'; export function plan() { return { tag }; }";
    std::fs::write(&entry, single).expect("write single-helper pipeline");
    let vm = ScriptVm::load(&entry, &limits).expect("one helper fits the startup snapshot");
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plan ok"),
        json!({ "tag": 1 })
    );
    drop(vm);

    std::fs::write(&entry, format!("import './b.js'; {single}")).expect("write both imports");
    let error = ScriptVm::load(&entry, &limits)
        .err()
        .expect("both inputs together exceed the startup snapshot budget");
    let message = error.to_string();
    assert!(
        message.contains("initialization snapshot") && message.contains("bytes"),
        "{error:?}"
    );
}

#[test]
fn startup_snapshot_rejects_aggregate_file_payload_bytes() {
    with_recovery_deadline(check_aggregate_file_payload_bytes);
}

fn check_aggregate_file_payload_bytes() {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    let payload = "x".repeat(192 * 1024);
    for i in 0..6 {
        std::fs::write(dir.path().join(format!("input-{i}.txt")), &payload).expect("write input");
    }
    let limits = ScriptLimits {
        memory_bytes: 1024 * 1024,
        ..ScriptLimits::default()
    };
    let pipeline = |inputs| {
        format!(
            r"import {{ file }} from 'orno';
              let bytes = 0;
              for (let i = 0; i < {inputs}; i++) bytes += file('input-' + i + '.txt').length;
              export function plan() {{ return {{ bytes }}; }}"
        )
    };
    std::fs::write(&entry, pipeline(1)).expect("write one-input pipeline");
    let vm = ScriptVm::load(&entry, &limits).expect("one payload fits the startup snapshot");
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plan reports the read"),
        json!({ "bytes": payload.len() })
    );
    drop(vm);

    std::fs::write(&entry, pipeline(6)).expect("write all-input pipeline");
    let error = ScriptVm::load(&entry, &limits)
        .err()
        .expect("six individually allowed payloads exceed the aggregate byte limit");
    let message = error.to_string();
    assert!(
        message.contains("initialization snapshot") && message.contains("bytes"),
        "{error:?}"
    );
}

#[test]
fn startup_snapshot_rejects_aggregate_file_read_keys() {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    for i in 0..4097 {
        std::fs::write(dir.path().join(format!("input-{i}.txt")), "").expect("write input");
    }
    std::fs::write(
        &entry,
        "import { file } from 'orno';\n\
         for (let i = 0; i < 4097; i++) file(`input-${i}.txt`);\n\
         export function plan() { return {}; }",
    )
    .expect("write pipeline");

    let error = ScriptVm::load(&entry, &ScriptLimits::default())
        .err()
        .expect("many distinct reads exceed the startup snapshot entry limit");
    let message = error.to_string();
    assert!(
        message.contains("initialization snapshot") && message.contains("entries"),
        "{error:?}"
    );
}

#[tokio::test]
async fn dirty_realm_rebuild_replays_startup_file_reads_and_keeps_run_reads_live() {
    let dir = TempDir::new().expect("tempdir");
    let input = dir.path().join("input.txt");
    let helper_input = dir.path().join("helper.json");
    std::fs::write(&input, "original").expect("write initial input");
    std::fs::write(&helper_input, r#"{"tag":"helper"}"#).expect("write helper input");
    std::fs::write(
        dir.path().join("helper.js"),
        "import { file } from 'orno'; export const tag = file.json('helper.json').tag;",
    )
    .expect("write helper");
    let entry = dir.path().join("pipeline.js");
    std::fs::write(
        &entry,
        "import { file } from 'orno';\n\
         import { tag } from './helper.js';\n\
         const startup = file('input.txt');\n\
         const retained = [];\n\
         export function plan() { return { startup, tag, count: retained.length }; }\n\
         export async function run(ctx) {\n\
           if (ctx.run.id === 'exhaust') {\n\
             while (true) retained.push(new ArrayBuffer(16 * 1024));\n\
           }\n\
           return { startup, live: file('input.txt') };\n\
         }",
    )
    .expect("write pipeline");
    let memory_bytes = 2 * 1024 * 1024;
    let limits = ScriptLimits {
        memory_bytes,
        ..ScriptLimits::default()
    };
    let vm = ScriptVm::load(&entry, &limits).expect("module loads");
    std::fs::write(&input, "updated").expect("change file after load");
    std::fs::remove_file(&helper_input).expect("delete the helper's input after load");

    let mut exhaust = vm
        .run(params_with_id("exhaust", Duration::from_secs(5)))
        .expect("exhaustion run starts");
    assert!(matches!(
        finished_bounded(&mut exhaust, "exhausted run").await,
        Err(ScriptError::MemoryLimit { limit_bytes }) if limit_bytes == memory_bytes
    ));

    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plan on the rebuilt realm"),
        json!({ "startup": "original", "tag": "helper", "count": 0 })
    );
    let mut next = start(&vm);
    assert_eq!(
        finished_bounded(&mut next, "live read after recovery")
            .await
            .expect("the VM recovers"),
        Some(json!({ "startup": "original", "live": "updated" }))
    );
}

#[tokio::test]
async fn successful_near_limit_run_preserves_retained_module_state() {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    std::fs::write(
        &entry,
        "let retained;\n\
         export function plan() { return { retained: retained?.byteLength }; }\n\
         export async function run(ctx) {\n\
           if (ctx.run.id === 'allocate') retained = new ArrayBuffer(1784 * 1024);\n\
           return retained?.byteLength;\n\
         }",
    )
    .expect("write pipeline");
    let limits = ScriptLimits {
        memory_bytes: 2 * 1024 * 1024,
        ..ScriptLimits::default()
    };
    let vm = ScriptVm::load(&entry, &limits).expect("module loads");
    let bytes = json!(1784 * 1024);

    let mut allocate = vm
        .run(params_with_id("allocate", Duration::from_secs(5)))
        .expect("allocation run starts");
    assert_eq!(
        finished_bounded(&mut allocate, "valid near-limit run")
            .await
            .expect("allocation fits within budget"),
        Some(bytes.clone())
    );
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plan on the same realm"),
        json!({ "retained": bytes })
    );
    let mut next = start(&vm);
    assert_eq!(
        finished_bounded(&mut next, "run with retained state")
            .await
            .expect("the VM remains usable"),
        Some(bytes)
    );
}

#[tokio::test]
async fn module_scope_oom_retention_triggers_dirty_realm_rebuild_and_clean_reuse() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "const retained = [];\n\
         export function plan() {\n\
           return { ok: true, retainedLen: retained.length };\n\
         }\n\
         export async function run(ctx) {\n\
           if (ctx.run.id === \"run1\") {\n\
             while (true) {\n\
               retained.push(\"x\".repeat(16 * 1024));\n\
             }\n\
           }\n\
           const r = await ctx.agent.triage(ctx.run.id);\n\
           return { ok: true, retainedLen: retained.length, reply: r.text };\n\
         }\n",
    )
    .expect("write pipeline");

    let memory_bytes = 2 * 1024 * 1024;
    let limits = ScriptLimits {
        memory_bytes,
        ..ScriptLimits::default()
    };
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &limits).expect("module loads");

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    match finished_bounded(&mut run1, "run1 module-scope OOM")
        .await
        .expect_err("run1 must fail with MemoryLimit")
    {
        ScriptError::MemoryLimit { limit_bytes } => {
            assert_eq!(limit_bytes, memory_bytes);
        },
        other => panic!("expected MemoryLimit({memory_bytes}), got {other:?}"),
    }

    let plan_val = vm
        .plan(BTreeMap::new())
        .expect("plan() must succeed cleanly after OOM realm rebuild");
    assert_eq!(plan_val, json!({ "ok": true, "retainedLen": 0 }));

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let call2 = next_call_bounded(&mut run2, "run2 call after OOM rebuild").await;
    assert_eq!(call2.kind, HostKind::Agent);
    assert_eq!(call2.node_id(), "triage#1");
    assert_eq!(call2.payload["prompt"], "run2");
    call2.resolve(&json!({ "text": "reuse-ok" }));

    let out2 = finished_bounded(&mut run2, "run2 finish after OOM rebuild")
        .await
        .expect("run2 must succeed cleanly after OOM realm rebuild")
        .expect("run2 value");
    assert_eq!(
        out2,
        json!({ "ok": true, "retainedLen": 0, "reply": "reuse-ok" })
    );
}

#[rstest::rstest]
#[case::user_error("throw new Error('provider says out of memory');", false)]
#[case::module_resolution("await import('./out of memory.js');", true)]
#[tokio::test]
async fn ordinary_run_failure_preserves_healthy_state(
    #[case] failure: &str,
    #[case] module_resolution: bool,
) {
    let (_dir, vm) = vm_for(&format!(
        "const count = globalThis.cleanRunCount = (globalThis.cleanRunCount ?? 0) + 1;\n\
         if (ctx.run.id === 'failure') {{ {failure} }}\n\
         return count;",
    ));
    let mut initial = start(&vm);
    assert_eq!(
        finished_bounded(&mut initial, "initial run")
            .await
            .expect("initial run succeeds"),
        Some(json!(1))
    );

    let mut failure_run = vm
        .run(params_with_id("failure", Duration::from_secs(5)))
        .expect("failing run starts");
    let error = finished_bounded(&mut failure_run, "ordinary run failure")
        .await
        .expect_err("run fails");
    match error {
        ScriptError::ModuleRejected { specifier, .. } if module_resolution => {
            assert_eq!(specifier, "./out of memory.js");
        },
        ScriptError::Exception { message, .. } if !module_resolution => {
            assert!(message.contains("provider says out of memory"), "{message}");
        },
        other => panic!("unexpected run error: {other:?}"),
    }

    let mut next = start(&vm);
    assert_eq!(
        finished_bounded(&mut next, "run after an ordinary error")
            .await
            .expect("healthy VM remains usable"),
        Some(json!(3))
    );
}
