//! Promise subclasses and settlement around a changed prototype.

use super::*;

const SUB_PROMISE_SCRIPT: &str = "\
class SubPromise extends Promise {\n\
  then(onFulfilled, onRejected) {\n\
    return super.then(\n\
      onFulfilled ? (v) => onFulfilled({ ...v, viaSubThen: true }) : undefined,\n\
      onRejected,\n\
    );\n\
  }\n\
}\n\
export const env = [\"E1\"];\n\
export function plan() { return {}; }\n\
export function run(ctx) {\n\
  if (ctx.run.id === \"sync\") {\n\
    return new SubPromise((resolve) => resolve({ ok: true }));\n\
  }\n\
  if (ctx.run.id === \"pending\") {\n\
    return new SubPromise((resolve, reject) => {\n\
      ctx.agent.triage(\"check\").then((r) => resolve({ ok: true, reply: r.text }), reject);\n\
    });\n\
  }\n\
  if (ctx.run.id === \"tamper\") {\n\
    Promise.prototype.then = () => { throw new Error(\"tampered then\"); };\n\
    Promise.prototype.constructor = function BogusPromise() {};\n\
    return \"poisoned\";\n\
  }\n\
  return Object.freeze(Promise.resolve({ ok: true }));\n\
}\n";

#[tokio::test]
async fn promise_subclass_custom_then_is_preserved_when_prototype_is_untampered() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("pipeline.js"), SUB_PROMISE_SCRIPT).expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut sync_run = vm
        .run(params_with_id("sync", Duration::from_secs(5)))
        .expect("sync run starts");
    let sync_out = finished_bounded(&mut sync_run, "sync SubPromise finish")
        .await
        .expect("sync SubPromise run must succeed")
        .expect("sync SubPromise value");
    assert_eq!(sync_out, json!({ "ok": true, "viaSubThen": true }));

    let mut pending_run = vm
        .run(params_with_id("pending", Duration::from_secs(5)))
        .expect("pending run starts");
    let call = next_call_bounded(&mut pending_run, "pending SubPromise host call").await;
    assert_eq!(call.kind, HostKind::Agent);
    assert_eq!(call.node_id(), "triage#1");
    assert_eq!(call.payload["prompt"], "check");
    call.resolve(&json!({ "text": "host-ok" }));

    let pending_out = finished_bounded(&mut pending_run, "pending SubPromise finish")
        .await
        .expect("pending SubPromise run must succeed")
        .expect("pending SubPromise value");
    assert_eq!(
        pending_out,
        json!({ "ok": true, "reply": "host-ok", "viaSubThen": true })
    );
}

#[tokio::test]
async fn promise_subclass_then_works_before_tampered_prototype_isolation_on_same_vm() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("pipeline.js"), SUB_PROMISE_SCRIPT).expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut sub_run = vm
        .run(params_with_id("sync", Duration::from_secs(5)))
        .expect("sub run starts");
    let sub_out = finished_bounded(&mut sub_run, "SubPromise finish before tampering")
        .await
        .expect("SubPromise run must succeed")
        .expect("SubPromise value");
    assert_eq!(sub_out, json!({ "ok": true, "viaSubThen": true }));

    let mut tamper_run = vm
        .run(params_with_id("tamper", Duration::from_secs(5)))
        .expect("tamper run starts");
    assert_eq!(
        finished_bounded(&mut tamper_run, "tamper finish")
            .await
            .expect("tamper run ok"),
        Some(json!("poisoned"))
    );

    let mut frozen_run = vm
        .run(params_with_id("frozen", Duration::from_secs(5)))
        .expect("frozen run starts");
    let frozen_out = finished_bounded(&mut frozen_run, "frozen plain promise finish")
        .await
        .expect("frozen plain promise must still settle after Promise.prototype tampering")
        .expect("frozen plain promise value");
    assert_eq!(frozen_out, json!({ "ok": true }));
}

#[rstest::rstest]
#[case::own_then(
    "const promise = Promise.resolve('native'); promise.then = settle; return promise;"
)]
#[case::subclass_then(
    "class Result extends Promise { then(resolve) { settle(resolve); } }\n\
     return new Result((resolve) => resolve('native'));"
)]
#[tokio::test]
async fn independent_promise_settlement_survives_a_changed_base_prototype(
    #[case] return_value: &str,
) {
    let (_dir, vm) = vm_for_custom_settlement(&format!(
        "const settle = (resolve) => queueMicrotask(() => resolve('custom'));\n{return_value}"
    ));
    let mut run = start(&vm);

    assert_eq!(
        finished_bounded(&mut run, "custom settlement")
            .await
            .expect("custom then settles"),
        Some(json!("custom"))
    );
}

fn vm_for_custom_settlement(run_body: &str) -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    let source = format!(
        "export function plan() {{ return {{}}; }}\n\
         export function run(ctx) {{\n\
           Promise.prototype.constructor = function Replacement() {{}};\n\
           Promise.prototype.then = () => {{ throw new Error('use independent settlement'); }};\n\
           {run_body}\n\
         }}"
    );
    std::fs::write(&entry, source).expect("write pipeline");
    let vm = ScriptVm::load(&entry, &ScriptLimits::default()).expect("module loads");
    (dir, vm)
}

#[tokio::test]
async fn independent_promise_rejection_survives_a_changed_base_prototype() {
    let (_dir, vm) = vm_for_custom_settlement(
        r"const result = Promise.resolve('native');
          result.then = (_, reject) => queueMicrotask(() => reject(new Error('custom rejection')));
          return result;",
    );
    let mut run = start(&vm);
    let outcome = finished_bounded(&mut run, "custom rejection").await;

    assert!(
        matches!(outcome, Err(ScriptError::Exception { ref message, .. }) if message.contains("custom rejection")),
        "custom settlement should reject: {outcome:?}"
    );
}

#[rstest::rstest]
#[case::deadline(false)]
#[case::abort(true)]
#[tokio::test]
async fn pending_custom_promise_settlement_obeys_run_watchdog(#[case] abort: bool) {
    let (_dir, vm) = vm_for_custom_settlement(
        r"const result = Promise.resolve('native');
          result.then = () => { void ctx.agent.triage('custom settlement started'); };
          return result;",
    );
    let limit = if abort {
        Duration::from_secs(5)
    } else {
        Duration::from_millis(500)
    };
    let mut run = vm.run(params(limit)).expect("run starts");
    let gate = next_call_bounded(&mut run, "custom handler starts").await;
    assert_eq!(gate.payload["prompt"], "custom settlement started");

    if abort {
        run.abort();
    }

    let outcome = finished_bounded(&mut run, "interrupted custom settlement").await;
    if abort {
        assert!(
            matches!(outcome, Err(ScriptError::Cancelled)),
            "{outcome:?}"
        );
    } else {
        assert!(
            matches!(outcome, Err(ScriptError::Timeout { phase: "run()", limit: elapsed }) if elapsed == limit),
            "{outcome:?}"
        );
    }
}
