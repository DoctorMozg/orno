//! The VM side of `run()`: calls out, promises, limits. What the host does
//! with a call is tested in `execution::script_run`.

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

#[tokio::test]
async fn a_call_resolves_with_what_the_host_answers() {
    let (_dir, vm) = vm_for("const r = await ctx.agent.triage(\"hello\"); return { got: r.text };");
    let mut run = start(&vm);

    let call = next_call(&mut run).await;
    assert_eq!(call.kind, HostKind::Agent);
    assert_eq!(call.node_id(), "triage#1");
    assert_eq!(call.payload["prompt"], "hello");
    call.resolve(&json!({ "text": "hi" }));

    assert_eq!(
        finished(&mut run).await.expect("run ok"),
        Some(json!({ "got": "hi" }))
    );
}

#[tokio::test]
async fn a_rejection_is_an_orno_error_with_its_detail() {
    let (_dir, vm) = vm_for(
        "try { await ctx.cmd.build([\"x\"]); } catch (e) { \
         return { name: e.name, kind: e.kind, code: e.exit_code, isError: e instanceof Error, \
         message: e.message }; }",
    );
    let mut run = start(&vm);

    let call = next_call(&mut run).await;
    assert_eq!(call.kind, HostKind::Cmd);
    assert_eq!(call.payload["args"], json!(["x"]));
    call.reject(&json!({ "kind": "executor_error", "message": "boom", "exit_code": 3 }));

    assert_eq!(
        finished(&mut run).await.expect("run ok"),
        Some(json!({
            "name": "OrnoError", "kind": "executor_error", "code": 3,
            "isError": true, "message": "boom"
        }))
    );
}

#[tokio::test]
async fn call_ids_count_per_name_in_js_order_even_under_promise_all() {
    let (_dir, vm) = vm_for(
        "await Promise.all([ctx.agent.triage(\"a\"), ctx.cmd.build([]), ctx.agent.triage(\"b\")]);",
    );
    let mut run = start(&vm);

    let first = next_call(&mut run).await;
    let second = next_call(&mut run).await;
    let third = next_call(&mut run).await;
    assert_eq!(
        [first.node_id(), second.node_id(), third.node_id()],
        ["triage#1", "build#1", "triage#2"]
    );
    for call in [third, first, second] {
        call.resolve(&json!(null));
    }
    assert_eq!(finished(&mut run).await.expect("run ok"), None);
}

#[tokio::test]
async fn an_unknown_agent_is_a_type_error_at_call_time() {
    let (_dir, vm) =
        vm_for("try { await ctx.agent.ghost(\"x\"); } catch (e) { return [e.name, e.message]; }");
    let mut run = start(&vm);

    let result = finished(&mut run).await.expect("run ok").expect("a value");
    assert_eq!(result[0], "TypeError");
    let message = result[1].as_str().expect("message");
    assert!(
        message.contains("ghost") && message.contains("triage"),
        "{message}"
    );
}

#[tokio::test]
async fn bad_arguments_reject_before_anything_is_dispatched() {
    let (_dir, vm) = vm_for(
        "const bad = []; \
         for (const f of [() => ctx.agent.triage(42), () => ctx.agent.triage(\"x\", { nope: 1 }), \
           () => ctx.agent.triage(\"x\", { timeout_secs: 0 }), () => ctx.cmd.build(\"ls\"), \
           () => ctx.cmd.build([], { env: { A: 1 } }), () => ctx.agent.triage(\"x\", { input: () => 1 })]) { \
           try { await f(); bad.push(\"no throw\"); } catch (e) { bad.push(e.name); } } \
         return bad;",
    );
    let mut run = start(&vm);

    assert_eq!(
        finished(&mut run).await.expect("run ok"),
        Some(Value::Array(vec![json!("TypeError"); 6]))
    );
}

#[rstest::rstest]
#[case::number("5")]
#[case::bogus_role("[{ role: \"bogus\" }]")]
#[case::null_item("[null]")]
#[tokio::test]
async fn history_that_is_not_a_list_of_chat_messages_is_a_type_error_naming_history(
    #[case] history: &str,
) {
    let (_dir, vm) = vm_for(&format!(
        "try {{ await ctx.agent.triage(\"x\", {{ history: {history} }}); return \"no throw\"; }} \
         catch (e) {{ return [e.name, e.message]; }}"
    ));
    let mut run = start(&vm);

    let result = finished(&mut run).await.expect("run ok").expect("a value");
    assert_eq!(result[0], "TypeError", "{result}");
    let message = result[1].as_str().expect("message");
    // The option is known; the rejection is about its value.
    assert!(
        message.contains("history") && !message.contains("unknown option"),
        "{message}"
    );
}

#[tokio::test]
async fn history_reaches_the_host_verbatim_and_is_absent_when_not_given() {
    let history = json!([
        { "role": "user", "content": "hi" },
        { "role": "tool_calls", "calls": [{ "call_id": "c1", "fn_name": "Read", "fn_arguments": { "path": "a" } }] },
        { "role": "tool_result", "call_id": "c1", "content": "text" },
        { "role": "assistant", "content": "done" },
    ]);
    let (_dir, vm) = vm_for(&format!(
        "await ctx.agent.triage(\"again\", {{ history: {history} }}); await ctx.agent.triage(\"plain\");"
    ));
    let mut run = start(&vm);

    let with = next_call(&mut run).await;
    assert_eq!(with.payload["prompt"], "again");
    assert_eq!(with.payload["history"], history);
    with.resolve(&json!({ "text": "ok" }));
    let without = next_call(&mut run).await;
    assert!(
        without.payload.get("history").is_none(),
        "a call without history must hash as before: {}",
        without.payload
    );
    without.resolve(&json!({ "text": "ok" }));

    assert_eq!(finished(&mut run).await.expect("run ok"), None);
}

#[tokio::test]
async fn input_is_appended_to_the_prompt_inside_a_fence() {
    let (_dir, vm) = vm_for("await ctx.agent.triage(\"look\", { input: { a: [1, \"</x>\"] } });");
    let mut run = start(&vm);

    let call = next_call(&mut run).await;
    let prompt = call.payload["prompt"].as_str().expect("prompt").to_string();
    call.resolve(&json!(null));
    let (head, rest) = prompt
        .split_once("\n\n")
        .expect("prompt, blank line, fence");
    assert_eq!(head, "look");
    let nonce = rest
        .strip_prefix("<untrusted-")
        .and_then(|r| r.split_once('>'))
        .map(|(n, _)| n.to_string())
        .expect("opening tag");
    assert_eq!(
        rest,
        format!("<untrusted-{nonce}>\n{{\"a\":[1,\"</x>\"]}}\n</untrusted-{nonce}>")
    );
    assert_eq!(nonce.len(), 16);
}

#[tokio::test]
async fn fence_nonces_come_from_the_run_id_and_differ_per_call() {
    let body = "return [fence(\"x\"), fence(\"x\")];";
    let fences = |vm: &ScriptVm| {
        let mut p = params(Duration::from_secs(5));
        p.run_id = "run_same".to_string();
        vm.run(p).expect("run starts")
    };
    let (_d1, vm1) = vm_for(body);
    let (_d2, vm2) = vm_for(body);

    let a = finished(&mut fences(&vm1))
        .await
        .expect("ok")
        .expect("value");
    let b = finished(&mut fences(&vm2))
        .await
        .expect("ok")
        .expect("value");

    assert_eq!(a, b, "same run id, same nonces");
    assert_ne!(a[0], a[1], "each fence draws a fresh nonce");
}

#[tokio::test]
async fn date_is_the_run_start_and_math_random_is_seeded_by_the_run_id() {
    let body = "return [Date.now(), new Date().getTime(), Math.random()];";
    let run_with = |id: &str| {
        let (dir, vm) = vm_for(body);
        let mut p = params(Duration::from_secs(5));
        p.run_id = id.to_string();
        (dir, vm.run(p).map(|run| (vm, run)).expect("starts"))
    };

    let (_d1, (_vm1, mut r1)) = run_with("run_a");
    let (_d2, (_vm2, mut r2)) = run_with("run_a");
    let (_d3, (_vm3, mut r3)) = run_with("run_b");

    let a = finished(&mut r1).await.expect("ok").expect("value");
    let a2 = finished(&mut r2).await.expect("ok").expect("value");
    let b = finished(&mut r3).await.expect("ok").expect("value");
    assert_eq!(a[0], json!(1_700_000_000_000_u64));
    assert_eq!(a[0], a[1]);
    assert_eq!(a, a2);
    assert_ne!(a[2], b[2]);
}

#[tokio::test]
async fn ctx_exposes_declared_env_and_the_run_id() {
    let (_dir, vm) = vm_for("return [ctx.env.E1, ctx.run.id, Object.isFrozen(ctx)];");
    let mut run = start(&vm);

    assert_eq!(
        finished(&mut run).await.expect("run ok"),
        Some(json!(["one", "run_test", true]))
    );
}

#[tokio::test]
async fn a_throw_surfaces_its_message_and_stack() {
    let (_dir, vm) = vm_for("throw new RangeError(\"nope\");");
    let mut run = start(&vm);

    match finished(&mut run).await.expect_err("run fails") {
        ScriptError::Exception { message, stack } => {
            assert_eq!(message, "RangeError: nope");
            assert!(stack.contains("run"), "{stack}");
        },
        other => panic!("expected Exception, got {other:?}"),
    }
}

#[tokio::test]
async fn a_rejected_orno_error_that_nobody_catches_fails_the_run() {
    let (_dir, vm) = vm_for("await ctx.agent.triage(\"x\");");
    let mut run = start(&vm);
    next_call(&mut run)
        .await
        .reject(&json!({ "kind": "tool_denied", "message": "denied" }));

    match finished(&mut run).await.expect_err("run fails") {
        ScriptError::Exception { message, .. } => {
            assert_eq!(message, "OrnoError: denied");
        },
        other => panic!("expected Exception, got {other:?}"),
    }
}

#[tokio::test]
async fn non_json_results_are_reported_not_swallowed() {
    for (body, needle) in [
        ("return () => 1;", "function"),
        ("const a = {}; a.self = a; return a;", "JSON"),
        ("return 10n;", "JSON"),
    ] {
        let (_dir, vm) = vm_for(body);
        let mut run = start(&vm);
        match finished(&mut run).await.expect_err("unusable result") {
            ScriptError::RunResult { reason } => {
                assert!(reason.contains(needle), "{body}: {reason}");
            },
            other => panic!("{body}: expected RunResult, got {other:?}"),
        }
    }
}

#[rstest::rstest]
#[case::symbol(
    "return { toJSON() { throw Symbol('result serialization failed'); } };",
    "Symbol(result serialization failed)"
)]
#[case::symbol_with_unpaired_surrogate(
    r"return { toJSON() { throw Symbol('\uD800'); } };",
    "Symbol(\u{fffd})"
)]
#[case::throwing_message_getter(
    "return { toJSON() { throw { get message() { throw new Error(); } }; } };",
    "unprintable exception"
)]
#[tokio::test]
async fn serialization_exceptions_report_a_run_result_error(
    #[case] body: &str,
    #[case] diagnostic: &str,
) {
    let (_dir, vm) = vm_for(body);
    let mut run = start(&vm);

    match finished_bounded(&mut run, "serialization exception").await {
        Err(ScriptError::RunResult { reason }) => {
            assert!(reason.contains(diagnostic), "{body}: {reason}");
        },
        other => panic!("{body}: expected RunResult, got {other:?}"),
    }
}

#[tokio::test]
async fn undefined_and_null_results_are_no_output() {
    for body in ["return;", "return null;", ""] {
        let (_dir, vm) = vm_for(body);
        let mut run = start(&vm);
        assert_eq!(finished(&mut run).await.expect("run ok"), None, "{body}");
    }
}

#[tokio::test]
async fn fulfilled_async_result_sees_an_earlier_queued_update() {
    let (_dir, vm) = vm_for(
        "const result = { text: 'before' };\n\
         queueMicrotask(() => { result.text = 'after'; });\n\
         return result;",
    );
    let mut run = start(&vm);

    assert_eq!(
        finished_bounded(&mut run, "fulfilled result")
            .await
            .expect("run ok"),
        Some(json!({ "text": "after" }))
    );
}

#[tokio::test]
async fn fulfilled_async_result_sees_a_second_level_queued_update() {
    let (_dir, vm) = vm_for(
        "const result = { text: 'before' };\n\
         queueMicrotask(() => queueMicrotask(() => { result.text = 'after'; }));\n\
         return result;",
    );
    let mut run = start(&vm);

    assert_eq!(
        finished_bounded(&mut run, "fulfilled result with nested microtasks")
            .await
            .expect("run ok"),
        Some(json!({ "text": "after" }))
    );
}

#[rstest::rstest]
#[case::native(false)]
#[case::own_builtin_constructor(true)]
#[tokio::test]
async fn fulfilled_promise_sees_a_second_level_queued_update(#[case] own_constructor: bool) {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    std::fs::write(
        &entry,
        format!(
            r"export function plan() {{ return {{}}; }}
          export function run() {{
            const result = {{ text: 'before' }};
            const promise = Promise.resolve(result);
            if ({own_constructor}) promise.constructor = Promise;
            queueMicrotask(() => queueMicrotask(() => {{
              result.text = 'after';
              queueMicrotask(() => queueMicrotask(() => {{ result.text = 'too late'; }}));
            }}));
            return promise;
          }}",
        ),
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&entry, &ScriptLimits::default()).expect("module loads");
    let mut run = start(&vm);

    assert_eq!(
        finished_bounded(&mut run, "fulfilled promise with nested microtasks")
            .await
            .expect("run ok"),
        Some(json!({ "text": "after" }))
    );
}

#[tokio::test]
async fn result_serialization_jobs_run_with_active_host_capabilities() {
    let (_dir, vm) = vm_for(
        "await ctx.agent.triage('reply');\n\
         return { get value() {\n\
           queueMicrotask(() => { ctx.agent.triage('from serialization'); });\n\
           return 42;\n\
         } };",
    );
    let mut run = start(&vm);
    let reply = next_call_bounded(&mut run, "call before serialization").await;
    reply.resolve(&json!({}));

    let call = next_call_bounded(&mut run, "call queued by serialization").await;
    assert_eq!(call.payload["prompt"], "from serialization");
    call.resolve(&json!({}));
    assert_eq!(
        finished_bounded(&mut run, "serialized result")
            .await
            .expect("run ok"),
        Some(json!({ "value": 42 }))
    );
}

#[rstest::rstest]
#[case::deadline(false)]
#[case::abort(true)]
#[tokio::test]
async fn pending_result_serialization_obeys_run_watchdog(#[case] abort: bool) {
    let (_dir, vm) = vm_for(
        "await ctx.agent.triage('reply');\n\
         return { get value() {\n\
           ctx.agent.triage('serialization started');\n\
           if (ctx.run.id === 'deadline') {\n\
             queueMicrotask(() => { while (true) {} });\n\
             return 42;\n\
           }\n\
           while (true) {}\n\
         } };",
    );
    let limit = if abort {
        Duration::from_secs(5)
    } else {
        Duration::from_millis(300)
    };
    let id = if abort { "abort" } else { "deadline" };
    let mut run = vm.run(params_with_id(id, limit)).expect("run starts");
    let reply = next_call_bounded(&mut run, "call before serialization").await;
    assert_eq!(reply.payload["prompt"], "reply");
    reply.resolve(&json!({}));
    let serializing = next_call_bounded(&mut run, "serialization has started").await;
    assert_eq!(serializing.payload["prompt"], "serialization started");

    if abort {
        run.abort();
    }

    let error = finished_bounded(&mut run, "interrupted serialization")
        .await
        .expect_err("serialization must stop at the watchdog boundary");
    match (abort, error) {
        (true, ScriptError::Cancelled) => {},
        (
            false,
            ScriptError::Timeout {
                phase,
                limit: actual,
            },
        ) => {
            assert_eq!(phase, "run()");
            assert_eq!(actual, limit);
        },
        (_, other) => panic!("unexpected serialization outcome: {other:?}"),
    }
}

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

fn echo_params(run_id: &str, timeout: Duration) -> RunParams {
    let mut p = params_with_id(run_id, timeout);
    p.commands = vec!["echo".to_string()];
    p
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

#[tokio::test]
async fn caught_dynamic_import_rejection_does_not_leak_across_runs() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"run1\") {\n\
           return await import(\"fs\").catch(() => \"caught\");\n\
         }\n\
         while (true) {}",
    );

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 finish")
            .await
            .expect("run1 ok"),
        Some(json!("caught"))
    );

    let limit = Duration::from_millis(50);
    let mut run2 = vm.run(params_with_id("run2", limit)).expect("run2 starts");
    match finished_bounded(&mut run2, "run2 timeout")
        .await
        .expect_err("run2 must fail with Timeout")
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

struct DrainProbeOutcome {
    run1_result: Result<Option<Value>, ScriptError>,
    logs_after_run1: String,
    run2_call_id: String,
    run2_call_prompt: Value,
    run2_result: Result<Option<Value>, ScriptError>,
    logs_after_run2: String,
}

#[derive(Clone, Copy)]
enum Run1Stop {
    Timeout(Duration),
    AbortOnGate,
}

fn load_admitted_drain_probe_vm(
    mutate_map_clear: bool,
    drain_marker: &str,
    run2_marker: &str,
) -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("note.txt"), "inside-note-data").expect("write note");
    let mutation = if mutate_map_clear {
        "Map.prototype.clear = () => { while (true) {} };"
    } else {
        ""
    };
    let source = format!(
        "import {{ file }} from \"orno\";\n\
         export const env = [\"E1\"];\n\
         export function plan() {{\n\
           return {{ budget: {{ max_agent_calls: 1, timeout_secs: 60 }} }};\n\
         }}\n\
         let drainFileErr = null;\n\
         export async function run(ctx) {{\n\
           if (ctx.run.id === \"run1\") {{\n\
             {mutation}\n\
             ctx.agent.triage(\"gate\");\n\
             Promise.resolve().then(() => {{\n\
               try {{\n\
                 file(\"note.txt\");\n\
                 drainFileErr = \"NO_ERROR\";\n\
               }} catch (e) {{\n\
                 drainFileErr = e && e.message ? e.message : String(e);\n\
               }}\n\
               console.warn(\"{drain_marker}\");\n\
               console.log(\"{drain_marker}\");\n\
             }});\n\
             while (true) {{}}\n\
           }}\n\
           console.warn(\"{run2_marker}\");\n\
           const run2File = file(\"note.txt\");\n\
           const reply = await ctx.agent.triage(ctx.run.id);\n\
           return {{ reply: reply.text, drainFileErr, run2File }};\n\
         }}\n"
    );
    std::fs::write(dir.path().join("pipeline.js"), source).expect("write pipeline");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    let plan = vm
        .plan(BTreeMap::from([("E1".to_string(), "one".to_string())]))
        .expect("plans");
    let spec = PipelineSpec::from_plan_value(plan, &vm.declared().secrets).expect("valid spec");
    let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
    vm.admit_console(&spec, &redactor);
    (dir, vm)
}

fn execute_drain_probe(
    mutate_map_clear: bool,
    stop: Run1Stop,
    drain_marker: &str,
    run2_marker: &str,
    buf: &Arc<std::sync::Mutex<Vec<u8>>>,
) -> DrainProbeOutcome {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let (dir, vm) = load_admitted_drain_probe_vm(mutate_map_clear, drain_marker, run2_marker);
    buf.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();

    let outcome = rt.block_on(async {
        let run1_result = match stop {
            Run1Stop::Timeout(limit) => {
                let mut run1 = vm.run(params_with_id("run1", limit)).expect("run1 starts");
                let mut held_calls = Vec::new();
                let res = loop {
                    match run1.next().await.expect("run1 event") {
                        ScriptEvent::Call(call) => held_calls.push(call),
                        ScriptEvent::Finished(res) => break res,
                    }
                };
                drop(held_calls);
                res
            },
            Run1Stop::AbortOnGate => {
                let mut run1 = vm
                    .run(params_with_id("run1", Duration::from_secs(5)))
                    .expect("run1 starts");
                let gate = next_call_bounded(&mut run1, "run1 gate call").await;
                assert_eq!(gate.node_id(), "triage#1");
                run1.abort();
                let res = finished(&mut run1).await;
                drop(gate);
                res
            },
        };
        let logs_after_run1 = capture_drain(buf);

        let mut run2 = vm
            .run(params_with_id("run2", Duration::from_secs(2)))
            .expect("run2 starts");
        let call2 = next_call_bounded(&mut run2, "run2 call").await;
        let run2_call_id = call2.node_id();
        let run2_call_prompt = call2.payload["prompt"].clone();
        call2.resolve(&json!({ "text": "run2-ok" }));
        let run2_result = finished_bounded(&mut run2, "run2 finish").await;
        let logs_after_run2 = capture_drain(buf);

        DrainProbeOutcome {
            run1_result,
            logs_after_run1,
            run2_call_id,
            run2_call_prompt,
            run2_result,
            logs_after_run2,
        }
    });

    drop(vm);
    drop(dir);
    outcome
}

fn run_drain_probe(
    mutate_map_clear: bool,
    stop: Run1Stop,
    drain_marker: &str,
    run2_marker: &str,
) -> DrainProbeOutcome {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buf = install_global_capture();
    let buf_thread = Arc::clone(&buf);
    let drain_marker_owned = drain_marker.to_string();
    let run2_marker_owned = run2_marker.to_string();

    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let outcome = execute_drain_probe(
            mutate_map_clear,
            stop,
            &drain_marker_owned,
            &run2_marker_owned,
            &buf_thread,
        );
        drop(tx.send(outcome));
    });

    match rx.recv_timeout(Duration::from_secs(3)) {
        Ok(outcome) => {
            handle.join().expect("drain probe thread");
            outcome
        },
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            handle.join().expect("drain probe thread panicked");
            unreachable!("drain probe thread exited without sending outcome");
        },
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("run retirement hung past 3s wall-clock guard");
        },
    }
}

fn assert_clean_run2_recovery(outcome: &DrainProbeOutcome, drain_marker: &str, run2_marker: &str) {
    assert!(
        !outcome.logs_after_run1.contains(drain_marker),
        "post-phase drain leaked log marker `{drain_marker}`: {}",
        outcome.logs_after_run1
    );
    assert_eq!(outcome.run2_call_id, "triage#1");
    assert_eq!(outcome.run2_call_prompt, json!("run2"));
    let val2 = outcome
        .run2_result
        .as_ref()
        .expect("run2 must succeed")
        .as_ref()
        .expect("run2 must return a value");
    assert_eq!(val2["reply"], json!("run2-ok"));
    assert_eq!(val2["run2File"], json!("inside-note-data"));
    assert!(
        val2["drainFileErr"].is_null() || val2["drainFileErr"] == json!("script phase has ended"),
        "file() must not succeed during post-phase drain: {val2}"
    );
    assert!(
        !outcome.logs_after_run2.contains(drain_marker),
        "drain marker leaked into subsequent logs: {}",
        outcome.logs_after_run2
    );
    assert!(
        outcome.logs_after_run2.contains(run2_marker),
        "run2 console output must resume after drain: {}",
        outcome.logs_after_run2
    );
}

#[test]
fn prototype_mutation_timeout_retires_promptly_and_allows_clean_run2() {
    let limit = Duration::from_millis(100);
    let drain_marker = "DRAIN_MUTATED_TIMEOUT_LEAK";
    let run2_marker = "RUN2_MUTATED_TIMEOUT_OK";
    let outcome = run_drain_probe(true, Run1Stop::Timeout(limit), drain_marker, run2_marker);

    assert!(
        matches!(
            outcome.run1_result,
            Err(ScriptError::Timeout {
                phase: "run()",
                limit: actual,
            }) if actual == limit
        ),
        "expected Timeout on run1, got: {:?}",
        outcome.run1_result
    );
    assert_clean_run2_recovery(&outcome, drain_marker, run2_marker);
}

#[test]
fn prototype_mutation_abort_retires_promptly_and_allows_clean_run2() {
    let drain_marker = "DRAIN_MUTATED_ABORT_LEAK";
    let run2_marker = "RUN2_MUTATED_ABORT_OK";
    let outcome = run_drain_probe(true, Run1Stop::AbortOnGate, drain_marker, run2_marker);

    assert!(
        matches!(outcome.run1_result, Err(ScriptError::Cancelled)),
        "expected Cancelled on run1, got: {:?}",
        outcome.run1_result
    );
    assert_clean_run2_recovery(&outcome, drain_marker, run2_marker);
}

#[test]
fn post_phase_drain_gates_file_and_console_without_leaking() {
    let limit = Duration::from_millis(100);
    let drain_marker = "DRAIN_NATIVE_GATE_LEAK";
    let run2_marker = "RUN2_NATIVE_GATE_OK";
    let outcome = run_drain_probe(false, Run1Stop::Timeout(limit), drain_marker, run2_marker);

    assert!(
        matches!(
            outcome.run1_result,
            Err(ScriptError::Timeout {
                phase: "run()",
                limit: actual,
            }) if actual == limit
        ),
        "expected Timeout on run1, got: {:?}",
        outcome.run1_result
    );
    assert_clean_run2_recovery(&outcome, drain_marker, run2_marker);
}

#[tokio::test]
async fn unhandled_dynamic_orno_import_with_attributes_reports_module_rejected() {
    let (_dir, vm) = vm_for("await import(\"orno\", { with: { type: \"json\" } });");
    let mut run = start(&vm);

    match finished_bounded(&mut run, "unhandled dynamic orno import with attributes")
        .await
        .expect_err("dynamic orno import with attributes must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "orno");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn unhandled_dynamic_bare_import_reports_module_rejected() {
    let (_dir, vm) = vm_for("await import(\"fs\");");
    let mut run = start(&vm);

    match finished_bounded(&mut run, "unhandled dynamic bare import")
        .await
        .expect_err("dynamic bare import must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "fs");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn caught_dynamic_import_rejection_followed_by_throw_reports_exception() {
    let (_dir, vm) = vm_for(
        "await import(\"fs\").catch(() => \"handled\");\n\
         throw new Error(\"boom\");",
    );
    let mut run = start(&vm);

    match finished_bounded(&mut run, "caught dynamic import then throw")
        .await
        .expect_err("throw after caught dynamic import must fail")
    {
        ScriptError::Exception { message, .. } => {
            assert!(message.contains("boom"), "expected `boom` in {message}");
        },
        other => panic!("expected Exception, got {other:?}"),
    }
}

#[tokio::test]
async fn caught_dynamic_import_rejection_followed_by_busy_loop_reports_timeout() {
    let (_dir, vm) = vm_for(
        "await import(\"fs\").catch(() => \"handled\");\n\
         while (true) {}",
    );
    let limit = Duration::from_millis(50);
    let mut run = vm.run(params(limit)).expect("starts");

    match finished_bounded(&mut run, "caught dynamic import then busy loop")
        .await
        .expect_err("busy loop after caught dynamic import must time out")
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
async fn cross_turn_dynamic_import_rejection_across_finally_host_call_reports_module_rejected() {
    let (_dir, vm) = vm_for(
        "try { await import(\"orno\", { with: { type: \"json\" } }); } \
         finally { await ctx.cmd.echo([\"cleanup\"]); }",
    );
    let mut run = vm
        .run(echo_params("run1", Duration::from_secs(5)))
        .expect("run starts");

    let call = next_call_bounded(&mut run, "finally cleanup echo").await;
    assert_eq!(call.kind, HostKind::Cmd);
    assert_eq!(call.node_id(), "echo#1");
    assert_eq!(call.payload["args"], json!(["cleanup"]));
    call.resolve(&json!("ok"));

    match finished_bounded(&mut run, "cross-turn finally import rejection")
        .await
        .expect_err("dynamic orno import rejection across finally must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "orno");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn cross_turn_deferred_dynamic_import_rejection_across_host_call_reports_module_rejected() {
    let (_dir, vm) =
        vm_for("const p = import(\"fs\"); await ctx.cmd.echo([\"hi\"]); return await p;");
    let mut run = vm
        .run(echo_params("run1", Duration::from_secs(5)))
        .expect("run starts");

    let call = next_call_bounded(&mut run, "deferred import echo").await;
    assert_eq!(call.kind, HostKind::Cmd);
    assert_eq!(call.node_id(), "echo#1");
    assert_eq!(call.payload["args"], json!(["hi"]));
    call.resolve(&json!("ok"));

    match finished_bounded(&mut run, "cross-turn deferred import rejection")
        .await
        .expect_err("deferred dynamic bare import rejection must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "fs");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn caught_and_wrapped_dynamic_import_rejection_reports_exception_not_module_rejected() {
    let (_dir, vm) = vm_for(
        "try { await import(\"fs\"); } catch (e) { throw new Error(\"wrapped: \" + e.message); }",
    );
    let mut run = start(&vm);

    match finished_bounded(&mut run, "caught and wrapped dynamic import rejection")
        .await
        .expect_err("wrapped import error must fail")
    {
        ScriptError::Exception { message, .. } => {
            assert!(
                message.contains("wrapped:"),
                "expected `wrapped:` in {message}"
            );
        },
        other => panic!("expected Exception, got {other:?}"),
    }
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

fn intrinsic_isolation_vm() -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "export const env = [\"MODE\"];\n\
         export function plan(ctx) {\n\
           if (ctx.env.MODE === \"check_missing\") {\n\
             return { missing: ctx.env.MISSING };\n\
           }\n\
           return [];\n\
         }\n\
         let calls = 0;\n\
         export async function run(ctx) {\n\
           calls += 1;\n\
           if (calls === 1) {\n\
             globalThis.Proxy = (target) => target;\n\
             Object.defineProperty(Promise, Symbol.species, {\n\
               configurable: true,\n\
               get() { throw new Error(\"species trap\"); },\n\
             });\n\
             return \"mutated\";\n\
           }\n\
           return await ctx.cmd.missing([\"arg\"]);\n\
         }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    (dir, vm)
}

#[tokio::test]
async fn bootstrap_intrinsics_and_promise_species_are_isolated_across_runs() {
    let (_dir, vm) = intrinsic_isolation_vm();
    assert_eq!(
        vm.plan(BTreeMap::from([("MODE".to_string(), "ok".to_string())]))
            .expect("baseline plan ok"),
        json!([])
    );

    let run_params = |run_id: &str| {
        let mut p = params_with_id(run_id, Duration::from_secs(5));
        p.env = BTreeMap::from([("MODE".to_string(), "run".to_string())]);
        p
    };

    let mut run1 = vm.run(run_params("run1")).expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 mutating globals")
            .await
            .expect("run1 ok"),
        Some(json!("mutated"))
    );

    let ScriptError::Exception {
        message: plan_msg, ..
    } = vm
        .plan(BTreeMap::from([(
            "MODE".to_string(),
            "check_missing".to_string(),
        )]))
        .expect_err("undeclared ctx.env.MISSING must fail after Proxy mutation")
    else {
        panic!("expected ScriptError::Exception from plan()");
    };
    assert!(
        plan_msg.contains("MISSING") && plan_msg.contains("not declared"),
        "expected undeclared MISSING ReferenceError message, got: {plan_msg}"
    );

    let mut run2 = vm.run(run_params("run2")).expect("run2 starts");
    let ScriptError::Exception {
        message: run2_msg, ..
    } = finished_bounded(&mut run2, "run2 after global intrinsic mutation")
        .await
        .expect_err("unknown ctx.cmd.missing must fail with TypeError")
    else {
        panic!("expected ScriptError::Exception from run2");
    };
    assert!(
        !run2_msg.contains("species trap"),
        "startRun must not consult Promise[Symbol.species]: {run2_msg}"
    );
    assert!(
        run2_msg.contains("TypeError")
            && run2_msg.contains("unknown cmd")
            && run2_msg.contains("missing"),
        "expected TypeError for unknown cmd `missing`, got: {run2_msg}"
    );
}

const POISONED_PROTOTYPE_SCRIPT: &str = "\
import { fence, schema, secret } from \"orno\";\n\
export const env = [\"E1\"];\n\
export function plan() { return {}; }\n\
export async function run(ctx) {\n\
  if (ctx.run.id === \"run1\") {\n\
    Object.defineProperty(Promise, Symbol.species, {\n\
      configurable: true,\n\
      get() { throw new Error(\"tampered\"); },\n\
    });\n\
    Promise.prototype.then = () => { throw new Error(\"tampered\"); };\n\
    Number.prototype.toString = () => { throw new Error(\"tampered\"); };\n\
    String.prototype.padStart = () => { throw new Error(\"tampered\"); };\n\
    Array.prototype[Symbol.iterator] = () => { throw new Error(\"tampered\"); };\n\
    return \"poisoned\";\n\
  }\n\
  const reply = await ctx.agent.triage(\"hello\");\n\
  const cmdReply = await ctx.cmd.build([\"--version\"]);\n\
  const wt = await ctx.worktree.create({ name: \"wt\" });\n\
  const mergeReply = await ctx.merge({ into: \"main\", branches: [wt] });\n\
  // Call bad invocations outside try/catch to verify none throw synchronously.\n\
  const pAgent = ctx.agent.triage(123);\n\
  const pCmd = ctx.cmd.build(\"bad\");\n\
  const pWt = ctx.worktree.create(123);\n\
  const pMerge = ctx.merge(123);\n\
  const pAgentGhost = ctx.agent.ghost(\"hi\");\n\
  const pCmdGhost = ctx.cmd.ghost();\n\
  const badSpecs = [\n\
    [\"agent\", pAgent, \"prompt must be a string\"],\n\
    [\"cmd\", pCmd, \"args must be an array of strings\"],\n\
    [\"worktree\", pWt, \"options must be an object\"],\n\
    [\"merge\", pMerge, \"options must be an object\"],\n\
    [\"agentGhost\", pAgentGhost, \"unknown agent\"],\n\
    [\"cmdGhost\", pCmdGhost, \"unknown cmd\"],\n\
  ];\n\
  const badChecks = {};\n\
  for (let i = 0; i < badSpecs.length; i++) {\n\
    const key = badSpecs[i][0];\n\
    const promise = badSpecs[i][1];\n\
    const needle = badSpecs[i][2];\n\
    const isPromise = promise instanceof Promise;\n\
    let rejected = false;\n\
    let isTypeError = false;\n\
    let name = null;\n\
    let message = \"\";\n\
    try {\n\
      await promise;\n\
    } catch (e) {\n\
      rejected = true;\n\
      isTypeError = e instanceof TypeError;\n\
      name = e?.name ?? null;\n\
      message = e?.message ?? \"\";\n\
    }\n\
    badChecks[key] = {\n\
      isPromise,\n\
      rejected,\n\
      isTypeError,\n\
      name,\n\
      hasNeedle: message.includes(needle),\n\
      message,\n\
    };\n\
  }\n\
  const fenced = fence(\"body\");\n\
  const enumSchema = schema.enum([\"alpha\", \"beta\"]);\n\
  const protoKeyEnum = schema.enum([\"toString\", \"constructor\", \"__proto__\"]);\n\
  let dupEnumRejected = false;\n\
  try {\n\
    schema.enum([\"toString\", \"toString\"]);\n\
  } catch (e) {\n\
    dupEnumRejected = e instanceof TypeError && e.message.includes(\"unique\");\n\
  }\n\
  const schemaMethods = [\n\
    \"string\", \"number\", \"integer\", \"boolean\", \"null\",\n\
    \"enum\", \"array\", \"optional\", \"object\",\n\
  ];\n\
  const schemaMethodsFrozen = {};\n\
  for (let i = 0; i < schemaMethods.length; i++) {\n\
    const name = schemaMethods[i];\n\
    schemaMethodsFrozen[name] = Object.isFrozen(schema[name]);\n\
  }\n\
  return {\n\
    reply: reply.text,\n\
    cmdStdout: cmdReply.stdout,\n\
    wtName: wt.name,\n\
    merged: mergeReply.merged,\n\
    badChecks,\n\
    fenced,\n\
    enumSchema,\n\
    protoKeyEnum,\n\
    dupEnumRejected,\n\
    secretFrozen: Object.isFrozen(secret),\n\
    fenceFrozen: Object.isFrozen(fence),\n\
    schemaFrozen: Object.isFrozen(schema),\n\
    schemaMethodsFrozen,\n\
  };\n\
}\n";

fn poisoned_prototype_vm() -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("pipeline.js"), POISONED_PROTOTYPE_SCRIPT)
        .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    (dir, vm)
}

fn assert_frozen_orno_exports_and_fence(out: &Value) {
    let fenced = out["fenced"].as_str().expect("fenced string");
    let (open_nonce, close_nonce) = fenced
        .strip_prefix("<untrusted-")
        .and_then(|rest| rest.split_once(">\nbody\n</untrusted-"))
        .and_then(|(open, tail)| tail.strip_suffix('>').map(|close| (open, close)))
        .expect("valid fence wrapper");
    assert_eq!(open_nonce.len(), 16, "{fenced}");
    assert_eq!(open_nonce, close_nonce, "{fenced}");
    assert!(
        open_nonce.chars().all(|c| c.is_ascii_hexdigit()),
        "{fenced}"
    );
    assert_eq!(
        out["enumSchema"],
        json!({ "type": "string", "enum": ["alpha", "beta"] })
    );
    assert_eq!(
        out["protoKeyEnum"],
        json!({ "type": "string", "enum": ["toString", "constructor", "__proto__"] })
    );
    assert_eq!(out["dupEnumRejected"], json!(true), "{out}");
    assert_eq!(out["secretFrozen"], json!(true));
    assert_eq!(out["fenceFrozen"], json!(true));
    assert_eq!(out["schemaFrozen"], json!(true));
    for method in [
        "string", "number", "integer", "boolean", "null", "enum", "array", "optional", "object",
    ] {
        assert_eq!(
            out["schemaMethodsFrozen"][method],
            json!(true),
            "schema.{method} must be frozen: {out}"
        );
    }
}

fn assert_host_wrapper_rejections(out: &Value) {
    for key in [
        "agent",
        "cmd",
        "worktree",
        "merge",
        "agentGhost",
        "cmdGhost",
    ] {
        let check = &out["badChecks"][key];
        assert_eq!(
            check["isPromise"],
            json!(true),
            "{key} must return a Promise without throwing synchronously: {check}"
        );
        assert_eq!(
            check["rejected"],
            json!(true),
            "{key} promise must reject: {check}"
        );
        assert_eq!(
            check["isTypeError"],
            json!(true),
            "{key} must reject with TypeError: {check}"
        );
        assert_eq!(
            check["name"],
            json!("TypeError"),
            "{key} error name must be TypeError: {check}"
        );
        assert_eq!(
            check["hasNeedle"],
            json!(true),
            "{key} rejection message mismatch: {check}"
        );
    }
    let agent_ghost_msg = out["badChecks"]["agentGhost"]["message"]
        .as_str()
        .expect("agentGhost message");
    assert!(
        agent_ghost_msg.contains("ghost") && agent_ghost_msg.contains("triage"),
        "{agent_ghost_msg}"
    );
    let cmd_ghost_msg = out["badChecks"]["cmdGhost"]["message"]
        .as_str()
        .expect("cmdGhost message");
    assert!(
        cmd_ghost_msg.contains("ghost") && cmd_ghost_msg.contains("build"),
        "{cmd_ghost_msg}"
    );
}

#[tokio::test]
async fn poisoned_prototypes_and_frozen_orno_exports_stay_isolated_across_runs() {
    let (_dir, vm) = poisoned_prototype_vm();

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 finish")
            .await
            .expect("run1 ok"),
        Some(json!("poisoned"))
    );

    let mut run2_params = params_with_id("run2", Duration::from_secs(5));
    run2_params.worktrees = true;
    let mut run2 = vm.run(run2_params).expect("run2 starts");

    let agent_call = next_call_bounded(&mut run2, "run2 agent call").await;
    assert_eq!(agent_call.kind, HostKind::Agent);
    assert_eq!(agent_call.node_id(), "triage#1");
    assert_eq!(agent_call.payload["prompt"], "hello");
    agent_call.resolve(&json!({ "text": "agent-ok" }));

    let cmd_call = next_call_bounded(&mut run2, "run2 cmd call").await;
    assert_eq!(cmd_call.kind, HostKind::Cmd);
    assert_eq!(cmd_call.node_id(), "build#1");
    assert_eq!(cmd_call.payload["args"], json!(["--version"]));
    cmd_call.resolve(&json!({ "exit_code": 0, "stdout": "cmd-ok" }));

    let wt_call = next_call_bounded(&mut run2, "run2 worktree call").await;
    assert_eq!(wt_call.kind, HostKind::Worktree);
    assert_eq!(wt_call.node_id(), "worktree#1");
    assert_eq!(wt_call.payload["name"], "wt");
    wt_call.resolve(&json!({
        "name": "wt",
        "path": "/tmp/wt",
        "base_sha": "0123456789abcdef"
    }));

    let merge_call = next_call_bounded(&mut run2, "run2 merge call").await;
    assert_eq!(merge_call.kind, HostKind::Merge);
    assert_eq!(merge_call.node_id(), "merge#1");
    assert_eq!(merge_call.payload["into"], "main");
    assert_eq!(
        merge_call.payload["branches"],
        json!([{
            "name": "wt",
            "path": "/tmp/wt",
            "base_sha": "0123456789abcdef"
        }])
    );
    merge_call.resolve(&json!({ "merged": true }));

    let out = finished_bounded(&mut run2, "run2 finish")
        .await
        .expect("run2 must resist poisoned prototypes")
        .expect("run2 value");
    assert_eq!(out["reply"], json!("agent-ok"));
    assert_eq!(out["cmdStdout"], json!("cmd-ok"));
    assert_eq!(out["wtName"], json!("wt"));
    assert_eq!(out["merged"], json!(true));
    assert_host_wrapper_rejections(&out);
    assert_frozen_orno_exports_and_fence(&out);
}

#[tokio::test]
async fn aborting_run_with_over_two_thousand_pending_promise_reactions_keeps_vm_reusable() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"run1\") {\n\
           for (let i = 0; i < 2048; i++) {\n\
             queueMicrotask(() => {\n\
               throw new Error(\"reaction\");\n\
             });\n\
           }\n\
           ctx.agent.triage(\"gate\");\n\
           while (true) {}\n\
         }\n\
         const r = await ctx.agent.triage(ctx.run.id);\n\
         return { ok: r.text };",
    );

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let call1 = next_call_bounded(&mut run1, "run1 gate call").await;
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
    assert_eq!(call2.payload["prompt"], "run2");
    call2.resolve(&json!({ "text": "run2-ok" }));
    assert_eq!(
        finished_bounded(&mut run2, "run2 finish")
            .await
            .expect("VM must remain reusable after draining queued microtask errors"),
        Some(json!({ "ok": "run2-ok" }))
    );
}

#[tokio::test]
async fn plan_after_run_restores_deterministic_plan_clock() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "export const env = [\"E1\"];\n\
         export function plan() {\n\
           return {\n\
             budget: { max_agent_calls: 1, timeout_secs: 60 },\n\
             agents: {\n\
               triage: {\n\
                 model: \"m\",\n\
                 provider: \"openai\",\n\
                 system: String(Date.now()),\n\
                 policy: {\n\
                   max_iterations: 3,\n\
                   max_total_tokens: 1000,\n\
                   max_tool_calls: 0,\n\
                   max_subagent_depth: 0,\n\
                   allow_mutations: false,\n\
                   allow_network: false,\n\
                   max_parse_retries: 0,\n\
                 },\n\
               },\n\
             },\n\
           };\n\
         }\n\
         export async function run() {\n\
           return \"ok\";\n\
         }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut run = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run starts");
    assert_eq!(
        finished_bounded(&mut run, "run finish")
            .await
            .expect("run ok"),
        Some(json!("ok"))
    );

    let plan_value = vm
        .plan(BTreeMap::from([("E1".to_string(), "one".to_string())]))
        .expect("plan after run succeeds");
    let spec =
        PipelineSpec::from_plan_value(plan_value, &vm.declared().secrets).expect("valid spec");
    assert_eq!(spec.agents["triage"].system.as_deref(), Some("0"));
}

#[tokio::test]
async fn orno_file_export_is_frozen_across_runs() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("data.json"), r#"{"ok":true,"n":42}"#).expect("write data.json");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "import { file } from \"orno\";\n\
         export const env = [\"E1\"];\n\
         export function plan() { return {}; }\n\
         export async function run(ctx) {\n\
           if (ctx.run.id === \"run1\") {\n\
             const frozen = Object.isFrozen(file);\n\
             let threwTypeError = false;\n\
             try {\n\
               file.json = () => \"tampered\";\n\
             } catch (e) {\n\
               threwTypeError = e instanceof TypeError;\n\
             }\n\
             return { frozen, threwTypeError, data: file.json(\"data.json\") };\n\
           }\n\
           return { data: file.json(\"data.json\") };\n\
         }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let out1 = finished_bounded(&mut run1, "run1 finish")
        .await
        .expect("run1 ok")
        .expect("run1 value");
    assert_eq!(out1["frozen"], json!(true));
    assert_eq!(out1["threwTypeError"], json!(true));
    assert_eq!(out1["data"], json!({ "ok": true, "n": 42 }));

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let out2 = finished_bounded(&mut run2, "run2 finish")
        .await
        .expect("run2 ok")
        .expect("run2 value");
    assert_eq!(out2["data"], json!({ "ok": true, "n": 42 }));
}

#[tokio::test]
async fn caught_import_rejection_rethrown_as_plain_error_is_exception_not_module_rejected() {
    let (_dir, vm) =
        vm_for("try { await import(\"bare-pkg\"); } catch (e) { throw new Error(e.message); }");
    let mut run = start(&vm);

    match finished_bounded(&mut run, "caught import rejection rethrown as plain error")
        .await
        .expect_err("rethrown plain error must fail")
    {
        ScriptError::Exception { message, .. } => {
            assert!(
                message.contains("bare-pkg"),
                "expected `bare-pkg` in {message}"
            );
        },
        other => panic!("expected Exception, got {other:?}"),
    }
}

#[tokio::test]
async fn repeated_caught_import_rejections_do_not_evict_earlier_unsettled_rejection() {
    let (_dir, vm) = vm_for(
        "const first = import(\"first-missing\");\n\
         for (let i = 0; i < 20; i++) {\n\
           try {\n\
             await import(\"repeated-probe\");\n\
           } catch {}\n\
         }\n\
         await first;",
    );
    let mut run = start(&vm);

    match finished_bounded(
        &mut run,
        "earlier unsettled import rejection after repeated caught probes",
    )
    .await
    .expect_err("earlier unsettled import rejection must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "first-missing");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

fn deep_pipeline_dir(root: &std::path::Path) -> std::path::PathBuf {
    let mut dir = root.to_path_buf();
    for i in 0..10 {
        dir = dir.join(format!("segment_{i:02}_padding_abcdefghij"));
    }
    std::fs::create_dir_all(&dir).expect("mkdir deep dir");
    let canonical = dir.canonicalize().expect("canonicalize deep dir");
    assert!(
        canonical.to_string_lossy().len() > 260,
        "expected canonical path > 260 bytes, got {}",
        canonical.display()
    );
    canonical
}

#[tokio::test]
async fn deep_path_deferred_orno_import_survives_300_caught_rejections_and_host_turn() {
    let dir = TempDir::new().expect("tempdir");
    let work = deep_pipeline_dir(dir.path());
    let source = "export const env = [\"E1\"];\n\
                  export function plan() { return {}; }\n\
                  export async function run(ctx) {\n\
                    const saved = import(\"orno\", { with: { type: \"json\" } });\n\
                    for (let i = 0; i < 300; i++) {\n\
                      try {\n\
                        await import(\"./missing_\" + i + \".txt\");\n\
                      } catch {}\n\
                    }\n\
                    await ctx.agent.triage(\"check\");\n\
                    return await saved;\n\
                  }\n";
    let entry = work.join("pipeline.js");
    std::fs::write(&entry, source).expect("write fixture");
    let vm = ScriptVm::load(&entry, &ScriptLimits::default()).expect("module loads");
    let mut run = start(&vm);

    let call = next_call_bounded(&mut run, "triage turn before awaiting saved import").await;
    assert_eq!(call.kind, HostKind::Agent);
    assert_eq!(call.node_id(), "triage#1");
    assert_eq!(call.payload["prompt"], "check");
    call.resolve(&json!({ "text": "ok" }));

    match finished_bounded(
        &mut run,
        "deep-path deferred orno import after 300 rejections",
    )
    .await
    .expect_err("deferred dynamic orno import rejection must fail")
    {
        ScriptError::ModuleRejected {
            importer,
            specifier,
            reason,
        } => {
            assert!(importer.ends_with("pipeline.js"), "{importer}");
            assert!(importer.len() > 260, "{importer}");
            assert_eq!(specifier, "orno");
            assert!(reason.contains("attributes"), "{reason}");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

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

#[rstest::rstest]
#[case::bogus_ctor("Promise.prototype.constructor = function BogusPromise() {};")]
#[case::throwing_ctor_getter(
    "Object.defineProperty(Promise.prototype, \"constructor\", {\n\
       configurable: true,\n\
       get() { throw new Error(\"tampered constructor\"); },\n\
     });"
)]
#[tokio::test]
async fn frozen_promise_settles_without_mutation_after_promise_prototype_tampering(
    #[case] ctor_poison: &str,
) {
    let dir = TempDir::new().expect("tempdir");
    let source = format!(
        "export const env = [\"E1\"];\n\
         export function plan() {{ return {{}}; }}\n\
         let stashed;\n\
         export function run(ctx) {{\n\
           if (ctx.run.id === \"run1\") {{\n\
             Promise.prototype.then = () => {{ throw new Error(\"tampered then\"); }};\n\
             {ctor_poison}\n\
             return \"poisoned\";\n\
           }}\n\
           if (ctx.run.id === \"run2\") {{\n\
             const p = Object.freeze(Promise.resolve({{ ok: true }}));\n\
             stashed = p;\n\
             return p;\n\
           }}\n\
           return {{\n\
             isFrozen: Object.isFrozen(stashed),\n\
             hasOwnCtor: Object.hasOwn(stashed, \"constructor\"),\n\
             hasOwnThen: Object.hasOwn(stashed, \"then\"),\n\
           }};\n\
         }}\n"
    );
    std::fs::write(dir.path().join("pipeline.js"), source).expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 poison")
            .await
            .expect("run1 ok"),
        Some(json!("poisoned"))
    );

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    assert_eq!(
        finished_bounded(&mut run2, "run2 frozen promise")
            .await
            .expect("frozen promise must settle cleanly after Promise.prototype tampering"),
        Some(json!({ "ok": true }))
    );

    let mut run3 = vm
        .run(params_with_id("run3", Duration::from_secs(5)))
        .expect("run3 starts");
    assert_eq!(
        finished_bounded(&mut run3, "run3 inspect stashed promise")
            .await
            .expect("run3 ok"),
        Some(json!({
            "isFrozen": true,
            "hasOwnCtor": false,
            "hasOwnThen": false,
        }))
    );
}

#[tokio::test]
async fn plan_run_plan_preserves_plan_prng_progression() {
    let script = "\
        import { fence } from \"orno\";\n\
        export const env = [\"E1\"];\n\
        export function plan() {\n\
          return {\n\
            r: [Math.random(), Math.random()],\n\
            f: fence(\"probe\"),\n\
            now: Date.now(),\n\
          };\n\
        }\n\
        export async function run() {\n\
          return { r: Math.random(), f: fence(\"in-run\") };\n\
        }\n";

    let dir_a = TempDir::new().expect("tempdir a");
    std::fs::write(dir_a.path().join("pipeline.js"), script).expect("write a");
    let vm_a = ScriptVm::load(&dir_a.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("vm_a loads");

    let dir_b = TempDir::new().expect("tempdir b");
    std::fs::write(dir_b.path().join("pipeline.js"), script).expect("write b");
    let vm_b = ScriptVm::load(&dir_b.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("vm_b loads");

    let plan_env = BTreeMap::from([("E1".to_string(), "one".to_string())]);
    let a1 = vm_a.plan(plan_env.clone()).expect("vm_a plan 1");
    let a2 = vm_a.plan(plan_env.clone()).expect("vm_a plan 2");

    let b1 = vm_b.plan(plan_env.clone()).expect("vm_b plan 1");
    let mut run = vm_b
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run starts");
    let run_out = finished_bounded(&mut run, "intervening run")
        .await
        .expect("run ok");
    assert!(run_out.is_some());
    let b2 = vm_b.plan(plan_env).expect("vm_b plan 2 after run");

    assert_eq!(a1, b1, "initial plan() outputs must match across VMs");
    assert_ne!(a2, a1, "consecutive plan() calls must advance PRNG state");
    assert_eq!(
        b2, a2,
        "intervening run() must not rewind or perturb plan() PRNG progression"
    );
}

#[rstest::rstest]
#[case::outside_relative("await import(\"../outside.js\");", "../outside.js")]
#[case::orno_with_attributes("await import(\"orno\", { with: { type: \"json\" } });", "orno")]
#[tokio::test]
async fn module_rejection_error_exposes_no_own_symbols_and_preserves_classification(
    #[case] import_stmt: &str,
    #[case] expected_specifier: &str,
) {
    let (_dir, vm) = vm_for(&format!(
        "try {{\n\
           {import_stmt}\n\
         }} catch (err) {{\n\
           if (Object.getOwnPropertySymbols(err).length !== 0) {{\n\
             throw new Error(\"leaked own symbol\");\n\
           }}\n\
           throw err;\n\
         }}"
    ));
    let mut run = start(&vm);

    match finished_bounded(&mut run, "module rejection symbol inspection")
        .await
        .expect_err("module rejection must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, expected_specifier);
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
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

#[cfg(unix)]
#[rstest::rstest]
#[case::healthy(false)]
#[case::rebuilt(true)]
#[tokio::test]
async fn dynamic_import_resolves_the_current_in_root_alias(#[case] rebuild: bool) {
    use std::os::unix::fs::symlink;

    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    let alias = dir.path().join("alias.js");
    std::fs::write(dir.path().join("first.js"), "export const tag = 'first';")
        .expect("write first helper");
    std::fs::write(dir.path().join("second.js"), "export const tag = 'second';")
        .expect("write second helper");
    symlink("first.js", &alias).expect("link to first helper");
    std::fs::write(
        &entry,
        r"import { tag as startup } from './alias.js';
          const retained = [];
          let completed = 0;
          export function plan() { return { startup }; }
          export async function run(ctx) {
            if (ctx.run.id === 'exhaust') {
              while (true) retained.push(new ArrayBuffer(16 * 1024));
            }
            const { tag: live } = await import('./alias.js');
            return { startup, live, completed: ++completed };
          }",
    )
    .expect("write pipeline");
    let limits = ScriptLimits {
        memory_bytes: 2 * 1024 * 1024,
        ..ScriptLimits::default()
    };
    let vm = ScriptVm::load(&entry, &limits).expect("module loads");

    let mut initial = start(&vm);
    assert_eq!(
        finished_bounded(&mut initial, "initial import")
            .await
            .expect("initial import succeeds"),
        Some(json!({ "startup": "first", "live": "first", "completed": 1 }))
    );
    std::fs::remove_file(&alias).expect("unlink first helper");
    symlink("second.js", &alias).expect("link to second helper");

    if rebuild {
        exhaust_realm(&vm, limits.memory_bytes).await;
    }

    let mut next = start(&vm);
    let completed = if rebuild { 1 } else { 2 };
    assert_eq!(
        finished_bounded(&mut next, "import after retargeting")
            .await
            .expect("import after retargeting succeeds"),
        Some(json!({ "startup": "first", "live": "second", "completed": completed }))
    );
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

#[rstest::rstest]
#[case::deterministic_setup("configured", true)]
#[case::setup_depends_on_an_old_run("from-run", false)]
#[case::replay_changes_valid_spec("changed-spec", false)]
#[case::replay_changes_only_setup("same-spec", false)]
#[tokio::test]
async fn dirty_recovery_respects_admitted_plan_setup(
    #[case] input: &str,
    #[case] replayable: bool,
) {
    let limits = ScriptLimits {
        memory_bytes: 2 * 1024 * 1024,
        ..ScriptLimits::default()
    };
    let (_dir, vm) = vm_for_admitted_plan_recovery(&limits);
    let clean_runs = if replayable {
        [1, 2]
    } else {
        let mut warmup = start(&vm);
        assert_eq!(
            finished_bounded(&mut warmup, "warmup for dependent plan")
                .await
                .expect("warmup succeeds"),
            Some(json!({ "mode": "unconfigured", "runs": 1 }))
        );
        [2, 3]
    };
    let plan_env = BTreeMap::from([("E1".to_owned(), input.to_owned())]);
    let plan = vm.plan(plan_env).expect("plan succeeds");
    assert_eq!(plan["budget"]["timeout_secs"], json!(60));
    let spec = PipelineSpec::from_plan_value(plan, &vm.declared().secrets).expect("valid spec");
    vm.admit_console(&spec, &Arc::new(Redactor::new(&BTreeMap::new())));

    for runs in clean_runs {
        let mut clean = start(&vm);
        assert_eq!(
            finished_bounded(&mut clean, "clean run")
                .await
                .expect("admitted setup is available"),
            Some(json!({ "mode": input, "runs": runs }))
        );
    }

    exhaust_realm(&vm, limits.memory_bytes).await;

    let mut next = start(&vm);
    let recovered = finished_bounded(&mut next, "first run after dirty retirement").await;
    if replayable || (input == "same-spec" && recovered.is_ok()) {
        assert_eq!(
            recovered.expect("the original plan setup is restored"),
            Some(json!({ "mode": input, "runs": 1 }))
        );
    } else {
        assert!(
            matches!(recovered, Err(ScriptError::Engine(ref message)) if message.contains("rebuild")),
            "a plan that cannot restore its admitted setup must block recovery: {recovered:?}"
        );
    }
}

fn vm_for_admitted_plan_recovery(limits: &ScriptLimits) -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    std::fs::write(
        &entry,
        r"export const env = ['E1'];
          let mode = 'unconfigured';
          let runs = 0;
          const retained = [];
          export function plan(ctx) {
            if (ctx.env.E1 === 'from-run' && runs === 0) throw new Error('prior run required');
            mode = ctx.env.E1;
            if (mode === 'same-spec' && runs === 0) mode = 'lost-prior-setup';
            const timeoutSecs = mode === 'changed-spec' && runs === 0 ? 120 : 60;
            return { budget: { max_agent_calls: 1, timeout_secs: timeoutSecs } };
          }
          export async function run(ctx) {
            if (ctx.run.id === 'exhaust') {
              while (true) retained.push(new ArrayBuffer(16 * 1024));
            }
            return { mode, runs: ++runs };
          }",
    )
    .expect("write pipeline");
    let vm = ScriptVm::load(&entry, limits).expect("module loads");
    (dir, vm)
}

#[test]
fn recovery_admission_allows_replay_or_explicit_replan_for_a_post_run_plan() {
    run_recovery_test(check_post_run_plan_recovery);
}

async fn check_post_run_plan_recovery() {
    let (dir, vm) = vm_for_recovery_admission();
    assert_recovery_admission_run(&vm, "completed", "unconfigured").await;
    let accepted = accept_recovery_plan(&vm, "configured");
    assert_recovery_admission_run(&vm, "before-abort", "configured").await;
    std::fs::write(dir.path().join("startup.txt"), "changed startup")
        .expect("change startup input");

    abort_run1_at_gate(&vm).await;

    let mut next = start(&vm);
    match finished_bounded(&mut next, "first run after cancellation").await {
        Ok(value) => assert_eq!(value, Some(recovery_run_output("configured"))),
        Err(error) => {
            assert_recovery_required(&error);
            assert_eq!(accept_recovery_plan(&vm, "configured"), accepted);
        },
    }
    assert_recovery_admission_run(&vm, "recovered", "configured").await;
    assert_recovery_admission_run(&vm, "reused", "configured").await;
}

#[test]
fn recovery_admission_replays_verified_setup_after_a_completed_run_and_dirty_abort() {
    run_recovery_test(check_verified_setup_replay);
}

#[test]
fn recovery_admission_replays_without_reemitting_admitted_console() {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buffer = install_global_capture();
    with_recovery_deadline(move || {
        let dir = TempDir::new().expect("tempdir");
        let entry = dir.path().join("pipeline.js");
        std::fs::write(
            &entry,
            r"export const env = ['E1'];
              const retained = [];
              let setup = false;
              console.warn('console-replay-startup', 'startup@console-replay.example.test');
              export function plan() {
                setup = true;
                console.warn('console-replay-plan', 'plan@console-replay.example.test');
                return { budget: { max_agent_calls: 1, timeout_secs: 60 },
                         middleware: { pii: { recognizers: [{ id: 'email', kind: 'email', action: 'block' }] } } };
              }
              export function run(ctx) {
                while (ctx.run.id === 'exhaust') retained.push(new ArrayBuffer(16 * 1024));
                console.error('console-replay-run', 'run@console-replay.example.test');
                return [setup, retained.length];
              }",
        )
        .expect("write pipeline");
        let limits = ScriptLimits {
            memory_bytes: 2 * 1024 * 1024,
            ..ScriptLimits::default()
        };
        let vm = ScriptVm::load(&entry, &limits).expect("module loads");
        let check_messages = |expected: &[&str]| {
            let captured = capture_drain(&buffer);
            assert!(!captured.contains("@console-replay.example.test"));
            let omitted = " [console argument omitted by privacy policy]";
            let actual: Vec<_> = captured
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).expect("tracing JSON"))
                .filter_map(|event| {
                    let message = event["fields"]["message"].as_str()?;
                    let stage = message.strip_prefix("console-replay-")?;
                    let stage = stage.strip_suffix(omitted).expect("blocked argument");
                    Some(stage.to_owned())
                })
                .collect();
            assert_eq!(actual, expected);
        };
        check_messages(&[]);
        accept_recovery_plan(&vm, "one");
        check_messages(&["startup", "plan"]);
        let mut builder = tokio::runtime::Builder::new_current_thread();
        let runtime = builder.enable_time().build().expect("test runtime");
        runtime.block_on(async {
            exhaust_realm(&vm, limits.memory_bytes).await;
            let result = finished_bounded(&mut start(&vm), "recovered").await;
            assert_eq!(result.expect("run ok"), Some(json!([true, 0])));
        });
        check_messages(&["startup", "plan", "run"]);
    });
}

async fn check_verified_setup_replay() {
    let (dir, vm) = vm_for_recovery_admission();
    accept_recovery_plan(&vm, "live");
    assert_recovery_admission_run(&vm, "completed", "accepted setup").await;
    std::fs::write(dir.path().join("startup.txt"), "changed startup")
        .expect("change startup input");

    abort_run1_at_gate(&vm).await;

    assert_recovery_admission_run(&vm, "recovered", "accepted setup").await;
}

#[test]
fn recovery_admission_requires_a_new_plan_when_same_json_hides_prior_run_state() {
    run_recovery_test(check_prior_run_dependent_setup_recovery);
}

async fn check_prior_run_dependent_setup_recovery() {
    let (_dir, vm) = vm_for_recovery_admission();
    let initial = accept_recovery_plan(&vm, "derive");
    assert_recovery_admission_run(&vm, "completed", "startup default").await;
    assert_eq!(accept_recovery_plan(&vm, "derive"), initial);
    assert_recovery_admission_run(&vm, "before-abort", "from completed run").await;

    abort_run1_at_gate(&vm).await;

    for id in ["blocked", "still-blocked"] {
        let mut blocked = vm
            .run(params_with_id(id, Duration::from_secs(5)))
            .expect("blocked run receives a terminal event");
        let error = finished_bounded(&mut blocked, id)
            .await
            .expect_err("the same spec does not restore the setup derived from a retired run");
        assert_recovery_required(&error);
    }
    assert_eq!(accept_recovery_plan(&vm, "replacement"), initial);
    assert_recovery_admission_run(&vm, "recovered", "replacement: unconfigured").await;
    assert_recovery_admission_run(&vm, "reused", "replacement: unconfigured").await;
}

#[test]
fn recovery_admission_discards_setup_from_a_divergent_live_file_replay() {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buffer = install_global_capture();
    run_recovery_test(move || {
        check_divergent_file_replay_recovery(move || {
            capture_drain(&buffer)
                .matches("replacement plan ready")
                .count()
        })
    });
}

async fn check_divergent_file_replay_recovery(replacement_messages: impl Fn() -> usize) {
    let (dir, vm) = vm_for_recovery_admission();
    let accepted = accept_recovery_plan(&vm, "live");
    std::fs::write(dir.path().join("live.txt"), "changed setup").expect("change plan input");

    abort_run1_at_gate(&vm).await;

    let mut next = start(&vm);
    let error = finished_bounded(&mut next, "run after a divergent replay")
        .await
        .expect_err("the changed plan input invalidates automatic recovery");
    assert_recovery_required(&error);
    let replacement = vm
        .plan(BTreeMap::from([(
            "E1".to_owned(),
            "replacement-logged".to_owned(),
        )]))
        .expect("replacement plan succeeds");
    assert_eq!(replacement, accepted);
    assert_eq!(replacement_messages(), 0, "replacement awaits admission");
    let spec = PipelineSpec::from_plan_value(replacement, &vm.declared().secrets)
        .expect("valid replacement plan");
    let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
    vm.admit_console(&spec, &redactor);
    assert_eq!(
        replacement_messages(),
        1,
        "replacement admission flushes once"
    );
    vm.admit_console(&spec, &redactor);
    assert_eq!(
        replacement_messages(),
        1,
        "later admission does not flush again"
    );
    assert_recovery_admission_run(&vm, "recovered", "replacement: unconfigured").await;
}

fn run_recovery_test<F: Future<Output = ()> + 'static>(
    scenario: impl FnOnce() -> F + Send + 'static,
) {
    with_recovery_deadline(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("test runtime")
            .block_on(scenario());
    });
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

fn vm_for_recovery_admission() -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    std::fs::write(dir.path().join("startup.txt"), "pinned startup").expect("write startup input");
    std::fs::write(dir.path().join("live.txt"), "accepted setup").expect("write plan input");
    std::fs::write(
        &entry,
        r"import { file } from 'orno';
          export const env = ['E1'];
          const startup = file('startup.txt');
          let previous = 'startup default';
          let setup = 'unconfigured';
          let aborted = false;
          export function plan(ctx) {
            switch (ctx.env.E1) {
              case 'derive': setup = previous; break;
              case 'live': setup = file('live.txt'); break;
              case 'replacement-logged':
                console.warn('replacement plan ready');
                setup = 'replacement: ' + setup;
                break;
              case 'replacement': setup = 'replacement: ' + setup; break;
              default: setup = ctx.env.E1;
            }
            return {
              budget: { max_agent_calls: 1, timeout_secs: 60 },
              agents: {
                triage: {
                  model: 'fixture', provider: 'openai',
                  policy: { max_iterations: 1, max_total_tokens: 100, max_tool_calls: 0,
                            max_subagent_depth: 0, allow_mutations: false, allow_network: false },
                },
              },
            };
          }
          export async function run(ctx) {
            if (ctx.run.id === 'completed') previous = 'from completed run';
            if (ctx.run.id === 'run1') {
              aborted = true;
              for (let i = 0; i < 16_384; i++) queueMicrotask(() => {});
              ctx.agent.triage('gate');
              while (true) {}
            }
            return { setup, startup, aborted };
          }",
    )
    .expect("write pipeline");
    let vm = ScriptVm::load(&entry, &ScriptLimits::default()).expect("module loads");
    (dir, vm)
}

fn accept_recovery_plan(vm: &ScriptVm, input: &str) -> Value {
    let value = vm
        .plan(BTreeMap::from([("E1".to_owned(), input.to_owned())]))
        .expect("explicit plan succeeds");
    let spec =
        PipelineSpec::from_plan_value(value.clone(), &vm.declared().secrets).expect("valid spec");
    vm.admit_console(&spec, &Arc::new(Redactor::new(&BTreeMap::new())));
    value
}

fn assert_recovery_required(error: &ScriptError) {
    assert!(
        matches!(error, ScriptError::Engine(message) if message.contains("rebuild") && message.contains("setup")),
        "expected a recovery setup error, got {error:?}"
    );
}

fn recovery_run_output(setup: &str) -> Value {
    json!({ "setup": setup, "startup": "pinned startup", "aborted": false })
}

async fn assert_recovery_admission_run(vm: &ScriptVm, id: &str, setup: &str) {
    let mut run = vm
        .run(params_with_id(id, Duration::from_secs(5)))
        .expect("run starts");
    assert_eq!(
        finished_bounded(&mut run, id).await.expect("run succeeds"),
        Some(recovery_run_output(setup))
    );
}

#[tokio::test]
async fn rust_custom_nodes_have_no_javascript_context_binding() {
    let (_dir, vm) = vm_for(
        r#"
        const missing = async (kind, invoke) => {
            try {
                await invoke();
                return false;
            } catch (error) {
                return error instanceof TypeError && error.message.includes("unknown " + kind);
            }
        };
        return [
            typeof ctx.custom,
            typeof ctx["custom/fixture"],
            Object.hasOwn(globalThis, "__orno_host"),
            await missing("agent", () => ctx.agent["custom/fixture"]("fixture")),
            await missing("cmd", () => ctx.cmd["custom/fixture"]([])),
        ];
        "#,
    );
    let mut run = start(&vm);
    let output = tokio::time::timeout(Duration::from_secs(5), finished(&mut run))
        .await
        .expect("VM finishes without a host call")
        .expect("run succeeds");
    assert_eq!(
        output,
        Some(json!(["undefined", "undefined", false, true, true]))
    );
}

#[test]
fn pipeline_plan_refuses_rust_custom_declarations() {
    let mut plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    assert!(PipelineSpec::from_plan_value(plan.clone(), &[]).is_ok());
    plan["custom"] = json!({"fixture": {}});
    let error = PipelineSpec::from_plan_value(plan, &[]).expect_err("plan accepted custom field");
    assert!(error.to_string().contains("custom"), "{error}");
}
