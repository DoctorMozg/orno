//! The VM side of `run()`: calls out, promises, limits. What the host does
//! with a call is tested in `execution::script_run`.

use std::collections::BTreeMap;
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;

use super::{HostCall, HostKind, RunParams, ScriptEvent, ScriptLimits, ScriptRun, ScriptVm};
use crate::error::ScriptError;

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
        ScriptEvent::Call(call) => *call,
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

#[tokio::test]
async fn undefined_and_null_results_are_no_output() {
    for body in ["return;", "return null;", ""] {
        let (_dir, vm) = vm_for(body);
        let mut run = start(&vm);
        assert_eq!(finished(&mut run).await.expect("run ok"), None, "{body}");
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
