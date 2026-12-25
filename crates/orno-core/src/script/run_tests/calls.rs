//! Calls a script makes: answers, rejections, ids, input fences and `ctx`.

use super::*;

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
    let body = "return [Date.now(), new Date().getTime(), Math.random(), \
                performance.timeOrigin + performance.now()];";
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
    assert_eq!(a[0], a[3]);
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
