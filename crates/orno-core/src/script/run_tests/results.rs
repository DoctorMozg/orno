//! How the value returned by `run` becomes the output, and how a throw is reported.

use super::*;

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
