//! How script calls run: order, fan-out, node ids and reported failures.

use super::*;

#[tokio::test]
async fn sequential_calls_stream_in_order() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const a = await ctx.cmd.echo([\"hi\"]);\n\
         const b = await ctx.agent.lens(`saw ${a.stdout.trim()}`);\n\
         return { out: b.text, usage: b.usage };",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn promise_all_fans_out_with_ids_in_call_order() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const r = await Promise.all([ctx.agent.lens(\"a\"), ctx.agent.lens(\"b\")]);\n\
         return r.map((x) => x.text);",
    );

    let done = run_script(&s, FakeTransport::echo(), 1).await;

    assert_eq!(done.outcome.output, Some(json!(["echo: a", "echo: b"])));
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn fan_out_runs_calls_at_the_same_time() {
    let dir = tempfile::tempdir().expect("tempdir");
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 4, "max_cmd_calls": 4, "timeout_secs": 30 })),
        "const both = await Promise.all([ctx.cmd.meet([\"a\", \"b\"]), ctx.cmd.meet([\"b\", \"a\"])]);\n\
         return both.map((step) => step.ok);",
    );
    // Each call waits for the other's file, so they only finish when both are running.
    let mut spec = s.spec.clone();
    spec.commands.insert(
        "meet".to_string(),
        serde_json::from_value(json!({ "argv": [
            "sh", "-c", "touch \"$0/$1\"; until [ -e \"$0/$2\" ]; do sleep 0.01; done", dir.path()
        ] }))
        .expect("command"),
    );
    let s = Script { spec, ..s };

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!([true, true])));
}

#[tokio::test]
async fn a_loop_feeds_each_answer_into_the_next_prompt() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "let text = \"draft\";\n\
         for (let i = 0; i < 3; i++) { text = (await ctx.agent.lens(`fix: ${text}`)).text; }\n\
         return text;",
    );
    let transport = FakeTransport::echo();

    let done = run_script(&s, transport.clone(), 4).await;

    assert_eq!(
        transport.prompts(),
        [
            "fix: draft",
            "fix: echo: fix: draft",
            "fix: echo: fix: echo: fix: draft"
        ]
    );
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn a_caught_agent_failure_leaves_the_run_ok() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "try { await ctx.agent.lens(\"x\"); } catch (e) { \
         return { name: e.name, kind: e.kind, isError: e instanceof Error }; }",
    );
    let transport = FakeTransport::new(|_| {
        Err(LlmError::AuthFailed {
            provider: "openai".to_string(),
        })
    });

    let done = run_script(&s, transport, 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.failed_nodes, ["lens#1"]);
    let output = done.outcome.output.clone().expect("output");
    assert_eq!(output["name"], "OrnoError");
    assert_eq!(output["isError"], true);
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn settled_rejections_name_their_node_and_reason_code() {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let s = script(
        &spec,
        "const all = await Promise.allSettled([ctx.agent.lens(\"a\"), ctx.agent.lens(\"b\")]);\n\
         return all.map((r) => ({ node_id: r.reason.node_id, kind: r.reason.kind, \
         reason_code: r.reason.reason_code, tool_name: r.reason.tool_name }));",
    );
    let transport = FakeTransport::new(|_| {
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "Nope".into(),
            fn_arguments: json!({}),
        }];
        Ok(reply)
    });

    let done = run_script(&s, transport, 4).await;

    let rejection = |node_id: &str| {
        json!({ "node_id": node_id, "kind": "tool_denied",
                "reason_code": "not_listed", "tool_name": "Nope" })
    };
    assert_eq!(
        done.outcome.output,
        Some(json!([rejection("lens#1"), rejection("lens#2")]))
    );
}

#[tokio::test]
async fn orno_error_kind_names_the_node_failure() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "try { await ctx.agent.lens(\"x\"); } catch (e) { return e.kind; }",
    );
    let transport = FakeTransport::new(|_| Err(LlmError::Rejected("nope".to_string())));

    let done = run_script(&s, transport, 4).await;

    assert_eq!(done.outcome.output, Some(json!("executor_error")));
}

#[tokio::test]
async fn an_unknown_agent_is_a_type_error_at_the_call() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "try { await ctx.agent.nobody(\"x\"); } catch (e) { return e.name; }",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert_eq!(done.outcome.output, Some(json!("TypeError")));
    assert!(
        done.events
            .iter()
            .all(|e| e["event"]["type"] != "node_started")
    );
}

#[rstest::rstest]
#[case::substituted(Some("XHIGH"), true, json!({ "requested": "XHIGH", "resolved": "high" }))]
#[case::endpoint_default(Some("HIGH"), false, json!({ "requested": "HIGH", "resolved": null }))]
#[case::no_effort(None, false, Value::Null)]
#[tokio::test]
async fn agent_result_effort_reports_the_requested_and_resolved_level(
    #[case] effort: Option<&str>,
    #[case] resolving: bool,
    #[case] expected: Value,
) {
    let mut spec = spec_json(&budget(4, 30));
    if let Some(effort) = effort {
        spec["agents"]["lens"]["effort"] = json!(effort);
    }
    let s = script(
        &spec,
        "const r = await ctx.agent.lens('x'); return { effort: r.effort ?? null };",
    );
    let setup = TapeSetup {
        agent_executor: resolving.then(|| {
            Arc::new(AgentExecutor::with_defaults(
                Arc::new(HighEffortTransport(crate::llm::ScriptedTransport::new(
                    vec![text_reply("done")],
                ))),
                Arc::new(InMemorySink::new()),
            )) as Arc<dyn NodeExecutor>
        }),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 4, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!({ "effort": expected })));
}
