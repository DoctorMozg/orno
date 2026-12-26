//! Token, cache and cost totals of calls and runs.

use super::*;

/// The `run_finished` envelope's event, which closes every stream.
fn run_finished(done: &Finished) -> &Value {
    let last = &done.events.last().expect("events")["event"];
    assert_eq!(last["type"], "run_finished", "{last}");
    last
}

fn cached_reply(req: &LlmRequest) -> Result<LlmResponse, LlmError> {
    let mut reply = text_reply(&format!("echo: {}", req.prompt));
    let usage = reply.usage.as_mut().expect("text_reply reports usage");
    usage.cache_read_tokens = Some(4);
    usage.cache_write_tokens = Some(2);
    Ok(reply)
}

/// One input token costs $1 and one output token $2, so 10 + 5 tokens cost $20.
fn priced(spec: &mut Value) {
    spec["agents"]["lens"]["price"] =
        json!({ "input_usd_per_mtok": 1_000_000.0, "output_usd_per_mtok": 2_000_000.0 });
}

#[tokio::test]
async fn run_finished_usage_totals_every_agent_call() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "await ctx.agent.lens('one'); await ctx.agent.lens('two'); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let finished = run_finished(&done);
    assert_eq!(
        finished["usage"],
        json!({ "input_tokens": 20, "output_tokens": 10, "total_tokens": 30 })
    );
}

#[tokio::test]
async fn run_finished_usage_is_present_and_zero_when_no_agent_ran() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "await ctx.cmd.echo(['hi']); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        run_finished(&done)["usage"],
        json!({ "input_tokens": 0, "output_tokens": 0, "total_tokens": 0 })
    );
}

#[tokio::test]
async fn run_finished_usage_sums_cache_counts_and_cost() {
    let mut spec = spec_json(&budget(4, 30));
    priced(&mut spec);
    let s = script(
        &spec,
        "await ctx.agent.lens('one'); await ctx.agent.lens('two'); return 1;",
    );

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let usage = &run_finished(&done)["usage"];
    assert_eq!(
        (
            &usage["input_tokens"],
            &usage["output_tokens"],
            &usage["total_tokens"],
            &usage["cache_read_tokens"],
            &usage["cache_write_tokens"],
        ),
        (&json!(20), &json!(10), &json!(30), &json!(8), &json!(4)),
        "{usage}"
    );
    let cost = usage["cost_usd"]
        .as_f64()
        .expect("a priced run reports cost");
    assert!((cost - 40.0).abs() < 1e-9, "{cost}");
}

#[tokio::test]
async fn run_finished_usage_survives_a_token_budget_breach() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 5, "max_total_tokens": 20, "timeout_secs": 30 })),
        "await ctx.agent.lens(\"one\"); await ctx.agent.lens(\"two\"); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens
            })
        ),
        "{:?}",
        done.outcome.error
    );
    let finished = run_finished(&done);
    assert_eq!(finished["ok"], false);
    // Both calls were paid for, the one that crossed the limit included.
    assert_eq!(
        finished["usage"],
        json!({ "input_tokens": 20, "output_tokens": 10, "total_tokens": 30 }),
        "{finished}"
    );
}

#[tokio::test]
async fn agent_result_usage_carries_totals_and_cache_counts() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "return (await ctx.agent.lens('x')).usage;",
    );

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.outcome.output,
        Some(json!({
            "input_tokens": 10,
            "output_tokens": 5,
            "total_tokens": 15,
            "cache_read_tokens": 4,
            "cache_write_tokens": 2,
        }))
    );
}

#[tokio::test]
async fn agent_result_usage_reports_cost_for_a_priced_agent() {
    let mut spec = spec_json(&budget(4, 30));
    priced(&mut spec);
    let s = script(&spec, "return (await ctx.agent.lens('x')).usage;");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    let usage = done.outcome.output.expect("usage returned");
    assert_eq!(usage["total_tokens"], 15, "{usage}");
    assert_eq!(usage["input_tokens"], 10, "{usage}");
    assert_eq!(usage["output_tokens"], 5, "{usage}");
    let cost = usage["cost_usd"]
        .as_f64()
        .expect("priced call reports cost");
    assert!((cost - 20.0).abs() < 1e-9, "{cost}");
}

#[tokio::test]
async fn agent_result_hides_cache_counts_under_pii() {
    let mut spec = spec_json(&budget(4, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(&spec, "return (await ctx.agent.lens('x')).usage;");

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    let usage = done.outcome.output.expect("usage returned");
    assert_eq!(usage["input_tokens"], 10, "{usage}");
    assert_eq!(usage["output_tokens"], 5, "{usage}");
    assert_eq!(usage["total_tokens"], 15, "{usage}");
    assert!(usage.get("cache_read_tokens").is_none(), "{usage}");
    assert!(usage.get("cache_write_tokens").is_none(), "{usage}");
}

/// Forwards to the real agent executor and keeps each node output it returns.
struct NodeOutputTap {
    inner: AgentExecutor,
    outputs: Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl NodeExecutor for NodeOutputTap {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let resp = self.inner.execute(run_id, id, req).await?;
        self.outputs.lock().expect("lock").push(resp.output.clone());
        Ok(resp)
    }
}

/// The parent `lens` asks `child` once, then answers; only the child's reply reports cache counts.
fn pii_child_cache_transport() -> Arc<FakeTransport> {
    FakeTransport::new(|request| {
        if request.model.as_ref() == "child-model" {
            return cached_reply(request);
        }
        let answered = request
            .messages
            .iter()
            .any(|message| matches!(message, crate::llm::OrnoChatMessage::ToolResult { .. }));
        if answered {
            return Ok(text_reply("parent done"));
        }
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "child-call".to_string(),
            fn_name: "subagent_child".to_string(),
            fn_arguments: json!({ "prompt": "child input" }),
        }];
        Ok(reply)
    })
}

#[tokio::test]
async fn pii_child_cache_counts_stay_out_of_a_plain_parent_result_and_tape() {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["child"] = spec["agents"]["lens"].clone();
    spec["agents"]["child"]["model"] = json!("child-model");
    spec["agents"]["child"]["middleware"]["pii"] = email_pii("redact");
    spec["agents"]["lens"]["allowed_tools"] = json!(["subagent.child"]);
    spec["agents"]["lens"]["policy"]["max_subagent_depth"] = json!(1);
    spec["agents"]["lens"]["policy"]["max_iterations"] = json!(2);
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let s = script(
        &spec,
        "return (await ctx.agent.lens('parent input')).usage;",
    );
    let transport = pii_child_cache_transport();
    let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
    let tap = Arc::new(NodeOutputTap {
        inner: test_agent_executor(transport.clone(), &sink, false, &s.spec),
        outputs: Mutex::new(Vec::new()),
    });
    let recording = s.dir.path().join("pii-child.ndjson");
    let setup = TapeSetup {
        record_to: Some(recording.clone()),
        agent_executor: Some(tap.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, transport.clone(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        transport.prompts().len(),
        3,
        "parent, child, then parent again"
    );
    // Three 10 + 5 turns; the child's cache counts reveal shared prefixes, so none surface.
    assert_eq!(
        done.outcome.output,
        Some(json!({ "input_tokens": 30, "output_tokens": 15, "total_tokens": 45 }))
    );
    let outputs = tap.outputs.lock().expect("lock").clone();
    let [output] = outputs.as_slice() else {
        panic!("one parent agent call: {outputs:?}");
    };
    let total = &output["total_usage"];
    assert_eq!(total["total_tokens"], 45, "{total}");
    for field in ["cache_read_tokens", "cache_write_tokens"] {
        assert!(
            total.get(field).is_none_or(|count| count == 0),
            "{field} in {total}"
        );
    }
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    assert_eq!(
        entry["usage"],
        json!({ "total_tokens": 45, "input_tokens": 30, "output_tokens": 15 })
    );
}

#[rstest::rstest]
#[case::run_default("run", "await ctx.agent.lens('one'); return 1;", 1)]
#[case::agent_scope("lens", "await ctx.agent.lens('one'); return 1;", 1)]
#[case::other_agent_has_pii(
    "lens",
    "await ctx.agent.plain('one'); await ctx.agent.lens('two'); return 1;",
    2
)]
#[tokio::test]
async fn run_finished_usage_omits_cache_counts_when_pii_is_active(
    #[case] pii_scope: &str,
    #[case] body: &str,
    #[case] calls: u64,
) {
    let mut spec = spec_json(&budget(4, 30));
    // `plain` has no pii of its own; its cache counts must still stay off the run total.
    spec["agents"]["plain"] = spec["agents"]["lens"].clone();
    if pii_scope == "run" {
        spec["middleware"]["pii"] = email_pii("redact");
    } else {
        spec["agents"][pii_scope]["middleware"]["pii"] = email_pii("redact");
    }
    let s = script(&spec, body);

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    // Cache counts reveal shared prompt prefixes, as on `llm_response_received`.
    assert_eq!(
        run_finished(&done)["usage"],
        json!({
            "input_tokens": 10 * calls,
            "output_tokens": 5 * calls,
            "total_tokens": 15 * calls,
        })
    );
}
