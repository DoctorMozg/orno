//! The mutation and network gates.

use super::*;

#[tokio::test]
async fn mutations_denied_feeds_back_as_tool_result_and_loop_continues() {
    // Bounded effects via the feed-back mechanism. A denied mutation is *not*
    // a terminal error — the denial string reaches the next LLM turn as a
    // `ToolResult` and the model adapts. The loop only terminates on iteration
    // limit, budget, unknown tool, or a final text turn.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::Mutations, "mutation done"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("understood, I cannot mutate"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = false;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("policy denial must not terminate the loop — it feeds back to the model");

    assert!(
        out.content.contains("cannot mutate"),
        "final output should carry the model's acknowledgment: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let denied_event = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolDenied { .. }))
        .expect("ToolDenied must fire for a mutations denial");
    if let Event::ToolDenied {
        tool_name, reason, ..
    } = &denied_event.event
    {
        assert_eq!(tool_name, "EchoTool");
        assert!(
            reason.contains("allow_mutations=false"),
            "reason was: {reason}",
        );
    } else {
        panic!("unexpected event type");
    }
}

#[tokio::test]
async fn tool_denied_emits_declared_name_for_dotted_subagent() {
    // When a dotted declared name (`subagent.child`) is sanitized
    // to wire form (`subagent_child`) at the schema boundary, a policy denial
    // must still surface the declared form operators wrote in their pipeline.
    // Otherwise an event reader grepping for the tool name in their allowed_tools
    // cannot find the matching `ToolDenied` and the feed-back string back to
    // the model uses a name that does not appear anywhere in the
    // operator-authored config.
    use crate::test_support::agent::DottedMutationTool;

    let sink = Arc::new(InMemorySink::new());
    let dotted = Arc::new(DottedMutationTool);

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "subagent_child", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledging mutation denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![dotted]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.allow_mutations = false;
    req.allowed_tools = vec!["subagent.child".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("mutations denial must feed back, not terminate");

    let events = sink.snapshot();
    let denied = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolDenied { .. }))
        .expect("ToolDenied must fire for a dotted-name mutations denial");
    if let Event::ToolDenied {
        tool_name, reason, ..
    } = &denied.event
    {
        assert_eq!(
            tool_name, "subagent.child",
            "ToolDenied.tool_name must be the declared form, not the wire form `subagent_child`",
        );
        assert!(
            reason.contains("allow_mutations=false"),
            "denial reason must name the gate: {reason:?}",
        );
    } else {
        panic!("unexpected event type");
    }

    // The feed-back string back to the model must also use the declared form so
    // the model sees consistent naming with the `allowed_tools` the operator wrote.
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must fire for a denied dotted-name call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.starts_with("denied: tool `subagent.child`"),
            "feed-back string must use the declared form: {output_excerpt:?}",
        );
    }
}

#[tokio::test]
async fn network_denied_feeds_back_as_tool_result_and_loop_continues() {
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::Network, "net done"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("understood, I cannot reach network"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = false;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("network denial must feed back, not terminate");

    assert!(
        out.content.contains("cannot reach network"),
        "final output should carry the model's acknowledgment: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must fire for a denied network call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("allow_network=false"),
            "denial excerpt must name the gate: {output_excerpt:?}",
        );
    }
    let tool_denied = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolDenied { .. }))
        .expect("ToolDenied must fire for a network denial");
    if let Event::ToolDenied {
        tool_name, reason, ..
    } = &tool_denied.event
    {
        assert_eq!(tool_name, "EchoTool");
        assert!(
            reason.contains("allow_network=false"),
            "ToolDenied.reason must name the gate: {reason:?}",
        );
    }
}

#[tokio::test]
async fn mutations_and_network_tool_denied_when_mutations_false() {
    // `MutationsAndNetwork` is the effect class for Bash and any tool that
    // both mutates state and opens network sockets. The gate must deny when
    // EITHER underlying flag is off — here `allow_mutations=false` blocks
    // even when network is allowed. Denial is non-terminal: the loop feeds
    // the denial string back as a `ToolResult` and the model continues.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(
        ToolEffect::MutationsAndNetwork,
        "should not run",
    ));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledged mutation denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = false;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["EchoTool".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("MutationsAndNetwork denial must feed back, not terminate");

    let events = sink.snapshot();
    let reason = events
        .iter()
        .find_map(|e| match &e.event {
            Event::ToolDenied { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .expect("ToolDenied must fire when mutations are disallowed");
    assert!(
        reason.contains("allow_mutations=false"),
        "reason must name the mutations gate: {reason:?}",
    );
}

#[tokio::test]
async fn mutations_and_network_tool_denied_when_network_false() {
    // Mirror of the prior test on the second underlying flag. With
    // `allow_mutations=true` and `allow_network=false`, the same combined
    // effect must still be denied — neither half can be satisfied alone.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(
        ToolEffect::MutationsAndNetwork,
        "should not run",
    ));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledged network denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = true;
    req.policy.allow_network = false;
    req.allowed_tools = vec!["EchoTool".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("MutationsAndNetwork denial must feed back, not terminate");

    let events = sink.snapshot();
    let reason = events
        .iter()
        .find_map(|e| match &e.event {
            Event::ToolDenied { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .expect("ToolDenied must fire when network is disallowed");
    assert!(
        reason.contains("allow_network=false"),
        "reason must name the network gate: {reason:?}",
    );
}

#[tokio::test]
async fn bash_with_allowed_domains_and_allow_network_is_permitted() {
    // `allowed_domains` is an HTTP-tool domain filter — it gates URL-bearing
    // `Network` effect tools, not the broader `MutationsAndNetwork` class
    // that covers Bash. A user who configures `allowed_domains` for
    // `WebFetch` while also enabling Bash must still be able to invoke
    // Bash; the `allow_network` flag is the kill-switch for shell network
    // access, not the domain allowlist. Verify Bash passes the gate when
    // both `allow_mutations` and `allow_network` are on, even with a
    // non-empty `allowed_domains`.
    use crate::tool::BashHandler;

    let sink = Arc::new(InMemorySink::new());
    let handler: Arc<dyn ToolHandler> = Arc::new(BashHandler::default());

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response(
            "c1",
            "Bash",
            serde_json::json!({ "command": "echo hello" }),
        ),
        ScriptedTransport::text_response("done"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![handler]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = true;
    req.policy.allow_network = true;
    req.policy.allowed_domains = vec!["example.com".into()];
    req.allowed_tools = vec!["Bash".into()];

    let out =
        agent.run("run_test", "n", req).await.result.expect(
            "Bash must be permitted when allow_network=true even if allowed_domains is set",
        );

    assert!(
        out.content.contains("done"),
        "loop must terminate on the final text response: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let denied = events.iter().find_map(|e| match &e.event {
        Event::ToolDenied { reason, .. } => Some(reason.clone()),
        _ => None,
    });
    assert!(
        denied.is_none(),
        "ToolDenied must NOT fire for Bash when allow_network=true: {denied:?}",
    );
    let output_excerpt = events
        .iter()
        .find_map(|e| match &e.event {
            Event::ToolCallRecorded { output_excerpt, .. } => Some(output_excerpt.clone()),
            _ => None,
        })
        .expect("ToolCallRecorded must fire for the permitted Bash call");
    assert!(
        output_excerpt.contains("hello"),
        "Bash must actually run, not just escape the gate: {output_excerpt:?}",
    );
}

#[tokio::test]
async fn mutations_and_network_tool_allowed_when_both_true() {
    // Positive control: when both underlying flags are on, the combined
    // effect must pass through to the handler and produce a real tool
    // result. The URL/domain gate runs for `MutationsAndNetwork` too, but
    // these arguments carry no URL, so no `ToolDenied` event must fire.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::MutationsAndNetwork, "ran ok"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("done"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool])
        .with_resolver(FixedResolver::public());

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_mutations = true;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("both flags on must allow the tool to execute");

    assert!(
        out.content.contains("done"),
        "loop must terminate on the final text response: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let denied = events.iter().find_map(|e| match &e.event {
        Event::ToolDenied { reason, .. } => Some(reason.clone()),
        _ => None,
    });
    assert!(
        denied.is_none(),
        "ToolDenied must NOT fire when both gates are open: {denied:?}",
    );
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must fire for an allowed call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("ran ok"),
            "recorded output must carry the handler's payload: {output_excerpt:?}",
        );
    }
}
