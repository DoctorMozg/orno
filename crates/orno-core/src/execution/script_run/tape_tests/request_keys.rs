//! The declarations that a recorded request hash covers.

use super::*;

#[rstest::rstest]
#[case::child_system("/agents/child/system", json!("changed child system"), true)]
#[case::grandchild_system("/agents/grandchild/system", json!("changed grandchild system"), true)]
#[case::command("/commands/echo/argv/0", json!("printf"), true)]
#[case::concrete_mcp("/mcp_servers/exact/command/0", json!("second-program"), true)]
#[case::wildcard_mcp("/mcp_servers/wild/command/0", json!("second-program"), true)]
#[case::callback("/callback_tools/lookup/description", json!("updated description"), true)]
#[case::inherited_retry("/retry/max_attempts", json!(4), true)]
#[case::mcp_defaults("/mcp_defaults/call_timeout_secs", json!(42), true)]
#[case::unrelated_agent("/agents/unused/system", json!("changed unused system"), false)]
#[case::unrelated_command("/commands/fail/argv/0", json!("unrelated-program"), false)]
#[case::unrelated_mcp("/mcp_servers/unused/command/0", json!("unrelated-program"), false)]
#[case::unrelated_callback("/callback_tools/unused/description", json!("updated description"), false)]
#[tokio::test]
async fn replay_keys_follow_transitive_declarations(
    #[case] field: &str,
    #[case] replacement: Value,
    #[case] miss: bool,
) {
    let dir = tmp();
    let tape = dir.path().join("dependencies.ndjson");
    let mut spec = spec_json(&budget(4, 15));
    for name in ["child", "grandchild", "unused"] {
        spec["agents"][name] = spec["agents"]["lens"].clone();
    }
    for (name, tools, depth) in [
        ("lens", json!(["subagent.child"]), 3),
        ("child", json!(["subagent.grandchild"]), 2),
        (
            "grandchild",
            json!([
                "cmd.echo",
                "mcp.exact.lookup",
                "mcp.wild.*",
                "callback.lookup"
            ]),
            1,
        ),
    ] {
        spec["agents"][name]["allowed_tools"] = tools;
        spec["agents"][name]["policy"]["max_subagent_depth"] = json!(depth);
        spec["agents"][name]["policy"]["max_tool_calls"] = json!(1);
        spec["agents"][name]["policy"]["allow_mutations"] = json!(true);
    }
    spec["commands"]["echo"]["tool"] = json!({ "description": "Echo text", "effect": "mutations" });
    for name in ["exact", "wild", "unused"] {
        spec["mcp_servers"][name] =
            json!({ "transport": "stdio", "command": ["first-program"], "effect": "read_only" });
    }
    for name in ["lookup", "unused"] {
        spec["callback_tools"][name] = json!({
            "description": "Look up a value", "input_schema": { "type": "object" },
            "effect": "read_only",
        });
    }
    spec["retry"] = json!({ "max_attempts": 3, "base_delay_ms": 100, "max_delay_ms": 1000 });
    spec["mcp_defaults"] = json!({ "call_timeout_secs": 30 });

    let body = "return (await ctx.agent.lens('hello')).text;";
    let original = record(&script(&spec, body), FakeTransport::echo(), &tape).await;
    assert_eq!(original.outcome.output, Some(json!("echo: hello")));
    let unchanged = FakeTransport::new(|_| panic!("unchanged declaration must replay"));
    let done = replay(&script(&spec, body), unchanged, &tape, OnMiss::Fail).await;
    same_stream(&original, &done);

    *spec.pointer_mut(field).expect("fixture field") = replacement;
    let offline = FakeTransport::new(|_| panic!("strict replay must stay offline"));
    let done = replay(&script(&spec, body), offline, &tape, OnMiss::Fail).await;
    if miss {
        assert!(
            matches!(done.outcome.error, Some(RunFailure::ReplayMiss { ref node_id, .. }) if node_id == "lens#1"),
            "{field} should invalidate lens#1: {:?}",
            done.outcome
        );
        let live = FakeTransport::new(|_| Ok(text_reply("went live")));
        let done = replay(&script(&spec, body), live.clone(), &tape, OnMiss::GoLive).await;
        assert_eq!(done.outcome.output, Some(json!("went live")));
        assert_eq!(live.prompts(), ["hello"]);
    } else {
        same_stream(&original, &done);
    }
}

#[test]
fn replay_keys_follow_cyclic_embedder_declarations() {
    let (finished, done) = std::sync::mpsc::channel();
    // Keep the deadline outside the runtime in case hashing loops synchronously.
    let worker = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build test runtime")
            .block_on(assert_cyclic_embedder_replay());
        finished.send(()).expect("report cycle test completion");
    });
    assert_ne!(
        done.recv_timeout(Duration::from_secs(15)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout),
        "cyclic recording and replay must finish within the deadline"
    );
    worker.join().expect("cycle test worker");
}

async fn assert_cyclic_embedder_replay() {
    let mut spec = spec_json(&budget(1, 10));
    spec["agents"]["child"] = spec["agents"]["lens"].clone();
    spec["agents"]["child"]["policy"]["max_tool_calls"] = json!(1);
    spec["agents"]["lens"]["allowed_tools"] = json!(["subagent.child"]);
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    spec["agents"]["lens"]["policy"]["max_subagent_depth"] = json!(1);
    let mut fixture = script(&spec, "return (await ctx.agent.lens('hello')).text;");

    // Plan validation rejects cycles, but embedders can supply ScriptRunInputs.spec directly.
    fixture
        .spec
        .agents
        .get_mut("child")
        .expect("declared child")
        .allowed_tools
        .push("subagent.lens".to_string());
    let tape = fixture.dir.path().join("cyclic.ndjson");
    let transport = FakeTransport::echo();
    let original = record(&fixture, transport.clone(), &tape).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);
    assert_eq!(original.outcome.output, Some(json!("echo: hello")));
    assert_eq!(transport.prompts(), ["hello"]);

    let offline = FakeTransport::new(|_| panic!("strict replay must stay offline"));
    let unchanged = replay(&fixture, offline.clone(), &tape, OnMiss::Fail).await;
    assert!(unchanged.outcome.ok, "{:?}", unchanged.outcome);
    same_stream(&original, &unchanged);

    fixture
        .spec
        .agents
        .get_mut("child")
        .expect("declared child")
        .system = Some("changed child system".to_string());
    let changed = replay(&fixture, offline, &tape, OnMiss::Fail).await;
    assert!(
        matches!(changed.outcome.error, Some(RunFailure::ReplayMiss { ref node_id, .. }) if node_id == "lens#1"),
        "{:?}",
        changed.outcome
    );
}
