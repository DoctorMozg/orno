//! The declarations a recorded request hash covers, and what changing one invalidates.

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

#[tokio::test]
async fn a_changed_agent_config_is_a_different_request() {
    let dir = tmp();
    let rec = dir.path().join("a.ndjson");
    let mut spec = spec_json(&budget(8, 30));
    let body = "return (await ctx.agent.lens(\"x\")).text;";
    record(&script(&spec, body), FakeTransport::echo(), &rec).await;
    spec["agents"]["lens"]["system"] = json!("be verbose");

    let transport = FakeTransport::echo();
    replay(
        &script(&spec, body),
        transport.clone(),
        &rec,
        OnMiss::GoLive,
    )
    .await;

    assert_eq!(transport.prompts().len(), 1);
}

#[tokio::test]
async fn changing_effort_invalidates_recordings_for_agents_that_can_use_it() {
    let dir = tmp();
    let rec = dir.path().join("effort.ndjson");
    let mut spec = descendant_spec();
    for name in ["lens", "child"] {
        spec["agents"][name]["effort"] = json!("HIGH");
    }
    let body = "return (await ctx.agent.lens(\"x\")).text;";
    let original = record(&script(&spec, body), FakeTransport::echo(), &rec).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);

    for (name, expected_live_calls) in [
        ("lens", 1),
        ("child", 1),
        ("grandchild", 1),
        ("unrelated", 0),
    ] {
        let mut changed = spec.clone();
        changed["agents"][name]["effort"] = json!("MAX");
        let transport = FakeTransport::echo();
        let done = replay(
            &script(&changed, body),
            transport.clone(),
            &rec,
            OnMiss::GoLive,
        )
        .await;
        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(transport.prompts().len(), expected_live_calls, "{name}");
    }
}

const LENS_REPLY: &str = "return (await ctx.agent.lens(\"x\")).text;";

fn descendant_spec() -> Value {
    let mut spec = spec_json(&budget(8, 30));
    for name in ["child", "grandchild", "unrelated"] {
        spec["agents"][name] = spec["agents"]["lens"].clone();
    }
    for (name, child, depth) in [("lens", "child", 2), ("child", "grandchild", 1)] {
        let agent = &mut spec["agents"][name];
        agent["allowed_tools"] = json!([format!("subagent.{child}")]);
        agent["policy"]["max_subagent_depth"] = json!(depth);
        agent["policy"]["max_tool_calls"] = json!(1);
    }
    spec
}

async fn record_old_reply(script: &Script, tape: &Path) {
    let transport = FakeTransport::new(|_| Ok(text_reply("old")));
    let recorded = record(script, transport, tape).await;
    assert_eq!(recorded.outcome.output, Some(json!("old")));
}

async fn assert_descendant_replay(make_script: impl Fn() -> Script, tape: &Path, cache_hit: bool) {
    let strict = FakeTransport::new(|_| panic!("strict replay reached the model"));
    let replayed = replay(&make_script(), strict.clone(), tape, OnMiss::Fail).await;
    assert!(strict.prompts().is_empty());
    if cache_hit {
        assert_eq!(replayed.outcome.output, Some(json!("old")));
    } else {
        match &replayed.outcome.error {
            Some(RunFailure::ReplayMiss { node_id, .. }) => assert_eq!(node_id, "lens#1"),
            other => panic!("expected a replay miss, got {other:?}"),
        }
    }

    let live = FakeTransport::new(|_| Ok(text_reply("fresh")));
    let resumed = replay(&make_script(), live.clone(), tape, OnMiss::GoLive).await;
    let (expected, calls) = if cache_hit { ("old", 0) } else { ("fresh", 1) };
    assert_eq!(
        resumed.outcome.output,
        Some(json!(expected)),
        "{:?}",
        resumed.outcome
    );
    assert_eq!(live.prompts().len(), calls);
}

#[rstest::rstest]
#[case::child("child", false)]
#[case::unrelated("unrelated", true)]
#[tokio::test]
async fn changing_an_agent_model_invalidates_only_its_ancestors(
    #[case] name: &str,
    #[case] cache_hit: bool,
) {
    let dir = tmp();
    let tape = dir.path().join("descendants.ndjson");
    let mut spec = descendant_spec();
    record_old_reply(&script(&spec, LENS_REPLY), &tape).await;

    spec["agents"][name]["model"] = json!("replacement-model");
    assert_descendant_replay(|| script(&spec, LENS_REPLY), &tape, cache_hit).await;
}

#[rstest::rstest]
#[case::chain(false)]
#[case::diamond(true)]
#[tokio::test]
async fn editing_an_imported_grandchild_invalidates_the_parent(#[case] diamond: bool) {
    let dir = tmp();
    let tape = dir.path().join("descendants.ndjson");
    let entry = dir.path().join("pipeline.js");
    let helper = dir.path().join("agents.js");
    std::fs::write(
        &entry,
        format!(
            "import {{ spec }} from './agents.js';\n\
             export function plan() {{ return spec; }}\n\
             export async function run(ctx) {{ {LENS_REPLY} }}"
        ),
    )
    .expect("write entry module");
    let mut spec = descendant_spec();
    if diamond {
        spec["agents"]["lens"]["allowed_tools"] = json!(["subagent.child", "subagent.grandchild"]);
    }
    let write_helper = |spec: &Value| {
        std::fs::write(&helper, format!("export const spec = {spec};"))
            .expect("write imported module");
    };
    let load = || {
        let vm =
            ScriptVm::load(&entry, &crate::script::ScriptLimits::default()).expect("script loads");
        let plan = vm.plan(BTreeMap::new()).expect("plan() runs");
        let spec = PipelineSpec::from_plan_value(plan, &[]).expect("valid spec");
        Script {
            dir: tmp(),
            vm,
            spec,
        }
    };
    write_helper(&spec);
    record_old_reply(&load(), &tape).await;
    assert_descendant_replay(load, &tape, true).await;

    spec["agents"]["grandchild"]["system"] = json!("be verbose");
    write_helper(&spec);
    assert_descendant_replay(load, &tape, false).await;
}

#[test]
fn a_back_edge_to_the_recorded_agent_is_rejected_at_validation() {
    let mut spec = descendant_spec();
    spec["agents"]["grandchild"]["allowed_tools"] = json!(["subagent.lens"]);
    spec["agents"]["grandchild"]["policy"]["max_tool_calls"] = json!(1);

    let error = PipelineSpec::from_plan_value(spec, &[])
        .expect_err("cyclic delegation must fail before dispatch")
        .to_string();
    assert!(error.contains("cannot delegate to `lens`"), "{error}");
}

#[rstest::rstest]
// Hashes captured before the tape started binding full descendant declarations.
#[case::parent(
    "b5bf79e069583923be8ae1b1200b9e8282593e2a134c502572d8b4fa0a598f1a",
    false,
    false
)]
#[case::parent_with_child_effort(
    "bf2daa8dd7b26d7a0593db68642745bfe16668c2b4f82501973c149788ccd457",
    true,
    false
)]
#[case::leaf(
    "3bffab08c18fce0f528479ecbe541de288d7fbb93a6bf1858167e0a01c0d9939",
    false,
    true
)]
#[tokio::test]
async fn old_agent_hashes_only_replay_for_leaves(
    #[case] legacy_hash: &str,
    #[case] child_effort: bool,
    #[case] leaf: bool,
) {
    let dir = tmp();
    let tape = dir.path().join("legacy.ndjson");
    let mut spec = if leaf {
        spec_json(&budget(8, 30))
    } else {
        descendant_spec()
    };
    if child_effort {
        spec["agents"]["child"]["effort"] = json!("HIGH");
    }
    let make_script = || script(&spec, LENS_REPLY);
    record_old_reply(&make_script(), &tape).await;
    let [header, original_call] = &lines(&tape)[..] else {
        panic!("expected a header and one recorded call");
    };
    let mut call: Value = serde_json::from_str(original_call).expect("recorded call JSON");
    call["request_hash"] = json!(legacy_hash);
    std::fs::write(&tape, format!("{header}\n{call}\n")).expect("write legacy tape");

    assert_descendant_replay(make_script, &tape, leaf).await;
}
