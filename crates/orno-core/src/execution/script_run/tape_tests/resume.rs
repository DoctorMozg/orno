//! Which calls a resume serves from the recording and which run live.

use super::*;

/// A recording cut after `calls` calls, with the next one torn mid-line:
/// what a killed run leaves behind.
fn killed_after(full: &Path, calls: usize, into: &Path) {
    let all = lines(full);
    let mut kept = all[..=calls].join("\n");
    kept.push('\n');
    kept.push_str(&all[calls + 1][..20]);
    std::fs::write(into, kept).expect("write cut recording");
}

#[tokio::test]
async fn a_killed_loop_resumes_without_new_calls_for_finished_ones() {
    let make = || script(&spec_json(&budget(8, 30)), LOOP);
    let dir = tmp();
    let full = dir.path().join("full.ndjson");
    let original = record(&make(), FakeTransport::echo(), &full).await;
    assert_eq!(lines(&full).len(), 4, "header and three calls");
    let cut = dir.path().join("cut.ndjson");
    killed_after(&full, 2, &cut);

    let transport = FakeTransport::echo();
    let resumed_rec = dir.path().join("resumed.ndjson");
    let setup = TapeSetup {
        record_to: Some(resumed_rec.clone()),
        replay: Some(ReplayTape::load(&cut, OnMiss::GoLive).expect("cut recording loads")),
        ..TapeSetup::default()
    };
    let resumed = run_script_with(&make(), transport.clone(), 1, setup).await;

    assert_eq!(
        transport.prompts().len(),
        1,
        "only the unfinished call runs"
    );
    same_stream(&original, &resumed);
    let combined: Vec<Value> = lines(&resumed_rec)
        .iter()
        .map(|l| serde_json::from_str(l).expect("json line"))
        .collect();
    let ids: Vec<&str> = combined
        .iter()
        .filter_map(|l| l["node_id"].as_str())
        .collect();
    assert_eq!(
        ids,
        ["lens#1", "lens#2", "lens#3"],
        "old prefix plus new tail"
    );
}

#[tokio::test]
async fn a_changed_prompt_goes_live_from_that_call_on() {
    let dir = tmp();
    let rec = dir.path().join("a.ndjson");
    let before = script(&spec_json(&budget(8, 30)), LOOP);
    record(&before, FakeTransport::echo(), &rec).await;

    let after = script(
        &spec_json(&budget(8, 30)),
        "let t = \"draft\";\n\
         for (let i = 0; i < 3; i++) { t = (await ctx.agent.lens(`${i === 1 ? \"edit\" : \"fix\"}: ${t}`)).text; }\n\
         return t;",
    );
    let transport = FakeTransport::echo();
    let resumed = replay(&after, transport.clone(), &rec, OnMiss::GoLive).await;

    assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
    assert_eq!(transport.prompts().len(), 2, "call 1 replays; 2 and 3 run");
    assert!(transport.prompts()[0].starts_with("edit: "));
}

/// `LOOP` with every call seeded with a history; call `changed_at` gets a
/// different one.
fn seeded_loop(changed_at: i32) -> Script {
    script(
        &spec_json(&budget(8, 30)),
        &format!(
            "const seed = (i) => [{{ role: \"user\", content: i === {changed_at} ? \"seed changed\" : \"seed\" }}, \
               {{ role: \"assistant\", content: \"ok\" }}];\n\
             let t = \"draft\";\n\
             for (let i = 0; i < 3; i++) {{ t = (await ctx.agent.lens(`fix: ${{t}}`, {{ history: seed(i) }})).text; }}\n\
             return t;"
        ),
    )
}

#[tokio::test]
async fn the_same_history_replays_without_touching_the_model() {
    let dir = tmp();
    let rec = dir.path().join("h.ndjson");
    let original = record(&seeded_loop(-1), FakeTransport::echo(), &rec).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);

    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let again = replay(&seeded_loop(-1), silent.clone(), &rec, OnMiss::Fail).await;

    assert!(again.outcome.ok, "{:?}", again.outcome);
    same_stream(&original, &again);
    assert!(silent.prompts().is_empty());
}

#[tokio::test]
async fn a_changed_history_goes_live_from_that_call_on() {
    let dir = tmp();
    let rec = dir.path().join("h.ndjson");
    let original = record(&seeded_loop(-1), FakeTransport::echo(), &rec).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);

    let transport = FakeTransport::echo();
    let resumed = replay(&seeded_loop(1), transport.clone(), &rec, OnMiss::GoLive).await;

    assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
    let live = transport.messages();
    assert_eq!(live.len(), 2, "call 1 replays; 2 and 3 run");
    assert_eq!(live[0][0]["content"], "seed changed", "{}", live[0]);
}

#[tokio::test]
async fn pre_transcript_tape_replays() {
    let make = || {
        script(
            &spec_json(&budget(8, 30)),
            "const r = await ctx.agent.lens(\"x\");\n\
             return { text: r.text, transcript: r.transcript ?? null };",
        )
    };
    let dir = tmp();
    let rec = dir.path().join("new.ndjson");
    let original = record(&make(), FakeTransport::echo(), &rec).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);
    // Strip the transcript to get the agent result shape 2.3.0 recorded.
    let mut tape = entries(&rec);
    let call = tape
        .iter_mut()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    let removed = call["result"]["resolved"]
        .as_object_mut()
        .expect("resolved agent result")
        .remove("transcript");
    assert!(
        removed.is_some(),
        "a fresh recording carries the transcript"
    );
    let legacy = dir.path().join("legacy.ndjson");
    let mut text = tape
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    text.push('\n');
    std::fs::write(&legacy, text).expect("write legacy recording");

    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let replayed = replay(&make(), silent.clone(), &legacy, OnMiss::Fail).await;

    assert!(replayed.outcome.ok, "{:?}", replayed.outcome);
    assert_eq!(
        replayed.outcome.output,
        Some(json!({ "text": "echo: x", "transcript": null }))
    );
    assert!(silent.prompts().is_empty());
}

#[tokio::test]
async fn a_call_after_the_miss_runs_live_even_when_its_key_still_matches() {
    let dir = tmp();
    let ticks = dir.path().join("ticks");
    let mut spec = spec_json(&budget(8, 30));
    spec["commands"]["tick"] =
        json!({ "argv": ["sh", "-c", format!("echo x >> {}", ticks.display())] });
    let body = |prompt: &str| {
        format!("await ctx.agent.lens(\"{prompt}\"); await ctx.cmd.tick(); return 1;")
    };
    let rec = dir.path().join("a.ndjson");
    record(&script(&spec, &body("a")), FakeTransport::echo(), &rec).await;
    assert_eq!(lines(&ticks).len(), 1);

    let transport = FakeTransport::echo();
    replay(
        &script(&spec, &body("b")),
        transport.clone(),
        &rec,
        OnMiss::GoLive,
    )
    .await;

    assert_eq!(transport.prompts().len(), 1);
    assert_eq!(
        lines(&ticks).len(),
        2,
        "tick#1 matched the recording but ran again"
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

#[tokio::test]
async fn a_strict_replay_ends_at_the_call_it_cannot_answer() {
    let dir = tmp();
    let rec = dir.path().join("a.ndjson");
    record(
        &script(&spec_json(&budget(8, 30)), LOOP),
        FakeTransport::echo(),
        &rec,
    )
    .await;
    let changed = script(
        &spec_json(&budget(8, 30)),
        "await ctx.agent.lens(\"fix: draft\"); await ctx.agent.lens(\"other\"); return 1;",
    );

    let transport = FakeTransport::echo();
    let done = replay(&changed, transport.clone(), &rec, OnMiss::Fail).await;

    assert!(!done.outcome.ok);
    match done.outcome.error {
        Some(RunFailure::ReplayMiss { node_id, .. }) => assert_eq!(node_id, "lens#2"),
        other => panic!("expected a replay miss, got {other:?}"),
    }
    assert!(transport.prompts().is_empty());
    let started = done
        .events
        .iter()
        .filter(|e| e["event"]["type"] == "node_started")
        .count();
    assert_eq!(started, 1, "the unanswerable call never starts");
}
