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
