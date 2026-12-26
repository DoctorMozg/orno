//! A replay reproduces the recorded event stream without a live call.

use super::*;

#[tokio::test]
async fn replay_reproduces_the_event_stream_without_touching_the_model() {
    let mut spec = spec_json(&budget(8, 30));
    spec["agents"]["lens"]["system"] = json!("be brief");
    let make = || {
        script(
            &spec,
            "const a = await ctx.cmd.echo([\"hi\"]);\n\
         const b = await ctx.agent.lens(`saw ${a.stdout.trim()}`);\n\
         const bad = await ctx.cmd.fail();\n\
         const rolls = [Math.random(), Date.now(), ctx.run.id];\n\
         return { b: b.text, usage: b.usage, bad: bad.exit_code, rolls };",
        )
    };
    let dir = tmp();
    let rec = dir.path().join("run.ndjson");
    let original = record(&make(), FakeTransport::echo(), &rec).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);

    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let again = replay(&make(), silent.clone(), &rec, OnMiss::Fail).await;

    same_stream(&original, &again);
    assert!(silent.prompts().is_empty());
}

#[tokio::test]
async fn replay_reproduces_a_serial_fan_out_and_a_caught_failure() {
    let make = || {
        script(
            &spec_json(&budget(8, 30)),
            "const r = await Promise.all([ctx.agent.lens(\"a\"), ctx.agent.lens(\"boom\")].map(\n\
           (p) => p.catch((e) => e.kind)));\n\
         return r.map((x) => x.text ?? x);",
        )
    };
    let flaky = || {
        FakeTransport::new(|req| {
            if req.prompt.contains("boom") {
                Err(LlmError::Rejected("nope".to_string()))
            } else {
                Ok(text_reply("ok"))
            }
        })
    };
    let dir = tmp();
    let rec = dir.path().join("run.ndjson");
    let original = record(&make(), flaky(), &rec).await;
    assert_eq!(
        original.outcome.output,
        Some(json!(["ok", "executor_error"]))
    );

    let again = replay(
        &make(),
        FakeTransport::new(|_| panic!("model reached")),
        &rec,
        OnMiss::Fail,
    )
    .await;

    same_stream(&original, &again);
}

#[tokio::test]
async fn legacy_replay_answers_calls_numbered_in_a_different_completion_order() {
    // The fast `wait` finishes first, so live it takes `lens#1`; a replay
    // settles both waits at once in start order and numbers them the other way.
    let make = || {
        let s = script(
            &spec_json(&json!({ "max_agent_calls": 2, "max_cmd_calls": 2, "timeout_secs": 30 })),
            "return await Promise.all([\"0.4\", \"0.01\"].map(async (d) => {\n\
               const w = await ctx.cmd.wait([d]);\n\
               return (await ctx.agent.lens(w.stdout.trim())).text;\n\
             }));",
        );
        let mut spec = s.spec.clone();
        spec.commands.insert(
            "wait".to_string(),
            serde_json::from_value(json!({ "argv": ["sh", "-c", "sleep \"$0\"; echo \"$0\""] }))
                .expect("command"),
        );
        Script { spec, ..s }
    };
    let dir = tmp();
    let rec = dir.path().join("run.ndjson");
    let setup = TapeSetup {
        record_to: Some(rec.clone()),
        ..TapeSetup::default()
    };
    let original = run_script_with(&make(), FakeTransport::echo(), 4, setup).await;
    assert_eq!(
        original.outcome.output,
        Some(json!(["echo: 0.4", "echo: 0.01"]))
    );

    let mut legacy_lines = entries(&rec);
    for line in &mut legacy_lines {
        line.as_object_mut().expect("tape line").remove("order");
    }
    assert_no_drain_line(&legacy_lines);
    let legacy = dir.path().join("orderless.ndjson");
    write_tape_entries(&legacy_lines, &legacy);
    let setup = TapeSetup {
        replay: Some(ReplayTape::load(&legacy, OnMiss::Fail).expect("legacy recording loads")),
        ..TapeSetup::default()
    };
    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let again = run_script_with(&make(), silent, 4, setup).await;

    assert!(again.outcome.ok, "{:?}", again.outcome.error);
    assert_eq!(again.outcome.output, original.outcome.output);
    // A replayed call is one block, and its recorded events take its new id.
    let mut current = None;
    for event in &again.events {
        let event = &event["event"];
        let id = event["node_id"].as_str();
        match event["type"].as_str() {
            Some("node_started") => current = id,
            Some("node_finished") => current = None,
            _ if id.is_some() => assert_eq!(id, current, "{event}"),
            _ => {},
        }
    }
}
