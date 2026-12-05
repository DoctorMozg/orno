//! Recording, replay and resume of script runs, against a counting fake
//! transport so "no new LLM call" is an assertion, not a hope.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::tests::{
    FakeTransport, Finished, Script, TapeSetup, budget, run_script_with, script, spec_json,
    text_reply,
};
use super::*;
use crate::error::{LlmError, TapeError};

/// Three agent calls, each fed the previous answer.
const LOOP: &str = "let t = \"draft\";\n\
    for (let i = 0; i < 3; i++) { t = (await ctx.agent.lens(`fix: ${t}`)).text; }\n\
    return t;";

fn tmp() -> tempfile::TempDir {
    tempfile::tempdir().expect("tempdir")
}

async fn record(s: &Script, transport: Arc<FakeTransport>, path: &Path) -> Finished {
    let setup = TapeSetup {
        record_to: Some(path.to_path_buf()),
        ..TapeSetup::default()
    };
    run_script_with(s, transport, 1, setup).await
}

async fn replay(
    s: &Script,
    transport: Arc<FakeTransport>,
    path: &Path,
    on_miss: OnMiss,
) -> Finished {
    let setup = TapeSetup {
        replay: Some(ReplayTape::load(path, on_miss).expect("recording loads")),
        ..TapeSetup::default()
    };
    run_script_with(s, transport, 1, setup).await
}

fn lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .expect("read recording")
        .lines()
        .map(str::to_string)
        .collect()
}

/// A recording cut after `calls` calls, with the next one torn mid-line:
/// what a killed run leaves behind.
fn killed_after(full: &Path, calls: usize, into: &Path) {
    let all = lines(full);
    let mut kept = all[..=calls].join("\n");
    kept.push('\n');
    kept.push_str(&all[calls + 1][..20]);
    std::fs::write(into, kept).expect("write cut recording");
}

fn same_stream(a: &Finished, b: &Finished) {
    assert_eq!(a.events, b.events);
    assert_eq!(a.outcome.output, b.outcome.output);
    assert_eq!(a.outcome.failed_nodes, b.outcome.failed_nodes);
}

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
async fn replay_answers_calls_numbered_in_a_different_completion_order() {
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

    let setup = TapeSetup {
        replay: Some(ReplayTape::load(&rec, OnMiss::Fail).expect("recording loads")),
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

#[tokio::test]
async fn replay_spends_what_the_recorded_calls_spent() {
    let make = || {
        script(
            &spec_json(
                &json!({ "max_agent_calls": 5, "max_total_tokens": 20, "timeout_secs": 30 }),
            ),
            "await ctx.agent.lens(\"one\"); await ctx.agent.lens(\"two\"); return 1;",
        )
    };
    let dir = tmp();
    let rec = dir.path().join("run.ndjson");
    let original = record(&make(), FakeTransport::echo(), &rec).await;
    assert!(matches!(
        original.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::Tokens
        })
    ));

    let again = replay(
        &make(),
        FakeTransport::new(|_| panic!("model reached")),
        &rec,
        OnMiss::Fail,
    )
    .await;

    assert!(matches!(
        again.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::Tokens
        })
    ));
    assert_eq!(original.events, again.events);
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
    let mut spec = spec_json(&budget(8, 30));
    for name in ["child", "grandchild", "unrelated"] {
        spec["agents"][name] = spec["agents"]["lens"].clone();
    }
    for (name, child, depth) in [("lens", "child", 2), ("child", "grandchild", 1)] {
        let agent = &mut spec["agents"][name];
        agent["allowed_tools"] = json!([format!("subagent.{child}")]);
        agent["policy"]["max_subagent_depth"] = json!(depth);
        agent["policy"]["max_tool_calls"] = json!(1);
        agent["effort"] = json!("HIGH");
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

#[tokio::test]
async fn a_recording_holds_no_secret_value() {
    let secret = "hunter2-hunter2";
    let mut spec = spec_json(&budget(8, 30));
    spec["commands"]["leak"] = json!({
        "argv": ["sh", "-c", format!("echo {secret}; echo {secret} >&2; exit 2")],
    });
    let s = script(&spec, "const r = await ctx.cmd.leak(); return r.stdout;");
    let dir = tmp();
    let rec = dir.path().join("run.ndjson");
    let setup = TapeSetup {
        record_to: Some(rec.clone()),
        redactor: Some(Arc::new(Redactor::new(&BTreeMap::from([(
            "TOKEN".to_string(),
            secret.to_string(),
        )])))),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let text = std::fs::read_to_string(&rec).expect("read recording");
    assert!(!text.contains(secret), "{text}");
    assert!(text.contains("***"), "{text}");
}

mod loading {
    use super::*;

    fn write(dir: &Path, text: &str) -> PathBuf {
        let path = dir.join("r.ndjson");
        std::fs::write(&path, text).expect("write");
        path
    }

    fn header_line() -> String {
        json!({
            "type": "header", "format_version": TAPE_FORMAT_VERSION,
            "script": { "path": "p.js", "blake3": "ab" },
            "run_id": "run_x", "clock_ms": 1.0, "env": {},
        })
        .to_string()
    }

    fn call_line(node_id: &str) -> String {
        json!({
            "type": "call", "node_id": node_id, "request_hash": "h", "failure": null,
            "result": { "resolved": 1 }, "usage": { "tokens": 0, "input_tokens": 0, "output_tokens": 0 },
            "events": [],
        })
        .to_string()
    }

    #[test]
    fn a_torn_last_line_is_dropped() {
        let dir = tmp();
        let text = format!(
            "{}\n{}\n{{\"type\":\"call\",\"nod",
            header_line(),
            call_line("a#1")
        );
        let tape = ReplayTape::load(&write(dir.path(), &text), OnMiss::Fail).expect("loads");
        assert_eq!(tape.unused(), 1);
    }

    #[test]
    fn a_file_without_a_header_is_refused() {
        let dir = tmp();
        let err = ReplayTape::load(&write(dir.path(), &call_line("a#1")), OnMiss::Fail)
            .expect_err("no header");
        assert!(matches!(err, TapeError::Header { .. }), "{err}");
    }

    #[test]
    fn another_format_version_is_refused() {
        let dir = tmp();
        let text = header_line().replace(
            &format!("\"format_version\":{TAPE_FORMAT_VERSION}"),
            "\"format_version\":99",
        );
        let err = ReplayTape::load(&write(dir.path(), &text), OnMiss::Fail).expect_err("version");
        assert!(err.to_string().contains("version 1"), "{err}");
    }

    #[test]
    fn two_entries_for_one_call_are_refused() {
        let dir = tmp();
        let text = format!(
            "{}\n{}\n{}\n",
            header_line(),
            call_line("a#1"),
            call_line("a#1")
        );
        let err = ReplayTape::load(&write(dir.path(), &text), OnMiss::Fail).expect_err("dup");
        assert!(matches!(err, TapeError::DuplicateCall { .. }), "{err}");
    }
}
