//! Recording, replay and resume of script runs, against a counting fake
//! transport so "no new LLM call" is an assertion, not a hope.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};

use super::tests::{
    AgentHostFixture, CONTACT_CANARY, FAILURE_CANARY, FIELD_CANARY, FakeTransport, Finished,
    Script, TapeSetup, budget, email_pii, run_script, run_script_with, script, spec_json,
    text_reply, without_kept_worktrees,
};
use super::worktree_tests::Fixture as WorktreeFixture;
use super::*;
use crate::error::{LlmError, NodeError, TapeError};
use crate::llm::{OrnoChatMessage, OrnoChatToolCall};
use crate::node::shell::ShellExecutor;
use crate::node::{NodeExecutor, NodeRequest, NodeResponse};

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

fn entries(path: &Path) -> Vec<Value> {
    lines(path)
        .iter()
        .map(|line| serde_json::from_str(line).expect("recorded JSON"))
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

fn assert_privacy_rejection(entry: &Value, rejected: &Value) {
    assert_eq!(rejected["name"], "OrnoError");
    assert_eq!(rejected["kind"], "privacy_blocked");
    assert!(
        rejected["message"]
            .as_str()
            .is_some_and(|message| !message.trim().is_empty())
    );
    assert_eq!(entry["failure"], json!({ "kind": "privacy_blocked" }));
    assert_eq!(
        entry["result"]["rejected"],
        json!({ "kind": "privacy_blocked", "message": rejected["message"] })
    );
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
    let mut spec =
        spec_json(&json!({ "max_agent_calls": 5, "max_total_tokens": 20, "timeout_secs": 30 }));
    spec["middleware"]["pii"] = email_pii("redact");
    let make = || {
        script(
            &spec,
            "await ctx.agent.lens('one'); await ctx.agent.lens('two'); return 1;",
        )
    };
    let dir = tmp();
    let rec = dir.path().join("run.ndjson");
    let transport = FakeTransport::new(|_| Ok(text_reply(CONTACT_CANARY)));
    let original = record(&make(), transport, &rec).await;
    assert!(matches!(
        original.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::Tokens
        })
    ));

    let mut entries = entries(&rec);
    let first = entries
        .iter_mut()
        .find(|entry| entry["node_id"] == "lens#1")
        .expect("first call recorded");
    assert_eq!(
        first["usage"],
        json!({ "tokens": 15, "input_tokens": 10, "output_tokens": 5 })
    );
    assert_eq!(first["result"]["resolved"]["text"], "[REDACTED:EMAIL]");
    // A result's display usage cannot change the spend charged from CallUsage.
    first["result"]["resolved"]["usage"] = json!({ "input_tokens": 0, "output_tokens": 0 });
    let mut amended = entries
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    amended.push('\n');
    assert!(!amended.contains(CONTACT_CANARY), "{amended}");
    let adjusted = dir.path().join("display-usage.ndjson");
    std::fs::write(&adjusted, amended).expect("write tape with inconsistent display usage");

    let again = replay(
        &make(),
        FakeTransport::new(|_| panic!("model reached")),
        &adjusted,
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
        "argv": ["sh", "-c", "printf '%s-%s\n' hunter2 hunter2; printf '%s-%s\n' hunter2 hunter2 >&2; exit 2"],
    });
    let s = script(&spec, "return await ctx.cmd.leak();");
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
    let output = done.outcome.output.expect("command result");
    assert_eq!(output["exit_code"], 2);
    assert_eq!(output["stdout"], "***\n");
    assert_eq!(output["stderr"], "***\n");
    let text = std::fs::read_to_string(&rec).expect("read recording");
    assert!(!text.contains(secret), "{text}");
    assert_eq!(entries(&rec)[1]["result"]["resolved"], output);
}

fn host_settlement_script() -> Script {
    let mut spec = spec_json(&budget(8, 30));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    spec["agents"]["lens"]["output_schema"] = json!({ "type": "object", "properties": {
        "privateContact": { "type": "string" }, "public": { "type": "string" },
    }, "required": ["privateContact", "public"] });
    spec["agents"]["lens"]["middleware"]["pii"] = json!({
        "fields": [{ "id": "host-field", "pointer": "/json/privateContact", "action": "redact" }],
        "recognizers": [{ "kind": "regex", "id": "error-text", "pattern": FAILURE_CANARY, "action": "redact" }],
    });
    let body = format!(
        "const resolved = await ctx.agent.lens('pass', {{ phase: 'prepare', label: 'x'.repeat(2041) + {private} }});
         let rejected;
         try {{ await ctx.agent.lens('fail'); }}
         catch (error) {{ rejected = {{ name: error.name, kind: error.kind, error: error.error, message: error.message }}; }}
         const successBranch = resolved.json.privateContact === '[REDACTED:FIELD]' ? 'safe' : 'unexpected';
         const failureBranch = rejected?.kind === 'executor_error' && rejected.error === rejected.message &&
                               rejected.message.includes('host rejected [REDACTED:REGEX]') ? 'safe' : 'unexpected';
         return {{ resolved, rejected, successBranch, failureBranch }};",
        private = json!(FAILURE_CANARY),
    );
    script(&spec, &body)
}

#[tokio::test]
async fn host_agent_success_and_rejection_settle_identically_live_recorded_and_replayed() {
    let dir = tmp();
    let rec = dir.path().join("privacy.ndjson");
    let live_setup = TapeSetup {
        agent_executor: Some(Arc::new(AgentHostFixture)),
        ..TapeSetup::default()
    };
    let live = run_script_with(
        &host_settlement_script(),
        FakeTransport::echo(),
        1,
        live_setup,
    )
    .await;
    assert!(live.outcome.ok, "{:?}", live.outcome);
    let output = live.outcome.output.as_ref().expect("outcome");
    assert_eq!(output["successBranch"], "safe");
    assert_eq!(output["failureBranch"], "safe");
    assert_eq!(output["resolved"]["json"]["public"], "kept");
    assert_eq!(output["rejected"]["name"], "OrnoError");

    let record_setup = TapeSetup {
        agent_executor: Some(Arc::new(AgentHostFixture)),
        record_to: Some(rec.clone()),
        ..TapeSetup::default()
    };
    let recorded = run_script_with(
        &host_settlement_script(),
        FakeTransport::echo(),
        1,
        record_setup,
    )
    .await;
    same_stream(&live, &recorded);
    let entries = entries(&rec);
    assert_eq!(entries[1]["result"]["resolved"], output["resolved"]);
    for key in ["kind", "error", "message"] {
        assert_eq!(
            entries[2]["result"]["rejected"][key],
            output["rejected"][key]
        );
    }
    assert_eq!(entries[2]["failure"]["error"], output["rejected"]["error"]);
    assert_eq!(entries[1]["phase"], "prepare");
    let bounded_label = "x".repeat(2041) + &"[REDACTED:REGEX]"[..7];
    assert_eq!(entries[1]["label"], bounded_label);
    for surface in [json!(entries), json!(recorded.events)] {
        let text = surface.to_string();
        // The original label is truncated within `opaque-error-fixture` at 2048 bytes.
        assert!(!text.contains("opaque-"), "{text}");
        assert!(!text.contains(FIELD_CANARY), "{text}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&host_settlement_script(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
}

#[tokio::test]
async fn a_transformed_host_agent_result_must_still_match_its_output_schema() {
    let mut spec = spec_json(&budget(4, 30));
    let body = "try { return (await ctx.agent.lens('answer')).json.privateContact; }
                catch (e) { return { name: e.name, kind: e.kind, message: e.message }; }";
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    spec["agents"]["lens"]["output_schema"] = json!({
        "type": "object",
        "properties": { "privateContact": { "const": FIELD_CANARY }, "public": { "type": "string" } },
        "required": ["privateContact", "public"],
    });
    let setup = |record_to| TapeSetup {
        agent_executor: Some(Arc::new(AgentHostFixture)),
        record_to,
        ..TapeSetup::default()
    };
    let valid = run_script_with(&script(&spec, body), FakeTransport::echo(), 1, setup(None)).await;
    assert_eq!(valid.outcome.output, Some(json!(FIELD_CANARY)));

    spec["agents"]["lens"]["middleware"] = json!({ "pii": { "fields": [
        { "id": "wire-field", "pointer": "/json/privateContact", "action": "redact" }
    ] } });
    let dir = tmp();
    let rec = dir.path().join("schema.ndjson");
    let make = || script(&spec, body);
    let live = run_script_with(&make(), FakeTransport::echo(), 1, setup(None)).await;
    let recorded =
        run_script_with(&make(), FakeTransport::echo(), 1, setup(Some(rec.clone()))).await;
    same_stream(&live, &recorded);
    let rejected = recorded.outcome.output.as_ref().expect("caught refusal");
    assert_privacy_rejection(&entries(&rec)[1], rejected);
    assert_eq!(recorded.outcome.failed_nodes, ["lens#1"]);
    let before = std::fs::read_to_string(&rec).expect("recorded tape");
    assert!(!before.contains(FIELD_CANARY), "{before}");
    assert!(!json!(recorded.events).to_string().contains(FIELD_CANARY));

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
    assert_eq!(
        std::fs::read_to_string(&rec).expect("replayed tape"),
        before
    );
}

fn protected_argv_script(protected: &str, ticks: &Path, redact_email: bool) -> Script {
    let mut spec = spec_json(&budget(4, 30));
    if redact_email {
        spec["middleware"]["pii"] = email_pii("redact");
    }
    spec["commands"]["tick"] = json!({
        "argv": ["sh", "-c", "printf '%s\n' \"$1\" >> \"$2\"", "tick"],
    });
    let body = format!(
        "const log = {path};
             let refused;
             try {{ await ctx.cmd.tick([{protected}, log]); }}
             catch (e) {{ refused = {{ name: e.name, kind: e.kind, message: e.message }}; }}
             const safe = await ctx.cmd.tick(['ordinary input', log]);
             return {{ refused, safe: safe.ok }};",
        path = json!(ticks),
        protected = json!(protected),
    );
    script(&spec, &body)
}

#[tokio::test]
async fn protected_command_args_are_refused_before_the_command_can_write() {
    let secret = "opaque-argument-secret";
    let declared_secret = Arc::new(Redactor::new(&BTreeMap::from([(
        "TOKEN".to_string(),
        secret.to_string(),
    )])));
    for (protected, redactor) in [(CONTACT_CANARY, None), (secret, Some(declared_secret))] {
        let dir = tmp();
        let ticks = dir.path().join("ticks");
        let rec = dir.path().join("argv.ndjson");
        let redact_email = redactor.is_none();
        let make = || protected_argv_script(protected, &ticks, redact_email);
        let live_setup = TapeSetup {
            redactor: redactor.clone(),
            ..TapeSetup::default()
        };
        let live = run_script_with(&make(), FakeTransport::echo(), 1, live_setup).await;
        assert_eq!(lines(&ticks), ["ordinary input"]);
        let setup = TapeSetup {
            redactor: redactor.clone(),
            record_to: Some(rec.clone()),
            ..TapeSetup::default()
        };
        let recorded = run_script_with(&make(), FakeTransport::echo(), 1, setup).await;
        same_stream(&live, &recorded);
        let effects = std::fs::read_to_string(&ticks).expect("safe command writes");
        assert_eq!(effects, "ordinary input\nordinary input\n");
        let output = recorded.outcome.output.as_ref().expect("caught refusal");
        assert_eq!(output["safe"], true);
        assert_privacy_rejection(&entries(&rec)[1], &output["refused"]);
        assert_eq!(recorded.outcome.failed_nodes, ["tick#1"]);
        let before = std::fs::read_to_string(&rec).expect("recorded tape");
        assert!(!before.contains(protected), "{before}");
        assert!(!json!(recorded.events).to_string().contains(protected));

        let setup = TapeSetup {
            redactor,
            replay: Some(ReplayTape::load(&rec, OnMiss::Fail).expect("recording loads")),
            ..TapeSetup::default()
        };
        let silent = FakeTransport::new(|_| panic!("model reached"));
        let offline = run_script_with(&make(), silent, 1, setup).await;
        same_stream(&recorded, &offline);
        assert_eq!(
            std::fs::read_to_string(&ticks).expect("command effects"),
            effects
        );
        assert_eq!(
            std::fs::read_to_string(&rec).expect("replayed tape"),
            before
        );
    }
}

fn repo_with_protected_ref() -> (WorktreeFixture, String) {
    let repo = WorktreeFixture::new();
    repo.git(&["branch", FIELD_CANARY, "HEAD"]);
    let base_sha = repo.git(&["rev-parse", FIELD_CANARY]);
    (repo, base_sha)
}

fn protected_git_ref_script() -> Script {
    let mut spec = spec_json(&budget(4, 30));
    spec["git"] = json!({ "repo": ".", "max_worktrees": 2 });
    spec["middleware"]["pii"] = json!({ "recognizers": [{
        "kind": "regex", "id": "private-ref", "pattern": FIELD_CANARY, "action": "redact"
    }] });
    let body = format!(
        "let refused;
         try {{ await ctx.worktree.create({{ name: 'private-target', base: {} }}); }}
         catch (e) {{ refused = {{ name: e.name, kind: e.kind, message: e.message }}; }}
         const safe = await ctx.worktree.create({{ name: 'control', base: 'HEAD' }});
         throw new Error(JSON.stringify({{ refused, base: safe.base_sha }}));",
        json!(FIELD_CANARY)
    );
    script(&spec, &body)
}

fn protected_worktree_results(run: &Finished) -> Value {
    let Some(RunFailure::Exception { message, .. }) = &run.outcome.error else {
        panic!(
            "expected the script to keep its worktrees: {:?}",
            run.outcome
        );
    };
    assert_eq!(run.outcome.failed_nodes, ["worktree#1"]);
    serde_json::from_str(message).expect("worktree results in exception")
}

#[tokio::test]
async fn a_protected_git_ref_is_refused_before_worktree_creation() {
    let dir = tmp();
    let rec = dir.path().join("worktree.ndjson");
    let (live_repo, live_base_sha) = repo_with_protected_ref();
    let live_setup = TapeSetup {
        repo: Some(live_repo.path()),
        ..TapeSetup::default()
    };
    let live = run_script_with(
        &protected_git_ref_script(),
        FakeTransport::echo(),
        1,
        live_setup,
    )
    .await;
    let live_details = protected_worktree_results(&live);
    assert_eq!(live_details["base"], live_base_sha.trim());
    assert!(!json!(live.events).to_string().contains(FIELD_CANARY));

    let (repo, base_sha) = repo_with_protected_ref();
    let setup = TapeSetup {
        repo: Some(repo.path()),
        record_to: Some(rec.clone()),
        ..TapeSetup::default()
    };
    let recorded =
        run_script_with(&protected_git_ref_script(), FakeTransport::echo(), 1, setup).await;
    let details = protected_worktree_results(&recorded);
    assert_eq!(details["base"], base_sha.trim());
    assert_privacy_rejection(&entries(&rec)[1], &details["refused"]);
    assert_eq!(live_details["refused"], details["refused"]);
    let list_run_refs = [
        "for-each-ref",
        "--format=%(refname:short)",
        "refs/heads/orno/run_test/",
    ];
    let refs = repo.git(&list_run_refs);
    assert_eq!(refs.trim(), "orno/run_test/control");
    assert_eq!(live_repo.git(&list_run_refs), refs);
    for repo in [&live_repo, &repo] {
        assert!(repo.run_dir().join("control").is_dir());
        assert!(!repo.run_dir().join("private-target").exists());
    }
    for surface in [
        json!(recorded.events).to_string(),
        std::fs::read_to_string(&rec).expect("recorded tape"),
    ] {
        assert!(!surface.contains(FIELD_CANARY), "{surface}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&protected_git_ref_script(), silent, &rec, OnMiss::Fail).await;
    assert_eq!(
        without_kept_worktrees(&recorded.events),
        without_kept_worktrees(&offline.events)
    );
    assert_eq!(repo.git(&list_run_refs), refs);
}

#[derive(Debug, thiserror::Error)]
#[error("spawn context {context}")]
struct SpawnErrorFixture {
    context: &'static str,
    #[source]
    source: NodeError,
}

#[derive(Default)]
struct ShellSpawnFixture {
    attempts: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for ShellSpawnFixture {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let error = ShellExecutor::default()
            .execute(run_id, id, request)
            .await
            .expect_err("fixture command does not exist");
        let NodeError::Execution { source, .. } = &error else {
            panic!("expected a shell spawn error: {error:?}");
        };
        assert!(
            source
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        );
        // Attach synthetic executor context without putting it in the command request.
        Err(NodeError::Execution {
            id: id.to_string(),
            source: Box::new(SpawnErrorFixture {
                context: FAILURE_CANARY,
                source: error,
            }),
        })
    }
}

#[tokio::test]
async fn command_spawn_rejection_is_sanitized_before_js_and_tape() {
    let dir = tmp();
    let rec = dir.path().join("spawn.ndjson");
    let mut spec = spec_json(&budget(4, 30));
    spec["commands"]["missing"] = json!({ "argv": [dir.path().join("missing-command")] });
    spec["middleware"]["pii"] = json!({ "recognizers": [{
        "kind": "regex", "id": "spawn-context", "pattern": FAILURE_CANARY, "action": "redact"
    }] });
    let make = || {
        script(
            &spec,
            "try { await ctx.cmd.missing(); } catch (e) {
               const safe = e.kind === 'executor_error' && e.error === e.message &&
                            e.message.includes('spawn context [REDACTED:REGEX]');
               return { name: e.name, kind: e.kind, message: e.message, error: e.error, safe };
             }",
        )
    };
    let shell = Arc::new(ShellSpawnFixture::default());
    let setup = |record_to, replay| TapeSetup {
        shell_executor: Some(shell.clone()),
        record_to,
        replay,
        ..TapeSetup::default()
    };
    let silent = || FakeTransport::new(|_| panic!("model reached"));
    let live = run_script_with(&make(), silent(), 1, setup(None, None)).await;
    let recorded = run_script_with(&make(), silent(), 1, setup(Some(rec.clone()), None)).await;
    same_stream(&live, &recorded);
    let rejected = recorded
        .outcome
        .output
        .as_ref()
        .expect("caught executor error");
    assert_eq!(rejected["name"], "OrnoError");
    assert_eq!(rejected["safe"], true, "{rejected}");
    assert_eq!(recorded.outcome.failed_nodes, ["missing#1"]);
    let call = &entries(&rec)[1];
    assert_eq!(call["failure"]["error"], rejected["error"]);
    for key in ["kind", "message", "error"] {
        assert_eq!(call["result"]["rejected"][key], rejected[key]);
    }
    let finished = recorded
        .events
        .iter()
        .find(|line| line["event"]["type"] == "node_finished")
        .expect("node result");
    assert_eq!(finished["event"]["failure"], call["failure"]);
    assert!(!json!(recorded.events).to_string().contains(FAILURE_CANARY));
    assert!(
        !std::fs::read_to_string(&rec)
            .expect("recorded tape")
            .contains(FAILURE_CANARY)
    );

    let tape = ReplayTape::load(&rec, OnMiss::Fail).expect("recording loads");
    let offline = run_script_with(&make(), silent(), 1, setup(None, Some(tape))).await;
    same_stream(&recorded, &offline);
    assert_eq!(shell.attempts.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn command_stdout_and_stderr_are_safe_before_js_branching_and_tape_capture() {
    let dir = tmp();
    let ticks = dir.path().join("ticks");
    let rec = dir.path().join("command.ndjson");
    let mut spec = spec_json(&budget(8, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    spec["commands"]["capture"] = json!({ "argv": ["sh", "-c",
        "printf 'ran\n' >> \"$1\"; printf 'out %s%s\n' fixture-contact @example.invalid; printf 'err %s%s\n' fixture-contact @example.invalid >&2; exit 3",
        "capture", ticks,
    ] });
    let make = || {
        script(
            &spec,
            "const result = await ctx.cmd.capture();
             const branch = result.stdout.trim() === 'out [REDACTED:EMAIL]' &&
                            result.stderr.trim() === 'err [REDACTED:EMAIL]' ? 'safe' : 'unexpected';
             return { result, branch };",
        )
    };
    let live = run_script(&make(), FakeTransport::echo(), 1).await;
    assert_eq!(lines(&ticks), ["ran"]);
    let recorded = record(&make(), FakeTransport::echo(), &rec).await;
    same_stream(&live, &recorded);
    let output = recorded.outcome.output.as_ref().expect("command result");
    assert_eq!(output["branch"], "safe");
    assert_eq!(output["result"]["exit_code"], 3);
    assert_eq!(recorded.outcome.failed_nodes, ["capture#1"]);
    let entries = entries(&rec);
    assert_eq!(entries[1]["result"]["resolved"], output["result"]);
    assert_eq!(
        entries[1]["failure"]["stderr_tail"],
        "err [REDACTED:EMAIL]\n"
    );
    for surface in [json!(entries), json!(recorded.events)] {
        let text = surface.to_string();
        assert!(!text.contains(CONTACT_CANARY), "{text}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
    assert_eq!(
        lines(&ticks),
        ["ran", "ran"],
        "offline replay never reruns the command"
    );
}

#[tokio::test]
async fn pipeline_policy_protects_the_combined_run_output_and_event() {
    let mut spec = spec_json(&budget(4, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    spec["middleware"]["pii"]["fields"] = json!([
        { "id": "run-field", "pointer": "/privateContact", "action": "redact" }
    ]);
    let body = format!(
        "const local = (await ctx.cmd.echo(['fixture-contact'])).stdout.trim();
         const domain = (await ctx.agent.lens('give the domain')).text;
         return {{ address: local + domain, privateContact: {private}, visible: 'kept' }};",
        private = json!(FIELD_CANARY),
    );
    let make = || script(&spec, &body);
    let transport = || FakeTransport::new(|_| Ok(text_reply("@example.invalid")));
    let live = run_script(&make(), transport(), 1).await;
    let dir = tmp();
    let rec = dir.path().join("combined.ndjson");
    let recorded = record(&make(), transport(), &rec).await;
    same_stream(&live, &recorded);

    let expected = json!({
        "address": "[REDACTED:EMAIL]", "privateContact": "[REDACTED:FIELD]", "visible": "kept"
    });
    assert_eq!(recorded.outcome.output.as_ref(), Some(&expected));
    assert_eq!(
        recorded.events.last().expect("terminal event")["event"]["output"],
        expected
    );
    for surface in [
        json!(recorded.events).to_string(),
        std::fs::read_to_string(&rec).expect("recorded tape"),
    ] {
        assert!(!surface.contains(CONTACT_CANARY), "{surface}");
        assert!(!surface.contains(FIELD_CANARY), "{surface}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
}

fn child_handoff_script(opted_out: bool) -> Script {
    let mut spec = spec_json(&budget(8, 30));
    spec["agents"]["child"] = spec["agents"]["lens"].clone();
    spec["agents"]["child"]["model"] = json!("child-model");
    spec["agents"]["lens"]["allowed_tools"] = json!(["subagent.child"]);
    spec["agents"]["lens"]["policy"]["max_subagent_depth"] = json!(1);
    spec["agents"]["lens"]["policy"]["max_iterations"] = json!(2);
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    if opted_out {
        spec["middleware"]["pii"] = email_pii("redact");
        spec["agents"]["child"]["middleware"]["pii"] = json!(false);
    } else {
        spec["agents"]["child"]["middleware"]["pii"] = email_pii("redact");
    }
    script(
        &spec,
        "const answer = await ctx.agent.lens('parent input');
                 return answer.text === '[REDACTED:EMAIL]' ? 'safe child result' : 'unexpected';",
    )
}

fn child_handoff_transport(opted_out: bool) -> Arc<FakeTransport> {
    FakeTransport::new(move |request| {
        if request.model.as_ref() == "child-model" {
            let response = if opted_out {
                request.prompt.as_ref()
            } else {
                CONTACT_CANARY
            };
            return Ok(text_reply(response));
        }
        if let Some(feedback) = request.messages.iter().find_map(|message| match message {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        }) {
            return Ok(text_reply(feedback));
        }
        let prompt = if opted_out {
            CONTACT_CANARY
        } else {
            "safe child input"
        };
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![OrnoChatToolCall {
            call_id: "child-call".to_string(),
            fn_name: "subagent_child".to_string(),
            fn_arguments: json!({ "prompt": prompt }),
        }];
        Ok(reply)
    })
}

#[tokio::test]
async fn child_handoff_and_originating_policy_replay_safe_events_in_order() {
    for opted_out in [false, true] {
        let make = || child_handoff_script(opted_out);
        let live_transport = child_handoff_transport(opted_out);
        let live = run_script(&make(), live_transport.clone(), 1).await;
        let dir = tmp();
        let rec = dir.path().join("child.ndjson");
        let transport = child_handoff_transport(opted_out);
        let recorded = record(&make(), transport.clone(), &rec).await;
        same_stream(&live, &recorded);
        assert_eq!(
            recorded.outcome.output,
            Some(json!("safe child result")),
            "{opted_out} {:?}",
            recorded.outcome.error
        );
        let prompts = transport.prompts();
        assert_eq!(live_transport.prompts(), prompts);
        assert_eq!(prompts.len(), 3, "parent, child, then parent again");
        assert_eq!(
            prompts[1],
            if opted_out {
                "[REDACTED:EMAIL]"
            } else {
                "safe child input"
            }
        );

        let entries = entries(&rec);
        assert_eq!(
            entries[1]["usage"]["tokens"], 45,
            "both parent turns and child turn"
        );
        let expected = [
            "subagent_started",
            "subagent_completed",
            "tool_call_recorded",
        ];
        let event_types: Vec<&str> = recorded
            .events
            .iter()
            .filter_map(|envelope| envelope["event"]["type"].as_str())
            .filter(|kind| expected.contains(kind))
            .collect();
        assert_eq!(event_types, expected);
        for surface in [json!(entries), json!(recorded.events)] {
            let text = surface.to_string();
            assert!(!text.contains(CONTACT_CANARY), "{text}");
        }

        let silent = FakeTransport::new(|_| panic!("model reached"));
        let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
        same_stream(&recorded, &offline);
    }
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
