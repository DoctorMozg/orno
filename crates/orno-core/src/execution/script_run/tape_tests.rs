//! Recording, replay and resume of script runs, against a counting fake
//! transport so "no new LLM call" is an assertion, not a hope.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio::sync::Notify;

use super::tests::{
    AgentHostFixture, CONTACT_CANARY, FAILURE_CANARY, FIELD_CANARY, FakeTransport, Finished,
    Script, TapeSetup, budget, email_pii, run_script, run_script_with, script, spec_json,
    text_reply, without_kept_worktrees,
};
use super::worktree_tests::Fixture as WorktreeFixture;
use super::*;
use crate::error::{LlmError, NodeError, TapeError};
use crate::events::InMemorySink;
use crate::llm::{OrnoChatMessage, OrnoChatToolCall};
use crate::node::shell::ShellExecutor;
use crate::node::worktree::WorktreeExecutor;
use crate::node::{NodeExecutor, NodeRequest, NodeResponse};
use crate::pipeline::Root;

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

#[derive(Default)]
struct OverlappingTapeSink {
    events: InMemorySink,
    second_finished: Notify,
}

#[async_trait::async_trait]
impl EventSink for OverlappingTapeSink {
    async fn record(&self, event: Event) {
        let second_finished =
            matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "lens#2");
        self.events.record(event).await;
        if second_finished {
            self.second_finished.notify_one();
        }
    }
}

struct OverlappingAgent {
    first_iteration: Notify,
    published: Arc<OverlappingTapeSink>,
    sink: Arc<TapeRecorder>,
    workspace: PathBuf,
}

impl OverlappingAgent {
    async fn iteration(&self, run_id: &str, node_id: &str, iteration: u32) {
        self.sink
            .record(Event::AgentIterationStarted {
                run_id: run_id.to_string(),
                node_id: node_id.to_string(),
                node_kind: "agent".to_string(),
                iteration,
            })
            .await;
    }
}

#[async_trait::async_trait]
impl NodeExecutor for OverlappingAgent {
    async fn execute(
        &self,
        run_id: &str,
        node_id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Agent(request) = req else {
            panic!("expected agent request");
        };
        assert_eq!(
            request.policy.roots.first().map(Root::path),
            Some(self.workspace.as_path())
        );
        assert!(self.workspace.is_dir(), "live worktree must exist");
        let (input, output, cost) = if node_id == "lens#1" {
            self.iteration(run_id, node_id, 0).await;
            self.first_iteration.notify_one();
            // Hold the first call across the second call's publication without a timer.
            self.published.second_finished.notified().await;
            self.iteration(run_id, node_id, 1).await;
            (7, 4, 0.011)
        } else {
            assert_eq!(node_id, "lens#2");
            self.first_iteration.notified().await;
            self.iteration(run_id, node_id, 0).await;
            (13, 4, 0.017)
        };
        let budget = request.parent_budget.expect("call budget");
        budget.record_split(input, output);
        budget
            .charge_tokens(input + output)
            .expect("live token budget");
        budget.charge_cost(cost).expect("live cost budget");
        Ok(NodeResponse {
            node_id: node_id.to_string(),
            output: json!({
                "output": request.initial_prompt,
                "finish_reason": "stop",
                // Displayed usage must not be used to calculate replay spend.
                "total_usage": { "input_tokens": 0, "output_tokens": 0 },
            }),
        })
    }
}

const OVERLAP_RUN_ID: &str = "run_test";
const OVERLAP_CLOCK_MS: f64 = 1_700_000_000_000.0;

fn overlapping_tape_recorder(
    script: &Script,
    (path, repo): (&Path, &WorktreeFixture),
    published: &Arc<OverlappingTapeSink>,
    registry: &mut NodeRegistry,
) -> Arc<TapeRecorder> {
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        script: ScriptRef::for_recording(&script.dir.path().join("pipeline.js"), path)
            .expect("recorded script path"),
        run_id: OVERLAP_RUN_ID.to_string(),
        clock_ms: OVERLAP_CLOCK_MS,
        env: BTreeMap::new(),
        policy_digest: TapeHeader::policy_digest(&script.spec),
    };
    let recorder = TapeRecorder::create(path, header, published.clone()).expect("recorder");
    registry.register(
        "worktree",
        Arc::new(WorktreeExecutor::new(repo.path(), recorder.clone())),
    );
    registry.register(
        "agent",
        Arc::new(OverlappingAgent {
            first_iteration: Notify::new(),
            published: Arc::clone(published),
            sink: recorder.clone(),
            workspace: repo.run_dir().join("overlap"),
        }),
    );
    recorder
}

async fn run_overlapping_tape(
    script: &Script,
    record: Option<(&Path, &WorktreeFixture)>,
    replay: Option<&Path>,
) -> Finished {
    let published = Arc::new(OverlappingTapeSink::default());
    let mut registry = NodeRegistry::new();
    let recorder = record
        .map(|recording| overlapping_tape_recorder(script, recording, &published, &mut registry));
    let sink: Arc<dyn EventSink> = match &recorder {
        Some(recorder) => recorder.clone(),
        None => published.clone(),
    };
    let config = RunnerConfig {
        max_parallel_calls: 2,
        ..RunnerConfig::default()
    };
    let runner = ScriptRunner::new(
        sink,
        Arc::new(registry),
        Arc::new(Redactor::default()),
        config,
    );
    let outcome = runner
        .run(
            &script.vm,
            ScriptRunInputs {
                run_id: OVERLAP_RUN_ID.to_string(),
                spec: Arc::new(script.spec.clone()),
                env: BTreeMap::new(),
                clock_ms: OVERLAP_CLOCK_MS,
                plan_value: script.spec.to_plan_value().expect("plan value"),
                tape: ScriptTape {
                    recorder: recorder.clone(),
                    replay: replay
                        .map(|path| ReplayTape::load(path, OnMiss::Fail).expect("recording loads")),
                },
                started_at: Instant::now(),
            },
        )
        .await;
    if let Some(recorder) = recorder {
        recorder.finish().expect("write tape");
    }
    let events = published
        .events
        .snapshot()
        .into_iter()
        .map(|envelope| {
            let mut event = serde_json::to_value(envelope).expect("event envelope");
            event["timestamp"] = json!("<timestamp>");
            event
        })
        .collect();
    Finished { outcome, events }
}

fn overlapping_tape_script(max_total_tokens: u64, max_cost_usd: f64) -> Script {
    let mut spec = spec_json(&json!({
        "max_agent_calls": 2, "max_total_tokens": max_total_tokens,
        "max_cost_usd": max_cost_usd, "timeout_secs": 30,
    }));
    spec["agents"]["lens"]["price"] = json!({
        "input_usd_per_mtok": 1000.0, "output_usd_per_mtok": 1000.0,
    });
    spec["git"] = json!({ "repo": ".", "max_worktrees": 1 });
    spec["middleware"]["pii"] = email_pii("redact");
    script(
        &spec,
        "const workspace = await ctx.worktree.create({ name: 'overlap' });
         const settled = [];
         const display = await Promise.all(['first', 'second'].map(async (prompt) => {
             const result = await ctx.agent.lens(prompt, { workspace });
             settled.push(result.text);
             return result.usage.input_tokens;
         }));
         return { settled, display };",
    )
}

fn assert_recorded_agent_overlap(recorded: &Finished) {
    let agent_events: Vec<_> = recorded
        .events
        .iter()
        .filter_map(|envelope| {
            let event = &envelope["event"];
            let id = event["node_id"].as_str()?;
            id.starts_with("lens#").then(|| {
                (
                    id,
                    event["type"].as_str().expect("event type"),
                    event["iteration"].as_u64(),
                )
            })
        })
        .collect();
    let position = |event| {
        agent_events
            .iter()
            .position(|item| *item == event)
            .expect("agent event")
    };
    let first_start = position(("lens#1", "node_started", None));
    let first_iteration = position(("lens#1", "agent_iteration_started", Some(0)));
    let second_start = position(("lens#2", "node_started", None));
    let second_iteration = position(("lens#2", "agent_iteration_started", Some(0)));
    let second_finish = position(("lens#2", "node_finished", None));
    let first_final_iteration = position(("lens#1", "agent_iteration_started", Some(1)));
    let first_finish = position(("lens#1", "node_finished", None));
    assert!(first_start < second_start && second_start < second_finish);
    assert!(first_iteration < second_iteration && second_iteration < second_finish);
    assert!(second_finish < first_final_iteration && first_final_iteration < first_finish);
}

async fn assert_orderless_replay(mut entries: Vec<Value>, legacy: &Path) {
    for entry in &mut entries {
        entry.as_object_mut().expect("tape entry").remove("order");
    }
    let mut contents = entries
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    contents.push('\n');
    std::fs::write(legacy, contents).expect("tape without ordering data");
    let legacy_script = overlapping_tape_script(28, 0.028);
    let offline = run_overlapping_tape(&legacy_script, None, Some(legacy)).await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    assert_eq!(
        offline.outcome.output,
        Some(json!({ "settled": ["first", "second"], "display": [0, 0] }))
    );
}

#[tokio::test]
async fn configured_replay_preserves_interleaved_events_settlements_and_spend() {
    let repo = WorktreeFixture::new();
    let dir = tmp();
    let tape = dir.path().join("overlap.ndjson");
    let script = overlapping_tape_script(28, 0.028);
    let recorded = run_overlapping_tape(&script, Some((&tape, &repo)), None).await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    assert_eq!(
        recorded.outcome.output,
        Some(json!({ "settled": ["second", "first"], "display": [0, 0] }))
    );
    assert_recorded_agent_overlap(&recorded);
    let workspace = repo.run_dir().join("overlap");
    assert!(
        !workspace.exists(),
        "successful recording cleaned the worktree"
    );

    let entries = entries(&tape);
    assert!(entries[0]["policy_digest"].is_string());
    for (node, tokens, input, cost) in [("lens#1", 11, 7, 0.011), ("lens#2", 17, 13, 0.017)] {
        let call = entries
            .iter()
            .find(|entry| entry["node_id"] == node)
            .expect("recorded call");
        assert_eq!(
            call["usage"],
            json!({ "total_tokens": tokens, "input_tokens": input, "output_tokens": 4, "cost_usd": cost })
        );
    }

    let replay_script = overlapping_tape_script(28, 0.028);
    let offline = run_overlapping_tape(&replay_script, None, Some(&tape)).await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    assert_eq!(offline.outcome.output, recorded.outcome.output);
    same_stream(&recorded, &offline);
    assert!(
        !workspace.exists(),
        "strict replay did not recreate the worktree"
    );

    for (tokens, cost, kind) in [
        (27, 0.028, BudgetKind::Tokens),
        (28, 0.027, BudgetKind::Cost),
    ] {
        let limited = overlapping_tape_script(tokens, cost);
        let offline = run_overlapping_tape(&limited, None, Some(&tape)).await;
        assert!(
            matches!(
                offline.outcome.error.as_ref(),
                Some(RunFailure::BudgetExceeded { budget_kind }) if *budget_kind == kind
            ),
            "{:?}",
            offline.outcome
        );
        assert_eq!(
            offline.events[..offline.events.len() - 1],
            recorded.events[..recorded.events.len() - 1]
        );
    }

    assert_orderless_replay(entries, &dir.path().join("without-order.ndjson")).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RaceMode {
    Cancel,
    FinishAfterReturn,
    ChargeAfterReturn,
    ProbeBudgetReply,
}

struct RaceAgent {
    sink: Arc<dyn EventSink>,
    mode: RaceMode,
    charged: Notify,
    release_loser: Notify,
    loser_returning: Notify,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for RaceAgent {
    async fn execute(
        &self,
        run_id: &str,
        node_id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let NodeRequest::Agent(request) = req else {
            panic!("expected agent request");
        };
        let loser = node_id == "lens#1";
        if loser && self.mode == RaceMode::ChargeAfterReturn {
            self.charged.notify_one();
            self.release_loser.notified().await;
        } else if !loser {
            assert_eq!(node_id, "lens#2");
            self.charged.notified().await;
        }
        let (input, output, cost) = if loser { (7, 4, 0.011) } else { (13, 4, 0.017) };
        let budget = request.parent_budget.expect("call budget");
        budget.record_split(input, output);
        // An incurred charge belongs to the call even if it crosses the run cap.
        let _ = budget.charge_tokens(input + output);
        let _ = budget.charge_cost(cost);
        self.sink
            .record(Event::AgentIterationStarted {
                run_id: run_id.to_string(),
                node_id: node_id.to_string(),
                node_kind: "agent".to_string(),
                iteration: 0,
            })
            .await;
        if loser {
            if self.mode != RaceMode::ChargeAfterReturn {
                self.charged.notify_one();
                self.release_loser.notified().await;
            }
            self.loser_returning.notify_one();
        }
        Ok(NodeResponse {
            node_id: node_id.to_string(),
            output: json!({
                "output": request.initial_prompt,
                "finish_reason": "stop",
                "total_usage": { "input_tokens": 0, "output_tokens": 0 },
            }),
        })
    }
}

fn tape_race_script(tokens: u64, cost: f64, mode: RaceMode) -> Script {
    let mut limits = budget(2, 30);
    limits["max_total_tokens"] = json!(tokens);
    limits["max_cost_usd"] = json!(cost);
    let mut spec = spec_json(&limits);
    spec["agents"]["lens"]["price"] = json!({
        "input_usd_per_mtok": 1000.0, "output_usd_per_mtok": 1000.0,
    });
    spec["middleware"]["pii"] = email_pii("redact");
    if mode == RaceMode::ProbeBudgetReply {
        return script(
            &spec,
            "let settled = false;
             void ctx.agent.lens('loser');
             void ctx.agent.lens('winner').then(
                 () => { settled = true; }, () => { settled = true; }
             );
             await ctx.cmd.echo([]);
             return settled;",
        );
    }
    script(
        &spec,
        "let settled = false;
         const loser = ctx.agent.lens('loser').then(
             (value) => { settled = true; return value; },
             () => { settled = true; return { text: 'rejected' }; }
         );
         const winner = await Promise.race([loser, ctx.agent.lens('winner')]);
         return { winner: winner.text, settled };",
    )
}

fn tape_race_recording(
    path: &Path,
    script: &Script,
    published: &Arc<InMemorySink>,
    replay_mode: Option<OnMiss>,
) -> ScriptTape {
    let recorder = replay_mode.is_none().then(|| {
        let header = TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            script: ScriptRef::for_recording(&script.dir.path().join("pipeline.js"), path)
                .expect("recorded script path"),
            run_id: OVERLAP_RUN_ID.to_string(),
            clock_ms: OVERLAP_CLOCK_MS,
            env: BTreeMap::new(),
            policy_digest: TapeHeader::policy_digest(&script.spec),
        };
        TapeRecorder::create(path, header, published.clone()).expect("recorder")
    });
    ScriptTape {
        recorder,
        replay: replay_mode.map(|mode| ReplayTape::load(path, mode).expect("recording loads")),
    }
}

async fn run_tape_race(
    path: &Path,
    replay_mode: Option<OnMiss>,
    mode: RaceMode,
    limits: (u64, f64),
) -> (Finished, CallUsage, usize) {
    let script = tape_race_script(limits.0, limits.1, mode);
    let published = Arc::new(InMemorySink::new());
    let tape = tape_race_recording(path, &script, &published, replay_mode);
    let sink: Arc<dyn EventSink> = match &tape.recorder {
        Some(recorder) => recorder.clone(),
        None => published.clone(),
    };
    let agent = Arc::new(RaceAgent {
        sink: Arc::clone(&sink),
        mode,
        charged: Notify::new(),
        release_loser: Notify::new(),
        loser_returning: Notify::new(),
        calls: AtomicUsize::new(0),
    });
    let mut registry = NodeRegistry::new();
    registry.register("agent", agent.clone());
    let runner = ScriptRunner::new(
        sink,
        Arc::new(registry),
        Arc::new(Redactor::default()),
        RunnerConfig {
            max_parallel_calls: 2,
            ..RunnerConfig::default()
        },
    );
    let inputs = ScriptRunInputs {
        run_id: OVERLAP_RUN_ID.to_string(),
        spec: Arc::new(script.spec.clone()),
        env: BTreeMap::new(),
        clock_ms: OVERLAP_CLOCK_MS,
        plan_value: script.spec.to_plan_value().expect("plan value"),
        tape,
        started_at: Instant::now(),
    };
    let (outcome, spent) = drive_tape_race(&runner, &script.vm, &inputs, &agent, &published).await;
    if let Some(recorder) = &inputs.tape.recorder {
        recorder.finish().expect("write tape");
    }
    let events = published
        .snapshot()
        .into_iter()
        .map(|envelope| {
            let mut event = serde_json::to_value(envelope).expect("event envelope");
            event["timestamp"] = json!("<timestamp>");
            event
        })
        .collect();
    (
        Finished { outcome, events },
        spent,
        agent.calls.load(Ordering::SeqCst),
    )
}

async fn drive_tape_race(
    runner: &ScriptRunner,
    vm: &ScriptVm,
    inputs: &ScriptRunInputs,
    agent: &RaceAgent,
    published: &InMemorySink,
) -> (ScriptRunOutcome, CallUsage) {
    let mut driver = Driver::new(runner, inputs);
    let end = if agent.mode == RaceMode::ProbeBudgetReply {
        let end = drive_to_budget_reply_probe(&mut driver, vm).await;
        let finishes: Vec<_> = published
            .snapshot()
            .into_iter()
            .filter_map(|envelope| match envelope.event {
                Event::NodeFinished { node_id, .. } => Some(node_id),
                _ => None,
            })
            .collect();
        assert_eq!(
            finishes,
            ["lens#2"],
            "the loser must finish during teardown"
        );
        let expected = if inputs.tape.replay.is_some() {
            RACE_WINNER_SPEND
        } else {
            RACE_SPEND
        };
        assert_eq!(
            race_spend(&driver.budget),
            expected,
            "spend at the decision boundary"
        );
        end
    } else {
        driver.drive(|params| vm.run(params), inputs).await
    };
    if inputs.tape.replay.is_none()
        && matches!(
            agent.mode,
            RaceMode::FinishAfterReturn | RaceMode::ChargeAfterReturn
        )
    {
        assert!(matches!(&end, End::Script(Ok(_), _)));
        agent.release_loser.notify_one();
        // On this current-thread runtime the task returns its result in the
        // same poll that signals; the driver has already stopped taking replies.
        tokio::time::timeout(Duration::from_secs(5), agent.loser_returning.notified())
            .await
            .expect("released loser must finish before teardown");
    }
    driver.cancel_in_flight(&end.reason()).await;
    let spent = race_spend(&driver.budget);
    let outcome = runner.outcome_of(
        end,
        driver.failed,
        &inputs.spec.middleware.resolve(None),
        false,
    );
    (outcome, spent)
}

fn race_spend(budget: &BudgetScope) -> CallUsage {
    CallUsage {
        total_tokens: budget.tokens_used(),
        input_tokens: budget.input_tokens_used(),
        output_tokens: budget.output_tokens_used(),
        cost_usd: Some(budget.cost_used_usd()),
        ..CallUsage::default()
    }
}

async fn drive_to_budget_reply_probe(driver: &mut Driver<'_>, vm: &ScriptVm) -> End {
    let mut run = vm
        .run(RunParams {
            env: BTreeMap::new(),
            run_id: OVERLAP_RUN_ID.to_string(),
            clock_ms: OVERLAP_CLOCK_MS,
            timeout: Duration::from_secs(30),
            agents: vec!["lens".into()],
            commands: vec!["echo".into()],
            worktrees: false,
        })
        .expect("start probe script");
    for id in ["lens#1", "lens#2"] {
        let Ok(Some(ScriptEvent::Call(call))) =
            tokio::time::timeout(Duration::from_secs(5), run.next()).await
        else {
            panic!("expected call {id}");
        };
        assert_eq!(call.node_id(), id);
        assert!(driver.admit(call).is_none());
    }
    let Ok(Some(ScriptEvent::Call(probe))) =
        tokio::time::timeout(Duration::from_secs(5), run.next()).await
    else {
        panic!("expected probe call");
    };
    assert_eq!(probe.node_id(), "echo#1");

    let mut end = driver.start_ready().await;
    if end.is_none() && !driver.tasks.is_empty() {
        let joined = tokio::time::timeout(Duration::from_secs(5), driver.tasks.join_next_with_id())
            .await
            .expect("a live call must finish")
            .expect("live task");
        end = driver.complete(joined).await;
    }
    // The VM drains jobs between replies. A queued winner reply would run its
    // handler before this probe continues, even if the driver already ended.
    probe.resolve(&Value::Null);
    let result = tokio::time::timeout(Duration::from_secs(5), run.next())
        .await
        .expect("probe must finish");
    let Some(ScriptEvent::Finished(Ok(observed))) = result else {
        panic!("expected the probe's JS result");
    };
    assert_eq!(
        observed,
        Some(json!(false)),
        "winner promise settled before teardown"
    );
    end.expect("the driver must end at the budget decision")
}

async fn assert_race_teardown(loser: RaceMode) {
    let dir = tmp();
    let tape = dir.path().join("race.ndjson");
    let limits = (30, 1.0);
    let finishes = loser != RaceMode::Cancel;
    let (recorded, spend, calls) = run_tape_race(&tape, None, loser, limits).await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    assert_eq!(
        recorded.outcome.output,
        Some(json!({ "winner": "winner", "settled": false }))
    );
    assert_eq!(calls, 2);
    let finish = &recorded.events.last().expect("loser finish")["event"];
    assert_eq!(finish["type"], "node_finished");
    assert_eq!(finish["node_id"], "lens#1");
    assert_eq!(finish["ok"], finishes);
    if !finishes {
        assert_eq!(finish["failure"]["kind"], "cancelled");
    }
    assert_eq!(spend.total_tokens, 28);
    assert_eq!((spend.input_tokens, spend.output_tokens), (20, 8));
    assert!((spend.cost_usd.expect("recorded cost") - 0.028).abs() < 1e-12);

    let (offline, replay_spend, offline_calls) =
        run_tape_race(&tape, Some(OnMiss::Fail), RaceMode::Cancel, limits).await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    same_stream(&recorded, &offline);
    assert_eq!(replay_spend, spend);
    assert_eq!(offline_calls, 0);

    let tape_entries = entries(&tape);
    let loser = tape_entries
        .iter()
        .find(|entry| entry["node_id"] == "lens#1")
        .expect("loser recorded");
    assert_eq!(loser["result"], "unsettled");
    assert_eq!(
        loser["usage"],
        json!({
            "total_tokens": 11, "input_tokens": 7, "output_tokens": 4, "cost_usd": 0.011,
        })
    );

    let (resumed, _, resumed_calls) =
        run_tape_race(&tape, Some(OnMiss::GoLive), RaceMode::Cancel, limits).await;
    assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
    assert_eq!(resumed.outcome.output, recorded.outcome.output);
    assert_eq!(resumed_calls, 2, "an unanswered call is a resume miss");

    if finishes {
        assert_no_reply_from_terminal_publication(tape_entries, &dir.path().join("early.ndjson"))
            .await;
    }
}

async fn assert_no_reply_from_terminal_publication(mut tape: Vec<Value>, path: &Path) {
    // Move only the two terminal publications. With the loser published first,
    // a synthesized resolution or rejection is observable while JS still waits.
    fn finish_position(entry: &mut Value) -> &mut Value {
        entry["order"]
            .as_array_mut()
            .expect("ordered entry")
            .last_mut()
            .expect("finish position")
    }
    let [_, winner, loser] = tape.as_mut_slice() else {
        panic!("expected header and two completed call entries");
    };
    assert_eq!(winner["node_id"], "lens#2");
    assert_eq!(loser["node_id"], "lens#1");
    std::mem::swap(finish_position(winner), finish_position(loser));
    let mut contents = tape
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    contents.push('\n');
    std::fs::write(path, contents).expect("write tape with the early terminal publication");

    let (offline, _, effects) =
        run_tape_race(path, Some(OnMiss::Fail), RaceMode::Cancel, (30, 1.0)).await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    let finishes: Vec<_> = offline
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "node_finished")
        .map(|event| event["node_id"].as_str().expect("node id"))
        .collect();
    assert_eq!(finishes, ["lens#1", "lens#2"]);
    assert_eq!(
        offline.outcome.output,
        Some(json!({ "winner": "winner", "settled": false })),
    );
    assert_eq!(effects, 0);
}

#[tokio::test]
async fn configured_replay_keeps_cancelled_race_loser_pending_and_charges_its_spend() {
    assert_race_teardown(RaceMode::Cancel).await;
}

#[tokio::test]
async fn configured_replay_keeps_a_race_loser_that_finishes_at_teardown_pending() {
    assert_race_teardown(RaceMode::FinishAfterReturn).await;
}

const RACE_WINNER_SPEND: CallUsage = CallUsage {
    total_tokens: 17,
    input_tokens: 13,
    output_tokens: 4,
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    cost_usd: Some(0.017),
};

const RACE_SPEND: CallUsage = CallUsage {
    total_tokens: 28,
    input_tokens: 20,
    output_tokens: 8,
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    cost_usd: Some(0.028),
};

#[rstest::rstest]
#[case::tokens((25, 1.0), BudgetKind::Tokens)]
#[case::cost((30, 0.025), BudgetKind::Cost)]
#[tokio::test]
async fn configured_replay_preserves_budget_decision_before_race_settlement(
    #[case] limits: (u64, f64),
    #[case] kind: BudgetKind,
) {
    let dir = tmp();
    let tape = dir.path().join("breach.ndjson");
    let (recorded, spend, calls) =
        run_tape_race(&tape, None, RaceMode::ProbeBudgetReply, limits).await;
    let (offline, replay_spend, offline_calls) = run_tape_race(
        &tape,
        Some(OnMiss::Fail),
        RaceMode::ProbeBudgetReply,
        limits,
    )
    .await;
    for run in [&recorded, &offline] {
        assert!(
            matches!(
                run.outcome.error.as_ref(),
                Some(RunFailure::BudgetExceeded { budget_kind }) if *budget_kind == kind
            ),
            "expected {kind} breach, got {:?}",
            run.outcome
        );
        assert!(run.outcome.output.is_none());
    }
    assert_eq!(calls, 2);
    assert_eq!(offline_calls, 0);
    assert_eq!(spend, RACE_SPEND);
    assert_eq!(replay_spend, spend);
    same_stream(&recorded, &offline);
    let finishes: Vec<_> = recorded
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "node_finished")
        .map(|event| event["node_id"].as_str().expect("node id"))
        .collect();
    assert_eq!(finishes, ["lens#2", "lens#1"]);

    let tape_entries = entries(&tape);
    let [_, winner, loser] = tape_entries.as_slice() else {
        panic!("expected a header and two call entries");
    };
    assert_eq!(winner["node_id"], "lens#2");
    assert_eq!(
        winner["result"],
        json!({ "budget_exceeded": { "budget_kind": kind } })
    );
    assert_eq!(winner["failure"], Value::Null, "the call itself succeeded");
    assert_eq!(winner["usage"], json!(RACE_WINNER_SPEND));
    assert_eq!(loser["node_id"], "lens#1");
    assert_eq!(loser["result"], "unsettled");
    assert_eq!(loser["failure"]["kind"], "cancelled");

    let mut resume = ReplayTape::load(&tape, OnMiss::GoLive).expect("resume tape loads");
    assert!(matches!(
        resume.decide(
            "lens#2",
            winner["request_hash"].as_str().expect("winner hash"),
            None
        ),
        Decision::Live
    ));
}

#[tokio::test]
async fn configured_replay_stops_the_drive_loop_at_the_recorded_race_budget_breach() {
    let dir = tmp();
    let tape = dir.path().join("drive-breach.ndjson");
    let limits = (25, 1.0);
    let (recorded, spend, calls) = run_tape_race(&tape, None, RaceMode::Cancel, limits).await;
    let (offline, replay_spend, offline_calls) =
        run_tape_race(&tape, Some(OnMiss::Fail), RaceMode::Cancel, limits).await;

    for run in [&recorded, &offline] {
        assert!(
            matches!(
                run.outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::Tokens
                })
            ),
            "{:?}",
            run.outcome
        );
        assert!(run.outcome.output.is_none());
        let last = &run.events.last().expect("loser finish")["event"];
        assert_eq!(last["type"], "node_finished");
        assert_eq!(last["node_id"], "lens#1");
        assert_eq!(last["failure"]["kind"], "cancelled");
    }
    same_stream(&recorded, &offline);
    assert_eq!((calls, offline_calls), (2, 0));
    assert_eq!(spend, RACE_SPEND);
    assert_eq!(replay_spend, spend);
}

#[rstest::rstest]
#[case::tokens((25, 1.0))]
#[case::cost((30, 0.025))]
#[tokio::test]
async fn configured_replay_keeps_reply_when_race_spend_crosses_cap_after_return(
    #[case] limits: (u64, f64),
) {
    let dir = tmp();
    let tape = dir.path().join("late-spend.ndjson");
    let (recorded, spend, calls) =
        run_tape_race(&tape, None, RaceMode::ChargeAfterReturn, limits).await;
    let (offline, replay_spend, offline_calls) =
        run_tape_race(&tape, Some(OnMiss::Fail), RaceMode::Cancel, limits).await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    assert_eq!(
        recorded.outcome.output,
        Some(json!({ "winner": "winner", "settled": false }))
    );
    assert_eq!(calls, 2);
    assert_eq!(offline_calls, 0);
    same_stream(&recorded, &offline);
    assert_eq!(spend, RACE_SPEND);
    assert_eq!(replay_spend, spend);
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
        json!({ "total_tokens": 15, "input_tokens": 10, "output_tokens": 5 })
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

/// A pipeline and the recording orno 2.3.0 made of it, from `fixtures/<name>/`.
fn recorded_fixture(name: &str) -> (Script, PathBuf) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/execution/script_run/fixtures")
        .join(name);
    let vm = ScriptVm::load(
        &dir.join("pipeline.js"),
        &crate::script::ScriptLimits::default(),
    )
    .expect("fixture script loads");
    let plan = vm.plan(BTreeMap::new()).expect("plan() runs");
    let spec = PipelineSpec::from_plan_value(plan, &[]).expect("valid spec");
    let script = Script {
        dir: tmp(),
        vm,
        spec,
    };
    (script, dir.join("tape.ndjson"))
}

#[tokio::test]
async fn a_2_3_0_tape_misses_at_its_first_agent_call() {
    // Recorded by orno 2.3.0. Its pipeline is migrated to `max_parse_retries`,
    // but 3.0 agent request hashes differ, so only the command call replays.
    let (s, tape) = recorded_fixture("tape_2_3_0");
    let silent = FakeTransport::new(|_| panic!("replay reached the model"));

    let done = replay(&s, silent.clone(), &tape, OnMiss::Fail).await;

    assert!(!done.outcome.ok, "{:?}", done.outcome);
    match &done.outcome.error {
        Some(RunFailure::ReplayMiss { node_id, .. }) => assert_eq!(node_id, "lens#1"),
        other => panic!("expected a replay miss, got {other:?}"),
    }
    assert!(silent.prompts().is_empty());
}

#[test]
fn call_usage_writes_total_tokens_and_reads_the_2_3_0_tokens_name() {
    let usage = CallUsage {
        total_tokens: 16,
        input_tokens: 12,
        output_tokens: 4,
        cost_usd: Some(0.02),
        ..CallUsage::default()
    };

    let wire = serde_json::to_value(usage).expect("serializes");
    assert_eq!(
        wire,
        json!({ "total_tokens": 16, "input_tokens": 12, "output_tokens": 4, "cost_usd": 0.02 })
    );
    let old: CallUsage = serde_json::from_value(
        json!({ "tokens": 16, "input_tokens": 12, "output_tokens": 4, "cost_usd": 0.02 }),
    )
    .expect("a 2.3.0 call usage still reads");
    assert_eq!(old, usage);
}

#[test]
fn call_usage_carries_cache_counts_only_when_nonzero() {
    let cached = CallUsage {
        total_tokens: 15,
        input_tokens: 10,
        output_tokens: 5,
        cache_read_tokens: 4,
        cache_write_tokens: 2,
        cost_usd: None,
    };

    let wire = serde_json::to_value(cached).expect("serializes");
    assert_eq!(wire["cache_read_tokens"], 4);
    assert_eq!(wire["cache_write_tokens"], 2);
    let back: CallUsage = serde_json::from_value(wire).expect("round-trips");
    assert_eq!(back, cached);
    let plain = serde_json::to_value(CallUsage {
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        ..cached
    })
    .expect("serializes");
    assert!(plain.get("cache_read_tokens").is_none(), "{plain}");
    assert!(plain.get("cache_write_tokens").is_none(), "{plain}");
}

#[tokio::test]
async fn replay_of_cached_calls_reproduces_run_finished_usage() {
    let make = || {
        script(
            &spec_json(&budget(8, 30)),
            "await ctx.agent.lens('one'); await ctx.agent.lens('two'); return 1;",
        )
    };
    let cached_reply = |_: &crate::llm::LlmRequest| {
        let mut reply = text_reply("cached");
        if let Some(usage) = &mut reply.usage {
            usage.cache_read_tokens = Some(4);
            usage.cache_write_tokens = Some(2);
        }
        Ok(reply)
    };
    let dir = tmp();
    let rec = dir.path().join("cached.ndjson");
    let original = record(&make(), FakeTransport::new(cached_reply), &rec).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);
    let recorded_usage = original.events.last().expect("events")["event"]["usage"].clone();
    assert_eq!(recorded_usage["cache_read_tokens"], 8, "{recorded_usage}");
    assert_eq!(recorded_usage["cache_write_tokens"], 4, "{recorded_usage}");

    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let again = replay(&make(), silent, &rec, OnMiss::Fail).await;

    assert_eq!(
        again.events.last().expect("events")["event"]["usage"],
        recorded_usage
    );
}

/// Echo reply that reports 4 cache-read and 2 cache-write prompt tokens.
fn cache_hit_reply(req: &crate::llm::LlmRequest) -> Result<crate::llm::LlmResponse, LlmError> {
    let mut reply = text_reply(&format!("echo: {}", req.prompt));
    let usage = reply.usage.as_mut().expect("text_reply reports usage");
    usage.cache_read_tokens = Some(4);
    usage.cache_write_tokens = Some(2);
    Ok(reply)
}

fn cached_call_script(pii: bool) -> Script {
    let mut spec = spec_json(&budget(4, 30));
    if pii {
        spec["middleware"]["pii"] = email_pii("redact");
    }
    script(&spec, "await ctx.agent.lens('one'); return 1;")
}

/// The recorded line of the single `lens#1` call.
fn recorded_lens_call(path: &Path) -> (String, Value) {
    let line = lines(path)
        .into_iter()
        .find(|line| line.contains("\"node_id\":\"lens#1\""))
        .expect("lens#1 recorded");
    let entry = serde_json::from_str(&line).expect("recorded JSON");
    (line, entry)
}

#[tokio::test]
async fn tape_pii_call_omits_cache_counts() {
    let dir = tmp();
    let rec = dir.path().join("pii.ndjson");

    let done = record(
        &cached_call_script(true),
        FakeTransport::new(cache_hit_reply),
        &rec,
    )
    .await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let (line, entry) = recorded_lens_call(&rec);
    assert_eq!(
        entry["usage"],
        json!({ "total_tokens": 15, "input_tokens": 10, "output_tokens": 5 })
    );
    // Cache counts reveal shared prompt prefixes; no part of the line may carry them.
    assert!(!line.contains("cache_read_tokens"), "{line}");
    assert!(!line.contains("cache_write_tokens"), "{line}");
}

#[tokio::test]
async fn tape_without_pii_keeps_cache_counts() {
    let dir = tmp();
    let rec = dir.path().join("plain.ndjson");

    let done = record(
        &cached_call_script(false),
        FakeTransport::new(cache_hit_reply),
        &rec,
    )
    .await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let (_, entry) = recorded_lens_call(&rec);
    assert_eq!(
        entry["usage"],
        json!({
            "total_tokens": 15,
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_read_tokens": 4,
            "cache_write_tokens": 2,
        })
    );
}

#[tokio::test]
async fn tape_pii_replay_reproduces_run_finished_usage() {
    let dir = tmp();
    let rec = dir.path().join("pii.ndjson");
    let original = record(
        &cached_call_script(true),
        FakeTransport::new(cache_hit_reply),
        &rec,
    )
    .await;
    assert!(original.outcome.ok, "{:?}", original.outcome);
    let recorded_usage = original.events.last().expect("events")["event"]["usage"].clone();

    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let again = replay(
        &cached_call_script(true),
        silent.clone(),
        &rec,
        OnMiss::Fail,
    )
    .await;

    assert!(again.outcome.ok, "{:?}", again.outcome);
    assert!(again.outcome.error.is_none(), "{:?}", again.outcome.error);
    assert!(silent.prompts().is_empty());
    let finished = &again.events.last().expect("events")["event"];
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["usage"], recorded_usage);
    assert_eq!(
        finished["usage"],
        json!({ "input_tokens": 10, "output_tokens": 5, "total_tokens": 15 })
    );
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
            entries[1]["usage"]["total_tokens"], 45,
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
