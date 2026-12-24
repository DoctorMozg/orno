//! Recording, replay and resume of script runs, against a counting fake
//! transport so "no new LLM call" is an assertion, not a hope.

use super::tests::fixture_id;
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
use crate::node::{
    NodeExecutor, NodeRequest, NodeResponse, ShellExecutor, ShellNodeRequest, ShellOutput,
    WorktreeExecutor,
};
use crate::pipeline::Root;
#[cfg(unix)]
use crate::util::tape::{REPLAY_LOAD_PROBE, ReplayLoadCheckpoint, ReplayLoadProbe};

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

/// A stripped tape replays as call blocks only while it holds no positioned shutdown event.
fn assert_no_drain_line(lines: &[Value]) {
    assert!(
        !lines
            .iter()
            .any(|line| line["type"] == "run_event" && line["phase"] == "drain"),
        "stripped fixture holds a shutdown event"
    );
}

fn write_tape_entries(lines: &[Value], path: &Path) {
    use std::fmt::Write as _;

    let mut contents = String::new();
    for line in lines {
        writeln!(contents, "{line}").expect("encode tape line");
    }
    std::fs::write(path, contents).expect("write tape fixture");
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

async fn overlapping_tape_recorder(
    script: &Script,
    (path, repo): (&Path, &WorktreeFixture),
    published: &Arc<OverlappingTapeSink>,
    registry: &mut NodeRegistry,
) -> Arc<TapeRecorder> {
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Cli,
        workflow: None,
        script: Some(
            ScriptRef::for_recording(&script.dir.path().join("pipeline.js"), path)
                .expect("recorded script path"),
        ),
        run_id: OVERLAP_RUN_ID.to_string(),
        clock_ms: OVERLAP_CLOCK_MS,
        env: BTreeMap::new(),
        policy_digest: TapeHeader::policy_digest(&script.spec),
        refused: None,
    };
    let recorder = TapeRecorder::create(path, header, published.clone())
        .await
        .expect("recorder");
    let worktrees = Arc::new(WorktreeExecutor::new(repo.path(), recorder.clone()));
    registry.register("worktree", worktrees.clone());
    registry.register_workspace_provider(worktrees);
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
    let recorder = match record {
        Some(recording) => {
            Some(overlapping_tape_recorder(script, recording, &published, &mut registry).await)
        },
        None => None,
    };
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
        recorder.finish().await.expect("write tape");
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

async fn assert_orderless_replay(
    script: &Script,
    mut entries: Vec<Value>,
    legacy: &Path,
    expected: Value,
) {
    for entry in &mut entries {
        entry.as_object_mut().expect("tape entry").remove("order");
    }
    assert_no_drain_line(&entries);
    write_tape_entries(&entries, legacy);
    let offline = run_overlapping_tape(script, None, Some(legacy)).await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    assert_eq!(offline.outcome.output, Some(expected));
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

    let orderless = dir.path().join("without-order.ndjson");
    let settled = json!({ "settled": ["first", "second"], "display": [0, 0] });
    assert_orderless_replay(&replay_script, entries, &orderless, settled).await;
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

async fn tape_race_recording(
    path: &Path,
    script: &Script,
    published: &Arc<InMemorySink>,
    replay_mode: Option<OnMiss>,
) -> ScriptTape {
    let recorder = if replay_mode.is_none() {
        let header = TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(
                ScriptRef::for_recording(&script.dir.path().join("pipeline.js"), path)
                    .expect("recorded script path"),
            ),
            run_id: OVERLAP_RUN_ID.to_string(),
            clock_ms: OVERLAP_CLOCK_MS,
            env: BTreeMap::new(),
            policy_digest: TapeHeader::policy_digest(&script.spec),
            refused: None,
        };
        Some(
            TapeRecorder::create(path, header, published.clone())
                .await
                .expect("recorder"),
        )
    } else {
        None
    };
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
    let tape = tape_race_recording(path, &script, &published, replay_mode).await;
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
        recorder.finish().await.expect("write tape");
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
        driver.drive(|params| vm.run(params), inputs, None).await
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
    driver.cancel_in_flight(&end).await;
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
    raw_total_tokens: None,
    cost_usd: Some(0.017),
};

const RACE_SPEND: CallUsage = CallUsage {
    total_tokens: 28,
    input_tokens: 20,
    output_tokens: 8,
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    raw_total_tokens: None,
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

#[test]
fn a_2_3_0_tape_is_refused_at_its_header() {
    // Recorded by orno 2.3.0; format 2 keeps no reader for it.
    let (_, tape) = recorded_fixture("tape_2_3_0");

    let err = ReplayTape::load(&tape, OnMiss::Fail).expect_err("format 1 is refused");

    let TapeError::Header { reason, .. } = &err else {
        panic!("expected a header refusal, got {err:?}");
    };
    assert!(reason.contains("it is version 1"), "{err}");
    assert!(reason.contains("record the run again"), "{err}");
    let resume = ReplayTape::load(&tape, OnMiss::GoLive).expect_err("resume refuses it too");
    assert!(matches!(resume, TapeError::Header { .. }), "{resume}");
}

#[test]
fn call_usage_requires_total_tokens() {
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
    let old = serde_json::from_value::<CallUsage>(
        json!({ "tokens": 16, "input_tokens": 12, "output_tokens": 4, "cost_usd": 0.02 }),
    )
    .expect_err("the 2.3.0 `tokens` name no longer reads");
    assert!(
        old.to_string().contains("missing field `total_tokens`"),
        "{old}"
    );
}

#[test]
fn call_usage_carries_cache_counts_only_when_nonzero() {
    let cached = CallUsage {
        total_tokens: 15,
        input_tokens: 10,
        output_tokens: 5,
        cache_read_tokens: 4,
        cache_write_tokens: 2,
        raw_total_tokens: None,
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

#[test]
fn call_usage_writes_a_raw_total_only_when_set() {
    let usage = CallUsage {
        total_tokens: 7_900,
        input_tokens: 12_000,
        output_tokens: 3_000,
        raw_total_tokens: Some(16_000),
        ..CallUsage::default()
    };

    let wire = serde_json::to_value(usage).expect("serializes");
    assert_eq!(wire["raw_total_tokens"], 16_000, "{wire}");
    assert_eq!(serde_json::from_value::<CallUsage>(wire).unwrap(), usage);
    let plain = serde_json::to_value(CallUsage {
        raw_total_tokens: None,
        ..usage
    })
    .expect("serializes");
    assert!(plain.get("raw_total_tokens").is_none(), "{plain}");
    let legacy: CallUsage = serde_json::from_value(
        json!({ "total_tokens": 7_900, "input_tokens": 12_000, "output_tokens": 3_000 }),
    )
    .expect("a tape line without a raw total still reads");
    assert_eq!(legacy.raw_total_tokens, None);
}

/// One `lens` call priced with cache reads at a tenth of the input price,
/// under a 10k run and agent token budget; `run()` returns the call's usage.
fn cache_priced_script() -> Script {
    cache_priced_script_capped(10_000)
}

/// `cache_priced_script` with the run token budget set to `run_tokens`.
fn cache_priced_script_capped(run_tokens: u64) -> Script {
    let mut spec = spec_json(&json!({
        "max_agent_calls": 1, "max_total_tokens": run_tokens, "timeout_secs": 30,
    }));
    let lens = &mut spec["agents"]["lens"];
    lens["policy"]["max_total_tokens"] = json!(10_000);
    lens["price"] = json!({
        "input_usd_per_mtok": 10.0,
        "output_usd_per_mtok": 20.0,
        "cache_read_usd_per_mtok": 1.0,
    });
    script(
        &spec,
        "const r = await ctx.agent.lens('one'); return r.usage;",
    )
}

/// 12k prompt tokens, 9k of them cache reads, 3k completion tokens and the given total.
fn cache_hit_transport(total_tokens: u32) -> Arc<FakeTransport> {
    FakeTransport::new(move |_| {
        let mut reply = text_reply("cached");
        reply.usage = Some(crate::llm::Usage {
            input_tokens: 12_000,
            output_tokens: 3_000,
            total_tokens,
            cache_read_tokens: Some(9_000),
            ..Default::default()
        });
        Ok(reply)
    })
}

fn run_finished_total(done: &Finished) -> Value {
    let last = &done.events.last().expect("events")["event"];
    assert_eq!(last["type"], "run_finished");
    last["usage"]["total_tokens"].clone()
}

#[tokio::test]
async fn weighted_cache_hit_spend_is_recorded_and_replayed() {
    let dir = tmp();
    let rec = dir.path().join("cache-hit.ndjson");

    let original = record(&cache_priced_script(), cache_hit_transport(15_000), &rec).await;

    assert!(original.outcome.ok, "{:?}", original.outcome);
    let live_usage = original
        .outcome
        .output
        .clone()
        .expect("run() returns the usage");
    assert_eq!(
        live_usage["total_tokens"], 6_900,
        "AgentResult.usage, live: {live_usage}"
    );
    assert_eq!(
        run_finished_total(&original),
        6_900,
        "RunFinished.usage, live"
    );
    let (_, entry) = recorded_lens_call(&rec);
    assert_eq!(entry["usage"]["total_tokens"], 6_900, "tape usage: {entry}");
    assert!(
        entry["usage"].get("raw_total_tokens").is_none(),
        "15k raw is the 12k + 3k split, so the tape omits it: {entry}"
    );

    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let again = replay(&cache_priced_script(), silent, &rec, OnMiss::Fail).await;

    // Charging the raw 15k on replay would breach the 10k run budget.
    assert!(again.outcome.ok, "{:?}", again.outcome);
    let replayed_usage = again
        .outcome
        .output
        .clone()
        .expect("run() returns the usage");
    assert_eq!(
        replayed_usage["total_tokens"], 6_900,
        "AgentResult.usage, replay"
    );
    assert_eq!(
        run_finished_total(&again),
        6_900,
        "RunFinished.usage, replay"
    );
    same_stream(&original, &again);
}

#[tokio::test]
async fn a_raw_total_beyond_the_split_is_recorded_and_a_legacy_line_replays_unchanged() {
    // The provider reports 16k for a 12k + 3k split; the cache price charges 16k - 9k + 900.
    let dir = tmp();
    let rec = dir.path().join("raw-total.ndjson");

    let original = record(&cache_priced_script(), cache_hit_transport(16_000), &rec).await;

    assert!(original.outcome.ok, "{:?}", original.outcome);
    assert_eq!(run_finished_total(&original), 7_900);
    let (_, entry) = recorded_lens_call(&rec);
    assert_eq!(entry["usage"]["total_tokens"], 7_900, "{entry}");
    assert_eq!(entry["usage"]["raw_total_tokens"], 16_000, "{entry}");

    let legacy = dir.path().join("legacy.ndjson");
    write_without_raw_totals(&rec, &legacy);

    for tape in [&rec, &legacy] {
        let silent = FakeTransport::new(|_| panic!("replay reached the model"));
        let again = replay(&cache_priced_script(), silent, tape, OnMiss::Fail).await;

        assert!(again.outcome.ok, "{}: {:?}", tape.display(), again.outcome);
        assert_eq!(run_finished_total(&again), 7_900, "{}", tape.display());
        same_stream(&original, &again);
    }
}

/// Copy of the tape at `from` as a pre-`raw_total_tokens` recording would have written it.
fn write_without_raw_totals(from: &Path, into: &Path) {
    let lines: Vec<String> = entries(from)
        .into_iter()
        .map(|mut entry| {
            if let Some(usage) = entry.get_mut("usage").and_then(Value::as_object_mut) {
                usage.remove("raw_total_tokens");
            }
            entry.to_string()
        })
        .collect();
    std::fs::write(into, lines.join("\n") + "\n").expect("write legacy tape");
}

#[tokio::test]
async fn a_legacy_line_replays_its_weighted_spend_against_the_run_cap() {
    let dir = tmp();
    let rec = dir.path().join("raw-total.ndjson");
    let original = record(&cache_priced_script(), cache_hit_transport(16_000), &rec).await;
    assert!(original.outcome.ok, "{:?}", original.outcome);
    let legacy = dir.path().join("legacy.ndjson");
    write_without_raw_totals(&rec, &legacy);

    // Replay charges the line's weighted 7,900, so a run cap one below it breaches.
    let silent = FakeTransport::new(|_| panic!("replay reached the model"));
    let capped = replay(
        &cache_priced_script_capped(7_899),
        silent,
        &legacy,
        OnMiss::Fail,
    )
    .await;
    assert!(
        matches!(
            capped.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens
            })
        ),
        "{:?}",
        capped.outcome
    );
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

#[rstest::rstest]
#[case::registered_secret(false, "retained/***")]
#[case::json_pointer(true, "[REDACTED:FIELD]")]
#[tokio::test]
async fn retained_workspace_paths_are_redacted_in_outcome_and_terminal_event(
    #[case] use_pointer: bool,
    #[case] expected_path: &str,
) {
    struct RetainedPaths(Vec<String>);

    #[async_trait::async_trait]
    impl crate::node::WorkspaceProvider for RetainedPaths {
        async fn locate(&self, _: &str, _: &str, _: &str) -> Result<PathBuf, NodeError> {
            panic!("the script does not bind a workspace")
        }

        async fn finish_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
            assert_eq!(run_id, "run_test");
            assert!(
                !run_ok,
                "the fixture leaves its worktrees after a failed run"
            );
            self.0.clone()
        }
    }

    let checkout_root = tmp();
    let root = checkout_root.path().display();
    let paths = [
        "retained/control".to_string(),
        format!("retained/{FIELD_CANARY}"),
    ];
    for path in &paths {
        std::fs::create_dir_all(checkout_root.path().join(path)).expect("retained checkout");
    }
    let retained = paths.iter().map(|path| format!("{root}/{path}")).collect();
    let mut registry = NodeRegistry::new();
    registry.register_workspace_provider(Arc::new(RetainedPaths(retained)));

    let mut spec = spec_json(&budget(1, 10));
    let redactor = Arc::new(Redactor::default());
    if use_pointer {
        spec["middleware"]["pii"]["fields"] = json!([
            { "id": "retained-checkout", "pointer": "/kept_worktrees/1", "action": "redact" }
        ]);
    } else {
        redactor.register(FIELD_CANARY);
    }
    let fixture = script(&spec, "throw new Error('keep the fixture checkouts');");
    let sink = Arc::new(InMemorySink::new());
    let runner = ScriptRunner::new(
        sink.clone(),
        Arc::new(registry),
        redactor,
        RunnerConfig::default(),
    );
    let outcome = runner
        .run(
            &fixture.vm,
            ScriptRunInputs {
                run_id: "run_test".to_string(),
                spec: Arc::new(fixture.spec.clone()),
                env: BTreeMap::new(),
                clock_ms: 1_700_000_000_000.0,
                plan_value: fixture.spec.to_plan_value().expect("fixture plan"),
                tape: ScriptTape::default(),
                started_at: Instant::now(),
            },
        )
        .await;

    let protected = if use_pointer {
        expected_path.to_string()
    } else {
        format!("{root}/{expected_path}")
    };
    let expected = [format!("{root}/retained/control"), protected];
    assert!(!outcome.ok, "{outcome:?}");
    assert_eq!(outcome.kept_worktrees, expected);
    let terminal = sink.snapshot();
    let Event::RunFinished {
        kept_worktrees,
        ok: false,
        ..
    } = &terminal.last().expect("terminal event").event
    else {
        panic!("expected a failed run_finished event: {terminal:?}");
    };
    assert_eq!(kept_worktrees, &expected);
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
        _run_id: &str,
        _id: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        panic!("unexpected untyped command dispatch: {request:?}");
    }

    async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        request: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let error = ShellExecutor::default()
            .run_shell(run_id, id, request)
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
            "type": "header", "format_version": TAPE_FORMAT_VERSION, "host": "cli",
            "script": { "path": "p.js", "blake3": "ab" },
            "run_id": "run_x", "clock_ms": 1.0, "env": {},
        })
        .to_string()
    }

    fn call_line(node_id: &str) -> String {
        json!({
            "type": "call", "node_id": node_id, "request_hash": "h", "failure": null,
            "result": { "resolved": 1 }, "usage": { "total_tokens": 0, "input_tokens": 0, "output_tokens": 0 },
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
        let version = format!("\"format_version\":{TAPE_FORMAT_VERSION}");
        for (replacement, shown) in [("99", "99"), ("\"x\"", "unknown")] {
            let text =
                header_line().replace(&version, &format!("\"format_version\":{replacement}"));
            let err =
                ReplayTape::load(&write(dir.path(), &text), OnMiss::Fail).expect_err("version");
            let TapeError::Header { reason, .. } = &err else {
                panic!("expected a header refusal, got {err:?}");
            };
            assert_eq!(
                reason,
                &format!("it is version {shown}; record the run again with this build")
            );
            assert!(err.to_string().contains("not a version 2"), "{err}");
        }
    }

    /// The format a refused header asks for, and why it was refused.
    fn header_refusal(text: &str) -> (u32, String) {
        let dir = tmp();
        let err = ReplayTape::load(&write(dir.path(), text), OnMiss::Fail)
            .expect_err("header must be refused");
        let TapeError::Header {
            expected, reason, ..
        } = err
        else {
            panic!("expected a header refusal, got {err:?}");
        };
        (expected, reason)
    }

    fn header_reason(text: &str) -> String {
        let (expected, reason) = header_refusal(text);
        assert_eq!(expected, 2);
        reason
    }

    fn not_a_header() -> [String; 2] {
        let torn = header_line();
        [
            format!("{}\n", call_line("a#1")),
            torn[..torn.len() - 3].to_owned(),
        ]
    }

    #[test]
    fn header_h1_cases_stay_refused() {
        for text in not_a_header() {
            let (expected, reason) = header_refusal(&text);
            assert_eq!(expected, TAPE_FORMAT_VERSION, "{text}");
            assert_eq!(reason, "the first line is not a header", "{text}");
        }

        let dir = tmp();
        let tape = ReplayTape::load(&write(dir.path(), &header_line()), OnMiss::Fail)
            .expect("a whole header without a newline loads");
        assert_eq!(tape.unused(), 0);
    }

    #[test]
    fn a_line_that_is_not_a_header_asks_for_format_2() {
        for text in not_a_header() {
            assert_eq!(header_refusal(&text).0, 2, "{text}");
        }
    }

    #[test]
    fn format_2_header_rules_are_enforced() {
        let header = || -> Value { serde_json::from_str(&header_line()).expect("header JSON") };
        let mut cases = Vec::new();
        for host in ["python", "node"] {
            let mut line = header();
            line["host"] = json!(host);
            cases.push((line, format!("a {host} recording must not name a script")));
        }
        let mut bad_name = header();
        bad_name["workflow"] = json!("bad name");
        cases.push((bad_name, "its workflow name is not valid".to_owned()));
        let mut no_host = header();
        no_host
            .as_object_mut()
            .expect("header object")
            .remove("host");
        cases.push((no_host, "its header is malformed".to_owned()));
        let mut ruby = header();
        ruby["host"] = json!("ruby");
        cases.push((ruby, "its header is malformed".to_owned()));
        let mut scriptless = header();
        scriptless
            .as_object_mut()
            .expect("header object")
            .remove("script");
        cases.push((
            scriptless,
            "a cli recording must name its script".to_owned(),
        ));

        for (line, expected) in cases {
            let text = format!("{line}\n{}\n", call_line("a#1"));
            let reason = header_reason(&text);
            assert_eq!(reason, expected, "{line}");
            assert!(!reason.contains("ruby"), "{reason}");
        }
    }

    #[test]
    fn a_format_1_header_with_a_torn_tail_is_refused_at_its_header() {
        let v1 = json!({
            "type": "header", "format_version": 1,
            "script": { "path": "p.js", "blake3": "ab" },
            "run_id": "run_x", "clock_ms": 1.0, "env": {},
        });
        let reason = header_reason(&format!("{v1}\n{{\"type\":\"call\",\"nod"));
        assert_eq!(
            reason,
            "it is version 1; record the run again with this build"
        );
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

const ADMISSION_RUN: &str = "run_admission";
const PRIVATE_FIRST: &str = "privateFirst";
const PRIVATE_SECOND: &str = "privateSecond";

#[derive(Clone, Copy)]
struct AdmissionRequest {
    id: u32,
    name: &'static str,
    seq: u32,
    kind: HostKind,
    publication: &'static str,
}

impl AdmissionRequest {
    const fn agent(id: u32, name: &'static str, seq: u32, publication: &'static str) -> Self {
        Self {
            id,
            name,
            seq,
            kind: HostKind::Agent,
            publication,
        }
    }

    const fn command(id: u32, seq: u32, publication: &'static str) -> Self {
        Self {
            id,
            name: "echo",
            seq,
            kind: HostKind::Cmd,
            publication,
        }
    }

    fn request(self) -> crate::script::CallRequest {
        let payload = if self.kind == HostKind::Agent {
            json!({"prompt": "privacy fixture"})
        } else {
            json!({})
        };
        crate::script::CallRequest {
            kind: self.kind,
            name: self.name.into(),
            seq: self.seq,
            payload,
            metadata: CallMetadata::default(),
        }
    }

    fn assert_reply(self, reply: &ExternalReply, rejected: bool) {
        assert_eq!(reply.id, fixture_id(self.id));
        if rejected || self.kind == HostKind::Agent {
            let kind = if rejected {
                "duplicate_node_id"
            } else {
                "privacy_blocked"
            };
            assert!(!reply.ok, "{reply:?}");
            assert_eq!(reply.value["kind"], kind, "{reply:?}");
            assert_eq!(reply.value["node_id"], self.publication);
            assert!(
                reply.value["message"]
                    .as_str()
                    .is_some_and(|message| !message.is_empty())
            );
        } else {
            assert!(reply.ok, "{reply:?}");
            assert_eq!(
                reply.value,
                json!({"stdout":"fixture\n", "stderr":"", "exit_code":0, "signal":null,
                       "timed_out":false, "ok":true})
            );
        }
        let visible = reply.value.to_string();
        assert!(!visible.contains(PRIVATE_FIRST) && !visible.contains(PRIVATE_SECOND));
    }
}

#[rstest::rstest]
#[case::publication_id([
    AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
    AdmissionRequest::agent(71, PRIVATE_SECOND, 1, "privacy-refusal:71"),
    AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72"),
])]
#[case::requested_id([
    AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
    AdmissionRequest::agent(73, PRIVATE_FIRST, 1, "privacy-refusal:73"),
    AdmissionRequest::agent(73, PRIVATE_SECOND, 2, "privacy-refusal:73"),
])]
#[case::built_in_id([
    AdmissionRequest::command(81, 1, "echo#1"),
    AdmissionRequest::command(82, 1, "echo#1"),
    AdmissionRequest::command(83, 2, "echo#2"),
])]
#[tokio::test]
async fn duplicate_admission_leaves_unused_identity_and_budget_for_strict_replay(
    #[case] attempts: [AdmissionRequest; 3],
) {
    let [first, duplicate, follow_up] = attempts;
    let dir = tmp();
    let path = dir.path().join("admission.ndjson");
    let memory = Arc::new(InMemorySink::new());
    let recorder = TapeRecorder::create(
        &path,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "external.js".into(),
                blake3: "0".repeat(64),
            }),
            run_id: ADMISSION_RUN.into(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: Some("0".repeat(64)),
            refused: None,
        },
        memory.clone(),
    )
    .await
    .expect("open ordered recording");
    let fixture = Arc::new(AdmissionExecutor::default());
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let with_collision = [(first, false), (duplicate, true), (follow_up, false)];
    let (outcome, recorded) =
        drive_admission_requests(recorder.clone(), recording, &with_collision, &fixture).await;
    assert!(outcome.ok, "{outcome:?}");
    recorder.finish().await.expect("sync recording");

    let accepted = [first, follow_up];
    let calls: Vec<_> = entries(&path)
        .into_iter()
        .filter(|entry| entry["type"] == "call")
        .collect();
    assert_eq!(calls.len(), accepted.len());
    for ((call, attempt), order) in calls.iter().zip(accepted).zip([[0, 1], [2, 3]]) {
        assert_eq!(call["node_id"], attempt.publication);
        assert_eq!(call["order"], json!(order));
        if attempt.kind == HostKind::Agent {
            assert_eq!(call["failure"]["kind"], "privacy_blocked");
        } else {
            assert_eq!(call["result"]["resolved"]["stdout"], "fixture\n");
        }
    }

    let expected_dispatches = if first.kind == HostKind::Cmd { 2 } else { 0 };
    assert_eq!(
        fixture.shell_calls.load(Ordering::SeqCst),
        expected_dispatches
    );
    let replay =
        ReplayTape::load(&path, OnMiss::Fail).expect("accepted calls have unique tape keys");
    let offline = Arc::new(InMemorySink::new());
    let tape = ScriptTape {
        recorder: None,
        replay: Some(replay),
    };
    let offline_executor = Arc::new(AdmissionExecutor::default());
    let (replayed, replies) = drive_admission_requests(
        offline.clone(),
        tape,
        &[(first, false), (follow_up, false)],
        &offline_executor,
    )
    .await;
    assert!(replayed.ok, "{replayed:?}");
    assert_eq!(offline_executor.shell_calls.load(Ordering::SeqCst), 0);
    let [first_reply, _, follow_up_reply]: [Value; 3] =
        recorded.try_into().expect("three original replies");
    assert_eq!(replies, [first_reply, follow_up_reply]);
    assert_eq!(admission_events(&memory), admission_events(&offline));
    assert_admission_events(&memory, accepted);
    let expected_failures: Vec<_> = accepted
        .iter()
        .filter(|attempt| attempt.kind == HostKind::Agent)
        .map(|attempt| attempt.publication)
        .collect();
    assert_eq!(outcome.failed_nodes, expected_failures);
    assert_eq!(replayed.failed_nodes, expected_failures);
}

#[tokio::test]
async fn ordered_replay_rejects_a_renumbered_refusal_collision() {
    let directory = tmp();
    let path = directory.path().join("ordered-refusals.ndjson");
    let recorder = new_admission_recorder(&path, Arc::new(InMemorySink::new())).await;
    let original_calls = [
        (
            AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
            false,
        ),
        (
            AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72"),
            false,
        ),
    ];
    let executor = Arc::new(AdmissionExecutor::default());
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let (original, _) =
        drive_admission_requests(recorder.clone(), recording, &original_calls, &executor).await;
    assert!(original.ok, "{original:?}");
    recorder.finish().await.expect("finish tape");

    let tape = ScriptTape {
        recorder: None,
        replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict replay tape")),
    };
    let first = AdmissionRequest::agent(81, PRIVATE_FIRST, 1, "privacy-refusal:81");
    let duplicate = AdmissionRequest::agent(81, PRIVATE_SECOND, 1, "privacy-refusal:81");
    let retry = AdmissionRequest::agent(82, PRIVATE_SECOND, 1, "privacy-refusal:82");
    let offline = Arc::new(InMemorySink::new());
    let (outcome, _) = drive_admission_requests(
        offline.clone(),
        tape,
        &[(first, false), (duplicate, true), (retry, false)],
        &executor,
    )
    .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        outcome.failed_nodes,
        ["privacy-refusal:81", "privacy-refusal:82"]
    );
    assert_admission_events(&offline, [first, retry]);
}

async fn new_admission_recorder(path: &Path, sink: Arc<InMemorySink>) -> Arc<TapeRecorder> {
    TapeRecorder::create(
        path,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "external.js".into(),
                blake3: "0".repeat(64),
            }),
            run_id: ADMISSION_RUN.into(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: Some("0".repeat(64)),
            refused: None,
        },
        sink,
    )
    .await
    .expect("ordered admission recorder")
}

async fn ordered_admission_tape(path: &Path, calls: [AdmissionRequest; 2]) -> ScriptTape {
    let recorder = new_admission_recorder(path, Arc::new(InMemorySink::new())).await;
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let (outcome, _) = drive_admission_requests(
        recorder.clone(),
        recording,
        &calls.map(|call| (call, false)),
        &Arc::new(AdmissionExecutor::default()),
    )
    .await;
    assert!(outcome.ok, "{outcome:?}");
    recorder.finish().await.expect("finish tape");
    ScriptTape {
        recorder: None,
        replay: Some(ReplayTape::load(path, OnMiss::Fail).expect("strict replay tape")),
    }
}

#[rstest::rstest]
#[case::distinct_requested_id(2)]
#[case::reused_requested_id(1)]
#[tokio::test]
async fn review_repair_queued_duplicate_releases_quota_while_slot_is_held(
    #[case] follow_up_seq: u32,
) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let path = dir.path().join("queued-duplicate.ndjson");
    let memory = Arc::new(InMemorySink::new());
    let recorder = new_admission_recorder(&path, memory.clone()).await;
    let executor = Arc::new(AdmissionExecutor {
        shell_hold: Some(ShellHold::default()),
        ..AdmissionExecutor::default()
    });
    let hold = executor.shell_hold.as_ref().expect("held shell");
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let (runner, inputs) =
        admission_runner(recorder.clone(), recording, &executor, redactor.clone());
    let (events, incoming) = mpsc::unbounded_channel();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let (candidate_to, mut candidates) = mpsc::unbounded_channel();

    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    let shell = AdmissionRequest::command(81, 1, "echo#1");
    let duplicate_shell = AdmissionRequest::command(82, 1, "echo#1");
    let stale = AdmissionRequest::agent(71, PRIVATE_SECOND, 1, "privacy-refusal:71");
    let follow_up =
        AdmissionRequest::agent(72, PRIVATE_SECOND, follow_up_seq, "privacy-refusal:72");
    let send = |attempt: AdmissionRequest| {
        let call = HostCall::external(fixture_id(attempt.id), attempt.request(), reply_to.clone())
            .expect("valid external call");
        events.send(ScriptEvent::Call(call)).expect("submit call");
    };

    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let outcome = tokio::time::timeout(Duration::from_secs(8), async {
        send(first);
        let reply = tokio::select! {
            reply = replies.recv() => reply.expect("first refusal"),
            outcome = &mut run => panic!("first refusal ended the run: {outcome:?}"),
        };
        first.assert_reply(&reply, false);
        send(shell);
        tokio::select! {
            () = hold.entered.notified() => {},
            outcome = &mut run => panic!("shell failed to hold the slot: {outcome:?}"),
        }
        let before = admission_events(&memory);
        assert_eq!(before.len(), 4, "{before:?}");
        assert_eq!(before[3]["type"], "node_started");
        assert_eq!(before[3]["node_id"], "echo#1");

        let call = HostCall::external_with_settlement(fixture_id(stale.id), stale.request(), candidate_to)
            .expect("valid queued agent call");
        events.send(ScriptEvent::Call(call)).expect("submit queued agent");
        // The FIFO duplicate reply proves the stale call reached admission with the slot held.
        send(duplicate_shell);
        let reply = tokio::select! {
            reply = replies.recv() => reply.expect("duplicate held shell is rejected"),
            candidate = candidates.recv() => panic!("queued agent settled before redaction: {candidate:?}"),
            outcome = &mut run => panic!("run ended while the shell held the slot: {outcome:?}"),
        };
        duplicate_shell.assert_reply(&reply, true);
        assert!(matches!(candidates.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        assert_eq!(admission_events(&memory), before);

        redactor.register(PRIVATE_SECOND);
        send(follow_up);
        let rejected = tokio::select! {
            candidate = candidates.recv() => candidate.expect("queued duplicate settles with slot still held"),
            reply = replies.recv() => panic!("only the queued duplicate should settle: {reply:?}"),
            outcome = &mut run => panic!("stale admission affected the next call: {outcome:?}"),
        };
        assert!(!rejected.has_terminal_event());
        stale.assert_reply(&rejected.into_reply(), true);
        assert!(matches!(
            candidates.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        assert_eq!(admission_events(&memory), before);
        assert!(matches!(replies.try_recv(), Err(mpsc::error::TryRecvError::Empty)));

        hold.release.notify_one();
        let caller = async {
            shell.assert_reply(&replies.recv().await.expect("held shell finishes"), false);
            follow_up.assert_reply(&replies.recv().await.expect("follow-up keeps its admission"), false);
            events.send(ScriptEvent::Finished(Ok(None))).expect("finish after replies");
        };
        tokio::select! {
            () = caller => {},
            outcome = &mut run => panic!("run ended before the admitted follow-up: {outcome:?}"),
        }
        run.await
    })
    .await
    .expect("admission completes with the controlled shell barrier");
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        outcome.failed_nodes,
        ["privacy-refusal:71", "privacy-refusal:72"]
    );
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 1);
    assert_admission_events(&memory, [first, shell, follow_up]);

    recorder.finish().await.expect("sync tape");
    assert_queued_admission_tape(&path, &memory, [first, shell, follow_up]).await;
}

#[rstest::rstest]
#[case::external_at_deadline(false, true, true)]
#[case::go_live_at_deadline(true, true, true)]
#[case::before_deadline(false, false, true)]
#[case::go_live_before_deadline(true, false, true)]
#[case::refusal_id_available_at_deadline(false, true, false)]
#[tokio::test]
async fn custom_dequeue_preserves_admission_rejection_at_deadline(
    #[case] go_live: bool,
    #[case] due: bool,
    #[case] duplicate: bool,
) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs, executor) = custom_dequeue_runner(sink.clone());
    let (next_tx, mut next_reply) = mpsc::unbounded_channel();
    let next = external_cmd_call(82, 2, "successor", next_tx);
    if go_live {
        inputs.tape.replay = Some(custom_dequeue_resume(&dir, &runner, &inputs, &next));
    }
    let mut driver = Driver::new(&runner, &inputs);
    let (first_tx, mut first_rx) = mpsc::unbounded_channel();
    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    assert!(
        driver
            .admit(HostCall::external(fixture_id(71), first.request(), first_tx.clone()).unwrap())
            .is_none()
    );
    finish_admission_call(&mut driver).await;
    first.assert_reply(&first_rx.try_recv().unwrap(), false);

    let hold = executor.shell_hold.as_ref().unwrap();
    assert!(
        driver
            .admit(external_cmd_call(81, 1, "held", first_tx))
            .is_none()
    );
    assert!(driver.start_ready().await.is_none());
    tokio::time::timeout(Duration::from_secs(2), hold.entered.notified())
        .await
        .unwrap();

    let id = if duplicate { 71 } else { 72 };
    let (reply_tx, mut replies) = mpsc::unbounded_channel();
    let call = custom_dequeue_call(id, reply_tx);
    let requested = call.node_id();
    assert!(driver.admit(call).is_none());
    if duplicate {
        assert!(driver.admit(next).is_none());
    }
    assert_eq!(driver.pending.by_id.len(), 1 + usize::from(duplicate));
    assert_eq!(driver.admissions.claimed.get(&requested), Some(&false));
    assert_eq!(driver.cmd_calls, 2 + u32::from(duplicate));
    runner.redactor.register(PRIVATE_SECOND);
    hold.release.notify_one();
    let complete = tokio::time::timeout(Duration::from_secs(2), driver.tasks.join_next_with_id())
        .await
        .unwrap()
        .unwrap();
    assert!(driver.complete(complete).await.is_none());
    assert!(first_rx.try_recv().unwrap().ok);

    let before = admission_events(&sink);
    let (events, incoming) = mpsc::unbounded_channel();
    if due {
        driver.deadline_at = Instant::now();
    }
    let finish = async {
        if !due {
            hold.entered.notified().await;
            hold.release.notify_one();
            assert!(next_reply.recv().await.unwrap().ok);
            events.send(ScriptEvent::Finished(Ok(None))).unwrap();
        }
    };
    let end = tokio::time::timeout(Duration::from_secs(2), async {
        let (end, ()) = tokio::join!(
            driver.drive(|_| Ok(ScriptRun::external(incoming)), &inputs, None),
            finish,
        );
        end
    })
    .await
    .unwrap();
    if duplicate {
        assert_custom_dequeue_duplicate(&mut replies);
        assert_eq!(driver.cmd_calls, 2, "refund the pending admission once");
        assert!(!driver.admissions.claimed.contains_key(&requested));
        assert!(driver.admissions.claimed.contains_key("privacy-refusal:71"));
    } else {
        assert_eq!(driver.cmd_calls, 2);
    }
    assert!(matches!(
        replies.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    let after = admission_events(&sink);
    if due {
        assert!(matches!(end, End::Breach(BudgetKind::WallClock)));
        assert_eq!(
            after, before,
            "neither queued call may start at the deadline"
        );
        assert_eq!(driver.pending.by_id.len(), usize::from(duplicate));
        assert!(next_reply.try_recv().is_err());
    } else {
        assert!(matches!(end, End::Script(Ok(None), _)));
        assert!(driver.pending.is_empty());
        let [started, finished] = &after[before.len()..] else {
            panic!("expected one successor lifecycle pair: {after:?}");
        };
        assert_eq!(started["type"], "node_started");
        assert_eq!(started["node_id"], "echo#2");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(finished["node_id"], "echo#2");
        assert_eq!(finished["ok"], true);
    }
    assert!(driver.tasks.is_empty() && driver.running.is_empty());
    assert_eq!(
        executor.shell_calls.load(Ordering::SeqCst),
        if due { 1 } else { 2 }
    );
    assert_eq!(run_usage(&driver.budget, false).total_tokens, 0);
    if let Some(replay) = &driver.replay {
        assert_eq!(replay.unused(), 1, "the recorded successor stays unused");
    }
}

fn custom_dequeue_runner(
    sink: Arc<dyn EventSink>,
) -> (ScriptRunner, ScriptRunInputs, Arc<AdmissionExecutor>) {
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let executor = Arc::new(AdmissionExecutor {
        shell_hold: Some(ShellHold::default()),
        ..AdmissionExecutor::default()
    });
    let (mut runner, mut inputs) =
        admission_runner(sink, ScriptTape::default(), &executor, redactor);
    Arc::get_mut(&mut runner.registry)
        .unwrap()
        .register_custom(PRIVATE_SECOND, executor.clone())
        .unwrap();
    inputs.plan_value["budget"]["max_cmd_calls"] = json!(3);
    inputs.spec = Arc::new(PipelineSpec::from_plan_value(inputs.plan_value.clone(), &[]).unwrap());
    (runner, inputs, executor)
}

fn custom_dequeue_call(
    id: u32,
    reply_tx: tokio::sync::mpsc::UnboundedSender<ExternalReply>,
) -> HostCall {
    HostCall::external_custom(
        fixture_id(id),
        crate::node::CustomNodeRequest {
            name: PRIVATE_SECOND.into(),
            payload: json!("input"),
        },
        1,
        None,
        reply_tx,
    )
    .unwrap()
}

fn custom_dequeue_resume(
    dir: &tempfile::TempDir,
    runner: &ScriptRunner,
    inputs: &ScriptRunInputs,
    next: &HostCall,
) -> ReplayTape {
    let (hash, _) = hashes_for_call(runner, inputs, next);
    let successor = synthetic_call_line(SyntheticCallSpec {
        node_id: "echo#2",
        request_hash: &hash,
        result: json!({"resolved": "recorded successor"}),
        failure: None,
        usage: CallUsage {
            input_tokens: 7,
            total_tokens: 7,
            ..CallUsage::default()
        },
        events: Vec::new(),
        order: None,
    });
    let path = dir.path().join("go-live.ndjson");
    write_tape_entries(&[synthetic_header(), successor], &path);
    ReplayTape::load(&path, OnMiss::GoLive).unwrap()
}

fn assert_custom_dequeue_duplicate(
    replies: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalReply>,
) {
    let reply = replies
        .try_recv()
        .expect("dequeue sends a direct duplicate rejection");
    assert_eq!(reply.id, fixture_id(71));
    assert!(!reply.ok);
    assert_eq!(reply.value["kind"], "duplicate_node_id");
    assert_eq!(reply.value["node_id"], "privacy-refusal:71");
}

#[derive(Default)]
struct HoldQueuedDeadlinePublication {
    events: InMemorySink,
    entered: Notify,
    release: Notify,
}

#[async_trait::async_trait]
impl EventSink for HoldQueuedDeadlinePublication {
    async fn record(&self, event: Event) {
        if matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "echo#1") {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.events.record(event).await;
    }
}

#[rstest::rstest]
#[case::external(false)]
#[case::go_live(true)]
#[tokio::test(start_paused = true)]
async fn custom_dequeue_deadline_emits_one_wall_clock_terminal(#[case] go_live: bool) {
    use tokio::sync::mpsc;

    let sink = Arc::new(HoldQueuedDeadlinePublication::default());
    let (runner, mut inputs, executor) = custom_dequeue_runner(sink.clone());
    let (send, incoming) = mpsc::unbounded_channel();
    let (tx, mut replies) = mpsc::unbounded_channel();
    let (duplicate_tx, mut duplicate_replies) = mpsc::unbounded_channel();
    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    let next = external_cmd_call(82, 2, "successor", tx.clone());
    if go_live {
        inputs.tape.replay = Some(custom_dequeue_resume(&tmp(), &runner, &inputs, &next));
    }
    let deadline = inputs.started_at + Duration::from_secs(inputs.spec.budget.timeout_secs);
    let hold = executor.shell_hold.as_ref().unwrap();
    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let caller = async {
        let submit = |call| send.send(ScriptEvent::Call(call)).unwrap();
        submit(HostCall::external(fixture_id(71), first.request(), tx.clone()).unwrap());
        first.assert_reply(&replies.recv().await.unwrap(), false);
        submit(external_cmd_call(81, 1, "held", tx.clone()));
        hold.entered.notified().await;
        submit(custom_dequeue_call(71, duplicate_tx));
        submit(next);
        // This later rejection proves both queued calls reached admission.
        submit(external_cmd_call(83, 1, "barrier", tx.clone()));
        let barrier = replies.recv().await.unwrap();
        assert_eq!(barrier.id, fixture_id(83));
        assert_eq!(barrier.value["kind"], "duplicate_node_id");
        runner.redactor.register(PRIVATE_SECOND);
        hold.release.notify_one();
        sink.entered.notified().await;
        assert!(Instant::now() < deadline);
        tokio::time::advance(deadline - Instant::now()).await;
        sink.release.notify_one();
    };
    let (outcome, ()) =
        tokio::time::timeout(Duration::from_secs(25), async { tokio::join!(run, caller) })
            .await
            .expect("callback and deadline both settle");
    assert_custom_dequeue_duplicate(&mut duplicate_replies);
    assert!(duplicate_replies.try_recv().is_err());
    assert!(matches!(
        outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
    let frames = sink.events.snapshot();
    let terminals: Vec<_> = frames
        .iter()
        .filter(|frame| matches!(frame.event, Event::RunFinished { .. }))
        .collect();
    let [terminal] = terminals.as_slice() else {
        panic!("expected one run terminal: {frames:?}");
    };
    assert!(matches!(&terminal.event, Event::RunFinished {
        ok: false, error: Some(RunFailure::BudgetExceeded { budget_kind: BudgetKind::WallClock }),
        usage, ..
    } if usage.total_tokens == 0));
    assert_eq!(
        frames.len(),
        6,
        "neither queued call may start at the deadline: {frames:?}"
    );
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 1);
    assert!(replies.try_recv().unwrap().ok, "held shell completed");
    assert!(replies.try_recv().is_err(), "successor did not reply");
}

#[derive(Clone, Copy)]
enum Registration {
    BeforeAdmission,
    DuringRejection,
    AfterAdmission,
}

struct RegisterOnDuplicate {
    redactor: Arc<Redactor>,
    registered: std::sync::atomic::AtomicBool,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RegisterOnDuplicate {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut duplicate = false;
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                if field.name() == "message" {
                    duplicate = format!("{value:?}") == "duplicate host call rejected";
                }
            },
        );
        if duplicate && !self.registered.swap(true, Ordering::SeqCst) {
            // Bound the wait so notifying observers under the matcher lock fails instead of hanging.
            let redactor = self.redactor.clone();
            let (registered, done) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                redactor.register(PRIVATE_SECOND);
                let _ = registered.send(());
            });
            done.recv_timeout(Duration::from_secs(8))
                .expect("the matcher is unlocked when rejection is reported");
        }
    }
}

#[rstest::rstest]
#[case::old_view(Registration::AfterAdmission)]
#[case::new_view(Registration::BeforeAdmission)]
#[case::registration_between_scan_and_incoming_identity(Registration::DuringRejection)]
#[tokio::test]
async fn coherent_admission_rejects_against_one_secret_view(#[case] registration: Registration) {
    use tokio::sync::mpsc::{self, error::TryRecvError};
    use tracing_subscriber::prelude::*;

    let memory = Arc::new(InMemorySink::new());
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let fixture = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        memory.clone(),
        ScriptTape::default(),
        &fixture,
        redactor.clone(),
    );
    let mut driver = Driver::new(&runner, &inputs);
    driver.max_agent_calls = 3;
    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    let trigger = AdmissionRequest::agent(71, PRIVATE_SECOND, 2, "privacy-refusal:71");
    let stale = AdmissionRequest::agent(71, PRIVATE_SECOND, 1, "privacy-refusal:71");
    let incoming = AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72");
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let (candidate_to, mut candidates) = mpsc::unbounded_channel();
    let call = |attempt: AdmissionRequest| {
        HostCall::external(fixture_id(attempt.id), attempt.request(), reply_to.clone())
            .expect("external call")
    };

    assert!(driver.admit(call(first)).is_none());
    for attempt in [trigger, stale] {
        let call = HostCall::external_with_settlement(
            fixture_id(attempt.id),
            attempt.request(),
            candidate_to.clone(),
        )
        .expect("external settlement");
        assert!(driver.admit(call).is_none());
    }
    assert_eq!(driver.agent_calls, 3, "the queued calls exhaust the quota");
    redactor.register(&format!("{PRIVATE_SECOND}#2"));
    if matches!(registration, Registration::BeforeAdmission) {
        redactor.register(PRIVATE_SECOND);
    }
    let end = if matches!(registration, Registration::DuringRejection) {
        let subscriber = tracing_subscriber::registry().with(RegisterOnDuplicate {
            redactor: redactor.clone(),
            registered: std::sync::atomic::AtomicBool::new(false),
        });
        tracing::subscriber::with_default(subscriber, || driver.admit(call(incoming)))
    } else {
        driver.admit(call(incoming))
    };
    assert!(
        end.is_none(),
        "a duplicate must release its quota before charging the incoming call"
    );
    assert_eventless_admission_duplicate(&mut candidates, trigger);
    assert_eq!(driver.agent_calls, 2);
    assert!(admission_events(&memory).is_empty());

    let admitted = matches!(registration, Registration::BeforeAdmission);
    if admitted {
        assert_eventless_admission_duplicate(&mut candidates, stale);
        assert!(matches!(replies.try_recv(), Err(TryRecvError::Empty)));
    } else {
        let reply = replies
            .try_recv()
            .expect("incoming call duplicates the pending request");
        assert_eq!(reply.id, fixture_id(incoming.id));
        assert!(!reply.ok);
        assert_eq!(reply.value["kind"], "duplicate_node_id");
        assert_eq!(reply.value["node_id"], format!("{PRIVATE_SECOND}#1"));
        assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
    }
    if matches!(registration, Registration::AfterAdmission) {
        redactor.register(PRIVATE_SECOND);
    }
    assert_ne!(redactor.redact(PRIVATE_SECOND), PRIVATE_SECOND);
    finish_admission_call(&mut driver).await;
    first.assert_reply(&replies.try_recv().expect("first refusal"), false);

    if !admitted {
        let before = admission_events(&memory);
        assert!(driver.start_ready().await.is_none());
        assert_eventless_admission_duplicate(&mut candidates, stale);
        assert_eq!(admission_events(&memory), before);
        assert_eq!(driver.agent_calls, 1);
        assert!(driver.admit(call(incoming)).is_none());
        assert_eq!(driver.agent_calls, 2);
    }
    finish_admission_call(&mut driver).await;
    incoming.assert_reply(&replies.try_recv().expect("incoming refusal"), false);
    let lifecycle = admission_events(&memory);
    let published: Vec<_> = lifecycle
        .iter()
        .map(|event| (event["type"].as_str(), event["node_id"].as_str()))
        .collect();
    assert_eq!(
        published,
        [
            (Some("node_started"), Some(first.publication)),
            (Some("node_finished"), Some(first.publication)),
            (Some("node_started"), Some(incoming.publication)),
            (Some("node_finished"), Some(incoming.publication)),
        ]
    );
    assert!(matches!(replies.try_recv(), Err(TryRecvError::Empty)));
    assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
}

fn assert_eventless_admission_duplicate(
    candidates: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalSettlement>,
    attempt: AdmissionRequest,
) {
    let rejected = candidates.try_recv().expect("queued duplicate replied");
    assert!(!rejected.has_terminal_event());
    attempt.assert_reply(&rejected.into_reply(), true);
}

async fn finish_admission_call(driver: &mut Driver<'_>) {
    assert!(driver.start_ready().await.is_none());
    let complete = tokio::time::timeout(Duration::from_secs(8), driver.tasks.join_next_with_id())
        .await
        .expect("admitted call completes")
        .expect("admitted task");
    assert!(driver.complete(complete).await.is_none());
}

async fn assert_queued_admission_tape(
    path: &Path,
    memory: &InMemorySink,
    accepted: [AdmissionRequest; 3],
) {
    let calls: Vec<_> = entries(path)
        .into_iter()
        .filter(|entry| entry["type"] == "call")
        .collect();
    assert_eq!(calls.len(), accepted.len());
    for ((entry, attempt), order) in calls.iter().zip(accepted).zip([[0, 1], [2, 3], [4, 5]]) {
        assert_eq!(entry["node_id"], attempt.publication);
        assert_eq!(entry["order"], json!(order));
    }
    let tape = ScriptTape {
        recorder: None,
        replay: Some(ReplayTape::load(path, OnMiss::Fail).expect("strict tape loads")),
    };
    let offline = Arc::new(InMemorySink::new());
    let offline_executor = Arc::new(AdmissionExecutor::default());
    let (replayed, _) = drive_admission_requests(
        offline.clone(),
        tape,
        &accepted.map(|attempt| (attempt, false)),
        &offline_executor,
    )
    .await;
    assert!(replayed.ok, "{replayed:?}");
    assert_eq!(offline_executor.shell_calls.load(Ordering::SeqCst), 0);
    assert_eq!(admission_events(memory), admission_events(&offline));
}

#[rstest::rstest]
#[case::remapped_id_available(82)]
#[case::remapped_id_already_claimed(81)]
#[tokio::test]
async fn review_repair_changed_ordered_refusal_is_a_strict_replay_miss(#[case] changed_id: u32) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let recorded_next = AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72");
    let tape = ordered_admission_tape(
        &dir.path().join("ordered-refusals.ndjson"),
        [
            AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
            recorded_next,
        ],
    )
    .await;
    let memory = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(memory.clone(), tape, &executor, Arc::default());
    let (events, incoming) = mpsc::unbounded_channel();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let first = AdmissionRequest::agent(81, PRIVATE_FIRST, 1, "privacy-refusal:81");
    let call = HostCall::external(fixture_id(first.id), first.request(), reply_to.clone())
        .expect("first call");
    events
        .send(ScriptEvent::Call(call))
        .expect("submit first call");

    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let outcome = tokio::time::timeout(Duration::from_secs(8), async {
        let reply = tokio::select! {
            reply = replies.recv() => reply.expect("first recorded refusal"),
            outcome = &mut run => panic!("run missed the first refusal: {outcome:?}"),
        };
        first.assert_reply(&reply, false);

        let mut request = recorded_next.request();
        request.payload["prompt"] = json!("changed privacy fixture");
        let call = HostCall::external(fixture_id(changed_id), request, reply_to.clone()).expect("changed call");
        events.send(ScriptEvent::Call(call)).expect("submit changed call");
        tokio::select! {
            outcome = &mut run => outcome,
            reply = replies.recv() => panic!("changed request must end strict replay, got {reply:?}"),
        }
    })
    .await
    .expect("strict replay decides the changed request");
    drop(reply_to);
    let remaining_reply = replies.try_recv();
    assert!(
        matches!(
            remaining_reply,
            Err(mpsc::error::TryRecvError::Disconnected)
        ),
        "changed request left the reply channel in an unexpected state: {remaining_reply:?}",
    );
    let expected_node_id = format!("privacy-refusal:{changed_id}");
    assert!(
        matches!(
            &outcome.error,
            Some(RunFailure::ReplayMiss { node_id, reason })
                if reason == "its request differs from the recorded one"
                    && node_id == &expected_node_id
                    && !node_id.contains(PRIVATE_SECOND)
        ),
        "{outcome:?}",
    );
    assert_eq!(outcome.failed_nodes, [first.publication]);
    assert_admission_events(&memory, [first]);
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

#[rstest::rstest]
#[case::public_requested_id(
    AdmissionRequest::command(81, 1, "echo#1"),
    AdmissionRequest::command(82, 1, "echo#1")
)]
#[case::previously_refused_requested_id(
    AdmissionRequest::agent(81, PRIVATE_FIRST, 1, "privacy-refusal:81"),
    AdmissionRequest::agent(82, PRIVATE_FIRST, 1, "privacy-refusal:82")
)]
#[tokio::test]
async fn review_repair_exact_requested_id_duplicate_preserves_unrelated_refusal(
    #[case] first: AdmissionRequest,
    #[case] duplicate: AdmissionRequest,
) {
    let dir = tmp();
    let recorded_first = AdmissionRequest {
        id: 71,
        publication: if first.kind == HostKind::Agent {
            "privacy-refusal:71"
        } else {
            "echo#1"
        },
        ..first
    };
    let tape = ordered_admission_tape(
        &dir.path().join("unrelated-refusal.ndjson"),
        [
            recorded_first,
            AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72"),
        ],
    )
    .await;
    let memory = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let matching_retry = AdmissionRequest::agent(83, PRIVATE_SECOND, 1, "privacy-refusal:83");
    let (outcome, _) = drive_admission_requests(
        memory.clone(),
        tape,
        &[(first, false), (duplicate, true), (matching_retry, false)],
        &executor,
    )
    .await;
    assert!(outcome.ok, "{outcome:?}");
    let accepted = [first, matching_retry];
    assert_eq!(
        outcome.failed_nodes,
        accepted
            .iter()
            .filter(|attempt| attempt.kind == HostKind::Agent)
            .map(|attempt| attempt.publication)
            .collect::<Vec<_>>()
    );
    assert_admission_events(&memory, accepted);
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

fn admission_events(sink: &InMemorySink) -> Vec<Value> {
    sink.snapshot()
        .into_iter()
        .map(|envelope| serde_json::to_value(envelope.event).expect("lifecycle event JSON"))
        .collect()
}

fn assert_admission_events<const N: usize>(sink: &InMemorySink, accepted: [AdmissionRequest; N]) {
    let lifecycle = admission_events(sink);
    assert_eq!(lifecycle.len(), 2 + 2 * N, "{lifecycle:?}");
    assert_eq!(lifecycle[0]["type"], "run_started");
    assert_eq!(lifecycle[1 + 2 * N]["type"], "run_finished");
    let node_events = &lifecycle[1..=2 * N];
    for ([started, finished], request) in node_events.as_chunks::<2>().0.iter().zip(accepted) {
        assert_eq!(started["type"], "node_started");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(started["node_id"], request.publication);
        assert_eq!(finished["node_id"], request.publication);
        if request.kind == HostKind::Agent {
            assert_eq!(finished["ok"], false);
            assert_eq!(finished["failure"]["kind"], "privacy_blocked");
        } else {
            assert_eq!(finished["ok"], true);
            assert!(finished["failure"].is_null());
        }
    }
}

async fn drive_admission_requests(
    sink: Arc<dyn EventSink>,
    tape: ScriptTape,
    attempts: &[(AdmissionRequest, bool)],
    executor: &Arc<AdmissionExecutor>,
) -> (ScriptRunOutcome, Vec<Value>) {
    use tokio::sync::mpsc;

    let redactor = Arc::new(Redactor::default());
    if tape.replay.is_none() {
        redactor.register(PRIVATE_FIRST);
        redactor.register(PRIVATE_SECOND);
    }
    let (runner, inputs) = admission_runner(sink, tape, executor, redactor);
    let (events, incoming) = mpsc::unbounded_channel();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let caller = async {
        let mut answers = Vec::new();
        for &(attempt, rejected) in attempts {
            let call =
                HostCall::external(fixture_id(attempt.id), attempt.request(), reply_to.clone())
                    .expect("valid external call");
            events.send(ScriptEvent::Call(call)).expect("submit call");
            let reply = replies.recv().await.expect("answer external call");
            attempt.assert_reply(&reply, rejected);
            answers.push(reply.value);
        }
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after replies");
        answers
    };
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    let (outcome, answers) = tokio::time::timeout(Duration::from_secs(8), async {
        let answers = tokio::select! {
            biased;
            answers = caller => answers,
            outcome = run.as_mut() => panic!("run ended before all replies: {outcome:?}"),
        };
        (run.await, answers)
    })
    .await
    .expect("external admission fixture completes");
    assert!(matches!(
        replies.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    (outcome, answers)
}

#[derive(Default)]
struct ShellHold {
    entered: Notify,
    release: Notify,
}

#[derive(Default)]
struct AdmissionExecutor {
    shell_calls: AtomicUsize,
    shell_hold: Option<ShellHold>,
}

#[async_trait::async_trait]
impl NodeExecutor for AdmissionExecutor {
    async fn execute(
        &self,
        _: &str,
        _: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        panic!("unexpected untyped or private dispatch: {request:?}");
    }

    async fn run_shell(
        &self,
        _: &str,
        _: &str,
        _: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        self.shell_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(hold) = &self.shell_hold {
            hold.entered.notify_one();
            hold.release.notified().await;
        }
        Ok(ShellOutput {
            stdout: "fixture\n".into(),
            stderr: String::new(),
            exit_code: Some(0),
            signal: None,
            timed_out: false,
        })
    }
}

fn admission_runner(
    sink: Arc<dyn EventSink>,
    tape: ScriptTape,
    executor: &Arc<AdmissionExecutor>,
    redactor: Arc<Redactor>,
) -> (ScriptRunner, ScriptRunInputs) {
    let mut plan = spec_json(&budget(2, 20));
    plan["budget"]["max_cmd_calls"] = json!(2);
    let agent = plan["agents"]["lens"].clone();
    plan["agents"] = json!({(PRIVATE_FIRST): agent, (PRIVATE_SECOND): agent});
    let inputs = ScriptRunInputs {
        run_id: ADMISSION_RUN.into(),
        spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).expect("admission plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape,
        started_at: Instant::now(),
    };
    let mut registry = NodeRegistry::new();
    registry.register("agent", executor.clone());
    registry.register("shell", executor.clone());
    let config = RunnerConfig {
        max_parallel_calls: 1,
        ..RunnerConfig::default()
    };
    (
        ScriptRunner::new(sink, Arc::new(registry), redactor, config),
        inputs,
    )
}

#[rstest::rstest]
#[case::new_secret_at_cutoff(true, false, "privacy-refusal:71", "privacy_blocked")]
#[case::new_secret_at_start(true, true, "privacy-refusal:71", "privacy_blocked")]
#[case::unchanged_at_cutoff(false, false, "privateFirst#1", "cancelled")]
#[tokio::test]
async fn queued_identity_uses_the_current_matcher(
    #[case] refresh: bool,
    #[case] start_normally: bool,
    #[case] expected_id: &str,
    #[case] expected_failure: &str,
) {
    let dir = tmp();
    let tape = dir.path().join("queued.ndjson");
    let memory = Arc::new(InMemorySink::new());
    let recorder = tests::test_recorder(&tape, memory.clone()).await;
    let redactor = Arc::new(Redactor::default());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        recorder.clone(),
        ScriptTape {
            recorder: Some(recorder.clone()),
            replay: None,
        },
        &executor,
        redactor.clone(),
    );
    let mut driver = Driver::new(&runner, &inputs);
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "unused").request();
    let call = HostCall::external(fixture_id(71), request, reply_to).expect("external agent");
    let expected_hash = driver.env.identity_refusal_hash(&call);
    assert!(driver.admit(call).is_none());
    if refresh {
        redactor.register(PRIVATE_FIRST);
    }
    if start_normally {
        assert!(driver.start_ready().await.is_none());
        let joined = driver
            .tasks
            .join_next_with_id()
            .await
            .expect("refused task");
        assert!(driver.complete(joined).await.is_none());
        assert!(replies.try_recv().is_ok());
    } else {
        let end = End::Interrupted(InterruptStage::DuringScript);
        driver.cancel_in_flight(&end).await;
        assert_eq!(driver.failed, [expected_id]);
        assert!(replies.try_recv().is_err());
    }
    recorder.finish().await.expect("recording");
    let events = admission_events(&memory);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["node_id"], expected_id);
    assert_eq!(events[1]["node_id"], expected_id);
    assert_eq!(events[1]["failure"]["kind"], expected_failure);
    let calls = entries(&tape);
    assert_eq!(calls[1]["node_id"], expected_id);
    if refresh {
        assert_eq!(calls[1]["request_hash"], expected_hash);
        assert!(!calls[1].to_string().contains(PRIVATE_FIRST));
    }
    if !start_normally {
        assert_eq!(calls[1]["result"], "unsettled");
    }
}

#[rstest::rstest]
#[case::ordered(false)]
#[case::call_blocks(true)]
#[tokio::test]
async fn marked_strict_replay_checks_request_before_call_limit(#[case] call_blocks: bool) {
    let dir = tmp();
    let tape = dir.path().join("admission.ndjson");
    let original = script(
        &spec_json(&budget(2, 30)),
        "await ctx.agent.lens('first'); return await ctx.agent.lens('second');",
    );
    let live = record(
        &original,
        FakeTransport::new(|_| Ok(text_reply("ok"))),
        &tape,
    )
    .await;
    assert!(live.outcome.ok);
    let mut recorded = entries(&tape);
    if call_blocks {
        for entry in &mut recorded {
            entry.as_object_mut().unwrap().remove("order");
        }
        assert_no_drain_line(&recorded);
    }
    recorded.push(json!({"type":"interrupted", "stage":"after_script", "run_started":true}));
    let contents = recorded
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&tape, format!("{contents}\n")).unwrap();

    for (prompt, matches) in [("second", true), ("divergent", false)] {
        let limited = script(
            &spec_json(&budget(1, 30)),
            &format!("await ctx.agent.lens('first'); return await ctx.agent.lens('{prompt}');"),
        );
        let transport = FakeTransport::new(|_| panic!("strict replay must stay offline"));
        let replayed = replay(&limited, transport, &tape, OnMiss::Fail).await;
        assert!(
            match replayed.outcome.error {
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::AgentCalls,
                }) => matches,
                Some(RunFailure::ReplayMiss { .. }) => !matches,
                _ => false,
            },
            "{:?}",
            replayed.outcome,
        );
    }
}

#[tokio::test]
async fn duplicate_external_settlements_send_one_reply_without_notifying_the_gate() {
    use tokio::sync::mpsc::{self, error::TryRecvError};

    let memory = Arc::new(InMemorySink::new());
    let fixture = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        memory.clone(),
        ScriptTape::default(),
        &fixture,
        Arc::default(),
    );
    let mut driver = Driver::new(&runner, &inputs);
    let (sender, mut candidates) = mpsc::unbounded_channel();
    let call = |id| {
        let request = AdmissionRequest::command(id, 1, "echo#1").request();
        HostCall::external_with_settlement(fixture_id(id), request, sender.clone())
            .expect("external command")
    };
    assert!(driver.admit(call(81)).is_none());
    assert!(driver.start_ready().await.is_none());
    let complete = tokio::time::timeout(Duration::from_secs(8), driver.tasks.join_next_with_id())
        .await
        .expect("command completes")
        .expect("command task");
    assert!(driver.complete(complete).await.is_none());
    let accepted = candidates.try_recv().expect("admitted candidate");
    AdmissionRequest::command(81, 1, "echo#1").assert_reply(accepted.reply(), false);
    assert_eq!(accepted.node_id(), "echo#1");
    assert_eq!(admission_events(&memory).len(), 1);
    assert_eq!(admission_events(&memory)[0]["type"], "node_started");

    // The accepted candidate holds the only slot until it sends its gate notice.
    for (id, commit) in [(82, true), (83, false)] {
        assert!(driver.admit(call(id)).is_none());
        let rejected = candidates
            .try_recv()
            .expect("duplicate replied while the slot is held");
        AdmissionRequest::command(id, 1, "echo#1").assert_reply(rejected.reply(), true);
        if commit {
            rejected
                .commit(|_| Ok::<_, std::convert::Infallible>(SettlementDisposition::Original))
                .expect("consume duplicate through commit");
        } else {
            drop(rejected);
        }
        assert!(matches!(
            driver.settlements.notices.try_recv(),
            Err(TryRecvError::Empty)
        ));
        assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(driver.cmd_calls, 1);
        assert!(driver.pending.is_empty());
        assert_eq!(driver.settlements.pending.len(), 1);
    }

    assert_admitted_settlement_finishes_once(&mut driver, &memory, accepted, &mut candidates).await;
    assert_eq!(fixture.shell_calls.load(Ordering::SeqCst), 1);
}

async fn assert_admitted_settlement_finishes_once(
    driver: &mut Driver<'_>,
    memory: &InMemorySink,
    accepted: ExternalSettlement,
    candidates: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalSettlement>,
) {
    use tokio::sync::mpsc::error::TryRecvError;

    let terminal = accepted.node_finished(SettlementDisposition::Original);
    assert!(
        accepted
            .commit(|_| Ok::<_, std::convert::Infallible>(SettlementDisposition::Original))
            .expect("commit admitted reply")
    );
    memory.record(terminal).await;
    let notice = driver
        .settlements
        .notices
        .try_recv()
        .expect("admitted commit notifies the gate");
    assert!(matches!(
        notice.disposition,
        Some(SettlementDisposition::Original)
    ));
    driver.account_settlement(&notice);
    assert!(matches!(
        driver.settlements.notices.try_recv(),
        Err(TryRecvError::Empty)
    ));
    assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
    let events = admission_events(memory);
    let [started, finished] = events.as_slice() else {
        panic!("expected one node pair: {events:?}");
    };
    assert_eq!(started["node_id"], "echo#1");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], "echo#1");
    assert_eq!(finished["ok"], true);
    assert!(driver.failed.is_empty());
}

// U5d settlement accessor probe begin
#[test]
fn directly_rejected_settlement_exposes_an_eventless_reply() {
    let (sender, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::command(82, 1, "echo#1");
    let call =
        HostCall::external_with_settlement(fixture_id(request.id), request.request(), sender)
            .expect("external command");
    call.reject(
        &json!({"kind": "duplicate_node_id", "node_id": "echo#1", "message": "duplicate node ID"}),
    );
    let rejected = candidates
        .try_recv()
        .expect("external rejection uses the settlement channel");
    assert!(!rejected.has_terminal_event());
    assert!(
        rejected
            .terminal_event(SettlementDisposition::Original)
            .is_none()
    );
    assert!(
        rejected
            .terminal_event(SettlementDisposition::PrivacyBlocked)
            .is_none()
    );
    request.assert_reply(&rejected.into_reply(), true);
    assert!(matches!(
        candidates.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
}
// U5d settlement accessor probe end

#[tokio::test]
async fn unconfigured_tape_preserves_promise_race_and_all_publication() {
    let repo = WorktreeFixture::new();
    let dir = tmp();
    let tape = dir.path().join("unconfigured-overlap.ndjson");
    let mut spec = spec_json(&budget(2, 15));
    spec["git"] = json!({ "repo": ".", "max_worktrees": 1 });
    let fixture = script(
        &spec,
        "const workspace = await ctx.worktree.create({ name: 'overlap' });
         const first = ctx.agent.lens('first', { workspace });
         const second = ctx.agent.lens('second', { workspace });
         const winner = (await Promise.race([first, second])).text;
         const all = (await Promise.all([first, second])).map(result => result.text);
         return { winner, all };",
    );
    let recorded = tokio::time::timeout(
        Duration::from_secs(5),
        run_overlapping_tape(&fixture, Some((&tape, &repo)), None),
    )
    .await
    .expect("gated agents finish");
    assert_eq!(
        recorded.outcome.output,
        Some(json!({ "winner": "second", "all": ["first", "second"] }))
    );

    let tape_lines = entries(&tape);
    assert!(tape_lines[0].get("policy_digest").is_none());
    let order = |id: &str| {
        tape_lines
            .iter()
            .find(|line| line["node_id"] == id)
            .expect("call line")["order"]
            .as_array()
            .expect("every new call has publication order")
            .iter()
            .map(|position| position.as_u64().expect("numeric position"))
            .collect::<Vec<_>>()
    };
    let first = order("lens#1");
    let second = order("lens#2");
    assert!(first.first() < second.first());
    assert!(second.last() < first.last());
    let offline = run_overlapping_tape(&fixture, None, Some(&tape)).await;
    same_stream(&recorded, &offline);
    assert_partial_order_gap_is_refused(dir.path(), &tape_lines);
    assert_orderless_replay(
        &fixture,
        tape_lines,
        &dir.path().join("orderless-overlap.ndjson"),
        json!({ "winner": "first", "all": ["first", "second"] }),
    )
    .await;
}

fn assert_partial_order_gap_is_refused(dir: &Path, tape_lines: &[Value]) {
    use std::io::Write as _;

    let interrupted = dir.join("partial-order.ndjson");
    let complete_prefix: Vec<_> = tape_lines
        .iter()
        .filter(|line| line["node_id"] != "lens#1")
        .cloned()
        .collect();
    write_tape_entries(&complete_prefix, &interrupted);
    std::fs::OpenOptions::new()
        .append(true)
        .open(&interrupted)
        .expect("open interrupted tape")
        .write_all(b"{\"type\":\"call\",")
        .expect("write torn final record");
    let missing = tape_lines
        .iter()
        .find(|line| line["node_id"] == "lens#1")
        .expect("lens#1 line")["order"][0]
        .as_u64()
        .expect("lens#1 start position");

    let err =
        ReplayTape::load(&interrupted, OnMiss::Fail).expect_err("strict replay refuses a gap");
    assert!(
        err.to_string()
            .contains(&format!("position {missing} is missing")),
        "{err}"
    );
    let resume = ReplayTape::load(&interrupted, OnMiss::GoLive).expect("resume reads the gap");
    assert_eq!(
        resume.unused(),
        2,
        "worktree and finished lens#2 are complete"
    );
}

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

#[test]
fn tape_entry_digests_enforce_the_regular_file_size_limit() {
    let dir = tmp();
    let source = dir.path().join("pipeline.js");
    let tape = dir.path().join("run.ndjson");
    let loaded = b"export function run() { return 'loaded'; }";
    std::fs::write(&source, loaded).expect("write regular entry");
    let expected = blake3::hash(loaded).to_hex().to_string();
    assert_eq!(digest_of(&source).expect("regular digest"), expected);
    assert_eq!(
        ScriptRef::for_recording(&source, &tape)
            .expect("regular script reference")
            .blake3,
        expected
    );

    std::fs::File::create(&source)
        .expect("open oversized regular entry")
        .set_len(4 * 1024 * 1024 + 1)
        .expect("set entry size");
    for result in [
        digest_of(&source).map(|_| ()),
        ScriptRef::for_recording(&source, &tape).map(|_| ()),
    ] {
        assert!(
            matches!(result, Err(TapeError::Io { ref source, .. }) if source.kind() == std::io::ErrorKind::InvalidData),
            "{result:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn tape_entry_digests_refuse_a_writerless_fifo_within_a_deadline() {
    let dir = tmp();
    let source = dir.path().join("pipeline.js");
    let tape = dir.path().join("run.ndjson");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&source)
            .status()
            .expect("create FIFO")
            .success()
    );
    let readers = [
        std::thread::spawn({
            let source = source.clone();
            move || digest_of(&source).map(|_| ())
        }),
        std::thread::spawn({
            let source = source.clone();
            move || ScriptRef::for_recording(&source, &tape).map(|_| ())
        }),
    ];
    for reader in readers {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !reader.is_finished() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        if !reader.is_finished() {
            // Release any blocked baseline readers so the failed test can exit.
            drop(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&source)
                    .expect("release FIFO readers"),
            );
            panic!("entry digest blocked on a writerless FIFO");
        }
        let result = reader.join().expect("digest thread");
        assert!(
            matches!(result, Err(TapeError::Io { ref source, .. }) if source.kind() == std::io::ErrorKind::InvalidInput),
            "{result:?}"
        );
    }
}

use crate::execution::TapeIoHooks;
#[tokio::test]
async fn recording_header_uses_the_loaded_entry_after_disk_replacement() {
    let fixture = script(&spec_json(&budget(1, 10)), "return 'loaded entry';");
    let entry = fixture.dir.path().join("pipeline.js");
    let path = fixture.dir.path().join("run.ndjson");
    let original = std::fs::read(&entry).expect("original entry bytes");
    let replacement = b"export function run() { return 'replacement'; }";
    std::fs::write(&entry, replacement).expect("replace evaluated entry");

    let script = ScriptRef::for_recording_with_digest(&entry, &path, fixture.vm.entry_blake3())
        .expect("recording script reference");
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Cli,
        workflow: None,
        script: Some(script),
        run_id: OVERLAP_RUN_ID.to_string(),
        clock_ms: OVERLAP_CLOCK_MS,
        env: BTreeMap::new(),
        policy_digest: None,
        refused: None,
    };
    let recorder = TapeRecorder::create(&path, header, Arc::new(InMemorySink::new()))
        .await
        .expect("create tape");
    recorder.finish().await.expect("finish recording");
    let replay = ReplayTape::load(&path, OnMiss::Fail).expect("read finished recording");
    assert_eq!(
        replay
            .header()
            .script
            .as_ref()
            .expect("cli recording")
            .blake3,
        blake3::hash(&original).to_hex().as_str()
    );
    assert_ne!(
        replay
            .header()
            .script
            .as_ref()
            .expect("cli recording")
            .blake3,
        blake3::hash(replacement).to_hex().as_str()
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn async_replay_tape_load_keeps_the_scheduler_ticking() {
    let fixture = script(
        &spec_json(&budget(1, 10)),
        "return (await ctx.agent.lens('hello')).text;",
    );
    let (mut reference, bytes, truncated_line) = crash_tail_fixture(&fixture).await;
    let fifo = make_fifo(&fixture.dir.path().join("slow.ndjson"));
    let (opened_rx, release, writer) = spawn_held_fifo_writer(fifo.clone(), bytes);

    let scheduler_thread = std::thread::current().id();
    let ReplayLoadFixture {
        probe,
        mut decode,
        release_decoder,
        schedule,
    } = replay_load_probe();
    let mut load =
        std::pin::pin!(REPLAY_LOAD_PROBE.scope(probe, ReplayTape::load_async(&fifo, OnMiss::Fail)));
    let opened = tokio::time::timeout(Duration::from_secs(5), opened_rx);
    ahead_of_load(&mut load, opened, "a complete tape was available")
        .await
        .expect("reader started")
        .expect("writer started");
    let mut ticks = tokio::time::interval(Duration::from_millis(10));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick_while_load_pending(&mut load, &mut ticks, "writer").await;
    release
        .send(())
        .expect("scheduler released writer before its deadline");
    let tail_seen = tokio::time::timeout(Duration::from_secs(5), decode.recv());
    let (decoder, line) = ahead_of_load(&mut load, tail_seen, "the decoder checkpoint")
        .await
        .expect("decoder reached the crash tail")
        .expect("decode observation");
    assert_ne!(
        decoder, scheduler_thread,
        "tape decoded on the scheduler thread"
    );
    assert_eq!(
        usize::try_from(line).expect("tape line number"),
        truncated_line
    );
    ticks.reset();
    tick_while_load_pending(&mut load, &mut ticks, "decoder").await;
    release_decoder
        .send(())
        .expect("scheduler released decoder before its deadline");
    let mut replay = tokio::time::timeout(Duration::from_secs(5), load)
        .await
        .expect("load completes")
        .expect("complete tape records survive the crash tail");
    assert!(writer.join().expect("join writer"));
    assert_eq!(replay.header().run_id, reference.header().run_id);
    let replay_script = replay.header().script.as_ref().expect("cli recording");
    let reference_script = reference.header().script.as_ref().expect("cli recording");
    assert_eq!(replay_script.blake3, reference_script.blake3);
    assert_eq!(replay.unused(), 1);

    let count = off_scheduler_schedule_length(&schedule, scheduler_thread);
    assert_eq!(reference.take_publications().len(), count);
    assert_eq!(replay.take_publications().len(), count);
}

#[cfg(unix)]
fn make_fifo(fifo: &Path) -> PathBuf {
    assert!(
        std::process::Command::new("mkfifo")
            .arg(fifo)
            .status()
            .expect("create FIFO")
            .success()
    );
    fifo.to_path_buf()
}

/// Returns the observed schedule length after checking it was built off `scheduler`.
#[cfg(unix)]
fn off_scheduler_schedule_length(
    schedule: &std::sync::mpsc::Receiver<ThreadObservation<usize>>,
    scheduler: std::thread::ThreadId,
) -> usize {
    let (worker, count) = schedule
        .try_recv()
        .expect("load built its publication schedule");
    assert_ne!(
        worker, scheduler,
        "publication scheduled on the scheduler thread"
    );
    assert!(count > 0, "fixture must build a publication schedule");
    count
}

/// Records a regular tape and returns its replay, its bytes plus a crash tail, and the tail's line.
#[cfg(unix)]
async fn crash_tail_fixture(fixture: &Script) -> (ReplayTape, Vec<u8>, usize) {
    let valid = fixture.dir.path().join("regular.ndjson");
    let initial = record(fixture, FakeTransport::echo(), &valid).await;
    assert!(initial.outcome.ok);
    let mut bytes = std::fs::read(&valid).expect("read completed fixture");
    assert!(bytes.ends_with(b"\n"));
    let truncated_line = bytes.split_inclusive(|byte| *byte == b'\n').count() + 1;
    bytes.extend_from_slice(br#"{"type":"call""#);
    let reference = ReplayTape::load(&valid, OnMiss::Fail).expect("load regular control");
    let torn = fixture.dir.path().join("torn.ndjson");
    std::fs::write(&torn, &bytes).expect("write torn fixture");
    ReplayTape::load(&torn, OnMiss::Fail).expect("complete records survive the crash tail");
    (reference, bytes, truncated_line)
}

/// Opens the FIFO for writing and holds `bytes` back until released or three seconds pass.
#[cfg(unix)]
fn spawn_held_fifo_writer(
    fifo: PathBuf,
    bytes: Vec<u8>,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
    std::thread::JoinHandle<bool>,
) {
    use std::io::Write;

    let (opened, opened_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(fifo)
            .expect("tape reader opened the pipe");
        opened.send(()).expect("writer opened");
        let released = release_rx.recv_timeout(Duration::from_secs(3)).is_ok();
        file.write_all(&bytes)
            .expect("write fixture and crash tail");
        released
    });
    (opened_rx, release, writer)
}

#[cfg(unix)]
type ThreadObservation<T> = (std::thread::ThreadId, T);

#[cfg(unix)]
struct ReplayLoadFixture {
    probe: ReplayLoadProbe,
    decode: tokio::sync::mpsc::Receiver<ThreadObservation<u64>>,
    release_decoder: std::sync::mpsc::SyncSender<()>,
    schedule: std::sync::mpsc::Receiver<ThreadObservation<usize>>,
}

#[cfg(unix)]
fn replay_load_probe() -> ReplayLoadFixture {
    let (decoded_tail, decode) = tokio::sync::mpsc::channel(1);
    let (release_decoder, decoder_release) = std::sync::mpsc::sync_channel(1);
    let (scheduled, schedule) = std::sync::mpsc::channel();
    let decoder_release = std::sync::Mutex::new(decoder_release);
    let probe = Arc::new(move |checkpoint| {
        let thread = std::thread::current().id();
        match checkpoint {
            ReplayLoadCheckpoint::CrashTail(line) => {
                decoded_tail
                    .try_send((thread, line))
                    .expect("report the decoder's crash-tail line");
                decoder_release
                    .lock()
                    .expect("decoder gate")
                    .recv_timeout(Duration::from_secs(3))
                    .expect("scheduler released the waiting decoder");
            },
            ReplayLoadCheckpoint::Scheduled(count) => {
                scheduled
                    .send((thread, count))
                    .expect("report the load's publication schedule");
            },
        }
    });
    ReplayLoadFixture {
        probe,
        decode,
        release_decoder,
        schedule,
    }
}

/// Drives `step` to completion, failing if `load` finishes first.
#[cfg(unix)]
async fn ahead_of_load<L, T>(load: &mut L, step: T, pending: &str) -> T::Output
where
    L: Future + Unpin,
    L::Output: std::fmt::Debug,
    T: Future,
{
    tokio::select! {
        result = load => panic!("load completed before {pending}: {result:?}"),
        output = step => output,
    }
}

/// Lets four ticks fire while `load` stays pending behind the `held` gate.
#[cfg(unix)]
async fn tick_while_load_pending<L>(load: &mut L, ticks: &mut tokio::time::Interval, held: &str)
where
    L: Future + Unpin,
    L::Output: std::fmt::Debug,
{
    for _ in 0..4 {
        tokio::select! {
            result = &mut *load => panic!("load completed while {held} was held: {result:?}"),
            _ = ticks.tick() => {},
        }
    }
}

async fn recorder_with_hooks(
    path: &Path,
    hooks: TapeIoHooks,
) -> Result<Arc<TapeRecorder>, TapeError> {
    TapeRecorder::create_with_hooks(
        path,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "pipeline.js".to_string(),
                blake3: "0".repeat(64),
            }),
            run_id: OVERLAP_RUN_ID.to_string(),
            clock_ms: OVERLAP_CLOCK_MS,
            env: BTreeMap::new(),
            policy_digest: None,
            refused: None,
        },
        Arc::new(InMemorySink::new()),
        hooks,
    )
    .await
}

fn hold_tape_append_and_sync(
    seen: tokio::sync::mpsc::UnboundedSender<&'static str>,
    await_append: std::sync::mpsc::Receiver<()>,
    await_sync: std::sync::mpsc::Receiver<()>,
) -> TapeIoHooks {
    let await_append = std::sync::Mutex::new(await_append);
    let await_sync = std::sync::Mutex::new(await_sync);
    let count = AtomicUsize::new(0);
    let append_seen = seen.clone();
    TapeIoHooks {
        before_append: Some(Arc::new(move || {
            if count.fetch_add(1, Ordering::SeqCst) == 1 {
                append_seen.send("append").expect("report append");
                await_append
                    .lock()
                    .expect("append gate")
                    .recv_timeout(Duration::from_secs(3))
                    .map_err(std::io::Error::other)?;
            }
            Ok(())
        })),
        before_sync: Some(Arc::new(move || {
            seen.send("sync").expect("report sync");
            await_sync
                .lock()
                .expect("sync gate")
                .recv_timeout(Duration::from_secs(3))
                .map_err(std::io::Error::other)
        })),
        ..TapeIoHooks::default()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn recorder_finish_waits_for_slow_append_and_durable_sync() {
    let dir = tmp();
    let path = dir.path().join("slow-write.ndjson");
    let (seen, mut entered) = tokio::sync::mpsc::unbounded_channel();
    let (release_append, await_append) = std::sync::mpsc::channel();
    let (release_sync, await_sync) = std::sync::mpsc::channel();
    let recorder = recorder_with_hooks(
        &path,
        hold_tape_append_and_sync(seen, await_append, await_sync),
    )
    .await
    .expect("open recorder");
    let recording = tokio::spawn(async move {
        recorder
            .record(Event::McpServerHandshaked {
                run_id: OVERLAP_RUN_ID.to_string(),
                server: "fixture".to_string(),
                tool_count: 0,
            })
            .await;
        recorder.finish().await
    });
    let mut recording = std::pin::pin!(recording);

    for (stage, published_lines, release) in
        [("append", 1, release_append), ("sync", 2, release_sync)]
    {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), entered.recv())
                .await
                .expect("I/O stage entered"),
            Some(stage)
        );
        let mut ticks = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..4 {
            tokio::select! {
                result = &mut recording => panic!("completed while {stage} was held: {result:?}"),
                _ = ticks.tick() => {},
            }
        }
        assert_eq!(entries(&path).len(), published_lines);
        release.send(()).expect("release timely");
    }
    tokio::time::timeout(Duration::from_secs(5), recording)
        .await
        .expect("finish returns")
        .expect("recording task")
        .expect("durable recording");
    ReplayTape::load(&path, OnMiss::Fail).expect("finished file immediately parses");
}

#[rstest::rstest]
#[case::open("open")]
#[case::append("append")]
#[case::sync("sync")]
#[tokio::test]
async fn recorder_reports_the_first_io_failure(#[case] stage: &'static str) {
    let dir = tmp();
    let path = dir.path().join("fault.ndjson");
    let writes = Arc::new(AtomicUsize::new(0));
    let hooks = TapeIoHooks {
        before_open: (stage == "open")
            .then(|| Arc::new(|| Err(std::io::Error::other("open fault"))) as _),
        before_append: Some(Arc::new({
            let writes = writes.clone();
            move || {
                if writes.fetch_add(1, Ordering::SeqCst) == 1 && stage == "append" {
                    return Err(std::io::Error::other("append fault"));
                }
                Ok(())
            }
        })),
        before_sync: Some(Arc::new(|| Err(std::io::Error::other("sync fault")))),
    };

    let opened = recorder_with_hooks(&path, hooks).await;
    let error = if stage == "open" {
        assert!(!path.exists());
        opened.expect_err("injected open failure")
    } else {
        let recorder = opened.expect("header written before append or sync fault");
        for server in ["first", "second"] {
            recorder
                .record(Event::McpServerHandshaked {
                    run_id: OVERLAP_RUN_ID.to_string(),
                    server: server.to_string(),
                    tool_count: 0,
                })
                .await;
        }
        let err = recorder.finish().await.expect_err("terminal I/O failure");
        if stage == "append" {
            assert_eq!(writes.load(Ordering::SeqCst), 2);
            assert_eq!(entries(&path).len(), 1, "later lines never written");
        } else {
            assert_eq!(entries(&path).len(), 3, "sync follows all appends");
        }
        err
    };
    assert!(
        matches!(error, TapeError::Io { ref path, ref source } if path.ends_with("fault.ndjson") && source.to_string().contains(&format!("{stage} fault"))),
        "{error:?}"
    );
}

fn synthetic_header() -> Value {
    json!({
        "type": "header",
        "format_version": TAPE_FORMAT_VERSION,
        "host": "cli",
        "script": { "path": "external.js", "blake3": "0".repeat(64) },
        "run_id": ADMISSION_RUN,
        "clock_ms": 0.0,
        "env": {}
    })
}

struct SyntheticCallSpec<'a> {
    node_id: &'a str,
    request_hash: &'a str,
    result: Value,
    failure: Option<Value>,
    usage: CallUsage,
    events: Vec<Event>,
    order: Option<Vec<u64>>,
}

fn synthetic_call_line(spec: SyntheticCallSpec<'_>) -> Value {
    let mut line = json!({
        "type": "call",
        "node_id": spec.node_id,
        "request_hash": spec.request_hash,
        "failure": spec.failure,
        "result": spec.result,
        "usage": spec.usage,
        "events": spec.events,
    });
    if let Some(order) = spec.order {
        line["order"] = json!(order);
    }
    line
}

fn synthetic_simple_call(
    node_id: &str,
    request_hash: &str,
    result: Value,
    failure: Option<Value>,
    order: Option<Vec<u64>>,
) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id,
        request_hash,
        result,
        failure,
        usage: CallUsage::default(),
        events: Vec::new(),
        order,
    })
}

fn external_cmd_call(
    id: u32,
    seq: u32,
    arg: &str,
    reply_to: tokio::sync::mpsc::UnboundedSender<ExternalReply>,
) -> HostCall {
    let request = crate::script::CallRequest {
        kind: HostKind::Cmd,
        name: "echo".into(),
        seq,
        payload: json!({ "args": [arg] }),
        metadata: CallMetadata::default(),
    };
    HostCall::external(fixture_id(id), request, reply_to).expect("external cmd call")
}

fn external_agent_call(
    id: u32,
    name: &str,
    seq: u32,
    prompt: &str,
    reply_to: tokio::sync::mpsc::UnboundedSender<ExternalReply>,
) -> HostCall {
    let request = crate::script::CallRequest {
        kind: HostKind::Agent,
        name: name.into(),
        seq,
        payload: json!({ "prompt": prompt }),
        metadata: CallMetadata::default(),
    };
    HostCall::external(fixture_id(id), request, reply_to).expect("external agent call")
}

fn hashes_for_call(
    runner: &ScriptRunner,
    inputs: &ScriptRunInputs,
    call: &HostCall,
) -> (String, String) {
    let driver = Driver::new(runner, inputs);
    let policy = driver.env.policy(call);
    let input = driver.env.prepare_agent_input(call, &policy);
    let ordinary = driver.env.request_hash(call, input.as_ref());
    let refusal = driver.env.identity_refusal_hash(call);
    (ordinary, refusal)
}

#[rstest::rstest]
#[case::ordered_not_started(true, false)]
#[case::orderless_not_started(false, false)]
#[case::ordered_started(true, true)]
#[case::orderless_started(false, true)]
#[tokio::test]
async fn after_script_fifo_requires_run_started(#[case] ordered: bool, #[case] run_started: bool) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (incoming_tx, incoming) = mpsc::unbounded_channel();
    let (reply_tx, mut replies) = mpsc::unbounded_channel();
    let probe = external_cmd_call(1, 1, "probe", reply_tx.clone());
    let cutoff = external_agent_call(2, PRIVATE_FIRST, 1, "cutoff", reply_tx.clone());
    let queued = external_cmd_call(3, 2, "queued", reply_tx);
    let (probe_hash, _) = hashes_for_call(&runner, &inputs, &probe);
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let cutoff_id = format!("{PRIVATE_FIRST}#1");
    let path = dir.path().join("after-script.ndjson");
    write_tape_entries(
        &[
            synthetic_header(),
            synthetic_simple_call(
                "echo#1",
                &probe_hash,
                json!({"resolved": {"stdout": "ok", "stderr": "", "exit_code": 0,
                    "signal": null, "timed_out": false, "ok": true}}),
                None,
                ordered.then(|| vec![0, 2]),
            ),
            synthetic_call_line(SyntheticCallSpec {
                node_id: &cutoff_id,
                request_hash: &cutoff_hash,
                result: json!("unsettled"),
                failure: Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                usage: CallUsage {
                    total_tokens: 5,
                    input_tokens: 3,
                    ..CallUsage::default()
                },
                events: vec![],
                order: ordered.then(|| vec![1, 3]),
            }),
            json!({
                "type": "interrupted",
                "stage": "after_script",
                "run_started": run_started,
                "queued": [QueuedCall::new("echo#2", queued_hash)],
            }),
        ],
        &path,
    );
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("both flags decode"));
    for call in [probe, cutoff, queued] {
        incoming_tx.send(ScriptEvent::Call(call)).unwrap();
    }
    incoming_tx
        .send(ScriptEvent::Finished(Ok(Some(json!("done")))))
        .unwrap();

    let dispatches = AtomicUsize::new(0);
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        runner.run_with(inputs, |_| {
            dispatches.fetch_add(1, Ordering::SeqCst);
            Ok(ScriptRun::external(incoming))
        }),
    )
    .await
    .expect("classification and recorded settlement finish before the 20s run deadline");
    let observed = sink.snapshot();
    let terminal = &observed.last().unwrap().event;
    let Event::RunFinished { usage, .. } = terminal else {
        panic!("expected RunFinished, got {terminal:?}");
    };
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
    if run_started {
        assert_eq!(dispatches.load(Ordering::SeqCst), 1);
        assert!(outcome.error.is_none(), "{outcome:?}");
        assert_eq!(outcome.failed_nodes, [cutoff_id, "<interrupted>".into()]);
        assert_eq!(usage.total_tokens, 5);
        assert!(replies.try_recv().expect("recorded probe reply").ok);
    } else {
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            0,
            "an AfterScript FIFO without a recorded run start must fail before dispatch"
        );
        assert!(
            matches!(
                &outcome.error,
                Some(RunFailure::ReplayMiss { node_id, reason })
                    if node_id == "<run>" && reason == ReplayTape::INSUFFICIENT_TIMELINE
            ),
            "{outcome:?}"
        );
        assert_eq!(usage.total_tokens, 0);
        assert!(matches!(
            observed
                .iter()
                .map(|entry| &entry.event)
                .collect::<Vec<_>>()
                .as_slice(),
            [
                Event::RunStarted { .. },
                Event::RunFinished {
                    error: Some(RunFailure::ReplayMiss { .. }),
                    ..
                }
            ]
        ));
    }
    assert!(
        replies.try_recv().is_err(),
        "replay sent an unexpected reply"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers all timeline classifications, narrow legacy order preservation, and unresolved frontiers"
)]
async fn after_script_queue_timeline_classification_and_unresolved_frontiers() {
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let (probe_runner, probe_inputs) = admission_runner(
        Arc::new(InMemorySink::new()),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (dummy_tx, _) = mpsc::unbounded_channel();
    let c1 = external_cmd_call(1, 1, "first", dummy_tx.clone());
    let c2 = external_cmd_call(2, 2, "second", dummy_tx.clone());
    let c3 = external_cmd_call(3, 3, "third", dummy_tx.clone());
    let q1 = external_cmd_call(4, 4, "queued", dummy_tx.clone());
    let (h1, _) = hashes_for_call(&probe_runner, &probe_inputs, &c1);
    let (h2, _) = hashes_for_call(&probe_runner, &probe_inputs, &c2);
    let (h3, _) = hashes_for_call(&probe_runner, &probe_inputs, &c3);
    let (hq1, _) = hashes_for_call(&probe_runner, &probe_inputs, &q1);
    let resolved = json!({"resolved": {"stdout": "ok\n", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true}});
    let cancelled =
        Some(json!({"kind": "cancelled", "reason": "run() returned while the call was in flight"}));
    let marker_q1 = json!({
        "type": "interrupted",
        "stage": "after_script",
        "run_started": true,
        "queued": [QueuedCall::new("echo#4", hq1.clone())],
    });
    let marker_q2 = json!({
        "type": "interrupted",
        "stage": "after_script",
        "run_started": true,
        "queued": [QueuedCall::new("echo#2", h2.clone())],
    });

    // 1. Invalid/incomplete/contradictory timelines must reject immediately at classification (< 3s vs 20s deadline).
    let invalid_cases: Vec<(&str, Vec<Value>)> = vec![
        (
            "mixed_present_and_missing_order",
            vec![
                synthetic_header(),
                synthetic_simple_call("echo#1", &h1, resolved.clone(), None, Some(vec![0, 1])),
                synthetic_simple_call("echo#2", &h2, json!("unsettled"), cancelled.clone(), None),
                marker_q1.clone(),
            ],
        ),
        (
            "duplicate_intra_vector_position",
            vec![
                synthetic_header(),
                synthetic_simple_call(
                    "echo#1",
                    &h1,
                    json!("unsettled"),
                    cancelled.clone(),
                    Some(vec![0, 0]),
                ),
                marker_q2.clone(),
            ],
        ),
        (
            "overlapping_cross_call_position",
            vec![
                synthetic_header(),
                synthetic_simple_call("echo#1", &h1, resolved.clone(), None, Some(vec![0, 2])),
                synthetic_simple_call(
                    "echo#2",
                    &h2,
                    json!("unsettled"),
                    cancelled.clone(),
                    Some(vec![1, 2]),
                ),
                marker_q1.clone(),
            ],
        ),
        (
            "conflicting_line_and_finish_order",
            vec![
                synthetic_header(),
                synthetic_simple_call(
                    "echo#1",
                    &h1,
                    json!("unsettled"),
                    cancelled.clone(),
                    Some(vec![0, 3]),
                ),
                synthetic_simple_call("echo#2", &h2, resolved.clone(), None, Some(vec![1, 2])),
                marker_q1.clone(),
            ],
        ),
        (
            "misplaced_marker_before_call",
            vec![
                synthetic_header(),
                marker_q2.clone(),
                synthetic_simple_call(
                    "echo#1",
                    &h1,
                    json!("unsettled"),
                    cancelled.clone(),
                    Some(vec![0, 1]),
                ),
            ],
        ),
        (
            "nonempty_fifo_without_cutoff_witness",
            vec![
                synthetic_header(),
                synthetic_simple_call("echo#1", &h1, resolved.clone(), None, Some(vec![0, 1])),
                marker_q2.clone(),
            ],
        ),
        (
            "orderless_incompatible_budget_exceeded_result",
            vec![
                synthetic_header(),
                synthetic_simple_call(
                    "echo#1",
                    &h1,
                    json!({"budget_exceeded": {"budget_kind": "tokens"}}),
                    None,
                    None,
                ),
                synthetic_simple_call("echo#2", &h2, json!("unsettled"), cancelled.clone(), None),
                marker_q1.clone(),
            ],
        ),
        (
            "orderless_reply_after_unsettled",
            vec![
                synthetic_header(),
                synthetic_simple_call("echo#1", &h1, json!("unsettled"), cancelled.clone(), None),
                synthetic_simple_call("echo#2", &h2, resolved.clone(), None, None),
                marker_q1.clone(),
            ],
        ),
        (
            "logically_impossible_start_after_unsettled_finish",
            vec![
                synthetic_header(),
                synthetic_simple_call(
                    "echo#1",
                    &h1,
                    json!("unsettled"),
                    cancelled.clone(),
                    Some(vec![0, 1]),
                ),
                synthetic_simple_call(
                    "echo#2",
                    &h2,
                    json!("unsettled"),
                    cancelled.clone(),
                    Some(vec![2, 3]),
                ),
                marker_q1.clone(),
            ],
        ),
    ];

    // A missing position is refused at load, before any timeline classification.
    {
        let path = dir.path().join("gap_in_positions.ndjson");
        write_tape_entries(
            &[
                synthetic_header(),
                synthetic_simple_call("echo#1", &h1, resolved.clone(), None, Some(vec![0, 1])),
                synthetic_simple_call(
                    "echo#2",
                    &h2,
                    json!("unsettled"),
                    cancelled.clone(),
                    Some(vec![3, 4]),
                ),
                marker_q1.clone(),
            ],
            &path,
        );
        let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("a gap is refused");
        assert!(err.to_string().contains("position 2 is missing"), "{err}");
    }

    for (name, tape_lines) in invalid_cases {
        let path = dir.path().join(format!("{name}.ndjson"));
        write_tape_entries(&tape_lines, &path);
        let loaded = ReplayTape::load(&path, OnMiss::Fail).expect("tape decodes");
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(loaded),
            },
            &executor,
            Arc::default(),
        );
        inputs.spec = Arc::new(
            PipelineSpec::from_plan_value(
                {
                    let mut p = inputs.plan_value.clone();
                    p["budget"]["timeout_secs"] = json!(30);
                    p["budget"]["max_cmd_calls"] = json!(10);
                    p
                },
                &[],
            )
            .unwrap(),
        );
        let (_events_tx, incoming) = mpsc::unbounded_channel();
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("{name} must fail at classification without waiting for deadline")
        });
        assert!(
            matches!(
                &outcome.error,
                Some(RunFailure::ReplayMiss { node_id, reason })
                    if node_id == "<run>" && !reason.is_empty()
            ),
            "{name}: {outcome:?}"
        );
        assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
        assert!(
            !sink
                .snapshot()
                .iter()
                .any(|e| matches!(e.event, Event::NodeStarted { .. })),
            "{name}: must not start or reply to calls"
        );
    }

    // 2. Narrow legacy single-reply lane: 1 reply + 2 Unsettled cutoffs preserves recorded terminal order [echo#3, echo#2].
    {
        let path = dir.path().join("legacy-two-cutoffs.ndjson");
        write_tape_entries(
            &[
                synthetic_header(),
                synthetic_simple_call("echo#1", &h1, resolved.clone(), None, None),
                synthetic_simple_call("echo#3", &h3, json!("unsettled"), cancelled.clone(), None),
                synthetic_simple_call("echo#2", &h2, json!("unsettled"), cancelled.clone(), None),
                marker_q1.clone(),
            ],
            &path,
        );
        let loaded = ReplayTape::load(&path, OnMiss::Fail).expect("legacy single-reply loads");
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(loaded),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                1,
                1,
                "first",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                2,
                2,
                "second",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                3,
                3,
                "third",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                4,
                4,
                "queued",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Finished(Ok(Some(json!("done")))))
            .unwrap();
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
        )
        .await
        .unwrap();
        let reply = replies
            .try_recv()
            .expect("single reply-bearing call settles");
        assert!(reply.ok);
        assert!(!outcome.ok && outcome.error.is_none(), "{outcome:?}");
        assert_eq!(outcome.failed_nodes, ["echo#3", "echo#2", "<interrupted>"]);
        assert!(
            replies.try_recv().is_err(),
            "cutoffs and queued call must not reply"
        );
    }

    // An external source with incomplete evidence keeps its replay miss disposition.
    let frontier_path = dir.path().join("unresolved-frontier.ndjson");
    write_tape_entries(
        &[
            synthetic_header(),
            synthetic_simple_call(
                "echo#1",
                &h1,
                json!("unsettled"),
                cancelled.clone(),
                Some(vec![0, 2]),
            ),
            synthetic_simple_call(
                "echo#2",
                &h2,
                json!("unsettled"),
                cancelled.clone(),
                Some(vec![1, 3]),
            ),
            marker_q1.clone(),
        ],
        &frontier_path,
    );
    for mode in [
        "channel_closure",
        "deadline",
        "reported_timeout",
        "completion",
        "cancellation",
    ] {
        let loaded = ReplayTape::load(&frontier_path, OnMiss::Fail).expect("frontier tape loads");
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(loaded),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        plan["budget"]["timeout_secs"] = json!(if mode == "deadline" { 1 } else { 30 });
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        if mode == "deadline" {
            inputs.started_at = Instant::now() - Duration::from_secs(2);
        }
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, _replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                1, 1, "first", reply_tx,
            )))
            .unwrap();
        match mode {
            "channel_closure" => drop(events_tx),
            "reported_timeout" => events_tx
                .send(ScriptEvent::Finished(Err(ScriptError::Timeout {
                    phase: "run()",
                    limit: Duration::from_secs(1),
                })))
                .unwrap(),
            "completion" => events_tx.send(ScriptEvent::Finished(Ok(None))).unwrap(),
            _ => {},
        }
        let (cancel_handle, cancel_signal) = crate::agent::cancel_pair();
        if mode == "cancellation" {
            cancel_handle.cancel();
        }
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            runner.run_standalone(
                inputs,
                |_| Ok(ScriptRun::external(incoming)),
                Some(&cancel_signal),
            ),
        )
        .await
        .unwrap();
        match mode {
            "channel_closure" | "deadline" | "reported_timeout" | "completion" => {
                let expected = if matches!(mode, "channel_closure" | "deadline") {
                    ReplayTape::UNRESOLVED_FRONTIER
                } else {
                    "run() finished before consuming the recorded calls"
                };
                assert!(
                    matches!(&outcome.error, Some(RunFailure::ReplayMiss { node_id, reason })
                        if node_id == "<run>" && reason == expected),
                    "{mode}: {outcome:?}"
                );
            },
            "cancellation" => {
                assert!(outcome.error.is_none(), "{outcome:?}");
                assert!(outcome.failed_nodes.contains(&"<interrupted>".to_owned()));
            },
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies complete-order counterpart and early-mismatch suffix suppression"
)]
async fn ordered_replay_early_mismatch_skips_outstanding_unsettled_cutoff_suffix() {
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let (probe_runner, probe_inputs) = admission_runner(
        Arc::new(InMemorySink::new()),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (dummy_tx, _) = mpsc::unbounded_channel();
    let cutoff_call = external_agent_call(1, PRIVATE_FIRST, 1, "cutoff-agent", dummy_tx.clone());
    let probe_call = external_cmd_call(2, 1, "expected-probe", dummy_tx.clone());
    let q_call = external_cmd_call(3, 2, "queued-tail", dummy_tx.clone());
    let (h_cutoff, _) = hashes_for_call(&probe_runner, &probe_inputs, &cutoff_call);
    let (h_probe, _) = hashes_for_call(&probe_runner, &probe_inputs, &probe_call);
    let (h_queued, _) = hashes_for_call(&probe_runner, &probe_inputs, &q_call);

    let cutoff_usage = CallUsage {
        total_tokens: 5,
        input_tokens: 3,
        output_tokens: 2,
        ..CallUsage::default()
    };
    let cutoff_event = Event::LlmRequestStarted {
        run_id: ADMISSION_RUN.into(),
        node_id: format!("{PRIVATE_FIRST}#1"),
        provider: "fixture".into(),
        model: "fixture".into(),
        prompt_excerpt: "cutoff-agent".into(),
        system_excerpt: None,
        effort: None,
    };
    let resolved = json!({"resolved": {"stdout": "ok\n", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true}});
    let cancelled =
        Some(json!({"kind": "cancelled", "reason": "run() returned while the call was in flight"}));
    // Schedule: 0=Start(cutoff), 1=Start(probe), 2=Finish(probe, Resolved), 3=Event(cutoff), 4=Finish(cutoff, Unsettled)
    let path = dir.path().join("ordered-cleanup.ndjson");
    write_tape_entries(
        &[
            synthetic_header(),
            synthetic_simple_call("echo#1", &h_probe, resolved, None, Some(vec![1, 2])),
            synthetic_call_line(SyntheticCallSpec {
                node_id: &format!("{PRIVATE_FIRST}#1"),
                request_hash: &h_cutoff,
                result: json!("unsettled"),
                failure: cancelled,
                usage: cutoff_usage,
                events: vec![cutoff_event],
                order: Some(vec![0, 3, 4]),
            }),
            json!({
                "type": "interrupted",
                "stage": "after_script",
                "run_started": true,
                "queued": [QueuedCall::new("echo#2", h_queued)],
            }),
        ],
        &path,
    );

    // 1. Unchanged complete-order counterpart publishes cutoff event and charges 5 tokens.
    {
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_agent_call(
                1,
                PRIVATE_FIRST,
                1,
                "cutoff-agent",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                2,
                1,
                "expected-probe",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                3,
                2,
                "queued-tail",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Finished(Ok(Some(json!("ok")))))
            .unwrap();
        let outcome = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        assert!(outcome.error.is_none(), "{outcome:?}");
        assert_eq!(
            outcome.failed_nodes,
            [format!("{PRIVATE_FIRST}#1"), "<interrupted>".into()]
        );
        assert!(replies.try_recv().is_ok());
        assert!(
            sink.snapshot()
                .iter()
                .any(|e| matches!(e.event, Event::LlmRequestStarted { .. }))
        );
        let terminal = sink.snapshot().pop().unwrap().event;
        let Event::RunFinished { usage, .. } = terminal else {
            panic!("expected RunFinished");
        };
        assert_eq!(usage.total_tokens, 5);
    }

    // 2. Early mismatch on probe#1 while cutoff's Event+Finish(Unsettled, 5 tokens) remain in suffix.
    {
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_agent_call(
                1,
                PRIVATE_FIRST,
                1,
                "cutoff-agent",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                2,
                1,
                "divergent-probe",
                reply_tx.clone(),
            )))
            .unwrap();
        let outcome = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        assert!(
            matches!(
                &outcome.error,
                Some(RunFailure::ReplayMiss { node_id, reason })
                    if node_id == "echo#1" && reason == ReplayTape::REQUEST_DIFFERS
            ),
            "{outcome:?}"
        );
        assert!(!outcome.failed_nodes.contains(&"<interrupted>".to_owned()));
        assert!(
            replies.try_recv().is_err(),
            "no speculative reply on mismatch"
        );
        assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
        let events = sink.snapshot();
        assert!(
            !events
                .iter()
                .any(|e| matches!(e.event, Event::LlmRequestStarted { .. })),
            "must not publish outstanding cutoff suffix events on ReplayMiss: {events:?}"
        );
        let Event::RunFinished { usage, .. } = &events.last().unwrap().event else {
            panic!("expected RunFinished");
        };
        assert_eq!(
            usage.total_tokens, 0,
            "must not charge outstanding cutoff suffix usage on ReplayMiss"
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CutoffReplay {
    ProbeMismatch,
    QueueMismatch,
    QueueOmitted,
    QueueExact,
    InterleavedPrefix,
    ChannelClosure { ordered: bool },
    Deadline { ordered: bool },
}

#[rstest::rstest]
#[case::during_script(CutoffReplay::ProbeMismatch, Some("during_script"), false, false)]
#[case::after_script_without_fifo(CutoffReplay::ProbeMismatch, Some("after_script"), false, false)]
#[case::unmarked(CutoffReplay::ProbeMismatch, None, false, false)]
#[case::strict_probe(CutoffReplay::ProbeMismatch, Some("after_script"), true, false)]
#[case::strict_queue(CutoffReplay::QueueMismatch, Some("after_script"), true, false)]
#[case::strict_omission(CutoffReplay::QueueOmitted, Some("after_script"), true, false)]
#[case::strict_exact(CutoffReplay::QueueExact, Some("after_script"), true, false)]
#[case::strict_interleaved(CutoffReplay::InterleavedPrefix, Some("after_script"), true, false)]
#[case::ordered_closure(CutoffReplay::ChannelClosure { ordered: true }, Some("after_script"), true, false)]
#[case::ordered_deadline(CutoffReplay::Deadline { ordered: true }, Some("after_script"), true, false)]
#[case::orderless_closure(CutoffReplay::ChannelClosure { ordered: false }, Some("after_script"), true, false)]
#[case::orderless_deadline(CutoffReplay::Deadline { ordered: false }, Some("after_script"), true, false)]
#[case::strict_exact_run_event(CutoffReplay::QueueExact, Some("after_script"), true, true)]
#[case::ordered_deadline_run_event(CutoffReplay::Deadline { ordered: true }, Some("after_script"), true, true)]
#[case::ordered_closure_run_event(CutoffReplay::ChannelClosure { ordered: true }, Some("after_script"), true, true)]
#[case::during_script_run_event(CutoffReplay::ProbeMismatch, Some("during_script"), false, true)]
#[tokio::test]
async fn replay_accounts_for_cutoff_at_the_proved_boundary(
    #[case] scenario: CutoffReplay,
    #[case] stage: Option<&str>,
    #[case] fifo: bool,
    #[case] run_event: bool,
) {
    let dir = tmp();
    let path = dir.path().join("cutoff-boundary.ndjson");
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (reply_tx, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let cutoff = external_agent_call(1, PRIVATE_FIRST, 1, "cutoff", reply_tx.clone());
    let probe = external_cmd_call(2, 1, "probe", reply_tx.clone());
    let external_terminal = matches!(
        scenario,
        CutoffReplay::ChannelClosure { .. } | CutoffReplay::Deadline { .. }
    );
    let ordered = !matches!(
        scenario,
        CutoffReplay::ChannelClosure { ordered: false } | CutoffReplay::Deadline { ordered: false }
    );
    let (queue_tx, mut queue_replies) = tokio::sync::mpsc::unbounded_channel();
    let queued = external_cmd_call(
        3,
        2,
        "queue",
        if external_terminal {
            queue_tx
        } else {
            reply_tx.clone()
        },
    );
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (probe_hash, _) = hashes_for_call(&runner, &inputs, &probe);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let cutoff_id = cutoff.node_id();
    let interleaved = scenario == CutoffReplay::InterleavedPrefix;
    let cutoff_pos = if interleaved { 2 } else { 3 };
    let probe_pos = if interleaved { 3 } else { 2 };
    let mut tape = vec![
        synthetic_header(),
        synthetic_call_line(SyntheticCallSpec {
            node_id: "echo#1",
            request_hash: &probe_hash,
            result: json!({"resolved": {"stdout": "probe", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true}}),
            failure: None,
            usage: CallUsage {
                total_tokens: 2,
                input_tokens: 2,
                ..CallUsage::default()
            },
            events: vec![],
            order: ordered.then_some(vec![1, probe_pos]),
        }),
        synthetic_call_line(SyntheticCallSpec {
            node_id: &cutoff_id,
            request_hash: &cutoff_hash,
            result: json!("unsettled"),
            failure: Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
            usage: CallUsage {
                total_tokens: 5,
                input_tokens: 3,
                output_tokens: 2,
                ..CallUsage::default()
            },
            events: vec![Event::LlmRequestStarted {
                run_id: ADMISSION_RUN.into(),
                node_id: cutoff_id.clone(),
                provider: "fixture".into(),
                model: "fixture".into(),
                prompt_excerpt: "cutoff".into(),
                system_excerpt: None,
                effort: None,
            }],
            // A shutdown event at 3 moves the cutoff's recorded event and finish one later.
            order: ordered.then_some(if run_event {
                vec![0, 4, 5]
            } else {
                vec![0, cutoff_pos, 4]
            }),
        }),
    ];
    if run_event {
        tape.push(json!({
            "type": "run_event", "phase": "drain", "position": 3,
            "event": {"type": "mcp_server_starting", "run_id": ADMISSION_RUN,
                "server": "probe", "transport": "stdio"},
        }));
    }
    if let Some(stage) = stage {
        let queue = fifo.then(|| QueuedCall::new("echo#2", queued_hash));
        tape.push(json!({
            "type": "interrupted", "stage": stage, "run_started": true,
            "queued": queue.into_iter().collect::<Vec<_>>(),
        }));
    }
    write_tape_entries(&tape, &path);
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());

    if matches!(scenario, CutoffReplay::Deadline { .. }) {
        inputs.plan_value["budget"]["timeout_secs"] = json!(1);
        inputs.spec =
            Arc::new(PipelineSpec::from_plan_value(inputs.plan_value.clone(), &[]).unwrap());
        inputs.started_at = Instant::now();
    }
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(cutoff)).unwrap();
    let probe_miss = scenario == CutoffReplay::ProbeMismatch;
    let probe = if probe_miss {
        external_cmd_call(2, 1, "changed probe", reply_tx.clone())
    } else {
        probe
    };
    events.send(ScriptEvent::Call(probe)).unwrap();
    match scenario {
        CutoffReplay::QueueMismatch => events
            .send(ScriptEvent::Call(external_cmd_call(
                3,
                2,
                "changed queue",
                reply_tx,
            )))
            .unwrap(),
        CutoffReplay::QueueExact
        | CutoffReplay::InterleavedPrefix
        | CutoffReplay::ChannelClosure { .. }
        | CutoffReplay::Deadline { .. } => {
            events.send(ScriptEvent::Call(queued)).unwrap();
        },
        CutoffReplay::ProbeMismatch | CutoffReplay::QueueOmitted => {},
    }
    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let outcome = tokio::time::timeout(Duration::from_secs(3), async {
        if external_terminal {
            tokio::select! {
                reply = queue_replies.recv() => assert!(reply.is_none(), "FIFO witness must not reply"),
                outcome = &mut run => panic!("run ended before consuming the FIFO: {outcome:?}"),
            }
            assert_eq!(admission_events(&sink).len(), 4, "only the started prefix is public");
        }
        match scenario {
            CutoffReplay::ChannelClosure { .. } => drop(events),
            CutoffReplay::Deadline { .. } => {
                let outcome = run.await;
                drop(events);
                return outcome;
            },
            _ => events.send(ScriptEvent::Finished(Ok(None))).unwrap(),
        }
        run.await
    })
    .await
    .expect("replay must settle at the selected terminal");

    let (interrupted, miss) = match scenario {
        CutoffReplay::ProbeMismatch => (false, Some(("echo#1", ReplayTape::REQUEST_DIFFERS))),
        CutoffReplay::QueueMismatch => (false, Some(("echo#2", ReplayTape::REQUEST_DIFFERS))),
        CutoffReplay::QueueOmitted => (
            false,
            Some((
                "<run>",
                "run() finished before consuming the recorded calls",
            )),
        ),
        CutoffReplay::QueueExact | CutoffReplay::InterleavedPrefix => (true, None),
        CutoffReplay::ChannelClosure { .. } | CutoffReplay::Deadline { .. } => (false, None),
    };
    match (&outcome.error, miss) {
        (
            Some(RunFailure::ReplayMiss { node_id, reason }),
            Some((expected_id, expected_reason)),
        ) => {
            assert_eq!(
                (node_id.as_str(), reason.as_str()),
                (expected_id, expected_reason)
            );
        },
        (Some(RunFailure::Internal { .. }), None)
            if matches!(scenario, CutoffReplay::ChannelClosure { .. }) => {},
        (
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock,
            }),
            None,
        ) if matches!(scenario, CutoffReplay::Deadline { .. }) => {},
        (None, None) if !external_terminal => {},
        _ => panic!("unexpected replay disposition: {outcome:?}"),
    }
    if !probe_miss {
        let reply = replies.try_recv().expect("the settled probe must reply");
        assert_eq!(reply.id, fixture_id(2));
        assert!(reply.ok);
        assert_eq!(reply.value["stdout"], "probe");
    }
    assert!(
        replies.try_recv().is_err(),
        "cutoff, queue and mismatch must not reply"
    );
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);

    let recorded_cutoff = (probe_miss && !fifo) || interrupted;
    let prefix_charge = if probe_miss { 0 } else { 2 };
    let expected_charge = if recorded_cutoff {
        (3 + prefix_charge, 2, 5 + prefix_charge)
    } else {
        (prefix_charge, 0, prefix_charge)
    };
    let observed = sink.snapshot();
    let order: Vec<_> = observed
        .iter()
        .map(|entry| match &entry.event {
            Event::RunStarted { .. } => "run started",
            Event::NodeStarted { node_id, .. } if node_id == &cutoff_id => "cutoff started",
            Event::NodeStarted { node_id, .. } if node_id == "echo#1" => "probe started",
            Event::NodeFinished {
                node_id,
                ok: true,
                failure: None,
                ..
            } if node_id == "echo#1" => "probe finished",
            Event::LlmRequestStarted {
                node_id,
                prompt_excerpt,
                ..
            } if node_id == &cutoff_id && prompt_excerpt == "cutoff" => "cutoff event",
            Event::McpServerStarting { .. } => "run event",
            Event::NodeFinished {
                node_id,
                ok: false,
                failure: Some(NodeFailure::Cancelled { reason }),
                ..
            } if node_id == &cutoff_id => {
                let expected = match scenario {
                    CutoffReplay::ChannelClosure { .. } => "the run failed internally",
                    CutoffReplay::Deadline { .. } => "the run's wall_clock budget was exceeded",
                    _ if recorded_cutoff => "recorded cutoff",
                    _ => "the recording could not answer a call",
                };
                assert_eq!(reason, expected, "cutoff finish provenance");
                "cutoff finished"
            },
            Event::RunFinished {
                usage,
                failed_nodes,
                error,
                ..
            } => {
                assert_eq!(
                    (usage.input_tokens, usage.output_tokens, usage.total_tokens),
                    expected_charge,
                    "terminal usage"
                );
                let mut failed = vec![cutoff_id.clone()];
                if interrupted {
                    failed.push("<interrupted>".into());
                }
                assert_eq!(failed_nodes, &failed);
                assert_eq!(
                    serde_json::to_value(error).unwrap(),
                    serde_json::to_value(&outcome.error).unwrap()
                );
                "run finished"
            },
            event => panic!("unexpected replay publication {event:?}"),
        })
        .collect();
    let mut expected = vec!["run started", "cutoff started"];
    if !probe_miss {
        expected.push("probe started");
        if interleaved {
            expected.push("cutoff event");
        }
        expected.push("probe finished");
    }
    // Only a replay that proved the FIFO cutoff reaches the shutdown event before it.
    if run_event && scenario == CutoffReplay::QueueExact {
        expected.push("run event");
    }
    if recorded_cutoff && !interleaved {
        expected.push("cutoff event");
    }
    expected.extend(["cutoff finished", "run finished"]);
    assert_eq!(order, expected, "exact replay publication order");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies colliding transient refusal ID, active block, cross-domain ambiguity, late refresh, and call-limit parity"
)]
async fn after_script_queue_privacy_refusal_and_call_limit_invariants() {
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let (probe_runner, probe_inputs) = admission_runner(
        Arc::new(InMemorySink::new()),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (dummy_tx, _) = mpsc::unbounded_channel();
    let echo1 = external_cmd_call(7, 1, "ordinary", dummy_tx.clone());
    let priv_other = external_agent_call(7, PRIVATE_FIRST, 1, "secret-prompt", dummy_tx.clone());
    let priv_same = external_cmd_call(7, 1, "ordinary", dummy_tx.clone());
    let q_ord = external_cmd_call(9, 2, "queued-ord", dummy_tx.clone());
    let q_priv = external_agent_call(73, PRIVATE_FIRST, 2, "queued-priv", dummy_tx.clone());
    let (h_echo1, r_echo1) = hashes_for_call(&probe_runner, &probe_inputs, &echo1);
    let (_, r_priv_other) = hashes_for_call(&probe_runner, &probe_inputs, &priv_other);
    let (_, r_priv_same) = hashes_for_call(&probe_runner, &probe_inputs, &priv_same);
    let (h_q_ord, _) = hashes_for_call(&probe_runner, &probe_inputs, &q_ord);
    let (_, r_q_priv) = hashes_for_call(&probe_runner, &probe_inputs, &q_priv);
    let resolved = json!({"resolved": {"stdout": "ok\n", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true}});
    let cancelled =
        Some(json!({"kind": "cancelled", "reason": "run() returned while the call was in flight"}));

    // 1. Colliding transient reply ID (privacy-refusal:7 for a DIFFERENT request) must not disqualify echo#1.
    {
        let path = dir.path().join("colliding-refusal-id.ndjson");
        write_tape_entries(
            &[
                synthetic_header(),
                synthetic_simple_call("echo#1", &h_echo1, resolved.clone(), None, None),
                synthetic_simple_call(
                    "privacy-refusal:7",
                    &r_priv_other,
                    json!("unsettled"),
                    cancelled.clone(),
                    None,
                ),
                json!({
                    "type": "interrupted",
                    "stage": "after_script",
                    "run_started": true,
                    "queued": [QueuedCall::new("echo#2", h_q_ord.clone())],
                }),
            ],
            &path,
        );
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink,
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                7,
                1,
                "ordinary",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_agent_call(
                7,
                PRIVATE_FIRST,
                1,
                "secret-prompt",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                9,
                2,
                "queued-ord",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Finished(Ok(Some(json!("ok")))))
            .unwrap();
        let outcome = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        assert!(outcome.error.is_none(), "{outcome:?}");
        assert!(replies.try_recv().is_ok(), "ordinary echo#1 must settle");
    }

    // 2. Same-raw-request ordinary/refused ambiguity fails closed with <run>.
    {
        assert_ne!(h_echo1, r_echo1);
        let path = dir.path().join("cross-domain-ambiguity.ndjson");
        write_tape_entries(
            &[
                synthetic_header(),
                synthetic_simple_call("echo#1", &h_echo1, resolved.clone(), None, None),
                synthetic_simple_call(
                    "privacy-refusal:7",
                    &r_priv_same,
                    json!("unsettled"),
                    cancelled.clone(),
                    None,
                ),
                json!({
                    "type": "interrupted",
                    "stage": "after_script",
                    "run_started": true,
                    "queued": [QueuedCall::new("echo#2", h_q_ord.clone())],
                }),
            ],
            &path,
        );
        let (runner, mut inputs) = admission_runner(
            Arc::new(InMemorySink::new()),
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, _replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                7, 1, "ordinary", reply_tx,
            )))
            .unwrap();
        let outcome = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        assert!(
            matches!(&outcome.error, Some(RunFailure::ReplayMiss { node_id, .. }) if node_id == "<run>"),
            "cross-domain ambiguity must fail closed: {outcome:?}"
        );
    }

    // 3. Active block cannot consume ordinary evidence (FIFO) and late identity refresh is checked at consumption.
    for late_refresh in [false, true] {
        let path = dir
            .path()
            .join(format!("active-block-{late_refresh}.ndjson"));
        let (h_priv_ord, _) = hashes_for_call(&probe_runner, &probe_inputs, &q_priv);
        write_tape_entries(
            &[
                synthetic_header(),
                synthetic_simple_call(
                    "echo#1",
                    &h_echo1,
                    json!("unsettled"),
                    cancelled.clone(),
                    None,
                ),
                json!({
                    "type": "interrupted",
                    "stage": "after_script",
                    "run_started": true,
                    "queued": [QueuedCall::new(&format!("{PRIVATE_FIRST}#2"), h_priv_ord)],
                }),
            ],
            &path,
        );
        let redactor = Arc::new(Redactor::default());
        if !late_refresh {
            redactor.register(PRIVATE_FIRST);
        }
        let (runner, mut inputs) = admission_runner(
            Arc::new(InMemorySink::new()),
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
            },
            &executor,
            redactor.clone(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        plan["budget"]["max_agent_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let mut driver = Driver::new(&runner, &inputs);
        let (reply_tx, _replies) = mpsc::unbounded_channel();
        assert!(
            driver
                .admit(external_cmd_call(7, 1, "ordinary", reply_tx.clone()))
                .is_none()
        );
        assert!(driver.start_ready().await.is_none());
        assert!(
            driver
                .admit(external_agent_call(
                    73,
                    PRIVATE_FIRST,
                    2,
                    "queued-priv",
                    reply_tx
                ))
                .is_none()
        );
        if late_refresh {
            redactor.register(PRIVATE_FIRST);
        }
        let end = driver
            .start_ready()
            .await
            .expect("active block must reject ordinary FIFO entry");
        let End::ReplayMiss(miss) = end else {
            panic!("expected ReplayMiss");
        };
        assert!(!miss.node_id.contains(PRIVATE_FIRST), "{:?}", miss.node_id);
        assert!(!miss.reason.contains(PRIVATE_FIRST), "{:?}", miss.reason);
        assert!(
            driver.replay.as_ref().unwrap().next_queued_call().is_some(),
            "failed match must not consume FIFO"
        );
    }

    // 4. Equivalent non-consuming call-limit behavior at FIFO frontier (ordinary, refusal, changed, drifted, active block).
    {
        let path = dir.path().join("call-limit-refusal-fifo.ndjson");
        write_tape_entries(
            &[
                synthetic_header(),
                synthetic_simple_call(
                    "echo#1",
                    &h_echo1,
                    json!("unsettled"),
                    cancelled.clone(),
                    None,
                ),
                json!({
                    "type": "interrupted",
                    "stage": "after_script",
                    "run_started": true,
                    "queued": [QueuedCall::new("privacy-refusal:73", r_q_priv.clone())],
                }),
            ],
            &path,
        );
        for (case, call_id, prompt, register_secret, want_breach, want_node) in [
            (
                "matching_refusal_no_token",
                73,
                "queued-priv",
                false,
                true,
                "",
            ),
            (
                "changed_refusal_same_id",
                73,
                "changed-priv",
                false,
                false,
                "privacy-refusal:73",
            ),
            (
                "changed_refusal_drifted_id",
                99,
                "changed-priv",
                false,
                false,
                "<run>",
            ),
            (
                "matching_refusal_with_token",
                73,
                "queued-priv",
                true,
                true,
                "",
            ),
        ] {
            let redactor = Arc::new(Redactor::default());
            if register_secret {
                redactor.register(PRIVATE_FIRST);
            }
            let (runner, mut inputs) = admission_runner(
                Arc::new(InMemorySink::new()),
                ScriptTape {
                    recorder: None,
                    replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
                },
                &executor,
                redactor,
            );
            let mut plan = inputs.plan_value.clone();
            plan["budget"]["max_agent_calls"] = json!(1);
            plan["budget"]["max_cmd_calls"] = json!(10);
            inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
            inputs.plan_value = plan;
            let mut driver = Driver::new(&runner, &inputs);
            driver.agent_calls = 1;
            let (reply_tx, _replies) = mpsc::unbounded_channel();
            assert!(
                driver
                    .admit(external_cmd_call(7, 1, "ordinary", reply_tx.clone()))
                    .is_none()
            );
            assert!(driver.start_ready().await.is_none());
            let end = driver
                .admit(external_agent_call(
                    call_id,
                    PRIVATE_FIRST,
                    2,
                    prompt,
                    reply_tx,
                ))
                .expect("call limit check returns terminal End");
            assert!(
                driver.replay.as_ref().unwrap().next_queued_call().is_some(),
                "{case}: call-limit check must be non-consuming"
            );
            if want_breach {
                assert!(matches!(end, End::Breach(BudgetKind::AgentCalls)), "{case}");
            } else {
                let End::ReplayMiss(miss) = end else {
                    panic!("{case}: expected ReplayMiss");
                };
                assert_eq!(miss.node_id, want_node, "{case}");
                assert!(!miss.node_id.contains(PRIVATE_FIRST), "{case}");
                assert!(!miss.reason.contains(PRIVATE_FIRST), "{case}");
            }
        }
    }
}

fn strict_fifo_fixture(
    dir: &Path,
    lines: Vec<Value>,
    queued_id: &str,
    queued_hash: String,
) -> ReplayTape {
    let path = dir.join("strict-fifo.ndjson");
    let mut entries = vec![synthetic_header()];
    entries.extend(lines);
    entries.push(json!({
        "type": "interrupted",
        "stage": "after_script",
        "run_started": true,
        "queued": [QueuedCall::new(queued_id, queued_hash)],
    }));
    write_tape_entries(&entries, &path);
    let replay = ReplayTape::load(&path, OnMiss::Fail).expect("valid strict FIFO tape");
    assert!(!replay.has_insufficient_after_script_timeline());
    replay
}

#[tokio::test]
async fn strict_fifo_masks_unproved_identity_at_empty_cap_probe() {
    use tokio::sync::mpsc;

    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (replies_tx, mut replies) = mpsc::unbounded_channel();
    let cutoff = external_cmd_call(1, 1, "cutoff", replies_tx.clone());
    let queued = external_cmd_call(2, 2, "queued", replies_tx.clone());
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    inputs.tape.replay = Some(strict_fifo_fixture(
        dir.path(),
        vec![synthetic_simple_call(
            "echo#1",
            &cutoff_hash,
            json!("unsettled"),
            Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
            None,
        )],
        "echo#2",
        queued_hash,
    ));
    let mut driver = Driver::new(&runner, &inputs);
    for call in [cutoff, queued] {
        assert!(driver.admit(call).is_none());
        assert!(driver.start_ready().await.is_none());
    }
    let tape = driver.replay.as_ref().unwrap();
    assert_eq!(tape.unused(), 0);
    assert!(tape.next_queued_call().is_none());
    let original = admission_events(&sink);
    let unproved = external_agent_call(3, PRIVATE_SECOND, 1, "unproved", replies_tx);
    let admission = driver
        .env
        .admission(&unproved, &unproved.node_id(), false, None);
    let end = driver.check_after_script_queue_at_call_limit(
        tape,
        &unproved,
        &admission,
        BudgetKind::AgentCalls,
    );
    let End::ReplayMiss(miss) = end else {
        panic!("empty cap probe must be a miss");
    };
    assert_eq!(admission_events(&sink), original);
    assert_eq!(driver.budget.tokens_used(), 0);
    assert!(replies.try_recv().is_err());
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
    assert_eq!(miss.reason, ReplayTape::MISSING_CALL);
    assert_eq!(
        miss.node_id, "<run>",
        "unproved cap identity must be masked"
    );
}

#[derive(Clone, Copy)]
enum StrictCustomSlot {
    WrongId,
    LargeResult,
    LargeInput,
    RecordedRejection,
    Valid,
}

#[rstest::rstest]
#[case::wrong_id(StrictCustomSlot::WrongId)]
#[case::large_result(StrictCustomSlot::LargeResult)]
#[case::large_input(StrictCustomSlot::LargeInput)]
#[case::recorded_rejection(StrictCustomSlot::RecordedRejection)]
#[case::valid(StrictCustomSlot::Valid)]
#[tokio::test]
async fn strict_fifo_validates_started_slot_before_consumption(
    #[case] scenario: StrictCustomSlot,
    #[values(false, true)] ordered: bool,
) {
    use crate::node::CustomNodeRequest;
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (mut runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    runner.config.max_node_output_bytes = 64;
    Arc::get_mut(&mut runner.registry)
        .unwrap()
        .register_custom("fixture", executor.clone())
        .unwrap();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let recorded_id = if matches!(scenario, StrictCustomSlot::WrongId) {
        "custom/fixture#2"
    } else {
        "custom/fixture#1"
    };
    let oversized = json!("x".repeat(65));
    let payload = if matches!(
        scenario,
        StrictCustomSlot::LargeInput | StrictCustomSlot::RecordedRejection
    ) {
        oversized.clone()
    } else {
        json!("input")
    };
    let call = HostCall::external_custom(
        fixture_id(1),
        CustomNodeRequest {
            name: "fixture".into(),
            payload,
        },
        1,
        None,
        reply_to.clone(),
    )
    .unwrap();
    let cutoff = external_cmd_call(2, 1, "cutoff", reply_to.clone());
    let queued = external_cmd_call(3, 2, "queued", reply_to);
    let (hash, _) = hashes_for_call(&runner, &inputs, &call);
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let recorded_failure =
        json!({"kind": "executor_error", "error": "custom input exceeds 64 bytes"});
    let (result, failure) = match scenario {
        StrictCustomSlot::LargeResult => (json!({"resolved": oversized}), None),
        StrictCustomSlot::RecordedRejection => (
            json!({"rejected": {"name": "OrnoError", "kind": "executor_error",
                "message": "custom input exceeds 64 bytes"}}),
            Some(recorded_failure),
        ),
        _ => (json!({"resolved": "ok"}), None),
    };
    inputs.tape.replay = Some(strict_fifo_fixture(
        dir.path(),
        vec![
            synthetic_call_line(SyntheticCallSpec {
                node_id: recorded_id,
                request_hash: &hash,
                result,
                failure,
                usage: CallUsage {
                    total_tokens: 3,
                    input_tokens: 3,
                    ..CallUsage::default()
                },
                events: vec![],
                order: ordered.then(|| vec![0, 1]),
            }),
            synthetic_simple_call(
                "echo#1",
                &cutoff_hash,
                json!("unsettled"),
                Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                ordered.then(|| vec![2, 3]),
            ),
        ],
        "echo#2",
        queued_hash,
    ));
    let mut driver = Driver::new(&runner, &inputs);
    let admission = driver.env.admission(&call, &call.node_id(), false, None);
    let cap = driver.check_started_slot_at_call_limit(
        &call,
        &admission,
        ordered.then_some(recorded_id),
        BudgetKind::CmdCalls,
    );
    let valid = matches!(
        scenario,
        StrictCustomSlot::Valid | StrictCustomSlot::RecordedRejection
    );
    assert_eq!(matches!(cap, End::Breach(BudgetKind::CmdCalls)), valid);
    assert_eq!(driver.replay.as_ref().unwrap().unused(), 2);
    assert!(driver.admit(call).is_none());
    let end = driver.start_ready().await;
    let tape = driver.replay.as_ref().unwrap();
    if valid {
        assert!(end.is_none());
        assert_eq!(tape.unused(), 1);
        assert_eq!(driver.budget.tokens_used(), 3);
        let reply = replies.try_recv().expect("one replayed reply");
        assert_eq!(reply.ok, matches!(scenario, StrictCustomSlot::Valid));
        assert_eq!(admission_events(&sink).len(), 2);
    } else {
        assert!(matches!(end, Some(End::ReplayMiss(_))));
        assert_eq!(driver.budget.tokens_used(), 0);
        assert!(admission_events(&sink).is_empty());
        assert_eq!(
            tape.unused(),
            2,
            "failed validation must retain the candidate"
        );
        assert!(tape.has_ordinary_call(recorded_id));
        if ordered {
            assert_eq!(
                driver
                    .publications
                    .front()
                    .and_then(Publication::start_node_id),
                Some(recorded_id),
                "failed validation must retain the next Start",
            );
        }
    }
    assert!(replies.try_recv().is_err(), "unexpected extra reply");
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

const STRUCTURED_REPLAY_REGISTRATION: &str = "fixture-structured-registration";

type PreparationObserver = Option<Box<dyn FnOnce()>>;

thread_local! {
    static STRICT_PREPARATION_OBSERVER: std::cell::RefCell<PreparationObserver> =
        std::cell::RefCell::new(None);
}

pub(super) fn observe_strict_preparation() {
    if let Some(observer) =
        STRICT_PREPARATION_OBSERVER.with(|observer| observer.borrow_mut().take())
    {
        observer();
    }
}

#[derive(Clone, Copy)]
enum StructuredRegistration {
    None,
    DuringPreparation,
    BeforeStart,
    BeforeCap,
}

#[rstest::rstest]
#[case::no_registration(StructuredRegistration::None)]
#[case::register_during_preparation(StructuredRegistration::DuringPreparation)]
#[case::register_before_start(StructuredRegistration::BeforeStart)]
#[case::register_before_cap(StructuredRegistration::BeforeCap)]
#[tokio::test]
async fn strict_fifo_structured_request_uses_current_matcher(#[case] when: StructuredRegistration) {
    use tokio::process::Command;

    const CHILD: &str = "ORNO_STRICT_FIFO_STRUCTURED_CHILD";
    if matches!(when, StructuredRegistration::DuringPreparation)
        && std::env::var_os(CHILD).is_none()
    {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "execution::script_run::tape_tests::strict_fifo_structured_request_uses_current_matcher::case_2_register_during_preparation",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .kill_on_drop(true)
            .spawn()
            .expect("start owned structured replay fixture");
        let Ok(status) = tokio::time::timeout(Duration::from_secs(6), child.wait()).await else {
            child.start_kill().unwrap();
            tokio::time::timeout(Duration::from_secs(2), child.wait())
                .await
                .expect("reap blocked replay fixture")
                .unwrap();
            panic!("structured replay blocked registration and exceeded the child deadline");
        };
        let status = status.unwrap();
        assert!(status.success(), "owned structured replay fixture failed");
        return;
    }
    run_strict_structured_fixture(when).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "covers the same structured request at each matcher transition"
)]
async fn run_strict_structured_fixture(when: StructuredRegistration) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let redactor = Arc::new(Redactor::default());
    let registered = Arc::new(Redactor::default());
    for matcher in [&redactor, &registered] {
        matcher.register("fixture-preexisting-match");
    }
    registered.register(STRUCTURED_REPLAY_REGISTRATION);
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        redactor.clone(),
    );
    let (reference, _) = admission_runner(
        Arc::new(InMemorySink::new()),
        ScriptTape::default(),
        &executor,
        registered,
    );
    let mut plan = inputs.plan_value.clone();
    plan["agents"][PRIVATE_FIRST]["middleware"]["pii"]["fields"] = json!([
        {"id": "fixture-field", "pointer": "/input/pii", "action": "redact"}
    ]);
    inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
    inputs.plan_value = plan;
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let call = HostCall::external(
        fixture_id(41),
        crate::script::CallRequest {
            kind: HostKind::Agent,
            name: PRIVATE_FIRST.into(),
            seq: 1,
            payload: json!({
                "prompt": "inspect",
                "input": {"message": STRUCTURED_REPLAY_REGISTRATION, "pii": "fixture field"},
            }),
            metadata: CallMetadata::default(),
        },
        reply_to.clone(),
    )
    .unwrap();
    let (original, refusal) = hashes_for_call(&runner, &inputs, &call);
    let (updated, _) = hashes_for_call(&reference, &inputs, &call);
    assert_ne!(
        original, updated,
        "registration changes the structured request"
    );
    let cutoff = external_cmd_call(42, 1, "cutoff", reply_to.clone());
    let queued = external_cmd_call(43, 2, "queued", reply_to);
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let (cutoff_id, cutoff_hash) = if matches!(
        when,
        StructuredRegistration::BeforeStart | StructuredRegistration::BeforeCap
    ) {
        ("privacy-refusal:41", refusal)
    } else {
        ("echo#1", cutoff_hash)
    };
    let ordinary = if matches!(when, StructuredRegistration::None) {
        original
    } else {
        updated
    };
    inputs.tape.replay = Some(strict_fifo_fixture(
        dir.path(),
        vec![
            synthetic_simple_call(
                &call.node_id(),
                &ordinary,
                json!({"resolved": "fixture reply"}),
                None,
                None,
            ),
            synthetic_simple_call(
                cutoff_id,
                &cutoff_hash,
                json!("unsettled"),
                Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                None,
            ),
        ],
        "echo#2",
        queued_hash,
    ));
    if matches!(when, StructuredRegistration::DuringPreparation) {
        let writer = redactor.clone();
        STRICT_PREPARATION_OBSERVER.with(|observer| {
            *observer.borrow_mut() = Some(Box::new(move || {
                let (sent, done) = std::sync::mpsc::sync_channel(1);
                let writer = std::thread::spawn(move || {
                    writer.register(STRUCTURED_REPLAY_REGISTRATION);
                    sent.send(()).unwrap();
                });
                done.recv_timeout(Duration::from_secs(2)).expect(
                    "registration must complete while strict structured preparation is paused",
                );
                writer.join().unwrap();
            }));
        });
    }

    let mut driver = Driver::new(&runner, &inputs);
    if matches!(when, StructuredRegistration::BeforeCap) {
        let recorded_refusal = driver.env.admission(&call, &call.node_id(), true, None);
        redactor.register(STRUCTURED_REPLAY_REGISTRATION);
        let end = driver.check_started_slot_at_call_limit(
            &call,
            &recorded_refusal,
            None,
            BudgetKind::AgentCalls,
        );
        assert_structured_ambiguity(end, &driver, &sink, &mut replies);
    } else {
        assert!(driver.admit(call).is_none());
        if matches!(when, StructuredRegistration::BeforeStart) {
            redactor.register(STRUCTURED_REPLAY_REGISTRATION);
            let end = driver
                .start_ready()
                .await
                .expect("current matcher makes both domains exact");
            assert_structured_ambiguity(end, &driver, &sink, &mut replies);
        } else {
            assert!(driver.start_ready().await.is_none());
            assert_eq!(
                replies.try_recv().expect("valid ordinary reply").value,
                "fixture reply"
            );
            assert_eq!(driver.replay.as_ref().unwrap().unused(), 1);
            assert_eq!(admission_events(&sink).len(), 2);
        }
    }
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

fn assert_structured_ambiguity(
    end: End,
    driver: &Driver<'_>,
    sink: &InMemorySink,
    replies: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalReply>,
) {
    let End::ReplayMiss(miss) = end else {
        panic!("current ordinary and refusal matches must be ambiguous");
    };
    assert_eq!(miss.node_id, "<run>");
    assert_eq!(miss.reason, ReplayTape::AMBIGUOUS_IDENTITY);
    assert_eq!(driver.replay.as_ref().unwrap().unused(), 2);
    assert_eq!(driver.budget.tokens_used(), 0);
    assert!(admission_events(sink).is_empty());
    assert!(replies.try_recv().is_err());
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeadlineWinner {
    Driver,
    Watchdog,
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeadlineRun {
    AwaitProbe,
    AwaitSeparate,
    Spin,
    CallInTransit,
    ReplyInTransit,
    ReplyThenWait,
    Exact,
    Omitted,
    Mismatch,
    Insufficient,
}

impl DeadlineRun {
    fn blocks_recorded_reply(self) -> bool {
        matches!(
            self,
            Self::AwaitProbe | Self::AwaitSeparate | Self::Spin | Self::CallInTransit
        )
    }

    fn body(self) -> &'static str {
        match self {
            Self::AwaitProbe | Self::CallInTransit | Self::ReplyInTransit => {
                "
                const host = ctx.cmd.probe();
                const separate = new Promise(() => {});
                return await host;"
            },
            Self::AwaitSeparate => {
                "
                const host = ctx.cmd.probe();
                const separate = new Promise(() => {});
                return await separate;"
            },
            Self::Spin => "void ctx.cmd.probe(); while (true) {}",
            Self::ReplyThenWait => {
                "
                const reply = await ctx.cmd.probe();
                if (reply.stdout === 'probe') void ctx.cmd.echo(['queue']);
                await new Promise(() => {});"
            },
            Self::Exact => {
                "
                const reply = await ctx.cmd.probe();
                if (reply.stdout === 'probe') void ctx.cmd.echo(['queue']);
                return reply.stdout;"
            },
            Self::Omitted => "return (await ctx.cmd.probe()).stdout;",
            Self::Mismatch => {
                "
                const reply = await ctx.cmd.probe();
                if (reply.stdout === 'probe') void ctx.cmd.echo(['different queue']);
                return reply.stdout;"
            },
            Self::Insufficient => "return await ctx.cmd.probe();",
        }
    }
}

#[derive(Default)]
struct DeadlineTrace {
    calls: Vec<String>,
    probe_args: Vec<Value>,
    staged_call: bool,
    held_reply: Option<(HostCall, Value)>,
    sent_replies: Vec<String>,
    candidates: Vec<DeadlineWinner>,
    selected: Vec<DeadlineWinner>,
}

struct DeadlineProbe {
    run: DeadlineRun,
    source: DeadlineWinner,
    cancel_at_deadline: Option<crate::agent::CancelHandle>,
    trace: std::sync::Mutex<DeadlineTrace>,
}

tokio::task_local! {
    static REPLAY_DEADLINE_PROBE: Arc<DeadlineProbe>;
}

pub(super) fn replay_driver_timer_enabled() -> bool {
    REPLAY_DEADLINE_PROBE
        .try_with(|probe| probe.source == DeadlineWinner::Driver)
        .unwrap_or(true)
}

pub(super) async fn before_accept_replay_event(event: &ScriptEvent) {
    let stage = REPLAY_DEADLINE_PROBE
        .try_with(|probe| match event {
            ScriptEvent::Call(call) => {
                let mut trace = probe.trace.lock().unwrap();
                let node_id = call.node_id();
                trace.calls.push(node_id.clone());
                if node_id == "probe#1" {
                    trace.probe_args.push(call.payload["args"].clone());
                    if probe.run == DeadlineRun::CallInTransit {
                        trace.staged_call = true;
                        return true;
                    }
                }
                false
            },
            ScriptEvent::Finished(Err(ScriptError::Timeout { phase: "run()", .. })) => {
                probe.source == DeadlineWinner::Driver
            },
            ScriptEvent::Finished(_) => false,
        })
        .unwrap_or(false);
    if stage {
        // Retain the VM message at the driver boundary until deadline arbitration.
        std::future::pending::<()>().await;
    }
}

pub(super) fn observe_deadline_candidate(source: DeadlineWinner) {
    let _ = REPLAY_DEADLINE_PROBE.try_with(|probe| {
        probe.trace.lock().unwrap().candidates.push(source);
        if let Some(cancel) = &probe.cancel_at_deadline {
            cancel.cancel();
        }
    });
}

pub(super) fn observe_deadline_resolution(source: DeadlineWinner, end: &End) {
    let winner = if matches!(end, End::Interrupted(_)) {
        DeadlineWinner::Cancel
    } else {
        source
    };
    let _ = REPLAY_DEADLINE_PROBE.try_with(|probe| {
        probe.trace.lock().unwrap().selected.push(winner);
    });
}

pub(super) fn deliver_replay_test_reply(call: HostCall, value: Value) {
    let id = call.node_id();
    let held = REPLAY_DEADLINE_PROBE
        .try_with(|probe| probe.run == DeadlineRun::ReplyInTransit && id == "probe#1")
        .unwrap_or(false);
    if held {
        REPLAY_DEADLINE_PROBE.with(|probe| {
            let mut trace = probe.trace.lock().unwrap();
            assert!(trace.held_reply.replace((call, value)).is_none());
        });
    } else {
        let _ = REPLAY_DEADLINE_PROBE.try_with(|probe| {
            probe.trace.lock().unwrap().sent_replies.push(id);
        });
        call.resolve(&value);
    }
}

fn managed_deadline_inputs(
    path: &Path,
    runner: &ScriptRunner,
    inputs: &mut ScriptRunInputs,
    run: DeadlineRun,
) {
    let (replies, _) = tokio::sync::mpsc::unbounded_channel();
    let prefix = external_cmd_call(1, 1, "prefix", replies.clone());
    let cutoff = external_agent_call(2, PRIVATE_FIRST, 1, "cutoff", replies.clone());
    let mut probe = external_cmd_call(3, 1, "", replies.clone());
    probe.name = "probe".into();
    probe.payload = json!({"args": []});
    let never_sent = external_cmd_call(4, 2, "unsent", replies.clone());
    let queue_seq = if run.blocks_recorded_reply() { 3 } else { 2 };
    let queued = external_cmd_call(5, queue_seq, "queue", replies);
    let hash = |call| hashes_for_call(runner, inputs, call).0;
    let command_result = |value| {
        json!({"resolved": {
            "stdout": value, "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true
        }})
    };
    let mut tape = vec![
        synthetic_header(),
        managed_deadline_prefix(&hash(&prefix), command_result("prefix")),
    ];
    let (probe_finish, cutoff_event) = if run.blocks_recorded_reply() {
        (5, 7)
    } else {
        (4, 5)
    };
    tape.push(synthetic_simple_call(
        "probe#1",
        &hash(&probe),
        command_result("probe"),
        None,
        Some(vec![3, probe_finish]),
    ));
    if run.blocks_recorded_reply() {
        tape.push(synthetic_simple_call(
            "echo#2",
            &hash(&never_sent),
            command_result("unsent"),
            None,
            Some(vec![4, 6]),
        ));
    }
    tape.push(managed_deadline_cutoff(
        &cutoff.node_id(),
        &hash(&cutoff),
        cutoff_event,
    ));
    tape.push(json!({
        "type": "interrupted", "stage": "after_script",
        "run_started": run != DeadlineRun::Insufficient,
        "queued": [QueuedCall::new(&queued.node_id(), hash(&queued))],
    }));
    write_tape_entries(&tape, path);
    inputs.tape.replay = Some(ReplayTape::load(path, OnMiss::Fail).unwrap());
}

fn managed_deadline_prefix(request_hash: &str, result: Value) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id: "echo#1",
        request_hash,
        result,
        failure: None,
        usage: CallUsage {
            total_tokens: 3,
            input_tokens: 2,
            output_tokens: 1,
            ..CallUsage::default()
        },
        events: Vec::new(),
        order: Some(vec![0, 1]),
    })
}

fn managed_deadline_cutoff(cutoff_id: &str, cutoff_hash: &str, cutoff_event: u64) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id: cutoff_id,
        request_hash: cutoff_hash,
        result: json!("unsettled"),
        failure: Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
        usage: CallUsage {
            total_tokens: 5,
            input_tokens: 3,
            output_tokens: 2,
            ..CallUsage::default()
        },
        events: vec![Event::LlmRequestStarted {
            run_id: ADMISSION_RUN.into(),
            node_id: cutoff_id.into(),
            provider: "fixture".into(),
            model: "fixture".into(),
            prompt_excerpt: "cutoff".into(),
            system_excerpt: None,
            effort: None,
        }],
        order: Some(vec![2, cutoff_event, cutoff_event + 1]),
    })
}

#[rstest::rstest]
#[case::host_timer(DeadlineRun::AwaitProbe, DeadlineWinner::Driver, false)]
#[case::separate_timer(DeadlineRun::AwaitSeparate, DeadlineWinner::Driver, false)]
#[case::host_watchdog(DeadlineRun::AwaitProbe, DeadlineWinner::Watchdog, false)]
#[case::separate_watchdog(DeadlineRun::AwaitSeparate, DeadlineWinner::Watchdog, false)]
#[case::spin_timer(DeadlineRun::Spin, DeadlineWinner::Driver, false)]
#[case::spin_watchdog(DeadlineRun::Spin, DeadlineWinner::Watchdog, false)]
#[case::call_in_transit(DeadlineRun::CallInTransit, DeadlineWinner::Driver, false)]
#[case::reply_in_transit(DeadlineRun::ReplyInTransit, DeadlineWinner::Watchdog, false)]
#[case::reply_to_run_to_wait(DeadlineRun::ReplyThenWait, DeadlineWinner::Watchdog, false)]
#[case::cancel_timer(DeadlineRun::AwaitProbe, DeadlineWinner::Driver, true)]
#[case::cancel_watchdog(DeadlineRun::AwaitProbe, DeadlineWinner::Watchdog, true)]
#[case::before_deadline(DeadlineRun::Exact, DeadlineWinner::Driver, false)]
#[case::omitted_fifo(DeadlineRun::Omitted, DeadlineWinner::Driver, false)]
#[case::definite_mismatch(DeadlineRun::Mismatch, DeadlineWinner::Driver, false)]
#[case::insufficient_timeline(DeadlineRun::Insufficient, DeadlineWinner::Driver, false)]
#[tokio::test]
async fn managed_replay_arbitrates_real_vm_deadlines(
    #[case] run: DeadlineRun,
    #[case] source: DeadlineWinner,
    #[case] cancel_on_deadline: bool,
) {
    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let plan = &mut inputs.plan_value;
    plan["budget"]["timeout_secs"] = json!(2);
    plan["budget"]["max_cmd_calls"] = json!(6);
    plan["commands"]["probe"] = plan["commands"]["echo"].clone();
    let body = format!(
        "await ctx.cmd.echo(['prefix']); void ctx.agent.{PRIVATE_FIRST}('cutoff'); {}",
        run.body()
    );
    let fixture = script(plan, &body);
    inputs.spec = Arc::new(fixture.spec.clone());
    managed_deadline_inputs(
        &dir.path().join("deadline.ndjson"),
        &runner,
        &mut inputs,
        run,
    );

    let (cancel_handle, cancel_signal) = crate::agent::cancel_pair();
    let probe = Arc::new(DeadlineProbe {
        run,
        source,
        cancel_at_deadline: cancel_on_deadline.then_some(cancel_handle),
        trace: std::sync::Mutex::new(DeadlineTrace::default()),
    });
    inputs.started_at = Instant::now();
    let (outcome, cancelled) = tokio::time::timeout(
        Duration::from_secs(5),
        REPLAY_DEADLINE_PROBE.scope(
            Arc::clone(&probe),
            runner.run_replay(&fixture.vm, inputs, &cancel_signal),
        ),
    )
    .await
    .expect("managed VM replay did not reach a terminal under the fixture bound");

    let control = matches!(
        run,
        DeadlineRun::Exact
            | DeadlineRun::Omitted
            | DeadlineRun::Mismatch
            | DeadlineRun::Insufficient
    );
    let insufficient = run == DeadlineRun::Insufficient;
    let cutoff_id = format!("{PRIVATE_FIRST}#1");
    let queue_seen = matches!(
        run,
        DeadlineRun::ReplyThenWait | DeadlineRun::Exact | DeadlineRun::Mismatch
    );
    let reply_delivered = queue_seen || run == DeadlineRun::Omitted;
    let trace = probe.trace.lock().unwrap();
    let mut calls = Vec::new();
    let mut sent = Vec::new();
    if !insufficient {
        calls.extend(["echo#1", &cutoff_id, "probe#1"]);
        sent.push("echo#1");
        if queue_seen {
            calls.push("echo#2");
        }
        if reply_delivered {
            sent.push("probe#1");
        }
        assert_eq!(
            trace.probe_args,
            [json!([])],
            "same original native probe request"
        );
    }
    assert_eq!(
        trace.calls, calls,
        "observed VM requests through the cutoff"
    );
    assert_eq!(
        trace.sent_replies, sent,
        "only the proved replies reached delivery"
    );
    assert_eq!(trace.staged_call, run == DeadlineRun::CallInTransit);
    if run == DeadlineRun::ReplyInTransit {
        let (call, value) = trace
            .held_reply
            .as_ref()
            .expect("outgoing reply retained before VM send");
        assert_eq!(call.node_id(), "probe#1");
        assert_eq!(value["stdout"], "probe");
    } else {
        assert!(trace.held_reply.is_none());
    }
    assert_eq!(
        trace.candidates,
        if control { vec![] } else { vec![source] },
        "actual ready deadline source"
    );
    let selected = if cancel_on_deadline {
        DeadlineWinner::Cancel
    } else {
        source
    };
    assert_eq!(
        trace.selected,
        if control { vec![] } else { vec![selected] },
        "accepted deadline or cancellation"
    );
    assert_eq!(cancelled, cancel_on_deadline);
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);

    match run {
        DeadlineRun::Exact => assert!(outcome.error.is_none(), "{outcome:?}"),
        DeadlineRun::Omitted | DeadlineRun::Mismatch | DeadlineRun::Insufficient => {
            let expected = match run {
                DeadlineRun::Omitted => (
                    "<run>",
                    "run() finished before consuming the recorded calls",
                ),
                DeadlineRun::Mismatch => ("echo#2", ReplayTape::REQUEST_DIFFERS),
                DeadlineRun::Insufficient => ("<run>", ReplayTape::INSUFFICIENT_TIMELINE),
                _ => unreachable!(),
            };
            let Some(RunFailure::ReplayMiss { node_id, reason }) = &outcome.error else {
                panic!("definite replay miss was overwritten: {outcome:?}");
            };
            assert_eq!((node_id.as_str(), reason.as_str()), expected);
        },
        _ if cancel_on_deadline => assert!(outcome.error.is_none(), "{outcome:?}"),
        _ => assert!(
            matches!(
                outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::WallClock
                })
            ),
            "a real VM replay deadline must keep its wall-clock terminal: {outcome:?}"
        ),
    }
    drop(trace);
    assert_managed_deadline_events(&sink, run, cancel_on_deadline, &outcome);
}

fn assert_managed_deadline_events(
    sink: &InMemorySink,
    run: DeadlineRun,
    cancelled: bool,
    outcome: &ScriptRunOutcome,
) {
    let exact = run == DeadlineRun::Exact;
    let expected_reason = if exact {
        "recorded cutoff".to_owned()
    } else if cancelled {
        End::Interrupted(InterruptStage::DuringScript).reason()
    } else if matches!(outcome.error, Some(RunFailure::ReplayMiss { .. })) {
        "the recording could not answer a call".to_owned()
    } else {
        End::Breach(BudgetKind::WallClock).reason()
    };
    let events = sink.snapshot();
    let order: Vec<_> = events
        .iter()
        .map(|entry| match &entry.event {
            Event::RunStarted { .. } => "run started".into(),
            Event::NodeStarted { node_id, .. } => format!("start {node_id}"),
            Event::NodeFinished {
                node_id,
                ok: true,
                failure: None,
                ..
            } => format!("ok {node_id}"),
            Event::NodeFinished {
                node_id,
                ok: false,
                failure: Some(NodeFailure::Cancelled { reason }),
                ..
            } => {
                assert_eq!(
                    reason, &expected_reason,
                    "cleanup disposition for {node_id}"
                );
                format!("cancel {node_id}")
            },
            Event::LlmRequestStarted {
                node_id,
                prompt_excerpt,
                ..
            } if prompt_excerpt == "cutoff" => {
                format!("event {node_id}")
            },
            event @ Event::RunFinished { .. } => {
                assert_managed_deadline_terminal(event, run, cancelled, outcome);
                "run finished".into()
            },
            event => panic!("unexpected VM replay publication {event:?}"),
        })
        .collect();
    assert_eq!(
        order,
        expected_managed_deadline_events(run),
        "exact committed prefix and paired cleanup"
    );
}

fn expected_managed_deadline_events(run: DeadlineRun) -> Vec<String> {
    let cutoff_id = format!("{PRIVATE_FIRST}#1");
    let mut expected = vec!["run started".to_owned()];
    if run != DeadlineRun::Insufficient {
        expected.extend([
            "start echo#1".into(),
            "ok echo#1".into(),
            format!("start {cutoff_id}"),
        ]);
        if run != DeadlineRun::CallInTransit {
            expected.push("start probe#1".into());
            let probe_finish = if run.blocks_recorded_reply() {
                "cancel probe#1"
            } else {
                "ok probe#1"
            };
            expected.push(probe_finish.into());
        }
        if run == DeadlineRun::Exact {
            expected.push(format!("event {cutoff_id}"));
        }
        expected.push(format!("cancel {cutoff_id}"));
    }
    expected.push("run finished".into());
    expected
}

fn assert_managed_deadline_terminal(
    event: &Event,
    run: DeadlineRun,
    cancelled: bool,
    outcome: &ScriptRunOutcome,
) {
    let Event::RunFinished {
        usage,
        failed_nodes,
        error,
        ..
    } = event
    else {
        panic!("expected the run terminal");
    };
    let expected_usage = match run {
        DeadlineRun::Insufficient => (0, 0, 0),
        DeadlineRun::Exact => (5, 3, 8),
        _ => (2, 1, 3),
    };
    assert_eq!(
        (usage.input_tokens, usage.output_tokens, usage.total_tokens),
        expected_usage
    );
    let mut failed = Vec::new();
    if run.blocks_recorded_reply() && run != DeadlineRun::CallInTransit {
        failed.push("probe#1".to_owned());
    }
    if run != DeadlineRun::Insufficient {
        failed.push(format!("{PRIVATE_FIRST}#1"));
    }
    if run == DeadlineRun::Exact || cancelled {
        failed.push("<interrupted>".into());
    }
    assert_eq!(failed_nodes, &failed);
    assert_eq!(json!(error), json!(outcome.error));
}
// U20 external identity replay tests begin
#[rstest::rstest]
#[case::low_id(71)]
#[case::wide_id(u64::from(u32::MAX) + 1)]
#[tokio::test]
async fn u20_strict_replay_recognizes_recorded_external_identity_refusals(#[case] id: u64) {
    let dir = tmp();
    let path = dir.path().join("external-refusal.ndjson");
    let live = Arc::new(InMemorySink::new());
    let recorder = tests::test_recorder(&path, live.clone()).await;
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let live_executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        recorder.clone(),
        ScriptTape {
            recorder: Some(recorder.clone()),
            replay: None,
        },
        &live_executor,
        redactor,
    );
    u20_refused_external_call(id, &runner, inputs).await;
    recorder.finish().await.expect("finish refusal recording");
    let tape = std::fs::read_to_string(&path).expect("read refusal recording");
    assert!(tape.contains(&format!("privacy-refusal:{id}")), "{tape}");
    assert!(
        !tape.contains(PRIVATE_FIRST),
        "private identity appeared in the tape"
    );
    assert_eq!(live_executor.shell_calls.load(Ordering::SeqCst), 0);

    let replayed = Arc::new(InMemorySink::new());
    let replay_executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        replayed.clone(),
        ScriptTape {
            recorder: None,
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("load recorded refusal")),
        },
        &replay_executor,
        Arc::default(),
    );
    u20_refused_external_call(id, &runner, inputs).await;
    assert_eq!(replay_executor.shell_calls.load(Ordering::SeqCst), 0);
    let events = replayed.snapshot();
    let terminal: Vec<_> = events
        .iter()
        .filter_map(|envelope| match &envelope.event {
            Event::NodeFinished {
                node_id,
                ok,
                failure,
                ..
            } => Some((node_id, ok, failure)),
            _ => None,
        })
        .collect();
    assert!(
        matches!(
            terminal.as_slice(),
            [(node_id, false, Some(NodeFailure::PrivacyBlocked))]
                if node_id.as_str() == format!("privacy-refusal:{id}")
        ),
        "{terminal:?}"
    );
    assert_eq!(admission_events(&live), admission_events(&replayed));
}

async fn u20_refused_external_call(id: u64, runner: &ScriptRunner, inputs: ScriptRunInputs) {
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "unused").request();
    let external_id = serde_json::from_value(json!(id)).expect("Rust external ID supports u64");
    let call = HostCall::external_with_settlement(external_id, request, settlements.clone())
        .expect("external privacy fixture")
        .with_immediate_replies(reply_to);
    events.send(ScriptEvent::Call(call)).expect("submit call");
    let executing = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(executing);
    tokio::time::timeout(Duration::from_secs(5), async {
        let reply = tokio::select! {
            outcome = &mut executing => panic!("strict external run ended before reply: {outcome:?}"),
            candidate = candidates.recv() => panic!("unexpected provisional settlement: {}", candidate.is_some()),
            reply = replies.recv() => reply.expect("immediate external reply"),
        };
        assert_eq!(json!(reply.id), id);
        assert!(!reply.ok, "{reply:?}");
        assert_eq!(reply.value["kind"], "privacy_blocked");
        assert_eq!(reply.value["node_id"], format!("privacy-refusal:{id}"));
        events.send(ScriptEvent::Finished(Ok(None))).expect("finish callback");
        let outcome = executing.await;
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(outcome.failed_nodes, [format!("privacy-refusal:{id}")]);
        assert!(replies.try_recv().is_err(), "one reply");
        assert!(candidates.try_recv().is_err(), "zero candidates");
    })
    .await
    .expect("external refusal settles");
}

#[test]
fn u20_pre_admission_rejection_yields_one_eventless_candidate_with_wide_id() {
    let id = u64::from(u32::MAX) + 1;
    let external_id = serde_json::from_value(json!(id)).expect("Rust external ID supports u64");
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::command(71, 1, "echo#1").request();
    let call = HostCall::external_with_settlement(external_id, request, settlements)
        .expect("external command");
    call.reject(&json!({"kind":"duplicate_node_id", "node_id":"echo#1"}));
    let rejected = candidates
        .try_recv()
        .expect("eventless rejection candidate");
    assert!(!rejected.has_terminal_event());
    assert!(
        rejected
            .terminal_event(SettlementDisposition::Original)
            .is_none()
    );
    assert!(
        rejected
            .terminal_event(SettlementDisposition::PrivacyBlocked)
            .is_none()
    );
    let reply = rejected.into_reply();
    assert_eq!(json!(reply.id), id);
    assert!(!reply.ok);
    assert_eq!(reply.value["kind"], "duplicate_node_id");
    assert!(matches!(
        candidates.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
}
// U20 external identity replay tests end

mod positions {
    use super::*;
    use crate::agent::{CancelHandle, CancelSignal, cancel_pair};

    const ONE: &str = "return (await ctx.cmd.echo([\"a\"])).stdout;";
    const TWO: &str = "const a = await ctx.cmd.echo([\"a\"]);\n\
        const b = await ctx.cmd.echo([\"b\"]);\n\
        return [a.stdout, b.stdout];";
    const THREE: &str = "const out = [];\n\
        for (const arg of [\"a\", \"b\", \"c\"]) out.push((await ctx.cmd.echo([arg])).stdout);\n\
        return out;";
    const UNUSED: &str = "run() finished before consuming the recorded calls";
    /// A safety bound only: every replay here settles from recorded positions.
    const SETTLE: Duration = Duration::from_secs(10);

    fn echo_result(stdout: &str) -> Value {
        json!({"resolved": {"stdout": stdout, "stderr": "", "exit_code": 0, "signal": null,
            "timed_out": false, "ok": true}})
    }

    fn event_line(phase: &str, position: Option<u64>, event: &Value) -> Value {
        let mut line = json!({ "type": "run_event", "phase": phase, "event": event });
        if let Some(position) = position {
            line["position"] = json!(position);
        }
        line
    }

    fn starting(server: &str) -> Value {
        json!({ "type": "mcp_server_starting", "run_id": ADMISSION_RUN, "server": server,
            "transport": "stdio" })
    }

    fn mcp(kind: &str, server: &str) -> Value {
        json!({ "type": kind, "run_id": ADMISSION_RUN, "server": server })
    }

    /// The shutdown event these recordings hold, published as `probe starting`.
    fn drain(position: Option<u64>) -> Value {
        event_line("drain", position, &starting("probe"))
    }

    fn call(node_id: &str, order: Option<Vec<u64>>) -> Value {
        synthetic_simple_call(node_id, "h", json!({"resolved": 1}), None, order)
    }

    fn write(dir: &Path, lines: &[Value], torn: Option<&str>) -> PathBuf {
        use std::io::Write as _;

        let path = dir.join("r.ndjson");
        let mut all = vec![synthetic_header()];
        all.extend_from_slice(lines);
        write_tape_entries(&all, &path);
        if let Some(torn) = torn {
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .expect("open tape")
                .write_all(torn.as_bytes())
                .expect("write torn final record");
        }
        path
    }

    /// The strict refusal text; the same file still loads for resume.
    fn strict_refusal(lines: &[Value], torn: Option<&str>) -> String {
        let dir = tmp();
        let path = write(dir.path(), lines, torn);
        ReplayTape::load(&path, OnMiss::GoLive).expect("resume loads a strict refusal");
        let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("strict replay refuses it");
        let message = err.to_string();
        assert!(
            message.contains("cannot be replayed in its recorded order"),
            "{message}"
        );
        // The random tempdir path must not trip the node-name checks of `assert_masked`.
        let shown = path.display().to_string();
        assert!(message.contains(&shown), "{message}");
        message.replace(&shown, "<recording>")
    }

    fn load(lines: &[Value], torn: Option<&str>, on_miss: OnMiss) -> ReplayTape {
        let dir = tmp();
        let path = write(dir.path(), lines, torn);
        ReplayTape::load(&path, on_miss).expect("recording loads")
    }

    fn assert_masked(message: &str) {
        for name in ["echo", "cmd", "probe", "lens"] {
            assert!(!message.contains(name), "{message}");
        }
    }

    #[derive(Default)]
    struct StopSink {
        events: InMemorySink,
        stop: std::sync::Mutex<Option<(String, CancelHandle)>>,
    }

    impl StopSink {
        fn cancel_after(&self, node_id: &str, handle: CancelHandle) {
            *self.stop.lock().unwrap() = Some((node_id.to_owned(), handle));
        }
    }

    #[async_trait::async_trait]
    impl EventSink for StopSink {
        async fn record(&self, event: Event) {
            let hit = matches!(&event, Event::NodeFinished { node_id, .. }
                if self.stop.lock().unwrap().as_ref().is_some_and(|(id, _)| id == node_id));
            self.events.record(event).await;
            if hit && let Some((_, handle)) = self.stop.lock().unwrap().take() {
                handle.cancel();
            }
        }
    }

    fn labels(sink: &InMemorySink) -> Vec<String> {
        sink.snapshot()
            .into_iter()
            .map(|entry| match entry.event {
                Event::RunStarted { .. } => "run started".to_owned(),
                Event::RunFinished { .. } => "run finished".to_owned(),
                Event::NodeStarted { node_id, .. } => format!("{node_id} started"),
                Event::NodeFinished {
                    node_id, ok: true, ..
                } => format!("{node_id} finished"),
                Event::NodeFinished {
                    node_id,
                    failure: Some(NodeFailure::Cancelled { .. }),
                    ..
                } => format!("{node_id} cancelled"),
                Event::NodeFinished { node_id, .. } => format!("{node_id} failed"),
                Event::McpServerStarting { server, .. } => format!("{server} starting"),
                Event::McpServerShuttingDown { server, .. } => format!("{server} shutting down"),
                Event::McpServerExited { server, .. } => format!("{server} exited"),
                other => serde_json::to_value(&other).expect("event JSON")["type"]
                    .as_str()
                    .expect("event type")
                    .to_owned(),
            })
            .collect()
    }

    struct Replayed {
        outcome: ScriptRunOutcome,
        cancelled: bool,
        labels: Vec<String>,
    }

    impl Replayed {
        fn has(&self, label: &str) -> bool {
            self.labels.iter().any(|seen| seen == label)
        }

        fn assert_miss(&self, node: &str, reason: Option<&str>) {
            let Some(RunFailure::ReplayMiss {
                node_id,
                reason: got,
            }) = &self.outcome.error
            else {
                panic!("expected a replay miss at {node}: {:?}", self.outcome);
            };
            assert_eq!(node_id, node);
            if let Some(reason) = reason {
                assert_eq!(got, reason);
            }
        }

        fn interrupted(&self) -> bool {
            self.outcome
                .failed_nodes
                .iter()
                .any(|id| id == "<interrupted>")
        }
    }

    /// A managed VM replayed against hand-written recordings of `echo` calls.
    struct Vm {
        executor: Arc<AdmissionExecutor>,
        sink: Arc<StopSink>,
        runner: ScriptRunner,
        inputs: ScriptRunInputs,
        fixture: Script,
        dir: tempfile::TempDir,
    }

    impl Vm {
        fn new(body: &str) -> Self {
            let mut plan = spec_json(&budget(1, 30));
            plan["budget"]["max_cmd_calls"] = json!(4);
            let agent = plan["agents"]["lens"].clone();
            plan["agents"] = json!({ (PRIVATE_FIRST): agent });
            let fixture = script(&plan, body);
            let executor = Arc::new(AdmissionExecutor::default());
            let sink = Arc::new(StopSink::default());
            let mut registry = NodeRegistry::new();
            registry.register("agent", executor.clone());
            registry.register("shell", executor.clone());
            let config = RunnerConfig {
                max_parallel_calls: 2,
                ..RunnerConfig::default()
            };
            let runner =
                ScriptRunner::new(sink.clone(), Arc::new(registry), Arc::default(), config);
            let inputs = ScriptRunInputs {
                run_id: ADMISSION_RUN.into(),
                spec: Arc::new(fixture.spec.clone()),
                env: BTreeMap::new(),
                clock_ms: 0.0,
                plan_value: plan,
                tape: ScriptTape::default(),
                started_at: Instant::now(),
            };
            Self {
                executor,
                sink,
                runner,
                inputs,
                fixture,
                dir: tmp(),
            }
        }

        fn hash(&self, call: &HostCall) -> String {
            hashes_for_call(&self.runner, &self.inputs, call).0
        }

        fn echo(&self, seq: u32, arg: &str, order: Option<Vec<u64>>) -> Value {
            let (tx, _) = tokio::sync::mpsc::unbounded_channel();
            let hash = self.hash(&external_cmd_call(seq, seq, arg, tx));
            synthetic_simple_call(&format!("echo#{seq}"), &hash, echo_result(arg), None, order)
        }

        fn unsettled(&self, seq: u32, arg: &str, order: Vec<u64>) -> Value {
            let (tx, _) = tokio::sync::mpsc::unbounded_channel();
            let hash = self.hash(&external_cmd_call(seq, seq, arg, tx));
            synthetic_simple_call(
                &format!("echo#{seq}"),
                &hash,
                json!("unsettled"),
                Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                Some(order),
            )
        }

        fn tape(mut self, lines: &[Value], torn: Option<&str>) -> Self {
            let path = write(self.dir.path(), lines, torn);
            self.inputs.tape.replay =
                Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict recording loads"));
            self
        }

        async fn replay(self) -> Replayed {
            let (_handle, signal) = cancel_pair();
            self.replay_with(&signal).await
        }

        async fn replay_with(self, signal: &CancelSignal) -> Replayed {
            let (outcome, cancelled) = tokio::time::timeout(
                SETTLE,
                self.runner
                    .run_replay(&self.fixture.vm, self.inputs, signal),
            )
            .await
            .expect("strict replay settles");
            assert_eq!(self.executor.shell_calls.load(Ordering::SeqCst), 0);
            Replayed {
                outcome,
                cancelled,
                labels: labels(&self.sink.events),
            }
        }

        /// `run_cancelable` drives the VM without phased run-event publication.
        async fn standalone(self) -> Replayed {
            let (_handle, signal) = cancel_pair();
            let outcome = tokio::time::timeout(
                SETTLE,
                self.runner
                    .run_cancelable(&self.fixture.vm, self.inputs, &signal),
            )
            .await
            .expect("standalone replay settles");
            assert_eq!(self.executor.shell_calls.load(Ordering::SeqCst), 0);
            Replayed {
                outcome,
                cancelled: false,
                labels: labels(&self.sink.events),
            }
        }

        async fn external(self, calls: Vec<ScriptEvent>) -> Replayed {
            let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
            for call in calls {
                events.send(call).expect("queue external event");
            }
            let outcome = tokio::time::timeout(
                SETTLE,
                self.runner
                    .run_with(self.inputs, |_| Ok(ScriptRun::external(incoming))),
            )
            .await
            .expect("external replay settles");
            drop(events);
            assert_eq!(self.executor.shell_calls.load(Ordering::SeqCst), 0);
            Replayed {
                outcome,
                cancelled: false,
                labels: labels(&self.sink.events),
            }
        }
    }

    fn two_calls_around_an_event(vm: &Vm, second: &str) -> Vec<Value> {
        vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            drain(Some(2)),
            vm.echo(2, second, Some(vec![3, 4])),
        ]
    }

    fn two_calls_then_an_event(vm: &Vm) -> Vec<Value> {
        vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            vm.echo(2, "b", Some(vec![2, 3])),
            drain(Some(4)),
        ]
    }

    fn cmd_node(finished: bool) -> Event {
        let (run_id, node_id, node_kind) = ("run_test".into(), "cmd#1".into(), "cmd".into());
        if finished {
            Event::NodeFinished {
                run_id,
                node_id,
                node_kind,
                metadata: CallMetadata::default(),
                ok: true,
                failure: None,
            }
        } else {
            Event::NodeStarted {
                run_id,
                node_id,
                node_kind,
                metadata: CallMetadata::default(),
            }
        }
    }

    #[tokio::test]
    async fn recorder_positions_a_drain_run_event() {
        use super::super::tape::FinishedCall;

        let dir = tmp();
        let path = dir.path().join("positions.ndjson");
        let recorder = tests::test_recorder(&path, Arc::new(InMemorySink::new())).await;
        recorder
            .record(Event::RunStarted {
                run_id: "run_test".into(),
                orno_version: "test".into(),
            })
            .await;
        recorder.record(cmd_node(false)).await;
        recorder
            .record(Event::McpServerStarting {
                run_id: "run_test".into(),
                server: "probe".into(),
                transport: "stdio".into(),
            })
            .await;
        recorder.record(cmd_node(true)).await;
        recorder.complete(FinishedCall {
            node_id: "cmd#1".into(),
            metadata: CallMetadata::default(),
            request_hash: "h".into(),
            failure: None,
            result: CallResult::Resolved(json!(null)),
            usage: CallUsage::default(),
            terminal_succeeded: false,
        });
        recorder
            .record(Event::RunFinished {
                run_id: "run_test".into(),
                ok: true,
                failed_nodes: Vec::new(),
                output: None,
                error: None,
                kept_worktrees: Vec::new(),
                usage: RunUsage::default(),
            })
            .await;
        recorder.finish().await.expect("write tape");

        let lines = crate::util::read_tape::<Value>(&path).expect("read tape");
        let event = lines
            .iter()
            .find(|line| line["type"] == "run_event")
            .expect("run event line");
        assert_eq!(event["phase"], "drain");
        assert_eq!(event["position"], 1);
        let call = lines
            .iter()
            .find(|line| line["type"] == "call")
            .expect("call line");
        assert_eq!(call["order"], json!([0, 2]));
    }

    #[tokio::test]
    async fn strict_replay_places_a_mid_run_event_between_calls() {
        let vm = Vm::new(TWO);
        let lines = two_calls_around_an_event(&vm, "b");

        let done = vm.tape(&lines, None).replay().await;

        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(
            done.labels,
            [
                "run started",
                "echo#1 started",
                "echo#1 finished",
                "probe starting",
                "echo#2 started",
                "echo#2 finished",
                "run finished",
            ]
        );
    }

    #[tokio::test]
    async fn mid_run_event_publishes_before_the_finish_it_precedes() {
        let vm = Vm::new(
            "const [a, b] = await Promise.all([ctx.cmd.echo([\"a\"]), ctx.cmd.echo([\"b\"])]);\n\
             return [a.stdout, b.stdout];",
        );
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 2])),
            vm.echo(2, "b", Some(vec![1, 4])),
            drain(Some(3)),
        ];

        let done = vm.tape(&lines, None).replay().await;

        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(done.outcome.output, Some(json!(["a", "b"])));
        assert_eq!(
            done.labels,
            [
                "run started",
                "echo#1 started",
                "echo#2 started",
                "echo#1 finished",
                "probe starting",
                "echo#2 finished",
                "run finished",
            ]
        );
    }

    #[tokio::test]
    async fn standalone_replay_drops_mid_run_events_and_still_completes() {
        let vm = Vm::new(TWO);
        let lines = two_calls_around_an_event(&vm, "b");

        let done = vm.tape(&lines, None).standalone().await;

        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(
            done.labels,
            [
                "run started",
                "echo#1 started",
                "echo#1 finished",
                "echo#2 started",
                "echo#2 finished",
                "run finished",
            ]
        );
    }

    #[tokio::test]
    async fn early_miss_never_publishes_a_later_mid_run_event() {
        let vm = Vm::new(&TWO.replacen("[\"a\"]", "[\"changed\"]", 1));
        let lines = two_calls_around_an_event(&vm, "b");

        let done = vm.tape(&lines, None).replay().await;

        done.assert_miss("echo#1", None);
        assert!(!done.has("probe starting"), "{:?}", done.labels);
    }

    #[tokio::test]
    async fn miss_after_a_started_call_never_publishes_a_later_mid_run_event() {
        let vm = Vm::new(
            "return await Promise.all([ctx.cmd.echo([\"a\"]), ctx.cmd.echo([\"changed\"])]);",
        );
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 2])),
            vm.echo(2, "b", Some(vec![1, 4])),
            drain(Some(3)),
        ];

        let done = vm.tape(&lines, None).replay().await;

        done.assert_miss("echo#2", None);
        assert!(done.has("echo#1 cancelled"), "{:?}", done.labels);
        assert!(!done.has("probe starting"), "{:?}", done.labels);
    }

    #[tokio::test]
    async fn trailing_event_publishes_after_a_complete_replay() {
        let vm = Vm::new(TWO);
        let lines = two_calls_then_an_event(&vm);
        let vm = vm.tape(&lines, None);
        let tape = vm.inputs.tape.replay.as_ref().expect("loaded tape");
        assert_eq!(tape.run_events(TapePhase::Drain).count(), 1);

        let done = vm.replay().await;

        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(
            done.labels,
            [
                "run started",
                "echo#1 started",
                "echo#1 finished",
                "echo#2 started",
                "echo#2 finished",
                "probe starting",
                "run finished",
            ]
        );
    }

    #[tokio::test]
    async fn trailing_event_is_withheld_after_a_second_call_miss() {
        let vm = Vm::new(&TWO.replacen("[\"b\"]", "[\"changed\"]", 1));
        let lines = two_calls_then_an_event(&vm);

        let done = vm.tape(&lines, None).replay().await;

        done.assert_miss("echo#2", None);
        assert!(!done.has("probe starting"), "{:?}", done.labels);
    }

    #[tokio::test]
    async fn trailing_event_is_withheld_after_a_script_error_with_unused_calls() {
        let vm = Vm::new("await ctx.cmd.echo([\"a\"]); throw new Error(\"boom\");");
        let lines = two_calls_then_an_event(&vm);

        let done = vm.tape(&lines, None).replay().await;

        assert!(
            matches!(&done.outcome.error, Some(RunFailure::Exception { message, .. })
                if message.contains("boom")),
            "{:?}",
            done.outcome
        );
        assert!(!done.has("probe starting"), "{:?}", done.labels);
    }

    #[tokio::test]
    async fn local_cancel_after_every_recorded_finish_withholds_the_trailing_event() {
        let vm = Vm::new(
            "await ctx.cmd.echo([\"a\"]); await ctx.cmd.echo([\"b\"]); await new Promise(() => {});",
        );
        let lines = two_calls_then_an_event(&vm);
        let vm = vm.tape(&lines, None);
        let (handle, signal) = cancel_pair();
        vm.sink.cancel_after("echo#2", handle);

        let done = vm.replay_with(&signal).await;

        assert!(done.cancelled, "{:?}", done.outcome);
        assert!(done.interrupted(), "{:?}", done.outcome);
        assert!(done.has("echo#1 finished"), "{:?}", done.labels);
        assert!(done.has("echo#2 finished"), "{:?}", done.labels);
        assert!(!done.has("probe starting"), "{:?}", done.labels);
        assert_eq!(done.labels.last().map(String::as_str), Some("run finished"));
    }

    /// The `strict_exact_run_event` tape with a managed VM in place of the external host.
    fn reached_fifo_tape(vm: &Vm) -> Vec<Value> {
        let (tx, _) = tokio::sync::mpsc::unbounded_channel();
        let cutoff = external_agent_call(1, PRIVATE_FIRST, 1, "cutoff", tx.clone());
        let queued = external_cmd_call(3, 2, "queue", tx);
        let cutoff_id = cutoff.node_id();
        vec![
            vm.echo(1, "probe", Some(vec![1, 2])),
            drain(Some(3)),
            synthetic_call_line(SyntheticCallSpec {
                node_id: &cutoff_id,
                request_hash: &vm.hash(&cutoff),
                result: json!("unsettled"),
                failure: Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                usage: CallUsage::default(),
                events: vec![Event::LlmRequestStarted {
                    run_id: ADMISSION_RUN.into(),
                    node_id: cutoff_id.clone(),
                    provider: "fixture".into(),
                    model: "fixture".into(),
                    prompt_excerpt: "cutoff".into(),
                    system_excerpt: None,
                    effort: None,
                }],
                order: Some(vec![0, 4, 5]),
            }),
            json!({
                "type": "interrupted", "stage": "after_script", "run_started": true,
                "queued": [QueuedCall::new("echo#2", vm.hash(&queued))],
            }),
        ]
    }

    fn reached_fifo_vm() -> Vm {
        Vm::new(&format!(
            "void ctx.agent.{PRIVATE_FIRST}('cutoff');\n\
             const reply = await ctx.cmd.echo(['probe']);\n\
             void ctx.cmd.echo(['queue']);\n\
             return reply.stdout;"
        ))
    }

    #[tokio::test]
    async fn reached_fifo_publishes_the_run_event_without_a_cancel() {
        let vm = reached_fifo_vm();
        let lines = reached_fifo_tape(&vm);

        let done = vm.tape(&lines, None).replay().await;

        assert!(!done.cancelled, "{:?}", done.outcome);
        assert!(done.interrupted(), "{:?}", done.outcome);
        let at = |label: &str| {
            done.labels
                .iter()
                .position(|seen| seen == label)
                .unwrap_or_else(|| panic!("{label} missing: {:?}", done.labels))
        };
        assert!(
            at("echo#1 finished") < at("probe starting"),
            "{:?}",
            done.labels
        );
        assert!(
            at("probe starting") < at(&format!("{PRIVATE_FIRST}#1 cancelled")),
            "{:?}",
            done.labels
        );
    }

    #[tokio::test]
    async fn cancel_signal_at_the_reached_fifo_withholds_the_run_event() {
        let vm = reached_fifo_vm();
        let lines = reached_fifo_tape(&vm);
        let vm = vm.tape(&lines, None);
        let (handle, signal) = cancel_pair();
        vm.sink.cancel_after("echo#1", handle);

        let done = vm.replay_with(&signal).await;

        assert!(done.cancelled, "{:?}", done.outcome);
        assert!(done.interrupted(), "{:?}", done.outcome);
        assert!(
            done.has(&format!("{PRIVATE_FIRST}#1 cancelled")),
            "{:?}",
            done.labels
        );
        assert!(!done.has("probe starting"), "{:?}", done.labels);
    }

    #[tokio::test]
    async fn unproven_cutoff_never_publishes_a_head_run_event() {
        let vm = Vm::new(ONE);
        let lines = vec![
            drain(Some(0)),
            vm.unsettled(1, "a", vec![1, 2]),
            json!({ "type": "interrupted", "stage": "during_script", "run_started": true }),
        ];

        let done = vm
            .tape(&lines, None)
            .external(vec![ScriptEvent::Finished(Ok(None))])
            .await;

        done.assert_miss("<run>", None);
        assert!(!done.has("probe starting"), "{:?}", done.labels);
        assert!(!done.has("echo#1 started"), "{:?}", done.labels);
    }

    fn before_script_shutdown() -> Vec<Value> {
        vec![
            event_line("drain", Some(0), &mcp("mcp_server_shutting_down", "probe")),
            event_line("drain", Some(1), &mcp("mcp_server_exited", "probe")),
            json!({ "type": "interrupted", "stage": "before_script", "run_started": true }),
        ]
    }

    #[tokio::test]
    async fn before_script_started_tape_publishes_its_shutdown_events() {
        let done = Vm::new(ONE)
            .tape(&before_script_shutdown(), None)
            .replay()
            .await;

        assert!(done.interrupted(), "{:?}", done.outcome);
        assert_eq!(
            done.labels,
            [
                "run started",
                "probe shutting down",
                "probe exited",
                "run finished"
            ]
        );
    }

    #[test]
    fn before_script_and_call_less_tapes_are_not_exempt_from_gaps() {
        let before_script = [
            event_line("drain", Some(0), &mcp("mcp_server_shutting_down", "probe")),
            event_line("drain", Some(2), &mcp("mcp_server_exited", "probe")),
            json!({ "type": "interrupted", "stage": "before_script", "run_started": true }),
        ];
        let refusal = strict_refusal(&before_script, None);
        assert!(refusal.contains("position 1 is missing"), "{refusal}");
        assert_masked(&refusal);

        let call_less = [drain(Some(1))];
        let refusal = strict_refusal(&call_less, None);
        assert!(refusal.contains("position 0 is missing"), "{refusal}");
        assert_masked(&refusal);
    }

    #[tokio::test]
    async fn prestart_cancel_withholds_before_script_shutdown_events() {
        let vm = Vm::new(ONE).tape(&before_script_shutdown(), None);
        let (handle, signal) = cancel_pair();
        handle.cancel();

        let done = vm.replay_with(&signal).await;

        assert!(done.interrupted(), "{:?}", done.outcome);
        assert_eq!(done.labels, ["run started", "run finished"]);
    }

    #[test]
    fn unpositioned_drain_event_is_refused() {
        let lines = [call("cmd#1", Some(vec![0, 1])), drain(None)];
        let refusal = strict_refusal(&lines, None);
        assert!(
            refusal.contains("a shutdown event has no position"),
            "{refusal}"
        );
        assert_masked(&refusal);
    }

    #[test]
    fn unpositioned_before_and_after_events_still_load_strictly() {
        let lines = [
            event_line("before", None, &starting("probe")),
            call("cmd#1", Some(vec![0, 1])),
            event_line("after", None, &starting("probe")),
        ];
        let tape = load(&lines, None, OnMiss::Fail);
        assert_eq!(tape.run_events(TapePhase::Before).count(), 1);
        assert_eq!(tape.run_events(TapePhase::After).count(), 1);
    }

    #[test]
    fn positioned_event_outside_drain_is_refused() {
        let lines = [
            event_line("before", Some(0), &starting("probe")),
            call("cmd#1", Some(vec![1, 2])),
        ];
        let refusal = strict_refusal(&lines, None);
        assert!(
            refusal.contains("a positioned event is outside the shutdown phase"),
            "{refusal}"
        );
    }

    #[test]
    fn duplicate_position_is_refused() {
        let beside = [call("cmd#1", Some(vec![0, 1])), drain(Some(1))];
        assert!(strict_refusal(&beside, None).contains("position 1 is used twice"));

        let twice = [
            call("cmd#1", Some(vec![0, 1])),
            drain(Some(2)),
            drain(Some(2)),
        ];
        assert!(strict_refusal(&twice, None).contains("position 2 is used twice"));
    }

    #[test]
    fn event_order_gap_is_refused() {
        let between = [
            call("cmd#1", Some(vec![0, 1])),
            drain(Some(3)),
            call("cmd#2", Some(vec![4, 5])),
        ];
        let refusal = strict_refusal(&between, None);
        assert!(refusal.contains("position 2 is missing"), "{refusal}");
        assert_masked(&refusal);

        let trailing = [
            call("cmd#1", Some(vec![0, 1])),
            call("cmd#2", Some(vec![2, 3])),
            drain(Some(5)),
        ];
        let refusal = strict_refusal(&trailing, None);
        assert!(refusal.contains("position 4 is missing"), "{refusal}");
        assert_masked(&refusal);
    }

    #[tokio::test]
    async fn orderless_calls_follow_the_position_invariant() {
        let vm = Vm::new(TWO);
        let orderless = vec![vm.echo(1, "a", None), vm.echo(2, "b", None)];
        let mut tape = load(&orderless, None, OnMiss::Fail);
        assert!(tape.take_publications().is_empty());
        let done = vm.tape(&orderless, None).replay().await;
        assert!(done.outcome.ok, "{:?}", done.outcome);

        let vm = Vm::new(TWO);
        let mut control = vec![vm.echo(1, "a", None), vm.echo(2, "b", None)];
        control.push(event_line(
            "drain",
            Some(0),
            &mcp("mcp_server_shutting_down", "probe"),
        ));
        control.push(event_line(
            "drain",
            Some(1),
            &mcp("mcp_server_exited", "probe"),
        ));
        let drained: Vec<_> = load(&control, None, OnMiss::Fail)
            .run_events(TapePhase::Drain)
            .map(|event| serde_json::to_value(event).expect("event JSON")["type"].clone())
            .collect();
        assert_eq!(
            drained,
            [
                json!("mcp_server_shutting_down"),
                json!("mcp_server_exited")
            ]
        );
        let done = vm.tape(&control, None).replay().await;
        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(
            done.labels,
            [
                "run started",
                "echo#1 started",
                "echo#1 finished",
                "echo#2 started",
                "echo#2 finished",
                "probe shutting down",
                "probe exited",
                "run finished",
            ]
        );

        let calls = [call("cmd#1", None), call("cmd#2", None)];
        for (positions, expected) in [
            ([4, 5], "position 0 is missing"),
            ([0, 2], "position 1 is missing"),
            ([0, 0], "position 0 is used twice"),
        ] {
            let mut lines = calls.to_vec();
            lines.extend(positions.map(|position| drain(Some(position))));
            let refusal = strict_refusal(&lines, None);
            assert!(refusal.contains(expected), "{refusal}");
            assert_masked(&refusal);
        }
    }

    #[tokio::test]
    async fn orderless_calls_withhold_positioned_events() {
        let vm = Vm::new(TWO);
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            drain(Some(2)),
            vm.echo(2, "b", None),
        ];
        for on_miss in [OnMiss::Fail, OnMiss::GoLive] {
            let tape = load(&lines, None, on_miss);
            assert_eq!(tape.run_events(TapePhase::Drain).count(), 0, "{on_miss:?}");
        }

        let done = vm.tape(&lines, None).replay().await;

        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(
            done.labels,
            [
                "run started",
                "echo#1 started",
                "echo#1 finished",
                "echo#2 started",
                "echo#2 finished",
                "run finished",
            ]
        );
    }

    #[test]
    fn malformed_call_order_withholds_positioned_events() {
        let lines = [
            call("cmd#1", Some(vec![0])),
            drain(Some(1)),
            call("cmd#2", Some(vec![2, 3])),
        ];
        let tape = load(&lines, None, OnMiss::Fail);
        assert_eq!(tape.unused(), 2);
        assert_eq!(tape.run_events(TapePhase::Drain).count(), 0);
    }

    /// Collects the `withheld` field of each warning.
    struct Withheld(Arc<std::sync::Mutex<Vec<u64>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Withheld {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() != tracing::Level::WARN {
                return;
            }
            let mut count = None;
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    if field.name() == "withheld" {
                        count = format!("{value:?}").parse().ok();
                    }
                },
            );
            if let Some(count) = count {
                self.0.lock().unwrap().push(count);
            }
        }
    }

    fn withheld_warnings(lines: &[Value]) -> Vec<u64> {
        use tracing_subscriber::prelude::*;

        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(Withheld(seen.clone()));
        tracing::subscriber::with_default(subscriber, || load(lines, None, OnMiss::Fail));
        Arc::try_unwrap(seen)
            .expect("the subscriber is dropped")
            .into_inner()
            .expect("warnings lock")
    }

    #[test]
    fn withheld_shutdown_events_are_logged_with_their_count() {
        let partial = [
            call("cmd#1", Some(vec![0, 1])),
            drain(Some(2)),
            drain(Some(3)),
            call("cmd#2", None),
        ];
        assert_eq!(withheld_warnings(&partial), [2]);

        let ordered = [
            call("cmd#1", Some(vec![0, 1])),
            drain(Some(2)),
            call("cmd#2", Some(vec![3, 4])),
        ];
        assert!(withheld_warnings(&ordered).is_empty());
    }

    const TORN_SECOND: &str = "{\"type\":\"call\",\"node_id\":\"echo#2\",\"or";

    #[tokio::test]
    async fn torn_final_call_keeps_complete_entries_and_withholds_trailing_events() {
        let lines_for = |vm: &Vm| vec![vm.echo(1, "a", Some(vec![0, 1])), drain(Some(2))];
        let vm = Vm::new(TWO);
        let tape = load(&lines_for(&vm), Some(TORN_SECOND), OnMiss::Fail);
        assert_eq!(tape.unused(), 1);
        assert_eq!(tape.run_events(TapePhase::Drain).count(), 0);

        let lines = lines_for(&vm);
        let two = vm.tape(&lines, Some(TORN_SECOND)).replay().await;
        two.assert_miss("echo#2", None);
        assert!(!two.has("probe starting"), "{:?}", two.labels);

        let vm = Vm::new(ONE);
        let lines = lines_for(&vm);
        let one = vm.tape(&lines, Some(TORN_SECOND)).replay().await;
        assert!(one.outcome.ok, "{:?}", one.outcome);
        assert!(!one.has("probe starting"), "{:?}", one.labels);
    }

    #[test]
    fn torn_final_call_after_a_retained_gap_is_refused() {
        let lines = [call("echo#2", Some(vec![1, 3])), drain(Some(2))];
        let torn = Some("{\"type\":\"call\",\"node_id\":\"echo#1\",\"or");
        let refusal = strict_refusal(&lines, torn);
        assert!(refusal.contains("position 0 is missing"), "{refusal}");
        assert_masked(&refusal);
        assert_eq!(load(&lines, torn, OnMiss::GoLive).unused(), 1);
    }

    #[rstest::rstest]
    #[case::between_calls(vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", Some(vec![3, 4]))], 2)]
    #[case::before_the_first_call(vec![("cmd#1", Some(vec![1, 2]))], 0)]
    #[case::partial_order(
        vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", None), ("cmd#3", Some(vec![4, 5]))],
        2
    )]
    #[case::malformed_order(vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", Some(vec![5, 3]))], 2)]
    fn call_only_position_gap_is_refused(
        #[case] calls: Vec<(&str, Option<Vec<u64>>)>,
        #[case] missing: u64,
    ) {
        let lines: Vec<_> = calls
            .into_iter()
            .map(|(id, order)| call(id, order))
            .collect();
        let refusal = strict_refusal(&lines, None);
        assert!(
            refusal.contains(&format!("position {missing} is missing")),
            "{refusal}"
        );
        assert_masked(&refusal);
    }

    #[test]
    fn call_only_torn_tail_after_a_retained_gap_is_refused() {
        let lines = [call("cmd#2", Some(vec![1, 2]))];
        let torn = Some("{\"type\":\"call\",\"node_id\":\"cmd#1\",\"or");
        let refusal = strict_refusal(&lines, torn);
        assert!(refusal.contains("position 0 is missing"), "{refusal}");
        assert_eq!(load(&lines, torn, OnMiss::GoLive).unused(), 1);
    }

    #[tokio::test]
    async fn torn_tail_after_a_contiguous_call_prefix_still_replays() {
        let torn = Some("{\"type\":\"call\",\"node_id\":\"echo#3\",\"or");
        let lines_for = |vm: &Vm| {
            vec![
                vm.echo(1, "a", Some(vec![0, 1])),
                vm.echo(2, "b", Some(vec![2, 3])),
            ]
        };
        let vm = Vm::new(TWO);
        let mut tape = load(&lines_for(&vm), torn, OnMiss::Fail);
        assert_eq!(tape.unused(), 2);
        assert_eq!(tape.take_publications().len(), 4);

        let lines = lines_for(&vm);
        let two = vm.tape(&lines, torn).replay().await;
        assert!(two.outcome.ok, "{:?}", two.outcome);

        let vm = Vm::new(THREE);
        let lines = lines_for(&vm);
        let three = vm.tape(&lines, torn).replay().await;
        three.assert_miss("echo#3", None);
        assert!(three.has("echo#2 finished"), "{:?}", three.labels);
    }

    #[tokio::test]
    async fn a_gapped_recording_resumes_live_from_the_gap() {
        let make = || script(&spec_json(&budget(8, 30)), LOOP);
        let dir = tmp();
        let full = dir.path().join("full.ndjson");
        let recorded = record(&make(), FakeTransport::echo(), &full).await;
        assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
        let all = entries(&full);
        let second = all
            .iter()
            .find(|line| line["node_id"] == "lens#2")
            .expect("second call");
        let gap = second["order"][0].as_u64().expect("start position");
        let kept: Vec<_> = all
            .iter()
            .filter(|line| line["node_id"] != "lens#2")
            .cloned()
            .collect();
        let gapped = dir.path().join("gapped.ndjson");
        write_tape_entries(&kept, &gapped);

        let err = ReplayTape::load(&gapped, OnMiss::Fail).expect_err("a gap is refused");
        assert!(
            err.to_string()
                .contains(&format!("position {gap} is missing")),
            "{err}"
        );

        let transport = FakeTransport::echo();
        let out = dir.path().join("out.ndjson");
        let setup = TapeSetup {
            record_to: Some(out.clone()),
            replay: Some(ReplayTape::load(&gapped, OnMiss::GoLive).expect("resume loads it")),
            ..TapeSetup::default()
        };
        let resumed = run_script_with(&make(), transport.clone(), 1, setup).await;
        assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
        assert_eq!(transport.prompts().len(), 2, "lens#2 and lens#3 run live");
        let ids: Vec<_> = entries(&out)
            .iter()
            .filter_map(|line| line["node_id"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(ids, ["lens#1", "lens#2", "lens#3"]);

        let silent = FakeTransport::new(|_| panic!("strict replay reached the model"));
        let again = replay(&make(), silent.clone(), &out, OnMiss::Fail).await;
        assert!(again.outcome.ok, "{:?}", again.outcome);
        assert!(silent.prompts().is_empty());
    }

    #[tokio::test]
    async fn cleared_schedule_withholds_positioned_events() {
        let vm = Vm::new(TWO);
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            drain(Some(2)),
            vm.unsettled(2, "b", vec![3, 4]),
            json!({
                "type": "interrupted", "stage": "after_script", "run_started": false,
                "queued": [QueuedCall::new("echo#3", "h".into())],
            }),
        ];

        let done = vm.tape(&lines, None).external(Vec::new()).await;

        done.assert_miss(
            "<run>",
            Some("the recording cannot establish the call order for queued replay"),
        );
        assert!(!done.has("probe starting"), "{:?}", done.labels);
    }

    #[test]
    fn resume_load_drops_recorded_run_events() {
        let lines = [
            event_line("before", None, &starting("first")),
            call("cmd#1", Some(vec![0, 1])),
            event_line("drain", Some(2), &starting("mid")),
            call("cmd#2", Some(vec![3, 4])),
            event_line("drain", Some(5), &mcp("mcp_server_exited", "tail")),
            event_line("after", None, &starting("last")),
        ];

        let resume = load(&lines, None, OnMiss::GoLive);
        for phase in [TapePhase::Before, TapePhase::Drain, TapePhase::After] {
            assert_eq!(resume.run_events(phase).count(), 0, "{phase:?}");
        }

        let strict = load(&lines, None, OnMiss::Fail);
        assert_eq!(strict.run_events(TapePhase::Before).count(), 1);
        assert_eq!(strict.run_events(TapePhase::After).count(), 1);
        let drained: Vec<_> = strict.run_events(TapePhase::Drain).collect();
        assert!(
            matches!(drained.as_slice(), [Event::McpServerExited { server, .. }] if server == "tail"),
            "{drained:?}"
        );
    }

    #[tokio::test]
    async fn strict_replay_with_unused_calls_is_a_replay_miss() {
        let vm = Vm::new(ONE);
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            vm.echo(2, "b", Some(vec![2, 3])),
        ];

        let done = vm.tape(&lines, None).replay().await;

        done.assert_miss("<run>", Some(UNUSED));
        assert_eq!(
            done.labels,
            [
                "run started",
                "echo#1 started",
                "echo#1 finished",
                "run finished"
            ]
        );
    }

    #[tokio::test]
    async fn strict_replay_script_error_with_unused_calls_keeps_the_exception() {
        let vm = Vm::new("await ctx.cmd.echo([\"a\"]); throw new Error(\"boom\");");
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            vm.echo(2, "b", Some(vec![2, 3])),
        ];

        let done = vm.tape(&lines, None).replay().await;

        assert!(
            matches!(&done.outcome.error, Some(RunFailure::Exception { message, .. })
                if message.contains("boom")),
            "{:?}",
            done.outcome
        );
    }

    #[tokio::test]
    async fn strict_replay_unawaited_started_call_is_not_unused() {
        let vm = Vm::new("ctx.cmd.echo([\"a\"]); return \"early\";");
        let lines = vec![vm.echo(1, "a", Some(vec![0, 1]))];

        let done = vm.tape(&lines, None).replay().await;

        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(done.outcome.output, Some(json!("early")));
        let echo: Vec<_> = done
            .labels
            .iter()
            .filter(|label| label.starts_with("echo#1"))
            .collect();
        assert_eq!(echo, ["echo#1 started", "echo#1 finished"]);
    }

    #[tokio::test]
    async fn two_call_tape_consumed_completes() {
        let vm = Vm::new(TWO);
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            vm.echo(2, "b", Some(vec![2, 3])),
        ];

        let done = vm.tape(&lines, None).replay().await;

        assert!(done.outcome.ok, "{:?}", done.outcome);
        assert_eq!(done.outcome.output, Some(json!(["a", "b"])));
    }

    #[tokio::test]
    async fn before_script_tape_with_unconsumed_calls_withholds_its_shutdown_events() {
        let marker =
            json!({ "type": "interrupted", "stage": "before_script", "run_started": true });
        let vm = Vm::new(ONE);
        let lines = vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            event_line("drain", Some(2), &mcp("mcp_server_exited", "probe")),
            marker.clone(),
        ];

        let done = vm.tape(&lines, None).replay().await;

        assert!(!done.has("probe exited"), "{:?}", done.labels);
        assert_eq!(done.labels, ["run started", "run finished"]);

        // The same event and marker without a recorded call still publish.
        let control = [
            event_line("drain", Some(0), &mcp("mcp_server_exited", "probe")),
            marker,
        ];
        let done = Vm::new(ONE).tape(&control, None).replay().await;
        assert!(done.interrupted(), "{:?}", done.outcome);
        assert_eq!(done.labels, ["run started", "probe exited", "run finished"]);
    }

    #[test]
    fn shared_call_position_beside_shutdown_events_is_refused() {
        for (orders, expected) in [
            ([vec![0, 2], vec![1, 2]], "position 2 is used twice"),
            ([vec![0, 1], vec![0, 2]], "position 0 is used twice"),
        ] {
            let [first, second] = orders;
            let calls = [call("cmd#1", Some(first)), call("cmd#2", Some(second))];
            let mut lines = calls.to_vec();
            lines.push(drain(Some(3)));

            let refusal = strict_refusal(&lines, None);
            assert!(refusal.contains(expected), "{refusal}");
            assert_masked(&refusal);

            // Without shutdown events the shared position keeps loading strictly.
            assert_eq!(load(&calls, None, OnMiss::Fail).unused(), 2, "{expected}");
            assert_eq!(load(&lines, None, OnMiss::GoLive).unused(), 2, "{expected}");
        }
    }

    /// One distinct call, then the same request twice.
    const SAME_TWICE: &str = "const out = [];\n\
        for (const p of [\"one\", \"same\", \"same\"]) out.push((await ctx.agent.lens(p)).text);\n\
        return out;";

    /// Answers `<label> <n>` for the n-th request, so every answer names its source.
    fn numbered(label: &'static str) -> Arc<FakeTransport> {
        let count = AtomicUsize::new(0);
        FakeTransport::new(move |_| {
            let n = count.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(text_reply(&format!("{label} {n}")))
        })
    }

    fn same_twice() -> Script {
        script(&spec_json(&budget(8, 30)), SAME_TWICE)
    }

    /// The recorded lines of `SAME_TWICE`, after checking that only the later two share a hash.
    async fn same_twice_recording(dir: &Path) -> Vec<Value> {
        let full = dir.join("full.ndjson");
        let recorded = record(&same_twice(), numbered("recorded"), &full).await;
        assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
        assert_eq!(
            recorded.outcome.output,
            Some(json!(["recorded 1", "recorded 2", "recorded 3"]))
        );
        let all = entries(&full);
        let hash = |id: &str| {
            all.iter()
                .find(|line| line["node_id"] == id)
                .unwrap_or_else(|| panic!("{id} recorded"))["request_hash"]
                .clone()
        };
        assert_eq!(hash("lens#2"), hash("lens#3"));
        assert_ne!(hash("lens#1"), hash("lens#2"));
        all
    }

    /// Resume `SAME_TWICE` from `all` minus `dropped`; returns the run, the live transport and the new ids.
    async fn resume_without(
        all: &[Value],
        dropped: &str,
        dir: &Path,
    ) -> (Finished, Arc<FakeTransport>, Vec<String>) {
        let kept: Vec<_> = all
            .iter()
            .filter(|line| line["node_id"] != dropped)
            .cloned()
            .collect();
        let source = dir.join(format!("without-{dropped}.ndjson"));
        write_tape_entries(&kept, &source);
        let out = dir.join(format!("resumed-{dropped}.ndjson"));
        let live = numbered("live");
        let setup = TapeSetup {
            record_to: Some(out.clone()),
            replay: Some(ReplayTape::load(&source, OnMiss::GoLive).expect("resume loads it")),
            ..TapeSetup::default()
        };
        let resumed = run_script_with(&same_twice(), live.clone(), 1, setup).await;
        let ids = entries(&out)
            .iter()
            .filter_map(|line| line["node_id"].as_str().map(str::to_owned))
            .collect();
        (resumed, live, ids)
    }

    #[tokio::test]
    async fn resume_runs_live_from_a_missing_call_despite_a_later_equal_request() {
        let dir = tmp();
        let all = same_twice_recording(dir.path()).await;

        let (resumed, live, ids) = resume_without(&all, "lens#2", dir.path()).await;

        assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
        // lens#1 is reused; lens#2 and lens#3 both run live, in that order.
        assert_eq!(
            resumed.outcome.output,
            Some(json!(["recorded 1", "live 1", "live 2"]))
        );
        assert_eq!(live.prompts(), ["same", "same"]);
        assert_eq!(ids, ["lens#1", "lens#2", "lens#3"]);
    }

    #[tokio::test]
    async fn equal_requests_replay_and_resume_in_their_own_slots() {
        let dir = tmp();
        let all = same_twice_recording(dir.path()).await;
        let full = dir.path().join("full.ndjson");

        let silent = FakeTransport::new(|_| panic!("strict replay reached the model"));
        let strict = replay(&same_twice(), silent.clone(), &full, OnMiss::Fail).await;
        assert!(strict.outcome.ok, "{:?}", strict.outcome);
        assert_eq!(
            strict.outcome.output,
            Some(json!(["recorded 1", "recorded 2", "recorded 3"]))
        );
        assert!(silent.prompts().is_empty());

        let (resumed, live, ids) = resume_without(&all, "lens#3", dir.path()).await;
        assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
        assert_eq!(
            resumed.outcome.output,
            Some(json!(["recorded 1", "recorded 2", "live 1"]))
        );
        assert_eq!(live.prompts(), ["same"]);
        assert_eq!(ids, ["lens#1", "lens#2", "lens#3"]);
    }

    /// Two concurrent requests, then one more; each answer names its request.
    const PAIR_THEN_LAST: &str = "const [x, y] = await Promise.all([ctx.agent.lens(\"x\"), ctx.agent.lens(\"y\")]);\n\
        const z = await ctx.agent.lens(\"z\");\n\
        return [x.text, y.text, z.text];";
    /// `PAIR_THEN_LAST` edited to start the pair in the other order; resume does not pin the script.
    const SWAPPED_PAIR_THEN_LAST: &str = "const [y, x] = await Promise.all([ctx.agent.lens(\"y\"), ctx.agent.lens(\"x\")]);\n\
        const z = await ctx.agent.lens(\"z\");\n\
        return [x.text, y.text, z.text];";
    /// The pair, then `x` twice more, so a later id shares the first call's request.
    const PAIR_THEN_TWO_X: &str = "const [x, y] = await Promise.all([ctx.agent.lens(\"x\"), ctx.agent.lens(\"y\")]);\n\
        const third = await ctx.agent.lens(\"x\");\n\
        const fourth = await ctx.agent.lens(\"x\");\n\
        return [x.text, y.text, third.text, fourth.text];";
    const SWAPPED_PAIR_THEN_TWO_X: &str = "const [y, x] = await Promise.all([ctx.agent.lens(\"y\"), ctx.agent.lens(\"x\")]);\n\
        const third = await ctx.agent.lens(\"x\");\n\
        const fourth = await ctx.agent.lens(\"x\");\n\
        return [x.text, y.text, third.text, fourth.text];";

    fn agent_script(body: &str) -> Script {
        script(&spec_json(&budget(8, 30)), body)
    }

    fn recorded_hash(lines: &[Value], id: &str) -> Value {
        lines
            .iter()
            .find(|line| line["node_id"] == id)
            .unwrap_or_else(|| panic!("{id} recorded"))["request_hash"]
            .clone()
    }

    /// Record `body` live; returns its lines after checking that `lens#1` and `lens#2` differ.
    async fn record_pair(body: &str, dir: &Path, expected: Value) -> Vec<Value> {
        let full = dir.join("full.ndjson");
        let recorded = record(&agent_script(body), numbered("recorded"), &full).await;
        assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
        assert_eq!(recorded.outcome.output, Some(expected));
        let all = entries(&full);
        assert_ne!(recorded_hash(&all, "lens#1"), recorded_hash(&all, "lens#2"));
        all
    }

    /// Resume `body` from `kept`; returns the run, the live transport and the new recording.
    async fn resume_edited(
        kept: &[Value],
        body: &str,
        dir: &Path,
    ) -> (Finished, Arc<FakeTransport>, Vec<Value>) {
        let source = dir.join("source.ndjson");
        write_tape_entries(kept, &source);
        let out = dir.join("resumed.ndjson");
        let live = numbered("live");
        let setup = TapeSetup {
            record_to: Some(out.clone()),
            replay: Some(ReplayTape::load(&source, OnMiss::GoLive).expect("resume loads it")),
            ..TapeSetup::default()
        };
        let resumed = run_script_with(&agent_script(body), live.clone(), 1, setup).await;
        (resumed, live, entries(&out))
    }

    fn call_ids(lines: &[Value]) -> Vec<String> {
        lines
            .iter()
            .filter_map(|line| line["node_id"].as_str().map(str::to_owned))
            .collect()
    }

    #[tokio::test]
    async fn resume_reuses_a_swapped_pair_and_the_call_after_it() {
        let dir = tmp();
        let all = record_pair(
            PAIR_THEN_LAST,
            dir.path(),
            json!(["recorded 1", "recorded 2", "recorded 3"]),
        )
        .await;

        let (resumed, live, out) = resume_edited(&all, SWAPPED_PAIR_THEN_LAST, dir.path()).await;

        assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
        // y now starts as lens#1 and borrows lens#2; x then finds its own id already used.
        assert_eq!(
            resumed.outcome.output,
            Some(json!(["recorded 1", "recorded 2", "recorded 3"]))
        );
        assert!(live.prompts().is_empty(), "{:?}", live.prompts());
        assert_eq!(call_ids(&out), ["lens#1", "lens#2", "lens#3"]);
        assert_eq!(recorded_hash(&out, "lens#1"), recorded_hash(&all, "lens#2"));
        assert_eq!(recorded_hash(&out, "lens#2"), recorded_hash(&all, "lens#1"));
        assert_eq!(recorded_hash(&out, "lens#3"), recorded_hash(&all, "lens#3"));
    }

    #[tokio::test]
    async fn resume_after_a_swapped_pair_runs_a_dropped_id_live_despite_an_equal_request() {
        let dir = tmp();
        let all = record_pair(
            PAIR_THEN_TWO_X,
            dir.path(),
            json!(["recorded 1", "recorded 2", "recorded 3", "recorded 4"]),
        )
        .await;
        assert_eq!(recorded_hash(&all, "lens#1"), recorded_hash(&all, "lens#3"));
        assert_eq!(recorded_hash(&all, "lens#1"), recorded_hash(&all, "lens#4"));
        let kept: Vec<_> = all
            .iter()
            .filter(|line| line["node_id"] != "lens#3")
            .cloned()
            .collect();

        let (resumed, live, out) = resume_edited(&kept, SWAPPED_PAIR_THEN_TWO_X, dir.path()).await;

        assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
        // The pair is reused; lens#3 was never recorded, so it and lens#4 run live
        // even though the unused lens#4 entry has the same request.
        assert_eq!(
            resumed.outcome.output,
            Some(json!(["recorded 1", "recorded 2", "live 1", "live 2"]))
        );
        assert_eq!(live.prompts(), ["x", "x"]);
        assert_eq!(call_ids(&out), ["lens#1", "lens#2", "lens#3", "lens#4"]);
    }

    #[tokio::test]
    async fn host_deadline_after_every_recorded_finish_withholds_the_trailing_event() {
        let mut vm = Vm::new(
            "await ctx.cmd.echo([\"a\"]); await ctx.cmd.echo([\"b\"]); await new Promise(() => {});",
        );
        let lines = two_calls_then_an_event(&vm);
        // One second of the plan's 30 s remains; the script then blocks until the host timer fires.
        vm.inputs.started_at = Instant::now()
            .checked_sub(Duration::from_secs(29))
            .expect("monotonic clock is past 29 s");
        let vm = vm.tape(&lines, None);
        // The driver timer is the only deadline source: the VM watchdog's timeout is held.
        let probe = Arc::new(DeadlineProbe {
            run: DeadlineRun::AwaitProbe,
            source: DeadlineWinner::Driver,
            cancel_at_deadline: None,
            trace: std::sync::Mutex::new(DeadlineTrace::default()),
        });

        let done = REPLAY_DEADLINE_PROBE
            .scope(Arc::clone(&probe), vm.replay())
            .await;

        let trace = probe.trace.lock().unwrap();
        assert_eq!(trace.sent_replies, ["echo#1", "echo#2"]);
        assert_eq!(trace.candidates, [DeadlineWinner::Driver]);
        assert_eq!(trace.selected, [DeadlineWinner::Driver]);
        assert!(!done.cancelled, "{:?}", done.outcome);
        assert!(
            matches!(
                done.outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::WallClock
                })
            ),
            "{:?}",
            done.outcome
        );
        assert!(done.has("echo#1 finished"), "{:?}", done.labels);
        assert!(done.has("echo#2 finished"), "{:?}", done.labels);
        assert!(!done.has("probe starting"), "{:?}", done.labels);
        assert_eq!(done.labels.last().map(String::as_str), Some("run finished"));
    }

    const CUSTOM: &str = "custom/fixture#1";

    /// Holds one call's start publication until `hold_until`, when set.
    #[derive(Default)]
    struct LateStartSink {
        events: InMemorySink,
        hold_until: std::sync::OnceLock<Instant>,
    }

    #[async_trait::async_trait]
    impl EventSink for LateStartSink {
        async fn record(&self, event: Event) {
            let hold = matches!(&event, Event::NodeStarted { node_id, .. } if node_id == CUSTOM);
            self.events.record(event).await;
            if hold && let Some(until) = self.hold_until.get() {
                tokio::time::sleep_until(*until).await;
            }
        }
    }

    /// A synthetic during-script recording: the custom call at [0, 1], then a drain at 2.
    fn custom_recording(dir: &Path, hash: &str) -> ReplayTape {
        let lines = [
            synthetic_call_line(SyntheticCallSpec {
                node_id: CUSTOM,
                request_hash: hash,
                result: json!({"resolved": "ok"}),
                failure: None,
                usage: CallUsage::default(),
                events: vec![],
                order: Some(vec![0, 1]),
            }),
            drain(Some(2)),
            json!({ "type": "interrupted", "stage": "during_script", "run_started": true }),
        ];
        let path = write(dir, &lines, None);
        ReplayTape::load(&path, OnMiss::Fail).expect("strict recording loads")
    }

    /// Leaves one second; ordered replay skips `start_call`, and the held start
    /// publication carries the clock past the deadline before settlement.
    fn expire_while_starting(inputs: &mut ScriptRunInputs, sink: &LateStartSink) {
        let timeout = inputs.plan_value["budget"]["timeout_secs"]
            .as_u64()
            .map(Duration::from_secs)
            .expect("plan timeout");
        let remaining = timeout
            .checked_sub(Duration::from_secs(1))
            .expect("plan timeout exceeds one second");
        inputs.started_at = Instant::now()
            .checked_sub(remaining)
            .expect("monotonic clock is past the plan timeout");
        let deadline = inputs.started_at + timeout;
        sink.hold_until
            .set(deadline + Duration::from_millis(5))
            .expect("hold set once");
    }

    /// Strict replay, by an external host, of a during-script recording whose only
    /// call is a custom call, followed by one shutdown event. With `expire`, the host
    /// clock passes the run deadline while the call's start publishes.
    async fn custom_clock_replay(expire: bool) -> Replayed {
        use crate::node::CustomNodeRequest;

        let dir = tmp();
        let executor = Arc::new(AdmissionExecutor::default());
        let sink = Arc::new(LateStartSink::default());
        let (mut runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape::default(),
            &executor,
            Arc::default(),
        );
        Arc::get_mut(&mut runner.registry)
            .unwrap()
            .register_custom("fixture", executor.clone())
            .unwrap();
        let (reply_to, _replies) = tokio::sync::mpsc::unbounded_channel();
        let call = HostCall::external_custom(
            fixture_id(1),
            CustomNodeRequest {
                name: "fixture".into(),
                payload: json!("input"),
            },
            1,
            None,
            reply_to,
        )
        .unwrap();
        let (hash, _) = hashes_for_call(&runner, &inputs, &call);
        inputs.tape.replay = Some(custom_recording(dir.path(), &hash));
        if expire {
            expire_while_starting(&mut inputs, &sink);
        }
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Call(call))
            .expect("queue the custom call");
        let outcome = tokio::time::timeout(
            SETTLE,
            runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
        )
        .await
        .expect("external replay settles");
        drop(events);
        assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
        Replayed {
            outcome,
            cancelled: false,
            labels: labels(&sink.events),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn custom_clock_expiry_after_the_last_recorded_call_withholds_the_trailing_event() {
        let done = custom_clock_replay(true).await;

        // The start published, so the recorded entry was consumed before the clock check.
        assert!(done.has(&format!("{CUSTOM} started")), "{:?}", done.labels);
        assert!(
            matches!(
                done.outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::WallClock
                })
            ),
            "{:?}",
            done.outcome
        );
        assert!(!done.has("probe starting"), "{:?}", done.labels);
        assert_eq!(done.labels.last().map(String::as_str), Some("run finished"));
    }

    #[tokio::test]
    async fn custom_call_replayed_within_the_clock_publishes_the_trailing_event() {
        let done = custom_clock_replay(false).await;

        assert!(done.interrupted(), "{:?}", done.outcome);
        let at = |label: &str| {
            done.labels
                .iter()
                .position(|seen| seen == label)
                .unwrap_or_else(|| panic!("{label} missing: {:?}", done.labels))
        };
        assert!(
            at(&format!("{CUSTOM} finished")) < at("probe starting"),
            "{:?}",
            done.labels
        );
        assert!(
            at("probe starting") < at("run finished"),
            "{:?}",
            done.labels
        );
    }
}

mod external_tapes {
    use super::tape::TerminalRecord;
    use super::*;
    use crate::agent::{CancelSignal, cancel_pair};
    use crate::error::{ScriptError, TapeError, TimelineFault};
    use crate::events::Event;
    use crate::execution::sdk_protocol::{PreStartRefusal, RefusalKind};
    use crate::execution::{ManagedHooks, RecordedCall, RunBindings, RunBuilder};
    use crate::node::CallControls;

    const SETTLE: Duration = Duration::from_secs(10);

    fn drain_line(position: u64) -> Value {
        json!({
            "type": "run_event",
            "phase": "drain",
            "position": position,
            "event": {
                "type": "mcp_server_starting",
                "run_id": ADMISSION_RUN,
                "server": "probe",
                "transport": "stdio",
            },
        })
    }

    fn write_json_tape(dir: &Path, name: &str, lines: &[Value]) -> PathBuf {
        let path = dir.join(name);
        let mut all = vec![synthetic_header()];
        all.extend_from_slice(lines);
        write_tape_entries(&all, &path);
        path
    }

    fn ext_header(refused: Option<PreStartRefusal>) -> TapeHeader {
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Python,
            workflow: Some("demo".to_owned()),
            script: None,
            run_id: ADMISSION_RUN.to_owned(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: None,
            refused,
        }
    }

    fn recorded_cmd(node_id: &str, value: Value) -> RecordedCall {
        RecordedCall {
            node_id: node_id.to_owned(),
            metadata: CallMetadata::default(),
            request_hash: format!("hash-{node_id}"),
            failure: None,
            result: CallResult::Resolved(value),
            usage: CallUsage::default(),
        }
    }

    fn run_started_event() -> Event {
        Event::RunStarted {
            run_id: ADMISSION_RUN.to_owned(),
            orno_version: ORNO_VERSION.to_owned(),
        }
    }

    fn cmd_event(node_id: &str, finished: bool) -> Event {
        if finished {
            Event::NodeFinished {
                run_id: ADMISSION_RUN.to_owned(),
                node_id: node_id.to_owned(),
                node_kind: "cmd".to_owned(),
                metadata: CallMetadata::default(),
                ok: true,
                failure: None,
            }
        } else {
            Event::NodeStarted {
                run_id: ADMISSION_RUN.to_owned(),
                node_id: node_id.to_owned(),
                node_kind: "cmd".to_owned(),
                metadata: CallMetadata::default(),
            }
        }
    }

    fn probe_starting_event() -> Event {
        Event::McpServerStarting {
            run_id: ADMISSION_RUN.to_owned(),
            server: "probe".to_owned(),
            transport: "stdio".to_owned(),
        }
    }

    fn run_finished_usage(sink: &InMemorySink) -> RunUsage {
        sink.snapshot()
            .into_iter()
            .find_map(|env| match env.event {
                Event::RunFinished { usage, .. } => Some(usage),
                _ => None,
            })
            .expect("run_finished event present")
    }

    fn count_probe_drain_events(sink: &InMemorySink) -> usize {
        sink.snapshot()
            .into_iter()
            .filter(|env| {
                matches!(
                    &env.event,
                    Event::McpServerStarting { server, .. } if server == "probe"
                )
            })
            .count()
    }

    #[tokio::test]
    async fn strict_replay_ignores_pre_cancelled_controls_and_preserves_recorded_drain() {
        let dir = tmp();
        let executor = Arc::new(AdmissionExecutor::default());
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape::default(),
            &executor,
            Arc::default(),
        );
        let (handle, signal) = cancel_pair();
        handle.cancel();

        let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
        let call = external_agent_call(1, PRIVATE_FIRST, 1, "check", reply_to).with_controls(
            CallControls {
                cancel: Some(signal),
                ..CallControls::default()
            },
        );
        let (hash, _) = hashes_for_call(&runner, &inputs, &call);
        let recorded_lines = [
            synthetic_simple_call(
                &format!("{PRIVATE_FIRST}#1"),
                &hash,
                json!({ "resolved": { "text": "recorded-ok" } }),
                None,
                Some(vec![0, 1]),
            ),
            drain_line(2),
            json!({ "type": "interrupted", "stage": "during_script", "run_started": true }),
        ];
        let tape_path = write_json_tape(dir.path(), "pre-cancelled-replay.ndjson", &recorded_lines);
        inputs.tape.replay = Some(ReplayTape::load(&tape_path, OnMiss::Fail).unwrap());

        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(call)).unwrap();
        let outcome = tokio::time::timeout(
            SETTLE,
            runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
        )
        .await
        .expect("strict replay settles");
        drop(events);

        let reply = replies.try_recv().expect("recorded resolved reply");
        assert!(reply.ok);
        assert_eq!(reply.value, json!({ "text": "recorded-ok" }));
        assert_eq!(count_probe_drain_events(&sink), 1);
        assert!(outcome.failed_nodes.iter().any(|n| n == "<interrupted>"));
    }

    #[tokio::test]
    async fn live_pre_dispatch_cancel_settles_cancelled_without_running_executor() {
        let executor = Arc::new(AdmissionExecutor::default());
        let sink = Arc::new(InMemorySink::new());
        let (runner, inputs) = admission_runner(
            sink.clone(),
            ScriptTape::default(),
            &executor,
            Arc::default(),
        );
        let (handle, signal) = cancel_pair();
        handle.cancel();

        let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
        let call = external_agent_call(2, PRIVATE_FIRST, 1, "never-run", reply_to).with_controls(
            CallControls {
                cancel: Some(signal),
                ..CallControls::default()
            },
        );
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(call)).unwrap();
        let reply_task = tokio::spawn(async move {
            let reply = replies.recv().await.expect("cancelled reply");
            drop(events.send(ScriptEvent::Finished(Ok(None))));
            reply
        });

        let outcome = tokio::time::timeout(
            SETTLE,
            runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
        )
        .await
        .expect("live run settles");
        let reply = reply_task.await.unwrap();

        assert!(!reply.ok);
        assert_eq!(reply.value["kind"], "cancelled");
        assert!(outcome.ok, "{outcome:?}");
        let finished = sink.snapshot().into_iter().find_map(|env| match env.event {
            Event::NodeFinished {
                node_id,
                ok,
                failure,
                ..
            } if node_id == format!("{PRIVATE_FIRST}#1") => Some((ok, failure)),
            _ => None,
        });
        assert!(matches!(
            finished,
            Some((false, Some(NodeFailure::Cancelled { .. })))
        ));
    }

    async fn assert_empty_refusal_rejected_before_open(dir: &Path) {
        let open_count = Arc::new(AtomicUsize::new(0));
        let path = dir.join("empty-refusal.ndjson");
        let empty = PreStartRefusal {
            kind: RefusalKind::PreflightFailed,
            message: String::new(),
        };
        let err = TapeRecorder::write_refused_header_with_hooks(
            &path,
            ext_header(Some(empty)),
            TapeIoHooks {
                before_open: Some(Arc::new({
                    let open_count = open_count.clone();
                    move || {
                        open_count.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    }
                })),
                ..TapeIoHooks::default()
            },
        )
        .await
        .expect_err("empty refusal rejected before open");
        assert!(matches!(err, TapeError::Header { .. }), "{err:?}");
        assert_eq!(open_count.load(Ordering::SeqCst), 0);
        assert!(!path.exists());
    }

    async fn assert_refused_header_io_cleanup(dir: &Path) {
        let refusal = PreStartRefusal {
            kind: RefusalKind::PreflightFailed,
            message: "missing key".to_owned(),
        };
        let p_append = dir.join("refused-append.ndjson");
        let err = TapeRecorder::write_refused_header_with_hooks(
            &p_append,
            ext_header(Some(refusal.clone())),
            TapeIoHooks {
                before_append: Some(Arc::new(|| Err(std::io::Error::other("append fault")))),
                ..TapeIoHooks::default()
            },
        )
        .await
        .expect_err("refused header append fault");
        assert!(matches!(err, TapeError::Io { .. }), "{err:?}");
        assert!(!p_append.exists());

        let p_sync = dir.join("refused-sync.ndjson");
        let err = TapeRecorder::write_refused_header_with_hooks(
            &p_sync,
            ext_header(Some(refusal.clone())),
            TapeIoHooks {
                before_sync: Some(Arc::new(|| Err(std::io::Error::other("sync fault")))),
                ..TapeIoHooks::default()
            },
        )
        .await
        .expect_err("refused header sync fault");
        assert!(matches!(err, TapeError::Io { .. }), "{err:?}");
        assert!(!p_sync.exists());

        let p_ok = dir.join("refused-ok.ndjson");
        TapeRecorder::write_refused_header(&p_ok, ext_header(Some(refusal.clone())))
            .await
            .expect("valid refused header writes");
        let loaded = ReplayTape::load(&p_ok, OnMiss::Fail).expect("refused tape loads");
        assert_eq!(loaded.header().refused, Some(refusal));
    }

    #[tokio::test]
    async fn write_refused_header_and_create_external_clean_up_on_append_or_sync_failure() {
        let dir = tmp();
        let p_ext = dir.path().join("ext-append.ndjson");
        let err = TapeRecorder::create_external_with_hooks(
            &p_ext,
            ext_header(None),
            TapeIoHooks {
                before_append: Some(Arc::new(|| Err(std::io::Error::other("append fault")))),
                ..TapeIoHooks::default()
            },
        )
        .await
        .expect_err("append fault fails creation");
        assert!(matches!(err, TapeError::Io { .. }), "{err:?}");
        assert!(!p_ext.exists(), "partial external tape must be removed");

        assert_empty_refusal_rejected_before_open(dir.path()).await;
        assert_refused_header_io_cleanup(dir.path()).await;
    }

    async fn assert_external_out_of_order_flushes_in_order() {
        let dir = tmp();
        let path = dir.path().join("ooo.ndjson");
        let rec = TapeRecorder::create_external(&path, ext_header(None))
            .await
            .unwrap();
        rec.capture_event(&run_started_event());
        rec.capture_event(&cmd_event("cmd#1", false));
        rec.capture_event(&cmd_event("cmd#2", false));
        rec.capture_event(&cmd_event("cmd#1", true));
        rec.capture_event(&cmd_event("cmd#2", true));
        rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
        rec.record_settled_call(recorded_cmd("cmd#1", json!(1)));
        rec.record_terminal(TerminalRecord {
            interruption: None,
            queued: Vec::new(),
            budget_breach: None,
        });
        rec.finish().await.unwrap();

        let rows = entries(&path);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1]["node_id"], "cmd#1");
        assert_eq!(rows[1]["order"], json!([0, 2]));
        assert_eq!(rows[2]["node_id"], "cmd#2");
        assert_eq!(rows[2]["order"], json!([1, 3]));
        ReplayTape::load(&path, OnMiss::Fail).expect("ordered external tape loads");
    }

    async fn assert_external_omitted_head_halts_calls_drain_and_terminal() {
        let dir = tmp();
        let path = dir.path().join("omitted-head.ndjson");
        let rec = TapeRecorder::create_external(&path, ext_header(None))
            .await
            .unwrap();
        rec.capture_event(&run_started_event());
        rec.capture_event(&cmd_event("cmd#1", false));
        rec.capture_event(&cmd_event("cmd#2", false));
        rec.capture_event(&cmd_event("cmd#1", true));
        rec.capture_event(&cmd_event("cmd#2", true));
        rec.capture_event(&probe_starting_event());
        rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
        rec.record_terminal(TerminalRecord {
            interruption: Some(InterruptStage::DuringScript),
            queued: Vec::new(),
            budget_breach: None,
        });
        rec.finish().await.unwrap();

        let rows = entries(&path);
        assert_eq!(
            rows.len(),
            1,
            "head omission halts calls, drain, terminal: {rows:?}"
        );
    }

    async fn assert_external_flushed_child_with_unclosed_head_fails_with_gap_zero() {
        let dir = tmp();
        let path = dir.path().join("gap-zero.ndjson");
        let rec = TapeRecorder::create_external(&path, ext_header(None))
            .await
            .unwrap();
        rec.capture_event(&run_started_event());
        rec.capture_event(&cmd_event("cmd#1", false));
        rec.capture_event(&cmd_event("cmd#2", false));
        rec.capture_event(&cmd_event("cmd#2", true));
        rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
        rec.record_terminal(TerminalRecord {
            interruption: None,
            queued: Vec::new(),
            budget_breach: None,
        });
        rec.finish().await.unwrap();

        let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("gap at pos 0 fails closed");
        assert!(
            matches!(
                err,
                TapeError::Timeline {
                    fault: TimelineFault::Gap { position: 0 },
                    ..
                }
            ),
            "{err:?}"
        );
    }

    async fn assert_external_buffered_drain_flushes_once_when_head_completes() {
        let dir = tmp();
        let path = dir.path().join("buffered-drain.ndjson");
        let rec = TapeRecorder::create_external(&path, ext_header(None))
            .await
            .unwrap();
        rec.capture_event(&run_started_event());
        rec.capture_event(&cmd_event("cmd#1", false));
        rec.capture_event(&cmd_event("cmd#2", false));
        rec.capture_event(&cmd_event("cmd#1", true));
        rec.capture_event(&cmd_event("cmd#2", true));
        rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
        rec.capture_event(&probe_starting_event());
        rec.record_settled_call(recorded_cmd("cmd#1", json!(1)));
        // Duplicate settlement for an already-recorded node must be ignored.
        rec.record_settled_call(recorded_cmd("cmd#1", json!(99)));
        rec.record_terminal(TerminalRecord {
            interruption: None,
            queued: Vec::new(),
            budget_breach: None,
        });
        rec.finish().await.unwrap();

        let rows = entries(&path);
        assert_eq!(rows.len(), 4, "{rows:?}");
        assert_eq!(rows[1]["node_id"], "cmd#1");
        assert_eq!(rows[2]["node_id"], "cmd#2");
        assert_eq!(rows[3]["type"], "run_event");
        assert_eq!(rows[3]["position"], 4);
        ReplayTape::load(&path, OnMiss::Fail).expect("flushed drain tape loads");
    }

    #[tokio::test]
    async fn external_recorder_orders_calls_buffers_drain_events_and_halts_at_missing_head() {
        assert_external_out_of_order_flushes_in_order().await;
        assert_external_omitted_head_halts_calls_drain_and_terminal().await;
        assert_external_flushed_child_with_unclosed_head_fails_with_gap_zero().await;
        assert_external_buffered_drain_flushes_once_when_head_completes().await;
    }

    struct BudgetAgentExecutor {
        redactor: Arc<Redactor>,
        secret: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl NodeExecutor for BudgetAgentExecutor {
        async fn execute(
            &self,
            _: &str,
            node_id: &str,
            req: NodeRequest,
        ) -> Result<NodeResponse, NodeError> {
            let NodeRequest::Agent(request) = req else {
                panic!("expected agent request");
            };
            let (input, output) = if node_id == "b#1" {
                (3, 4)
            } else {
                if let Some(secret) = self.secret {
                    self.redactor.register(secret);
                }
                (15, 5)
            };
            let budget = request.parent_budget.expect("parent budget");
            budget.record_split(input, output);
            let _ = budget.charge_tokens(input + output);
            Ok(NodeResponse {
                node_id: node_id.to_owned(),
                output: json!({
                    "output": format!("ok-{node_id}"),
                    "finish_reason": "stop",
                }),
            })
        }
    }

    struct CapturingSink {
        inner: Arc<InMemorySink>,
        recorder: Arc<TapeRecorder>,
    }

    #[async_trait::async_trait]
    impl EventSink for CapturingSink {
        async fn record(&self, event: Event) {
            self.recorder.capture_event(&event);
            self.inner.record(event).await;
        }
    }

    struct BlockingFinishSink {
        inner: Arc<InMemorySink>,
        recorder: Arc<TapeRecorder>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl EventSink for BlockingFinishSink {
        async fn record(&self, event: Event) {
            if matches!(&event, Event::NodeFinished { .. }) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.recorder.capture_event(&event);
            self.inner.record(event).await;
        }
    }

    fn two_agent_budget_plan(max_total_tokens: u64, timeout_secs: u64) -> Value {
        let mut plan = spec_json(&json!({
            "max_agent_calls": 4,
            "max_cmd_calls": 4,
            "max_total_tokens": max_total_tokens,
            "timeout_secs": timeout_secs,
        }));
        let agent = plan["agents"]["lens"].clone();
        plan["agents"] = json!({ "a": agent, "b": agent });
        plan
    }

    fn two_agent_runner(
        plan: Value,
        sink: Arc<dyn EventSink>,
        executor: Arc<dyn NodeExecutor>,
        redactor: Arc<Redactor>,
    ) -> (ScriptRunner, ScriptRunInputs) {
        let mut registry = NodeRegistry::new();
        registry.register("agent", executor.clone());
        registry.register("shell", executor);
        let config = RunnerConfig {
            max_parallel_calls: 2,
            ..RunnerConfig::default()
        };
        let inputs = ScriptRunInputs {
            run_id: ADMISSION_RUN.to_owned(),
            spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap()),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: Instant::now(),
        };
        (
            ScriptRunner::new(sink, Arc::new(registry), redactor, config),
            inputs,
        )
    }

    async fn run_external_replay(
        runner: &ScriptRunner,
        inputs: ScriptRunInputs,
        incoming: tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
        limit: Duration,
    ) -> ScriptRunOutcome {
        let (_h, cancel) = cancel_pair();
        let (outcome, _) = tokio::time::timeout(
            limit,
            runner.run_replay_with(
                inputs,
                &cancel,
                ReplayHooks {
                    before_run_started: || Ok(()),
                    start: |_| Ok(ScriptRun::external(incoming)),
                    before_terminal: || async {},
                },
            ),
        )
        .await
        .expect("external replay finishes");
        outcome
    }

    async fn run_deferred_and_finish_recorder(
        runner: ScriptRunner,
        inputs: ScriptRunInputs,
        incoming: tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
        cancel: Option<CancelSignal>,
    ) -> ScriptRunOutcome {
        let recorder = inputs.tape.recorder.clone().expect("recorder set");
        let run = runner
            .run_deferred(
                &inputs,
                |_| Ok(ScriptRun::external(incoming)),
                cancel.as_ref(),
                None::<fn()>,
            )
            .await;
        recorder.record_terminal(TerminalRecord {
            interruption: run.stage,
            queued: run.queued,
            budget_breach: None,
        });
        recorder.finish().await.unwrap();
        run.outcome
    }

    fn labeled_settlement_agent(
        id: u32,
        name: &str,
        label: Option<&str>,
        candidates: tokio::sync::mpsc::UnboundedSender<ExternalSettlement>,
    ) -> HostCall {
        let request = crate::script::CallRequest {
            kind: HostKind::Agent,
            name: name.to_owned(),
            seq: 1,
            payload: json!({ "prompt": format!("prompt-{name}") }),
            metadata: CallMetadata {
                phase: None,
                label: label.map(str::to_owned),
            },
        };
        HostCall::external_with_settlement(fixture_id(id), request, candidates).unwrap()
    }

    async fn record_two_pending_token_breach(tape_path: &Path) -> Vec<Value> {
        let redactor = Arc::new(Redactor::default());
        let recorder = TapeRecorder::create_external(tape_path, ext_header(None))
            .await
            .unwrap();
        let sink = Arc::new(CapturingSink {
            inner: Arc::new(InMemorySink::new()),
            recorder: recorder.clone(),
        });
        let executor = Arc::new(BudgetAgentExecutor {
            redactor: redactor.clone(),
            secret: Some("LATE_SECRET_TOKEN"),
        });
        let (runner, mut inputs) =
            two_agent_runner(two_agent_budget_plan(10, 30), sink, executor, redactor);
        inputs.tape.recorder = Some(recorder);

        let (cand_tx, mut cand_rx) = tokio::sync::mpsc::unbounded_channel();
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        let call_b = labeled_settlement_agent(2, "b", Some("LATE_SECRET_TOKEN"), cand_tx.clone());
        let call_a = labeled_settlement_agent(1, "a", Some("LATE_SECRET_TOKEN"), cand_tx);
        events.send(ScriptEvent::Call(call_b)).unwrap();
        let driver_task = tokio::spawn(run_deferred_and_finish_recorder(
            runner, inputs, incoming, None,
        ));

        let held_b = tokio::time::timeout(SETTLE, cand_rx.recv())
            .await
            .expect("b#1 candidate arrives")
            .expect("b#1 candidate");
        events.send(ScriptEvent::Call(call_a)).unwrap();
        let outcome = tokio::time::timeout(SETTLE, driver_task)
            .await
            .expect("live token breach finishes")
            .unwrap();
        drop(held_b);
        drop(events);
        assert!(matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens
            })
        ));
        entries(tape_path)
    }

    async fn replay_token_breach_fixture(tape_path: &Path) {
        let sink = Arc::new(InMemorySink::new());
        let executor = Arc::new(AdmissionExecutor::default());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(10, 30),
            sink.clone(),
            executor,
            Arc::default(),
        );
        inputs.tape.replay = Some(ReplayTape::load(tape_path, OnMiss::Fail).unwrap());
        let (reply_b_tx, mut reply_b_rx) = tokio::sync::mpsc::unbounded_channel();
        let (reply_a_tx, mut reply_a_rx) = tokio::sync::mpsc::unbounded_channel();
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Call(external_agent_call(
                2, "b", 1, "prompt-b", reply_b_tx,
            )))
            .unwrap();
        events
            .send(ScriptEvent::Call(external_agent_call(
                1, "a", 1, "prompt-a", reply_a_tx,
            )))
            .unwrap();
        let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
        drop(events);
        assert!(matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens
            })
        ));
        assert!(reply_b_rx.try_recv().is_err());
        assert!(reply_a_rx.try_recv().is_err());
        assert_eq!(run_finished_usage(&sink).total_tokens, 27);
        assert_eq!(count_probe_drain_events(&sink), 1);
    }

    async fn assert_two_pending_token_breach_live_and_strict_replay() {
        let dir = tmp();
        let live_path = dir.path().join("live-token-breach.ndjson");
        let rows = record_two_pending_token_breach(&live_path).await;
        let calls: Vec<&Value> = rows.iter().filter(|r| r["type"] == "call").collect();
        assert_eq!(calls.len(), 2, "{rows:?}");
        for call in &calls {
            assert!(!call.to_string().contains("LATE_SECRET_TOKEN"), "{call}");
        }
        let by_id = |id: &str| calls.iter().find(|c| c["node_id"] == id).unwrap();
        let a_call = by_id("a#1");
        let b_call = by_id("b#1");
        assert_eq!(
            a_call["result"],
            json!({ "budget_exceeded": { "budget_kind": "tokens" } }),
            "{calls:?}"
        );
        assert_eq!(a_call["usage"]["total_tokens"], 20, "{a_call}");
        assert_eq!(b_call["result"], json!("unsettled"), "{calls:?}");
        assert_eq!(b_call["usage"]["total_tokens"], 7, "{b_call}");

        let mut ordered_rows = rows.clone();
        ordered_rows.push(drain_line(4));
        let ordered_path = dir.path().join("ordered-token-breach.ndjson");
        write_tape_entries(&ordered_rows, &ordered_path);
        replay_token_breach_fixture(&ordered_path).await;

        let mut block_rows = vec![rows[0].clone()];
        let mut b_entry = (*b_call).clone();
        b_entry.as_object_mut().unwrap().remove("order");
        let mut a_entry = (*a_call).clone();
        a_entry.as_object_mut().unwrap().remove("order");
        block_rows.push(b_entry);
        block_rows.push(a_entry);
        block_rows.push(drain_line(0));
        let block_path = dir.path().join("block-token-breach.ndjson");
        write_tape_entries(&block_rows, &block_path);
        replay_token_breach_fixture(&block_path).await;
    }

    async fn assert_parked_abandoned_publication_cancel_records_unsettled() {
        let dir = tmp();
        let path = dir.path().join("parked-cancel.ndjson");
        let redactor = Arc::new(Redactor::default());
        let recorder = TapeRecorder::create_external(&path, ext_header(None))
            .await
            .unwrap();
        let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let sink = Arc::new(BlockingFinishSink {
            inner: Arc::new(InMemorySink::new()),
            recorder: recorder.clone(),
            entered: entered.clone(),
            release: release.clone(),
        });
        let exec = Arc::new(BudgetAgentExecutor {
            redactor: redactor.clone(),
            secret: None,
        });
        let (runner, mut inputs) =
            two_agent_runner(two_agent_budget_plan(10, 30), sink, exec, redactor);
        inputs.tape.recorder = Some(recorder);

        let (cancel_handle, cancel_signal) = cancel_pair();
        let (cand_tx, _cand_rx) = tokio::sync::mpsc::unbounded_channel();
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Call(labeled_settlement_agent(
                1, "a", None, cand_tx,
            )))
            .unwrap();
        let task = tokio::spawn(run_deferred_and_finish_recorder(
            runner,
            inputs,
            incoming,
            Some(cancel_signal),
        ));

        tokio::time::timeout(SETTLE, entered.notified())
            .await
            .expect("abandoned publication parked");
        cancel_handle.cancel();
        release.notify_one();
        tokio::time::timeout(SETTLE, task).await.unwrap().unwrap();
        drop(events);

        let rows = entries(&path);
        let call = rows.iter().find(|r| r["type"] == "call").unwrap();
        assert_eq!(call["node_id"], "a#1");
        assert_eq!(call["result"], json!("unsettled"));
    }

    async fn assert_wall_clock_zero_call_replays_immediately(limit: Duration) {
        let dir = tmp();
        let path = write_json_tape(
            dir.path(),
            "wall-clock-zero.ndjson",
            &[
                drain_line(0),
                json!({ "type": "budget_breached", "kind": "wall_clock" }),
            ],
        );
        let sink = Arc::new(InMemorySink::new());
        let executor = Arc::new(AdmissionExecutor::default());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 60),
            sink.clone(),
            executor,
            Arc::default(),
        );
        inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
        let (_events, incoming) = tokio::sync::mpsc::unbounded_channel();
        let outcome = run_external_replay(&runner, inputs, incoming, limit).await;
        assert!(matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ));
        assert_eq!(count_probe_drain_events(&sink), 1);
    }

    fn wall_clock_two_call_tape(dir: &Path, hashes: (&str, &str), ordered: bool) -> PathBuf {
        let resolved = json!({
            "resolved": {
                "stdout": "fast\n", "stderr": "", "exit_code": 0,
                "signal": null, "timed_out": false, "ok": true,
            }
        });
        let mut lines = vec![
            synthetic_call_line(SyntheticCallSpec {
                node_id: "echo#1",
                request_hash: hashes.0,
                result: resolved,
                failure: None,
                usage: CallUsage {
                    total_tokens: 5,
                    input_tokens: 3,
                    output_tokens: 2,
                    ..CallUsage::default()
                },
                events: Vec::new(),
                order: ordered.then(|| vec![0, 1]),
            }),
            synthetic_call_line(SyntheticCallSpec {
                node_id: "echo#2",
                request_hash: hashes.1,
                result: json!("unsettled"),
                failure: Some(json!({ "kind": "cancelled", "reason": "wall clock" })),
                usage: CallUsage {
                    total_tokens: 9,
                    input_tokens: 4,
                    output_tokens: 5,
                    ..CallUsage::default()
                },
                events: Vec::new(),
                order: ordered.then(|| vec![2, 3]),
            }),
        ];
        lines.push(drain_line(if ordered { 4 } else { 0 }));
        lines.push(json!({ "type": "budget_breached", "kind": "wall_clock" }));
        write_json_tape(dir, "wall-clock-two.ndjson", &lines)
    }

    async fn assert_wall_clock_two_call_mode(ordered: bool, limit: Duration) {
        let dir = tmp();
        let sink = Arc::new(InMemorySink::new());
        let executor = Arc::new(AdmissionExecutor::default());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 60),
            sink.clone(),
            executor,
            Arc::default(),
        );
        let (r1_tx, mut r1_rx) = tokio::sync::mpsc::unbounded_channel();
        let (r2_tx, mut r2_rx) = tokio::sync::mpsc::unbounded_channel();
        let c1 = external_cmd_call(1, 1, "fast", r1_tx);
        let c2 = external_cmd_call(2, 2, "slow", r2_tx);
        let (h1, _) = hashes_for_call(&runner, &inputs, &c1);
        let (h2, _) = hashes_for_call(&runner, &inputs, &c2);
        let path = wall_clock_two_call_tape(dir.path(), (&h1, &h2), ordered);
        inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());

        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(c1)).unwrap();
        let feeder = tokio::spawn(async move {
            let first = r1_rx.recv().await.expect("echo#1 reply");
            events.send(ScriptEvent::Call(c2)).unwrap();
            (first, events)
        });
        let outcome = run_external_replay(&runner, inputs, incoming, limit).await;
        let (first_reply, _events) = feeder.await.unwrap();
        assert!(first_reply.ok);
        assert!(r2_rx.try_recv().is_err());
        assert!(matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ));
        assert_eq!(run_finished_usage(&sink).total_tokens, 14);
        assert_eq!(count_probe_drain_events(&sink), 1);
    }

    async fn assert_wall_clock_early_finish_returns_replay_miss(ordered: bool) {
        let dir = tmp();
        let sink = Arc::new(InMemorySink::new());
        let executor = Arc::new(AdmissionExecutor::default());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 60),
            sink,
            executor,
            Arc::default(),
        );
        let (r1_tx, mut r1_rx) = tokio::sync::mpsc::unbounded_channel();
        let (r2_tx, _r2_rx) = tokio::sync::mpsc::unbounded_channel();
        let c1 = external_cmd_call(1, 1, "fast", r1_tx);
        let c2 = external_cmd_call(2, 2, "slow", r2_tx);
        let (h1, _) = hashes_for_call(&runner, &inputs, &c1);
        let (h2, _) = hashes_for_call(&runner, &inputs, &c2);
        let path = wall_clock_two_call_tape(dir.path(), (&h1, &h2), ordered);
        inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());

        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(c1)).unwrap();
        let feeder = tokio::spawn(async move {
            let first = r1_rx.recv().await.expect("echo#1 reply");
            events.send(ScriptEvent::Finished(Ok(None))).unwrap();
            (first, events)
        });
        let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
        let (first_reply, _events) = feeder.await.unwrap();
        assert!(first_reply.ok);
        assert!(
            matches!(outcome.error, Some(RunFailure::ReplayMiss { .. })),
            "early finish with unused call must fail with ReplayMiss, got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn single_cause_budget_preserves_distinct_sibling_usage_and_wall_clock_replays_both_modes()
     {
        let quick = Duration::from_secs(2);
        assert_two_pending_token_breach_live_and_strict_replay().await;
        assert_parked_abandoned_publication_cancel_records_unsettled().await;
        assert_wall_clock_zero_call_replays_immediately(quick).await;
        assert_wall_clock_two_call_mode(true, quick).await;
        assert_wall_clock_two_call_mode(false, quick).await;
        assert_wall_clock_early_finish_returns_replay_miss(true).await;
        assert_wall_clock_early_finish_returns_replay_miss(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn wall_clock_budget_breach_replays_without_waiting_on_live_timeout() {
        let limit = Duration::from_secs(120);
        let start = Instant::now();
        assert_wall_clock_zero_call_replays_immediately(limit).await;
        assert_wall_clock_two_call_mode(true, limit).await;
        assert_wall_clock_two_call_mode(false, limit).await;
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "wall-clock replay waited on live timeout: elapsed {:?}",
            start.elapsed()
        );
    }

    fn protocol_failure_call(node_id: &str, hash: &str, order: Option<Vec<u64>>) -> Value {
        synthetic_call_line(SyntheticCallSpec {
            node_id,
            request_hash: hash,
            result: json!({ "protocol_failure": { "message": "wire privacy blocked" } }),
            failure: Some(json!({ "kind": "privacy_blocked" })),
            usage: CallUsage {
                total_tokens: 11,
                input_tokens: 6,
                output_tokens: 5,
                ..CallUsage::default()
            },
            events: Vec::new(),
            order,
        })
    }

    fn sibling_unsettled_call(hash: &str, order: Vec<u64>) -> Value {
        synthetic_call_line(SyntheticCallSpec {
            node_id: "echo#1",
            request_hash: hash,
            result: json!("unsettled"),
            failure: Some(json!({ "kind": "cancelled", "reason": "cutoff" })),
            usage: CallUsage {
                total_tokens: 4,
                input_tokens: 2,
                output_tokens: 2,
                ..CallUsage::default()
            },
            events: Vec::new(),
            order: Some(order),
        })
    }

    fn node_finished_summary(sink: &InMemorySink) -> Vec<(String, bool, &'static str)> {
        sink.snapshot()
            .into_iter()
            .filter_map(|env| match env.event {
                Event::NodeFinished {
                    node_id,
                    ok,
                    failure,
                    ..
                } => {
                    let kind = match failure {
                        Some(NodeFailure::PrivacyBlocked) => "privacy_blocked",
                        Some(NodeFailure::Cancelled { .. }) => "cancelled",
                        Some(_) => "other",
                        None => "none",
                    };
                    Some((node_id, ok, kind))
                },
                _ => None,
            })
            .collect()
    }

    async fn assert_ordered_protocol_failure_with_started_sibling_and_drain() {
        let dir = tmp();
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 30),
            sink.clone(),
            Arc::new(AdmissionExecutor::default()),
            Arc::default(),
        );
        let (r_sib_tx, mut r_sib_rx) = tokio::sync::mpsc::unbounded_channel();
        let (r_help_tx, mut r_help_rx) = tokio::sync::mpsc::unbounded_channel();
        let sibling = external_cmd_call(1, 1, "wait", r_sib_tx);
        let helper = external_agent_call(2, "a", 1, "check", r_help_tx);
        let (h_sib, _) = hashes_for_call(&runner, &inputs, &sibling);
        let (h_help, _) = hashes_for_call(&runner, &inputs, &helper);
        let path = write_json_tape(
            dir.path(),
            "proto-ordered.ndjson",
            &[
                sibling_unsettled_call(&h_sib, vec![0, 3]),
                protocol_failure_call("a#1", &h_help, Some(vec![1, 2])),
                drain_line(4),
            ],
        );
        inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(sibling)).unwrap();
        events.send(ScriptEvent::Call(helper)).unwrap();
        let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
        drop(events);
        assert!(r_sib_rx.try_recv().is_err() && r_help_rx.try_recv().is_err());
        assert!(
            matches!(
                outcome.error,
                Some(RunFailure::Internal { ref message }) if message == "wire privacy blocked"
            ),
            "{outcome:?}"
        );
        assert_eq!(
            node_finished_summary(&sink),
            vec![
                ("a#1".to_owned(), false, "privacy_blocked"),
                ("echo#1".to_owned(), false, "cancelled"),
            ]
        );
        assert_eq!(run_finished_usage(&sink).total_tokens, 15);
        assert_eq!(count_probe_drain_events(&sink), 1);
    }

    async fn assert_unstarted_sibling_withholds_drain_on_protocol_failure() {
        let dir = tmp();
        let sink = Arc::new(InMemorySink::new());
        let executor = Arc::new(AdmissionExecutor::default());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 30),
            sink.clone(),
            executor,
            Arc::default(),
        );
        let (r_sib_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (r_help_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let sibling = external_cmd_call(1, 1, "wait", r_sib_tx);
        let helper = external_agent_call(2, "a", 1, "check", r_help_tx);
        let (h_sib, _) = hashes_for_call(&runner, &inputs, &sibling);
        let (h_help, _) = hashes_for_call(&runner, &inputs, &helper);
        let path = write_json_tape(
            dir.path(),
            "proto-unstarted.ndjson",
            &[
                protocol_failure_call("a#1", &h_help, Some(vec![0, 1])),
                sibling_unsettled_call(&h_sib, vec![2, 3]),
                drain_line(4),
            ],
        );
        inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(helper)).unwrap();
        let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
        drop(events);
        assert!(
            matches!(
                outcome.error,
                Some(RunFailure::Internal { ref message }) if message == "wire privacy blocked"
            ),
            "{outcome:?}"
        );
        assert_eq!(count_probe_drain_events(&sink), 0);
    }

    struct LiveAgentExecutor(AtomicUsize);

    #[async_trait::async_trait]
    impl NodeExecutor for LiveAgentExecutor {
        async fn execute(
            &self,
            _: &str,
            node_id: &str,
            _: NodeRequest,
        ) -> Result<NodeResponse, NodeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(NodeResponse {
                node_id: node_id.to_owned(),
                output: json!({ "output": "live-ok", "finish_reason": "stop" }),
            })
        }
    }

    async fn assert_call_block_protocol_failure(dir: &Path) -> PathBuf {
        let sink = Arc::new(InMemorySink::new());
        let executor = Arc::new(AdmissionExecutor::default());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 30),
            sink.clone(),
            executor,
            Arc::default(),
        );
        let (r_tx, mut r_rx) = tokio::sync::mpsc::unbounded_channel();
        let helper = external_agent_call(2, "a", 1, "check", r_tx);
        let (h_help, _) = hashes_for_call(&runner, &inputs, &helper);
        let path = write_json_tape(
            dir,
            "proto-block.ndjson",
            &[protocol_failure_call("a#1", &h_help, None)],
        );
        inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(helper)).unwrap();
        let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
        drop(events);
        assert!(r_rx.try_recv().is_err());
        assert!(
            matches!(
                outcome.error,
                Some(RunFailure::Internal { ref message }) if message == "wire privacy blocked"
            ),
            "{outcome:?}"
        );
        assert_eq!(run_finished_usage(&sink).total_tokens, 11);
        path
    }

    async fn assert_resume_misses_protocol_failure(path: &Path) {
        let live_exec = Arc::new(LiveAgentExecutor(AtomicUsize::new(0)));
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 30),
            Arc::new(InMemorySink::new()),
            live_exec.clone(),
            Arc::default(),
        );
        inputs.tape.replay = Some(ReplayTape::load(path, OnMiss::GoLive).unwrap());
        let (r_tx, mut r_rx) = tokio::sync::mpsc::unbounded_channel();
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Call(external_agent_call(
                2, "a", 1, "check", r_tx,
            )))
            .unwrap();
        let finisher = tokio::spawn(async move {
            let reply = r_rx.recv().await.expect("live reply on resume miss");
            drop(events.send(ScriptEvent::Finished(Ok(Some(reply.value.clone())))));
            reply
        });
        let resumed = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        let reply = finisher.await.unwrap();
        assert!(resumed.ok, "{resumed:?}");
        assert!(reply.ok);
        assert_eq!(live_exec.0.load(Ordering::SeqCst), 1);
    }

    async fn assert_live_protocol_failure_maps_without_engine_prefix() {
        let (runner, inputs) = two_agent_runner(
            two_agent_budget_plan(100, 30),
            Arc::new(InMemorySink::new()),
            Arc::new(AdmissionExecutor::default()),
            Arc::default(),
        );
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Finished(Err(ScriptError::ProtocolFailure {
                message: "live wire block".to_owned(),
            })))
            .unwrap();
        let live_fail = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        assert!(
            matches!(
                live_fail.error,
                Some(RunFailure::Internal { ref message }) if message == "live wire block"
            ),
            "{live_fail:?}"
        );
    }

    #[tokio::test]
    async fn protocol_failure_replays_concurrent_unsettled_sibling_drain_and_call_block() {
        let dir = tmp();
        assert_ordered_protocol_failure_with_started_sibling_and_drain().await;
        assert_unstarted_sibling_withholds_drain_on_protocol_failure().await;
        let block_path = assert_call_block_protocol_failure(dir.path()).await;
        assert_resume_misses_protocol_failure(&block_path).await;
        assert_live_protocol_failure_maps_without_engine_prefix().await;
    }

    #[derive(Default)]
    struct TraceSink {
        trace: Arc<std::sync::Mutex<Vec<String>>>,
        recorder: std::sync::OnceLock<Arc<TapeRecorder>>,
    }

    #[async_trait::async_trait]
    impl EventSink for TraceSink {
        async fn record(&self, event: Event) {
            if let Some(rec) = self.recorder.get() {
                rec.capture_event(&event);
            }
            let label = match &event {
                Event::RunStarted { .. } => Some("run_started".to_owned()),
                Event::RunFinished { .. } => Some("run_finished".to_owned()),
                Event::NodeFinished { node_id, .. } => Some(format!("node_finished:{node_id}")),
                Event::McpServerStarting { server, .. } if server == "probe" => {
                    Some("probe_starting".to_owned())
                },
                Event::McpServerShuttingDown { server, .. } if server == "fixture" => {
                    Some("mcp_shutting_down".to_owned())
                },
                Event::McpServerExited { server, .. } if server == "fixture" => {
                    Some("mcp_exited".to_owned())
                },
                _ => None,
            };
            if let Some(label) = label {
                self.trace.lock().unwrap().push(label);
            }
        }
    }

    #[cfg(feature = "mcp")]
    async fn start_mock_mcp_server() -> wiremock::MockServer {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, Request, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/mcp"))
            .respond_with(|req: &Request| {
                let msg: Value = serde_json::from_slice(&req.body).unwrap_or_default();
                match msg["method"].as_str() {
                    Some("initialize") => ResponseTemplate::new(200)
                        .insert_header("Mcp-Session-Id", "fixture-sess")
                        .set_body_json(json!({
                            "jsonrpc": "2.0",
                            "id": msg["id"],
                            "result": {
                                "protocolVersion": "2025-11-25",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "fixture", "version": "1" },
                            },
                        })),
                    Some("notifications/initialized") => {
                        ResponseTemplate::new(202).insert_header("Mcp-Session-Id", "fixture-sess")
                    },
                    _ => ResponseTemplate::new(200)
                        .insert_header("Mcp-Session-Id", "fixture-sess")
                        .set_body_json(json!({
                            "jsonrpc": "2.0",
                            "id": msg["id"],
                            "result": { "tools": [] },
                        })),
                }
            })
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/mcp"))
            .respond_with(ResponseTemplate::new(405))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/mcp"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;
        server
    }

    fn plan_with_optional_mcp(mcp_uri: Option<String>) -> PipelineSpec {
        let mut plan = spec_json(&budget(1, 30));
        plan["budget"]["max_cmd_calls"] = json!(2);
        if let Some(uri) = mcp_uri {
            plan["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
            plan["agents"]["lens"]["allowed_tools"] = json!(["mcp.fixture.*"]);
            plan["mcp_servers"] = json!({
                "fixture": {
                    "transport": "http",
                    "effect": "read_only",
                    "url": format!("{uri}/mcp"),
                }
            });
        }
        PipelineSpec::from_plan_value(plan, &[]).unwrap()
    }

    async fn prepare_managed_run(
        spec: PipelineSpec,
        sink: Arc<dyn EventSink>,
        tape: ScriptTape,
    ) -> crate::execution::PreparedRun {
        let prep = RunBuilder::new(spec, sink, Arc::new(Redactor::default()))
            .with_transport(FakeTransport::echo())
            .preflight(&BTreeMap::new())
            .unwrap();
        prep.start(
            RunBindings {
                run_id: ADMISSION_RUN.to_owned(),
                env: BTreeMap::new(),
                clock_ms: 0.0,
                started_at: Instant::now(),
                tape,
            },
            std::future::pending(),
        )
        .await
        .unwrap()
    }

    fn assert_trace_order(seen: &[String], expected: &[&str]) {
        let mut prev = None;
        for &label in expected {
            let pos = seen
                .iter()
                .position(|x| x == label)
                .unwrap_or_else(|| panic!("{label} missing in {seen:?}"));
            if let Some(p) = prev {
                assert!(p < pos, "expected order {expected:?}, got {seen:?}");
            }
            prev = Some(pos);
        }
    }

    fn feed_single_echo(
        call: HostCall,
        mut replies: tokio::sync::mpsc::UnboundedReceiver<ExternalReply>,
    ) -> (
        tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
        tokio::task::JoinHandle<()>,
    ) {
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events.send(ScriptEvent::Call(call)).unwrap();
        let feeder = tokio::spawn(async move {
            drop(replies.recv().await);
            drop(events.send(ScriptEvent::Finished(Ok(Some(json!("ok"))))));
        });
        (incoming, feeder)
    }

    async fn assert_prepared_run_before_terminal_precedes_mcp_drain_and_run_finished() {
        #[cfg(feature = "mcp")]
        let server = start_mock_mcp_server().await;
        #[cfg(feature = "mcp")]
        let spec = plan_with_optional_mcp(Some(server.uri()));
        #[cfg(not(feature = "mcp"))]
        let spec = plan_with_optional_mcp(None);

        let sink = Arc::new(TraceSink::default());
        let prepared = prepare_managed_run(spec, sink.clone(), ScriptTape::default()).await;
        let (r_tx, r_rx) = tokio::sync::mpsc::unbounded_channel();
        let (incoming, feeder) = feed_single_echo(external_cmd_call(1, 1, "hi", r_tx), r_rx);
        let (_h, cancel) = cancel_pair();
        let trace = sink.trace.clone();
        let completion = prepared
            .run_with_drain(
                &cancel,
                ManagedHooks {
                    before_run_started: || Ok(()),
                    start: |_| Ok(ScriptRun::external(incoming)),
                    stop: || {},
                    before_terminal: move || async move {
                        trace.lock().unwrap().push("before_terminal".to_owned());
                    },
                },
            )
            .await;
        feeder.await.unwrap();
        assert!(
            completion.started && completion.outcome.ok,
            "{completion:?}"
        );

        let seen = sink.trace.lock().unwrap().clone();
        #[cfg(feature = "mcp")]
        let expected = [
            "node_finished:echo#1",
            "before_terminal",
            "mcp_shutting_down",
            "run_finished",
        ];
        #[cfg(not(feature = "mcp"))]
        let expected = ["node_finished:echo#1", "before_terminal", "run_finished"];
        assert_trace_order(&seen, &expected);
    }

    async fn assert_before_run_started_error_drains_mcp_without_interrupt_stage() {
        let dir = tmp();
        let tape_path = dir.path().join("startup-err.ndjson");
        let recorder = TapeRecorder::create_external(&tape_path, ext_header(None))
            .await
            .unwrap();
        #[cfg(feature = "mcp")]
        let server = start_mock_mcp_server().await;
        #[cfg(feature = "mcp")]
        let spec = plan_with_optional_mcp(Some(server.uri()));
        #[cfg(not(feature = "mcp"))]
        let spec = plan_with_optional_mcp(None);

        let sink = Arc::new(TraceSink::default());
        drop(sink.recorder.set(recorder.clone()));
        let tape = ScriptTape {
            recorder: Some(recorder),
            replay: None,
        };
        let prepared = prepare_managed_run(spec, sink.clone(), tape).await;
        let (_h, cancel) = cancel_pair();
        let completion = prepared
            .run_with_drain(
                &cancel,
                ManagedHooks {
                    before_run_started: || Err(ScriptError::Engine("stdout closed".to_owned())),
                    start: |_| panic!("start must not run after before_run_started error"),
                    stop: || {},
                    before_terminal: || async {},
                },
            )
            .await;

        assert!(!completion.started && completion.interrupt_stage.is_none());
        assert!(matches!(
            completion.outcome.error,
            Some(RunFailure::Internal { ref message }) if message.contains("stdout closed")
        ));
        let seen = sink.trace.lock().unwrap().clone();
        assert!(!seen.iter().any(|x| x == "run_started"), "{seen:?}");
        #[cfg(feature = "mcp")]
        assert!(seen.iter().any(|x| x == "mcp_shutting_down"), "{seen:?}");
        let rows = entries(&tape_path);
        assert!(rows.iter().any(|r| {
            r["type"] == "interrupted" && r["stage"] == "before_script" && r["run_started"] == false
        }));
    }

    fn write_single_echo_drain_tape(dir: &Path, hash: &str) -> PathBuf {
        let resolved = json!({
            "resolved": {
                "stdout": "hi\n", "stderr": "", "exit_code": 0,
                "signal": null, "timed_out": false, "ok": true,
            }
        });
        write_json_tape(
            dir,
            "replay-order.ndjson",
            &[
                synthetic_simple_call("echo#1", hash, resolved, None, Some(vec![0, 1])),
                drain_line(2),
            ],
        )
    }

    async fn assert_run_replay_with_preserves_before_terminal_before_drain() {
        let dir = tmp();
        let sink = Arc::new(TraceSink::default());
        let (runner, mut inputs) = two_agent_runner(
            two_agent_budget_plan(100, 30),
            sink.clone(),
            Arc::new(AdmissionExecutor::default()),
            Arc::default(),
        );
        let (r_tx, r_rx) = tokio::sync::mpsc::unbounded_channel();
        let call = external_cmd_call(1, 1, "hi", r_tx);
        let (hash, _) = hashes_for_call(&runner, &inputs, &call);
        let path = write_single_echo_drain_tape(dir.path(), &hash);
        inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
        let (incoming, feeder) = feed_single_echo(call, r_rx);
        let (_h, cancel) = cancel_pair();
        let (t_start, t_term) = (sink.trace.clone(), sink.trace.clone());
        let (outcome, _) = runner
            .run_replay_with(
                inputs,
                &cancel,
                ReplayHooks {
                    before_run_started: move || {
                        t_start
                            .lock()
                            .unwrap()
                            .push("before_run_started".to_owned());
                        Ok(())
                    },
                    start: |_| Ok(ScriptRun::external(incoming)),
                    before_terminal: move || async move {
                        t_term.lock().unwrap().push("before_terminal".to_owned());
                    },
                },
            )
            .await;
        feeder.await.unwrap();
        assert!(outcome.ok, "{outcome:?}");

        let seen = sink.trace.lock().unwrap().clone();
        let expected = [
            "before_run_started",
            "run_started",
            "node_finished:echo#1",
            "before_terminal",
            "probe_starting",
            "run_finished",
        ];
        assert_trace_order(&seen, &expected);
    }

    fn assert_before_script_drained_and_recorded(sink: &TraceSink, tape_path: &Path) {
        let seen = sink.trace.lock().unwrap().clone();
        assert!(!seen.iter().any(|x| x == "run_started"), "{seen:?}");
        #[cfg(feature = "mcp")]
        assert!(seen.iter().any(|x| x == "mcp_shutting_down"), "{seen:?}");
        let rows = entries(tape_path);
        assert!(
            rows.iter().any(|r| {
                r["type"] == "interrupted"
                    && r["stage"] == "before_script"
                    && r["run_started"] == false
            }),
            "{rows:?}"
        );
    }

    async fn assert_precancelled_run_with_drain_skips_hooks_and_records_before_script() {
        let dir = tmp();
        let tape_path = dir.path().join("precancelled.ndjson");
        let recorder = TapeRecorder::create_external(&tape_path, ext_header(None))
            .await
            .unwrap();
        #[cfg(feature = "mcp")]
        let server = start_mock_mcp_server().await;
        #[cfg(feature = "mcp")]
        let spec = plan_with_optional_mcp(Some(server.uri()));
        #[cfg(not(feature = "mcp"))]
        let spec = plan_with_optional_mcp(None);

        let sink = Arc::new(TraceSink::default());
        drop(sink.recorder.set(recorder.clone()));
        let tape = ScriptTape {
            recorder: Some(recorder),
            replay: None,
        };
        let prepared = prepare_managed_run(spec, sink.clone(), tape).await;
        let (handle, cancel) = cancel_pair();
        handle.cancel();
        let completion = prepared
            .run_with_drain(
                &cancel,
                ManagedHooks {
                    before_run_started: || {
                        panic!("before_run_started must not run when pre-cancelled")
                    },
                    start: |_| panic!("start must not run when pre-cancelled"),
                    stop: || {},
                    before_terminal: || async {},
                },
            )
            .await;

        assert!(!completion.started, "{completion:?}");
        assert_eq!(
            completion.interrupt_stage,
            Some(InterruptStage::BeforeScript)
        );
        assert_before_script_drained_and_recorded(&sink, &tape_path);
    }

    async fn assert_shutdown_interrupted_drains_mcp_and_finalizes_before_script() {
        let dir = tmp();
        let tape_path = dir.path().join("shutdown-interrupted.ndjson");
        let recorder = TapeRecorder::create_external(&tape_path, ext_header(None))
            .await
            .unwrap();
        #[cfg(feature = "mcp")]
        let server = start_mock_mcp_server().await;
        #[cfg(feature = "mcp")]
        let spec = plan_with_optional_mcp(Some(server.uri()));
        #[cfg(not(feature = "mcp"))]
        let spec = plan_with_optional_mcp(None);

        let sink = Arc::new(TraceSink::default());
        drop(sink.recorder.set(recorder.clone()));
        let tape = ScriptTape {
            recorder: Some(recorder),
            replay: None,
        };
        let prepared = prepare_managed_run(spec, sink.clone(), tape).await;
        prepared
            .shutdown_interrupted(InterruptStage::BeforeScript)
            .await
            .unwrap();

        assert_before_script_drained_and_recorded(&sink, &tape_path);
    }

    #[tokio::test]
    async fn prepared_run_with_drain_runs_before_terminal_strictly_before_mcp_drain_and_distinguishes_startup_error()
     {
        assert_prepared_run_before_terminal_precedes_mcp_drain_and_run_finished().await;
        assert_before_run_started_error_drains_mcp_without_interrupt_stage().await;
        assert_precancelled_run_with_drain_skips_hooks_and_records_before_script().await;
        assert_shutdown_interrupted_drains_mcp_and_finalizes_before_script().await;
        assert_run_replay_with_preserves_before_terminal_before_drain().await;
    }

    struct NotifyOnStartSink {
        started: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl EventSink for NotifyOnStartSink {
        async fn record(&self, event: Event) {
            if matches!(event, Event::RunStarted { .. }) {
                self.started.notify_one();
            }
        }
    }

    async fn assert_external_cancelled_records_during_script() {
        let dir = tmp();
        let path = dir.path().join("ext-cancelled.ndjson");
        let recorder = TapeRecorder::create_external(&path, ext_header(None))
            .await
            .unwrap();
        let sink = Arc::new(CapturingSink {
            inner: Arc::new(InMemorySink::new()),
            recorder: recorder.clone(),
        });
        let tape = ScriptTape {
            recorder: Some(recorder),
            replay: None,
        };
        let prepared = prepare_managed_run(plan_with_optional_mcp(None), sink, tape).await;
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Finished(Err(ScriptError::Cancelled)))
            .unwrap();
        let (_h, cancel) = cancel_pair();
        let completion = prepared
            .run_with_drain(
                &cancel,
                ManagedHooks {
                    before_run_started: || Ok(()),
                    start: |_| Ok(ScriptRun::external(incoming)),
                    stop: || {},
                    before_terminal: || async {},
                },
            )
            .await;

        assert_eq!(
            completion.interrupt_stage,
            Some(InterruptStage::DuringScript)
        );
        assert!(!completion.outcome.ok && completion.outcome.error.is_none());
        assert!(
            completion
                .outcome
                .failed_nodes
                .iter()
                .any(|n| n == "<interrupted>")
        );
        let rows = entries(&path);
        assert!(rows.iter().any(|r| {
            r["type"] == "interrupted" && r["stage"] == "during_script" && r["run_started"] == true
        }));
    }

    async fn assert_vm_cancelled_stays_internal() {
        let dir = tmp();
        let path = dir.path().join("vm-cancelled.ndjson");
        let fixture = script(&spec_json(&budget(1, 30)), "await new Promise(() => {});");
        let started = Arc::new(Notify::new());
        let notify_sink = Arc::new(NotifyOnStartSink {
            started: started.clone(),
        });
        let recorder = TapeRecorder::create(&path, ext_header(None), notify_sink)
            .await
            .unwrap();
        let prepared = prepare_managed_run(
            fixture.spec.clone(),
            recorder.clone(),
            ScriptTape {
                recorder: Some(recorder),
                replay: None,
            },
        )
        .await;
        let (_h, cancel) = cancel_pair();
        let (completion, ()) = tokio::time::timeout(SETTLE, async {
            tokio::join!(
                prepared.run_with_drain(
                    &cancel,
                    ManagedHooks {
                        before_run_started: || Ok(()),
                        start: |params| fixture.vm.run(params),
                        stop: || {},
                        before_terminal: || async {},
                    },
                ),
                async {
                    started.notified().await;
                    fixture.vm.cancel();
                }
            )
        })
        .await
        .expect("vm cancel settles");

        assert!(completion.interrupt_stage.is_none(), "{completion:?}");
        assert!(matches!(
            completion.outcome.error,
            Some(RunFailure::Internal { ref message }) if message.contains("script was cancelled")
        ));
        let rows = entries(&path);
        assert!(!rows.iter().any(|r| r["type"] == "interrupted"), "{rows:?}");
    }

    #[tokio::test]
    async fn external_host_cancelled_records_during_script_while_vm_cancelled_stays_internal() {
        assert_external_cancelled_records_during_script().await;
        assert_vm_cancelled_stays_internal().await;
    }
}
