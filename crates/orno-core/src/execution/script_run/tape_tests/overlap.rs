//! Recordings of calls whose events interleave.

use super::*;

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
