//! Calls cut off by the signal, and runs cut off before any call.

use super::*;

#[tokio::test]
async fn pending_promise_without_outstanding_calls_replays_without_waiting_for_its_deadline() {
    let fixture = Fixture::new(
        r#"
            await ctx.cmd.echo(["settled"]);
            console.info("recording-fixture-reached-pending-promise");
            await new Promise(() => {});
        "#,
    );
    let tape = fixture.file("pending.ndjson");
    let mut run = Live::start(worker().args(["run", &fixture.script(), "--record", &tape]));
    run.diagnostic("recording-fixture-reached-pending-promise")
        .await;
    run.signal(Signal::TERM);
    let live = run.exit(143).await;
    let entries = lines(&tape);
    assert_eq!(marker(&entries)["stage"], "during_script");
    assert!(entries.iter().all(|line| line["result"] != "unsettled"));
    let offline = replay(&tape, 1).await;
    assert_eq!(
        assert_interrupted(&live)["usage"],
        assert_interrupted(&offline)["usage"]
    );
}

const PAIR: &str = r#"
import { prompt } from "./payload.js";
import { plan } from "./plan.js";
export { plan };
export async function run(ctx) {
    return await Promise.all([ctx.agent.first(prompt), ctx.agent.second("second prompt")]);
}
"#;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture observes recording, both replay modes and live resume"
)]
async fn interrupted_parallel_calls_replay_in_order_and_resume_at_the_first_miss() {
    for (held, settled, resumed_tokens) in [("first", "second", 22), ("second", "first", 18)] {
        let fixture = Fixture::from_source(PAIR);
        let _provider = start_provider(&fixture, held, None).await;
        let tape = fixture.file("parallel.ndjson");
        let mut run = Live::start(worker().env("OPENAI_API_KEY", "fixture-key").args([
            "run",
            &fixture.script(),
            "--record",
            &tape,
        ]));
        let settled_id = format!("{settled}#1");
        run.through(|event| event["type"] == "node_finished" && event["node_id"] == settled_id)
            .await;
        fixture_file(&fixture.file(&format!("{held}.requests"))).await;
        run.signal(Signal::INT);
        let live = run.exit(130).await;
        let usage = &assert_interrupted(&live)["usage"];
        assert_eq!(usage["total_tokens"], 7);
        let mut entries = lines(&tape);
        assert_eq!(marker(&entries)["stage"], "during_script");
        let held_id = format!("{held}#1");
        let call = |id: &str| entries.iter().find(|line| line["node_id"] == id).unwrap();
        assert_eq!(call(&held_id)["result"], "unsettled");
        assert!(call(&settled_id)["result"].get("resolved").is_some());

        let ordered = replay(&tape, 1).await;
        assert_eq!(assert_interrupted(&ordered)["usage"], *usage);
        let terminals = |events: &[Value]| {
            events
                .iter()
                .filter(|line| line["event"]["type"] == "node_finished")
                .count()
        };
        assert_eq!(terminals(&ordered), 2);
        assert_eq!(
            ordered
                .iter()
                .filter(|line| line["event"]["type"] == "node_finished")
                .map(|line| &line["event"])
                .collect::<Vec<_>>(),
            live.iter()
                .filter(|line| line["event"]["type"] == "node_finished")
                .map(|line| &line["event"])
                .collect::<Vec<_>>()
        );
        for entry in &mut entries {
            entry.as_object_mut().unwrap().remove("order");
        }
        assert_no_drain(&entries);
        let fallback = fixture.file("fallback.ndjson");
        write_lines(&fallback, &entries);
        let unordered = replay(&fallback, 1).await;
        assert_eq!(assert_interrupted(&unordered)["usage"], *usage);
        assert_eq!(terminals(&unordered), 2);

        fs::write(fixture.file("hold"), "").unwrap();
        fs::write(fixture.file("tokens"), "10").unwrap();
        let resumed = run_command(
            worker().env("OPENAI_API_KEY", "fixture-key").args([
                "run",
                &fixture.script(),
                "--resume",
                &tape,
            ]),
            0,
        )
        .await;
        assert_eq!(terminal(&resumed)["ok"], true);
        assert_eq!(terminal(&resumed)["usage"]["total_tokens"], resumed_tokens);
        for model in ["first", "second"] {
            let invocations =
                fs::read_to_string(fixture.file(&format!("{model}.requests"))).unwrap();
            let expected = if held == "second" && model == "first" {
                1
            } else {
                2
            };
            assert_eq!(invocations.lines().count(), expected);
        }

        fs::write(
            fixture.file("payload.js"),
            "export const prompt = 'altered prompt';",
        )
        .unwrap();
        let miss = run_command(
            worker().args(["replay", &tape, "--script", &fixture.script()]),
            1,
        )
        .await;
        assert_eq!(terminal(&miss)["error"]["kind"], "replay_miss");
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "test setup and assertions cover two distinct startup states"
)]
async fn strict_replay_stops_at_the_recorded_startup_boundary() {
    for ready_server in [false, true] {
        let fixture = Fixture::from_source(
            r#"
import { plan } from "./plan.js";
export { plan };
export async function run(ctx) {
    await ctx.cmd.unexpected();
}
"#,
        );
        let mut servers = serde_json::Map::new();
        let mut tools = vec!["mcp.pending.*"];
        if ready_server {
            tools.push("mcp.first.*");
            let first = json!({
                "transport": "stdio", "effect": "read_only",
                "command": ["python3", "-c", MCP, fixture.file("draining"), fixture.file("release")],
            });
            servers.insert("first".into(), first);
            fs::write(fixture.file("release"), "").unwrap();
        }
        servers.insert(
            "pending".into(),
            json!({
                "transport": "stdio", "effect": "read_only",
                "command": ["sh", "-c", r#"read -r line && touch "$1" && exec sleep 30"#,
                            "fixture", fixture.file("waiting_for_initialize")],
            }),
        );
        let plan = json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {"probe": agent("probe", &tools)}, "mcp_servers": servers,
            "commands": {"unexpected": {"argv": ["touch", fixture.file("unexpected")]}},
        });
        fs::write(
            fixture.file("plan.js"),
            format!("export function plan() {{ return {plan}; }}"),
        )
        .unwrap();
        let tape = fixture.file("startup.ndjson");
        let run = Live::start(worker().args(["run", &fixture.script(), "--record", &tape]));
        fixture_file(&fixture.file("waiting_for_initialize")).await;
        run.signal(Signal::INT);
        let live = run.exit(130).await;
        assert_interrupted(&live);
        let entries = lines(&tape);
        assert_eq!(
            marker(&entries),
            &json!({"type":"interrupted", "stage":"before_script", "run_started":false})
        );
        assert!(!entries.iter().any(|line| line["phase"] == "drain"));
        let offline = replay(&tape, 1).await;
        let expected = if ready_server {
            vec![
                "mcp_server_starting",
                "mcp_server_handshaked",
                "mcp_server_starting",
                "mcp_server_shutting_down",
                "mcp_server_exited",
            ]
        } else {
            vec!["mcp_server_starting"]
        };
        assert_eq!(event_types(&offline), expected);
        assert!(!Path::new(&fixture.file("unexpected")).exists());
    }
}

#[derive(Default)]
struct StartGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl orno_core::events::EventSink for StartGate {
    async fn record(&self, event: orno_core::events::Event) {
        if matches!(event, orno_core::events::Event::RunStarted { .. }) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test records and replays a run held before VM dispatch"
)]
async fn interruption_after_run_started_before_dispatch_replays_an_empty_drain() {
    use std::collections::BTreeMap;
    use std::future::pending;
    use std::sync::Arc;

    use orno_core::agent::cancel_pair;
    use orno_core::events::Redactor;
    use orno_core::execution::{
        RunBindings, RunBuilder, ScriptRef, ScriptTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost,
        TapeRecorder, new_run_id,
    };
    use orno_core::pipeline::PipelineSpec;
    use orno_core::script::{ScriptLimits, ScriptVm};

    let fixture = Fixture::new("await ctx.cmd.echo(['must not dispatch']);");
    let vm = ScriptVm::load_async(Path::new(&fixture.script()), &ScriptLimits::default())
        .await
        .unwrap();
    let plan = vm.plan_async(BTreeMap::new()).await.unwrap();
    let spec = PipelineSpec::from_plan_value(plan, &["TOKEN".to_owned()]).unwrap();
    let redactor = Arc::new(Redactor::default());
    let sink = Arc::new(StartGate::default());
    let values = BTreeMap::from([("TOKEN".to_owned(), "placeholder-token".to_owned())]);
    let tape = fixture.file("before-dispatch.ndjson");
    let run_id = new_run_id();
    let recorder = TapeRecorder::create(
        Path::new(&tape),
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "pipeline.js".to_owned(),
                blake3: vm.entry_blake3().to_owned(),
            }),
            run_id: run_id.clone(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: None,
            refused: None,
        },
        sink.clone(),
    )
    .await
    .unwrap();
    let prepared = RunBuilder::new(spec, sink.clone(), redactor)
        .preflight(&values)
        .unwrap()
        .start(
            RunBindings {
                run_id,
                env: BTreeMap::new(),
                clock_ms: 0.0,
                started_at: tokio::time::Instant::now(),
                tape: ScriptTape {
                    recorder: Some(recorder),
                    replay: None,
                },
            },
            pending(),
        )
        .await
        .unwrap();
    let (handle, signal) = cancel_pair();
    let mut live = std::pin::pin!(prepared.run(&vm, &signal));
    tokio::select! {
        early = &mut live => panic!("run did not wait for dispatch: {early:?}"),
        entered = timeout(STEP, sink.entered.notified()) => entered.unwrap(),
    }
    handle.cancel();
    sink.release.notify_one();
    assert!(timeout(STEP, live).await.unwrap().started);
    let entries = lines(&tape);
    assert!(
        !entries
            .iter()
            .any(|entry| entry["type"] == "call" || entry["phase"] == "drain")
    );
    assert_eq!(
        marker(&entries),
        &json!({"type":"interrupted", "stage":"before_script", "run_started":true})
    );
    let offline = replay(&tape, 1).await;
    assert_eq!(event_types(&offline), ["run_started", "run_finished"]);
    assert_eq!(assert_interrupted(&offline)["usage"]["total_tokens"], 0);
}

#[tokio::test]
async fn interrupted_single_call_records_one_tombstone_and_resumes_live() {
    let fixture = Fixture::from_source(
        r#"
export function plan() {
    return {budget: {max_agent_calls: 1, timeout_secs: 30},
            commands: {held: {argv: ["sh", "-c", "touch entered; if [ ! -f release ]; then exec sleep 30; fi"]}}};
}
export async function run(ctx) {
    return (await ctx.cmd.held()).ok;
}
"#,
    );
    let tape = fixture.file("held.ndjson");
    let run = Live::start(worker().current_dir(fixture.dir.path()).args([
        "run",
        &fixture.script(),
        "--record",
        &tape,
    ]));
    fixture_file(&fixture.file("entered")).await;
    run.signal(Signal::INT);
    let events = run.exit(130).await;
    let live = assert_interrupted(&events);
    let mut entries = lines(&tape);
    assert_eq!(marker(&entries)["stage"], "during_script");
    for entry in &mut entries {
        entry.as_object_mut().unwrap().remove("order");
    }
    assert_no_drain(&entries);
    for strict in [tape.clone(), fixture.file("call-block.ndjson")] {
        if strict != tape {
            write_lines(&strict, &entries);
        }
        let replayed = replay(&strict, 1).await;
        assert_eq!(assert_interrupted(&replayed)["usage"], live["usage"]);
        assert_eq!(
            event_types(&replayed),
            [
                "run_started",
                "node_started",
                "node_finished",
                "run_finished"
            ]
        );
    }
    fs::remove_file(fixture.file("entered")).unwrap();
    fs::write(fixture.file("release"), "").unwrap();
    let resumed = run_command(
        worker().current_dir(fixture.dir.path()).args([
            "run",
            &fixture.script(),
            "--resume",
            &tape,
        ]),
        0,
    )
    .await;
    assert_eq!(terminal(&resumed)["output"], true);
    assert!(Path::new(&fixture.file("entered")).exists());
}

/// A stripped tape keeps call-block semantics only while it holds no shutdown event.
fn assert_no_drain(entries: &[Value]) {
    assert!(
        !entries.iter().any(is_drain),
        "stripped fixture holds a shutdown event"
    );
}
