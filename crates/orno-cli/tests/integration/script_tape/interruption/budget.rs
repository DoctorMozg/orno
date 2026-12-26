//! Runs interrupted after they broke their budget.

use super::*;

#[tokio::test]
async fn interrupted_drain_after_budget_breach_replays_the_committed_outcome() {
    let fixture = mcp_drain_fixture(Some(6));
    let tape = fixture.file("budget-drain.ndjson");
    let mut run = Live::start(
        worker()
            .current_dir(fixture.dir.path())
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
            .args(["run", &fixture.script(), "--record", &tape]),
    );
    run.through(|event| event["type"] == "mcp_server_shutting_down")
        .await;
    fixture_file(&fixture.file("draining")).await;
    run.signal(Signal::TERM);
    run.diagnostic("SIGTERM received").await;
    fs::write(fixture.file("release"), "").unwrap();
    let live = run.exit(143).await;
    let end = assert_interrupted(&live);
    assert_eq!(end["usage"]["total_tokens"], 7);
    let mut entries = lines(&tape);
    assert_eq!(marker(&entries)["stage"], "during_script");
    assert!(
        entries
            .iter()
            .any(|line| line["result"]["budget_exceeded"]["budget_kind"] == "tokens")
    );

    let unmarked = fixture.file("unmarked-budget.ndjson");
    let control: Vec<_> = entries
        .iter()
        .filter(|line| line["type"] != "interrupted")
        .cloned()
        .collect();
    write_lines(&unmarked, &control);
    assert_eq!(
        terminal(&replay(&unmarked, 1).await)["error"]["kind"],
        "budget_exceeded"
    );

    let fallback = fixture.file("fallback-budget.ndjson");
    for entry in &mut entries {
        entry.as_object_mut().unwrap().remove("order");
    }
    write_lines(&fallback, &entries);
    assert_gap_refused(
        &fixture,
        worker().args(["replay", &fallback]),
        &fallback,
        &[],
    )
    .await;
    let renumbered = orderless_control(&fixture, &tape, "fallback-budget-control.ndjson");
    for recording in [&tape, &renumbered] {
        let offline = replay(recording, 1).await;
        let replayed = assert_interrupted(&offline);
        assert_eq!(replayed["usage"], end["usage"]);
        assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
        assert!(event_types(&offline).ends_with(&[
            "mcp_server_shutting_down",
            "mcp_server_exited",
            "run_finished",
        ]));
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture verifies parallel completion, strict replay and live resume"
)]
async fn interrupted_parallel_budget_breach_preserves_recorded_settlement() {
    let fixture = Fixture::from_source(
        r#"
import { prompt } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    const first = ctx.agent.first(prompt);
    const second = ctx.agent.second("second prompt").then(result => {
        console.info("second-reply-settled");
        return result;
    });
    return await Promise.all([first, second]);
}
"#,
    );
    let _provider = start_provider(&fixture, "first", Some(6)).await;
    let tape = fixture.file("parallel-budget.ndjson");
    let mut run = Live::start(worker().env("OPENAI_API_KEY", "fixture-key").args([
        "run",
        &fixture.script(),
        "--record",
        &tape,
    ]));
    fixture_file(&fixture.file("first.requests")).await;
    run.diagnostic("second-reply-settled").await;
    fs::write(fixture.file("hold"), "").unwrap();
    run.through(|event| event["type"] == "mcp_server_shutting_down")
        .await;
    fixture_file(&fixture.file("draining")).await;
    run.signal(Signal::TERM);
    run.diagnostic("SIGTERM received").await;
    fs::write(fixture.file("release"), "").unwrap();
    let live = run.exit(143).await;
    let end = assert_interrupted(&live);
    assert_eq!(end["usage"]["total_tokens"], 8);
    let node_order = |kind: &str| {
        live.iter()
            .map(|line| &line["event"])
            .filter(|event| event["type"] == kind)
            .map(|event| event["node_id"].as_str().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(node_order("node_started"), ["first#1", "second#1"]);
    assert_eq!(node_order("node_finished"), ["second#1", "first#1"]);

    let entries = lines(&tape);
    assert_eq!(marker(&entries)["stage"], "during_script");
    let recorded = |id: &str| entries.iter().find(|line| line["node_id"] == id).unwrap();
    assert_eq!(
        recorded("first#1")["result"]["budget_exceeded"]["budget_kind"],
        "tokens"
    );
    assert!(recorded("second#1")["result"].get("resolved").is_some());

    let unmarked = fixture.file("unmarked-parallel-budget.ndjson");
    write_lines(
        &unmarked,
        &entries
            .iter()
            .filter(|line| line["type"] != "interrupted")
            .cloned()
            .collect::<Vec<_>>(),
    );
    let budget_failure = replay(&unmarked, 1).await;
    assert_eq!(
        terminal(&budget_failure)["error"]["kind"],
        "budget_exceeded"
    );
    assert_eq!(terminal(&budget_failure)["usage"], end["usage"]);

    let fallback = strip_order_lines(&fixture, &tape, "fallback-parallel-budget.ndjson");
    assert_gap_refused(
        &fixture,
        worker().args(["replay", &fallback]),
        &fallback,
        &[],
    )
    .await;
    let control = orderless_control(&fixture, &tape, "fallback-parallel-budget-control.ndjson");
    for recording in [&tape, &control] {
        let offline = replay(recording, 1).await;
        assert_eq!(assert_interrupted(&offline)["usage"], end["usage"]);
        assert_eq!(terminal(&offline)["failed_nodes"], end["failed_nodes"]);
    }

    fs::write(fixture.file("tokens"), "1").unwrap();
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
    assert_eq!(terminal(&resumed)["usage"]["total_tokens"], 4);

    fs::write(
        fixture.file("payload.js"),
        "export const prompt = 'altered prompt';",
    )
    .unwrap();
    for recording in [&tape, &control] {
        let miss = run_command(
            worker().args(["replay", recording, "--script", &fixture.script()]),
            1,
        )
        .await;
        assert_eq!(terminal(&miss)["error"]["kind"], "replay_miss");
    }
}
