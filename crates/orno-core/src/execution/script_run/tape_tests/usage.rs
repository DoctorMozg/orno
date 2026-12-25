//! Token and cache usage in recorded calls, and what a replay charges.

use super::*;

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
