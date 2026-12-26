//! A resume keeps every recorded call in its own slot.

use super::*;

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
