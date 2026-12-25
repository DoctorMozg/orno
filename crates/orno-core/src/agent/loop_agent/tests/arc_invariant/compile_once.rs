//! Patterns and validators compiled once per run.

use super::*;

const HOT_PATH_TURNS: u32 = 50;
const HISTORY_PAIRS: usize = 20;
const WARMUPS: usize = 3;
const SAMPLES: usize = 10;

/// A struct-literal policy skips resolution; an invalid regex in it must still fail closed.
#[tokio::test]
async fn invalid_regex_in_a_literal_policy_blocks_before_any_request() {
    const BROKEN: &str = "acct-([A-Z";
    let transport = Arc::new(SharingProbe::new(echo_turns()));
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: transport.clone(),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: Vec::new(),
    });
    let req = AgentRequest {
        initial_prompt: format!("Mail {SYNTHETIC_EMAIL} the cut.").into(),
        history: vec![OrnoChatMessage::user(format!("owner {SYNTHETIC_EMAIL}"))],
        middleware: literal_pii(vec![email_rule(), regex_rule("broken", BROKEN)]),
        ..request()
    };

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("an invalid policy must not send anything");

    match &err {
        AgentError::PrivacyBlocked { decision } => assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::InvalidPolicy)
        ),
        other => panic!("expected a privacy block, got {other:?}"),
    }
    assert!(transport.take().is_empty(), "no request may be sent");
    for shown in [err.to_string(), format!("{err:?}")] {
        assert!(!shown.contains(SYNTHETIC_EMAIL), "{shown}");
        assert!(!shown.contains(BROKEN), "{shown}");
    }
}

/// Compiled regex state never shows in the serialized or debug form of a policy.
#[test]
fn compiled_policy_serializes_and_prints_like_its_literal() {
    let rules = vec![email_rule(), regex_rule("ticket", PATTERNS[0])];
    let resolved = resolved_pii(&rules);
    let literal = literal_pii(rules);

    let json = serde_json::to_string(&*resolved).expect("serializes");
    assert_eq!(
        json,
        r#"{"pii":{"recognizers":[{"kind":"email","id":"synthetic_email","action":"redact"},{"kind":"regex","id":"ticket","action":"redact","pattern":"ticket-[0-9]{6}"}]}}"#
    );
    assert_eq!(json, serde_json::to_string(&*literal).expect("serializes"));
    assert_eq!(format!("{resolved:?}"), format!("{literal:?}"));
    let pii = resolved.pii.as_ref().expect("pii is on");
    assert_eq!(
        format!("{pii:?}"),
        "PiiSettings { field_count: 0, recognizer_count: 2 }"
    );
}

/// The regexes plus a field rule on a mixed-case header name, checked against an ordinary header.
fn header_field_policy() -> Arc<ResolvedMiddleware> {
    let config: MiddlewareConfig = serde_json::from_value(serde_json::json!({"pii": {
        "fields": [{"id": "trace", "pointer": "/headers/X-Trace-Id", "action": "redact"}],
        "recognizers": pattern_rules(&PATTERNS),
    }}))
    .expect("valid pii declaration");
    Arc::new(config.resolve(None))
}

#[rstest::rstest]
#[case::no_headers(false)]
#[case::mixed_case_header_field(true)]
#[tokio::test]
async fn custom_regexes_compile_once_per_run(#[case] header_field: bool) {
    let fixture = HotPathFixture::build(true, 2, 3);
    counters::reset();
    let transport = Arc::new(ScriptedTransport::new(scripted_turns(4)));
    let (agent, mut req) = if header_field {
        fixture_agent(transport, &fixture, header_field_policy(), 4)
    } else {
        fixture_agent(transport, &fixture, regex_policy(&PATTERNS), 4)
    };
    if header_field {
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some("https://gateway.example/v1".into()),
            headers: BTreeMap::from([("X-Request-Source".into(), "ci".into())]),
        }));
    }

    agent
        .run("run_hot_path", "n", req)
        .await
        .result
        .expect("loop must complete");

    assert_eq!(counters::snapshot().regex_compiles, PATTERNS.len() as u64);
}

#[tokio::test]
async fn tool_argument_validator_compiles_once_per_run() {
    let fixture = HotPathFixture::build(false, 1, 3);
    counters::reset();

    run_fixture(
        Arc::new(ScriptedTransport::new(scripted_turns(4))),
        &fixture,
        regex_policy(&PATTERNS),
        4,
    )
    .await
    .result
    .expect("loop must complete");

    assert_eq!(counters::snapshot().validator_compiles, 1);
}

/// One full scripted run. Counts include policy resolution; the clock covers only `Agent::run`.
async fn hot_path_sample(fixture: &HotPathFixture) -> (Duration, counters::Counts) {
    counters::reset();
    let middleware = regex_policy(&PATTERNS);
    let transport = Arc::new(ScriptedTransport::new(scripted_turns(HOT_PATH_TURNS)));
    let (agent, req) = fixture_agent(transport, fixture, middleware, HOT_PATH_TURNS);
    let started = Instant::now();
    let run = agent.run("run_hot_path", "n", req).await;
    let elapsed = started.elapsed();
    assert_eq!(run.result.expect("hot path run completes").content, "done");
    (elapsed, counters::snapshot())
}

async fn measure(fixture: &HotPathFixture) -> (Vec<u128>, counters::Counts) {
    let (_, counts) = hot_path_sample(fixture).await;
    for _ in 1..WARMUPS {
        assert_eq!(
            hot_path_sample(fixture).await.1,
            counts,
            "counts are deterministic"
        );
    }
    let mut samples = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let (elapsed, sample_counts) = hot_path_sample(fixture).await;
        assert_eq!(sample_counts, counts, "counts are deterministic");
        samples.push(elapsed.as_micros());
    }
    (samples, counts)
}

fn median(samples: &[u128]) -> u128 {
    assert!(!samples.is_empty(), "a median needs samples");
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let mid = sorted.len() / 2;
    if sorted.len().is_multiple_of(2) {
        u128::midpoint(sorted[mid - 1], sorted[mid])
    } else {
        sorted[mid]
    }
}

fn joined(samples: &[u128]) -> String {
    samples
        .iter()
        .map(u128::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// Release-mode measurement compared against a baseline build; it reports and never judges timing.
#[tokio::test]
#[ignore = "release measurement: run with --ignored --exact --nocapture --test-threads=1"]
#[expect(
    clippy::print_stdout,
    reason = "the measurement line is the test's output"
)]
async fn middleware_hot_path_measurement() {
    let tool_turns = usize::try_from(HOT_PATH_TURNS - 1).expect("fits usize");
    let clean = HotPathFixture::build(false, HISTORY_PAIRS, tool_turns);
    let protected = HotPathFixture::build(true, HISTORY_PAIRS, tool_turns);
    let mut hasher = blake3::Hasher::new();
    hasher.update(PATTERNS.join("\n").as_bytes());
    clean.digest(&mut hasher);
    protected.digest(&mut hasher);

    let (clean_samples, clean_counts): (Vec<u128>, _) = measure(&clean).await;
    let (protected_samples, protected_counts): (Vec<u128>, _) = measure(&protected).await;

    println!(
        "\nmiddleware_hot_path_measurement: seed={FIXTURE_SEED:#x} fixture_blake3={} \
         turns={HOT_PATH_TURNS} regexes={} warmups={WARMUPS} samples={SAMPLES} \
         clean_median_us={} protected_median_us={} \
         clean_message_clones={} protected_message_clones={} \
         clean_tool_clones={} protected_tool_clones={} \
         clean_regex_compiles={} protected_regex_compiles={} \
         clean_validator_compiles={} protected_validator_compiles={} \
         clean_samples_us={} protected_samples_us={}",
        hasher.finalize().to_hex(),
        PATTERNS.len(),
        median(&clean_samples),
        median(&protected_samples),
        clean_counts.message_clones,
        protected_counts.message_clones,
        clean_counts.tool_clones,
        protected_counts.tool_clones,
        clean_counts.regex_compiles,
        protected_counts.regex_compiles,
        clean_counts.validator_compiles,
        protected_counts.validator_compiles,
        joined(&clean_samples),
        joined(&protected_samples),
    );
    assert!(
        protected_counts.regex_compiles > 0,
        "regex compilation is counted"
    );
    assert!(
        protected_counts.validator_compiles > 0,
        "validator compilation is counted"
    );
}
