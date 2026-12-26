//! Requests share the history instead of copying it.

use super::*;

/// Transport stub that retains an `Arc::clone` of every `LlmRequest.messages`
/// it receives. Forces the agent loop's `Arc::make_mut` calls onto the
/// copy-on-write path: refcount > 1 means the loop must deep-clone the
/// history into a fresh allocation, leaving the retained clone untouched.
struct RetainingTransport {
    /// One entry per `complete()` call, in observation order.
    captured: Mutex<Vec<Arc<Vec<OrnoChatMessage>>>>,
    /// Scripted responses, popped front-to-back.
    responses: Mutex<VecDeque<LlmResponse>>,
}

impl RetainingTransport {
    fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            captured: Mutex::new(Vec::new()),
            responses: Mutex::new(responses.into()),
        }
    }

    fn captured(&self) -> Vec<Arc<Vec<OrnoChatMessage>>> {
        self.captured
            .lock()
            .expect("RetainingTransport mutex poisoned")
            .clone()
    }
}

#[async_trait]
impl LlmTransport for RetainingTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        // The load-bearing line: retain a strong clone of the messages
        // Arc so the next iteration's `Arc::make_mut` cannot mutate in
        // place. If the loop's invariant is broken (e.g., a future
        // refactor accidentally shares the same Arc with no CoW guard),
        // this clone would alias the loop's storage and mutations
        // would leak across iterations.
        self.captured
            .lock()
            .expect("RetainingTransport mutex poisoned")
            .push(Arc::clone(&req.messages));
        self.responses
            .lock()
            .expect("RetainingTransport mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single-iteration loop with multi-step retain+assert CoW verification"
)]
async fn transport_that_retains_arc_does_not_cause_deep_clone() {
    // F-H4 invariant test: a transport that retains an Arc::clone of
    // `LlmRequest.messages` must not corrupt the agent loop's
    // history. The loop calls `Arc::make_mut` on every push; with
    // refcount > 1 (because the transport held a clone), make_mut
    // deep-clones into a fresh allocation. The retained clone stays
    // pinned to the original (empty) vector while the loop continues
    // to push into its own copy.
    //
    // Asserting that the retained Arc from the first call and the Arc
    // received on the second call point to DIFFERENT allocations
    // proves CoW happened. If they pointed to the same allocation,
    // `Arc::make_mut` would have mutated in place and the retained
    // clone would have observed the new ToolCalls/ToolResult messages
    // — a determinism breach across iterations.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"));

    // First response is a tool call (forces a `messages` push), second
    // is a text answer that terminates the loop.
    let first = LlmResponse {
        finish_reason: Some("tool_calls".to_string()),
        usage: Some(Usage {
            input_tokens: 1,
            output_tokens: 1,
            total_tokens: 2,
            ..Default::default()
        }),
        tool_calls: vec![OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "EchoTool".into(),
            fn_arguments: serde_json::json!({}),
        }],
        ..LlmResponse::default()
    };
    let second = LlmResponse {
        content: "done".into(),
        finish_reason: Some("stop".to_string()),
        usage: Some(Usage {
            input_tokens: 1,
            output_tokens: 1,
            total_tokens: 2,
            ..Default::default()
        }),
        ..LlmResponse::default()
    };
    let transport = Arc::new(RetainingTransport::new(vec![first, second]));

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: transport.clone(),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.allowed_tools = vec!["EchoTool".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("loop must complete");

    let captured = transport.captured();
    assert_eq!(
        captured.len(),
        2,
        "transport must observe two requests across the iteration",
    );
    // The retained clone of the first request and the Arc received on
    // the second request must point to DIFFERENT allocations. If they
    // shared an allocation, `Arc::make_mut` skipped its CoW path and
    // mutated the history the transport already held — exactly the
    // determinism breach the invariant guards against.
    assert!(
        !Arc::ptr_eq(&captured[0], &captured[1]),
        "Arc::make_mut must deep-clone when the transport retains a clone; \
         got identical allocation across iterations",
    );
    // The retained first-call clone must still observe the original
    // (empty) message history. If the loop mutated in place, the
    // pushed ToolCalls turn would be visible here.
    assert!(
        captured[0].is_empty(),
        "first-call retained clone must remain empty; loop must have pushed into its own copy",
    );
    // The second-call clone carries the assistant's tool-call turn
    // followed by the tool result the loop pushed after dispatch.
    assert_eq!(
        captured[1].len(),
        2,
        "second-call clone must carry the new ToolCalls and ToolResult messages",
    );
}

/// With no policy, a privacy check that finds nothing, and that check plus a stage that changes
/// nothing, every turn carries the loop's own history and tool list, and the runs send the same.
#[tokio::test]
async fn clean_requests_share_the_loop_arcs_with_or_without_a_no_op_stage() {
    let stage = Arc::new(WatchingStage::default());
    let mut sent = Vec::new();
    for (middleware, staged) in [
        (None, false),
        (Some(regex_policy(&PATTERNS)), false),
        (Some(regex_policy(&PATTERNS)), true),
    ] {
        let transport = Arc::new(SharingProbe::new(echo_turns()));
        let mut agent = echo_agent(transport.clone());
        if staged {
            agent = agent.with_middleware_stage(stage.clone());
        }
        counters::reset();

        let out = agent
            .run("run_test", "n", echo_request(middleware))
            .await
            .result
            .expect("loop must complete");

        let counts = counters::snapshot();
        assert_eq!(counts.message_clones, 0, "{counts:?}");
        let probes = transport.take();
        assert_eq!(probes.len(), 3);
        for (turn, probe) in probes.iter().enumerate() {
            assert!(
                probe.history_refs >= 2,
                "turn {turn}: the request must share the loop's history, not a deep copy",
            );
            assert_eq!(
                probe.history_addr, probes[0].history_addr,
                "turn {turn}: every request must carry the loop's one history allocation",
            );
            assert!(
                Arc::ptr_eq(&probe.tools, &probes[0].tools),
                "turn {turn}: the tool list must be the same allocation on every turn",
            );
        }
        let history = probes.iter().map(|p| &p.messages).collect::<Vec<_>>();
        sent.push((
            out.content,
            serde_json::to_string(&history).expect("serializes"),
        ));
    }

    assert_eq!(sent[1], sent[0], "a clean check changes nothing");
    assert_eq!(sent[2], sent[0], "a no-op stage changes nothing");
    let one_turn = [
        (LlmCallKind::Turn, "request"),
        (LlmCallKind::Turn, "response"),
    ];
    assert_eq!(
        *stage.seen.lock().expect("poisoned"),
        one_turn.repeat(3),
        "the stage runs on every turn"
    );
}

/// Counts privacy-triggered copies: none on a clean history, one to one per request otherwise,
/// and the copies leave the loop's own history whole.
#[rstest::rstest]
#[case::clean(false)]
#[case::protected(true)]
#[tokio::test]
async fn privacy_copies_the_history_only_to_rewrite_it(#[case] protected: bool) {
    let fixture = HotPathFixture::build(protected, 2, 2);
    counters::reset();
    let middleware = regex_policy(&PATTERNS);
    let transport = Arc::new(SharingProbe::new(scripted_turns(3)));

    run_fixture(transport.clone(), &fixture, middleware, 3)
        .await
        .result
        .expect("loop must complete");

    let counts = counters::snapshot();
    let probes = transport.take();
    let sent = serde_json::to_string(&probes.iter().map(|p| &p.messages).collect::<Vec<_>>())
        .expect("serializes");
    if protected {
        assert!(sent.contains("[REDACTED:REGEX]"));
        assert!(
            !sent.contains("ticket-"),
            "raw matches must not reach the transport"
        );
        assert!(
            (1..=probes.len() as u64).contains(&counts.message_clones),
            "a rewrite must copy, at most once per request: {counts:?}"
        );
    } else {
        assert_eq!(counts.message_clones, 0, "{counts:?}");
    }
    assert_eq!(probes.len(), 3);
    for (turn, pair) in probes.windows(2).enumerate() {
        let (before, after) = (&pair[0].messages, &pair[1].messages);
        assert_eq!(
            after.len(),
            before.len() + 2,
            "turn {turn}: one call and one result are added"
        );
        assert_eq!(
            serde_json::to_string(&after[..before.len()]).expect("serializes"),
            serde_json::to_string(before).expect("serializes"),
            "turn {turn}: earlier messages reach the next request unchanged"
        );
    }
}
