use super::helpers::{
    EchoTool, QueuedOutputTool, SYNTHETIC_EMAIL, email_rule, literal_pii, regex_rule, request,
    resolved_pii, text_response, tool_calls_response,
};
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, AgentRequest, AgentRun, LlmCallKind};
use crate::error::{AgentError, LlmError};
use crate::events::{InMemorySink, Redactor};
use crate::llm::dummy::ScriptedTransport;
use crate::llm::{
    EndpointOverride, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatTool,
    OrnoChatToolCall, ReasoningPart, Usage,
};
use crate::middleware::pipeline::counters;
use crate::middleware::privacy::{BlockReason, Disposition, PrivacyAction, Recognizer};
use crate::middleware::{
    MiddlewareConfig, MiddlewareStage, ResolvedMiddleware, StageOutcome, StageRequest,
    StageResponse,
};
use crate::tool::ToolEffect;
use async_trait::async_trait;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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

const PATTERNS: [&str; 5] = [
    r"ticket-[0-9]{6}",
    r"acct-[A-Z]{4}-[0-9]{4}",
    r"token_[0-9a-f]{16}",
    r"badge#[0-9]{5}",
    r"ref:[A-Z]{3}[0-9]{3}",
];
const FIXTURE_SEED: u64 = 0x9E37_79B9_7F4A_7C15;
const HOT_PATH_TURNS: u32 = 50;
const HISTORY_PAIRS: usize = 20;
const WARMUPS: usize = 3;
const SAMPLES: usize = 10;

fn pattern_rules(patterns: &[&str]) -> Vec<Recognizer> {
    patterns
        .iter()
        .enumerate()
        .map(|(index, pattern)| regex_rule(&format!("pattern_{index}"), pattern))
        .collect()
}

fn regex_policy(patterns: &[&str]) -> Arc<ResolvedMiddleware> {
    resolved_pii(&pattern_rules(patterns))
}

/// What one request looked like on arrival, without holding its history alive.
struct Probe {
    history_refs: usize,
    history_addr: usize,
    tools: Arc<Vec<OrnoChatTool>>,
    messages: Vec<OrnoChatMessage>,
}

struct SharingProbe {
    responses: Mutex<VecDeque<LlmResponse>>,
    probes: Mutex<Vec<Probe>>,
}

impl SharingProbe {
    fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            probes: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Vec<Probe> {
        std::mem::take(&mut *self.probes.lock().expect("SharingProbe mutex poisoned"))
    }
}

#[async_trait]
impl LlmTransport for SharingProbe {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.probes
            .lock()
            .expect("SharingProbe mutex poisoned")
            .push(Probe {
                history_refs: Arc::strong_count(&req.messages),
                history_addr: Arc::as_ptr(&req.messages).addr(),
                tools: Arc::clone(&req.tools),
                messages: (*req.messages).clone(),
            });
        self.responses
            .lock()
            .expect("SharingProbe mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }
}

fn echo_turns() -> Vec<LlmResponse> {
    let call = |id| tool_calls_response(&[(id, "EchoTool", serde_json::json!({}))]);
    vec![call("c1"), call("c2"), text_response("done")]
}

fn echo_agent(transport: Arc<dyn LlmTransport>) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"))],
    })
}

fn echo_request(middleware: Option<Arc<ResolvedMiddleware>>) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = 4;
    req.policy.max_tool_calls = 2;
    req.allowed_tools = vec!["EchoTool".into()];
    if let Some(middleware) = middleware {
        req.middleware = middleware;
    }
    req
}

/// Records every hook call and changes nothing.
#[derive(Default)]
struct WatchingStage {
    seen: Mutex<Vec<(LlmCallKind, &'static str)>>,
}

#[async_trait]
impl MiddlewareStage for WatchingStage {
    fn name(&self) -> &'static str {
        "watcher"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        self.seen
            .lock()
            .expect("WatchingStage mutex poisoned")
            .push((stage.kind, "request"));
        StageOutcome::Continue
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        self.seen
            .lock()
            .expect("WatchingStage mutex poisoned")
            .push((stage.kind, "response"));
        StageOutcome::Continue
    }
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
        assert_eq!(
            (counts.message_clones, counts.tool_clones),
            (0, 0),
            "{counts:?}"
        );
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

const BLOCKED_REF: &str = "ref:ABC123";

struct ReasoningStage {
    edit: bool,
    reply: bool,
}

#[async_trait]
impl MiddlewareStage for ReasoningStage {
    fn name(&self) -> &'static str {
        "reasoning_editor"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        if !self.reply
            && stage
                .request
                .messages
                .iter()
                .any(|m| matches!(m, OrnoChatMessage::ToolCalls { .. }))
        {
            let messages = Arc::make_mut(&mut stage.request.messages);
            messages.insert(0, OrnoChatMessage::user("workflow note"));
            if self.edit
                && let Some(OrnoChatMessage::ToolCalls { reasoning, .. }) = messages
                    .iter_mut()
                    .find(|m| matches!(m, OrnoChatMessage::ToolCalls { .. }))
            {
                reasoning.push(ReasoningPart::Text {
                    text: BLOCKED_REF.into(),
                });
            }
        }
        StageOutcome::Continue
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        if self.reply && self.edit && !stage.response.tool_calls.is_empty() {
            stage.response.reasoning.push(ReasoningPart::Text {
                text: BLOCKED_REF.into(),
            });
        }
        StageOutcome::Continue
    }
}

#[rstest::rstest]
#[case::provider_reasoning_moved(false, false)]
#[case::stage_reasoning(true, false)]
#[case::provider_reply_unchanged(false, true)]
#[case::stage_reply_reasoning(true, true)]
#[tokio::test]
async fn reasoning_a_stage_writes_is_checked_before_dispatch(
    #[case] edit: bool,
    #[case] reply: bool,
) {
    let mut first = tool_calls_response(&[("c1", "EchoTool", serde_json::json!({}))]);
    first.reasoning = vec![ReasoningPart::Text {
        text: format!("provider thought about {BLOCKED_REF}"),
    }];
    let reasoning = first.reasoning.clone();
    let transport = Arc::new(SharingProbe::new(vec![first, text_response("done")]));
    let middleware = resolved_pii(&[Recognizer::Regex {
        id: "blocked_ref".into(),
        action: PrivacyAction::Block,
        pattern: r"ref:[A-Z]{3}[0-9]{3}".into(),
    }]);

    let run = echo_agent(transport.clone())
        .with_middleware_stage(Arc::new(ReasoningStage { edit, reply }))
        .run("run_test", "n", echo_request(Some(middleware)))
        .await;

    let probes = transport.take();
    if edit {
        let err = run
            .result
            .expect_err("a stage cannot write a blocked match into reasoning");
        assert!(
            matches!(&err, AgentError::PrivacyBlocked { decision }
                if decision.disposition == Disposition::Blocked(BlockReason::Rule)),
            "got {err:?}"
        );
        assert_eq!(
            probes.len(),
            1,
            "the edited reasoning never reaches the transport"
        );
    } else {
        assert_eq!(
            run.result
                .expect("provider reasoning goes back as it came")
                .content,
            "done"
        );
        assert_eq!(probes.len(), 2);
        let messages = &probes[1].messages;
        assert!(messages.iter().any(|m| matches!(m,
            OrnoChatMessage::ToolCalls { reasoning: sent, .. } if *sent == reasoning
        )));
        if !reply {
            assert_eq!(messages[0], OrnoChatMessage::user("workflow note"));
        }
    }
}

struct SignedReasoningStage {
    edit_signed: bool,
}

#[async_trait]
impl MiddlewareStage for SignedReasoningStage {
    fn name(&self) -> &'static str {
        "signed_reasoning_editor"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        if let Some(OrnoChatMessage::ToolCalls { reasoning, .. }) =
            Arc::make_mut(&mut stage.request.messages).first_mut()
        {
            if self.edit_signed {
                reasoning[1] = ReasoningPart::Text {
                    text: "edited signed text".into(),
                };
            } else {
                reasoning.push(ReasoningPart::Text {
                    text: format!("unsigned {SYNTHETIC_EMAIL}"),
                });
            }
        }
        StageOutcome::Continue
    }
}

#[rstest::rstest]
#[case::append_unsigned(false)]
#[case::edit_signed(true)]
#[tokio::test]
async fn request_stages_preserve_signed_reasoning_groups(#[case] edit_signed: bool) {
    let mut first = tool_calls_response(&[("c1", "EchoTool", serde_json::json!({}))]);
    first.reasoning = vec![
        ReasoningPart::Signature {
            signature: "provider-signature".into(),
        },
        ReasoningPart::Text {
            text: format!("signed {SYNTHETIC_EMAIL}"),
        },
    ];
    let signed = serde_json::to_vec(&first.reasoning).unwrap();
    let transport = Arc::new(SharingProbe::new(vec![first, text_response("done")]));
    let run = echo_agent(transport.clone())
        .with_middleware_stage(Arc::new(SignedReasoningStage { edit_signed }))
        .run(
            "run_test",
            "n",
            echo_request(Some(resolved_pii(&[email_rule()]))),
        )
        .await;

    let probes = transport.take();
    if edit_signed {
        assert!(
            matches!(&run.result, Err(AgentError::HookAborted { hook, .. })
            if hook == "middleware.reasoning"),
            "{:?}",
            run.result
        );
        assert_eq!(probes.len(), 1);
    } else {
        run.result
            .expect("the original signature and text are retained");
        let OrnoChatMessage::ToolCalls { reasoning, .. } = &probes[1].messages[0] else {
            panic!("expected the original call batch");
        };
        assert_eq!(serde_json::to_vec(&reasoning[..2]).unwrap(), signed);
        assert!(matches!(&reasoning[2], ReasoningPart::Text { text }
            if text.starts_with("unsigned ") && !text.contains(SYNTHETIC_EMAIL)));
    }
}

/// Adds a synthetic address to the offered tool's description and schema from the second turn.
#[derive(Default)]
struct ToolTaggingStage {
    turns: Mutex<u32>,
}

#[async_trait]
impl MiddlewareStage for ToolTaggingStage {
    fn name(&self) -> &'static str {
        "tool_tagger"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        let mut turns = self.turns.lock().expect("ToolTaggingStage mutex poisoned");
        *turns += 1;
        if *turns >= 2 {
            let tool = &mut Arc::make_mut(&mut stage.request.tools)[0];
            tool.description = format!("{} Owner {SYNTHETIC_EMAIL}.", tool.description);
            tool.schema = serde_json::json!({"description": format!("owner {SYNTHETIC_EMAIL}")});
        }
        StageOutcome::Continue
    }
}

/// Tool declarations are identities: a secret a stage writes into one blocks the request.
#[tokio::test]
async fn a_secret_a_stage_adds_to_a_tool_declaration_blocks_before_dispatch() {
    let transport = Arc::new(SharingProbe::new(echo_turns()));
    counters::reset();
    let middleware = resolved_pii(&[email_rule()]);

    let run = echo_agent(transport.clone())
        .with_middleware_stage(Arc::new(ToolTaggingStage::default()))
        .run("run_test", "n", echo_request(Some(middleware)))
        .await;

    let err = run.result.expect_err("a tagged tool list must not be sent");
    match &err {
        AgentError::PrivacyBlocked { decision } => assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Identity)
        ),
        other => panic!("expected a privacy block, got {other:?}"),
    }
    let probes = transport.take();
    assert_eq!(probes.len(), 1, "only the untouched first turn is sent");
    let tools = serde_json::to_string(&*probes[0].tools).expect("serializes");
    assert!(!tools.contains(SYNTHETIC_EMAIL), "{tools}");
    let transcript = format!("{:?}", run.transcript);
    for shown in [err.to_string(), format!("{err:?}"), transcript] {
        assert!(!shown.contains(SYNTHETIC_EMAIL), "{shown}");
    }
    let counts = counters::snapshot();
    assert_eq!(counts.message_clones, 0, "the history is clean: {counts:?}");
    assert!(
        counts.tool_clones <= 1,
        "refusing the stage's tool list needs at most one copy: {counts:?}"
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
    assert_eq!(
        counts.tool_clones, 0,
        "tool schemas never match, so they are never copied"
    );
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

#[tokio::test]
async fn valid_literal_policy_protects_like_a_resolved_one() {
    let fixture = HotPathFixture::build(true, 1, 1);
    let literal = Arc::new(SharingProbe::new(scripted_turns(2)));
    let resolved = Arc::new(SharingProbe::new(scripted_turns(2)));

    run_fixture(
        literal.clone(),
        &fixture,
        literal_pii(pattern_rules(&PATTERNS)),
        2,
    )
    .await
    .result
    .expect("loop must complete");
    run_fixture(resolved.clone(), &fixture, regex_policy(&PATTERNS), 2)
        .await
        .result
        .expect("loop must complete");

    let sent = |probes: Vec<Probe>| -> Vec<String> {
        probes
            .into_iter()
            .map(|probe| serde_json::to_string(&probe.messages).expect("serializes"))
            .collect()
    };
    let literal_sent = sent(literal.take());
    assert_eq!(literal_sent.len(), 2);
    for body in &literal_sent {
        assert!(body.contains("[REDACTED:REGEX]"), "{body}");
        assert!(!body.contains("ticket-"), "{body}");
    }
    assert_eq!(literal_sent, sent(resolved.take()));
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

/// Seeded history and tool outputs. The protected and clean variants have identical
/// lengths; only the clean one breaks every pattern's separator.
struct HotPathFixture {
    history: Vec<OrnoChatMessage>,
    outputs: Vec<String>,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn words(&mut self, bytes: usize) -> String {
        let mut out = String::with_capacity(bytes);
        while out.len() < bytes {
            let letter = b'a' + u8::try_from(self.next() % 26).expect("below 26");
            out.push(if self.next().is_multiple_of(7) {
                ' '
            } else {
                char::from(letter)
            });
        }
        out
    }
}

impl HotPathFixture {
    fn build(protected: bool, history_pairs: usize, tool_turns: usize) -> Self {
        let mut rng = Rng(FIXTURE_SEED);
        let mut text = |bytes: usize| {
            let n = rng.next();
            let line = format!(
                "ticket-{:06} acct-ABCD-{:04} token_{n:016x} badge#{:05} ref:XYZ{:03} ",
                n % 1_000_000,
                n % 10_000,
                n % 100_000,
                n % 1000,
            );
            let line = if protected {
                line
            } else {
                [
                    ("ticket-", "ticket~"),
                    ("acct-", "acct~"),
                    ("token_", "token~"),
                ]
                .into_iter()
                .chain([("badge#", "badge~"), ("ref:", "ref~")])
                .fold(line, |line, (from, to)| line.replace(from, to))
            };
            line + &rng.words(bytes)
        };
        let history = (0..history_pairs)
            .flat_map(|_| {
                [
                    OrnoChatMessage::user(text(900)),
                    OrnoChatMessage::assistant(text(900)),
                ]
            })
            .collect();
        let outputs = (0..tool_turns).map(|_| text(450)).collect();
        Self { history, outputs }
    }

    fn digest(&self, hasher: &mut blake3::Hasher) {
        let history = serde_json::to_vec(&self.history).expect("serializes");
        hasher.update(&history);
        for output in &self.outputs {
            hasher.update(output.as_bytes());
        }
    }
}

/// `turns` model calls: tool calls on all but the last, then a plain answer.
fn scripted_turns(turns: u32) -> Vec<LlmResponse> {
    let mut responses: Vec<_> = (1..turns)
        .map(|n| {
            ScriptedTransport::tool_call_response(
                format!("c{n}"),
                QueuedOutputTool::NAME,
                serde_json::json!({}),
            )
        })
        .collect();
    responses.push(ScriptedTransport::text_response("done"));
    responses
}

fn fixture_agent(
    transport: Arc<dyn LlmTransport>,
    fixture: &HotPathFixture,
    middleware: Arc<ResolvedMiddleware>,
    turns: u32,
) -> (LoopAgent, AgentRequest) {
    let agent = LoopAgent::new(LoopAgentConfig {
        transport,
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(QueuedOutputTool::new(fixture.outputs.clone()))],
    });
    let mut req = AgentRequest {
        history: fixture.history.clone(),
        middleware,
        allowed_tools: vec![QueuedOutputTool::NAME.into()],
        ..request()
    };
    req.policy.max_iterations = turns + 1;
    req.policy.max_tool_calls = turns;
    req.policy.max_total_tokens = 1_000_000;
    (agent, req)
}

async fn run_fixture(
    transport: Arc<dyn LlmTransport>,
    fixture: &HotPathFixture,
    middleware: Arc<ResolvedMiddleware>,
    turns: u32,
) -> AgentRun {
    let (agent, req) = fixture_agent(transport, fixture, middleware, turns);
    agent.run("run_hot_path", "n", req).await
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
