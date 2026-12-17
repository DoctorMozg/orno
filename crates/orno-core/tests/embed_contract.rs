//! What a direct Rust embedder relies on, built with default features off:
//! struct literals for resolved middleware and a custom middleware stage on `LoopAgent`.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use orno_core::agent::{Agent, AgentRequest, AgentRun, LlmCallKind, LoopAgent, LoopAgentConfig};
use orno_core::error::{AgentError, LlmError};
use orno_core::events::{Event, InMemorySink, Redactor};
use orno_core::llm::{LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage};
use orno_core::middleware::cache::{CacheTtl, PromptCacheSettings};
use orno_core::middleware::privacy::{BlockReason, Disposition};
use orno_core::middleware::{
    MiddlewareConfig, MiddlewareStage, ResolvedMiddleware, STAGE_ORDER, StageOutcome, StageRequest,
    StageResponse,
};
use orno_core::pipeline::{AgentPolicy, RetryPolicy};
use serde_json::json;

const STAGE_MARKER: &str = "embed-stage-marker-7f3a";
const REPLY_MARKER: &str = " [embed-stage-reviewed]";
const SYNTHETIC_EMAIL: &str = "jane.doe@example.test";
/// Luhn-valid test card number.
const SYNTHETIC_CARD: &str = "4111 1111 1111 1111";
const SYNTHETIC_CARD_PREFIX: &str = "4111";

struct FakeTransport {
    replies: Mutex<VecDeque<LlmResponse>>,
    requests: Mutex<Vec<LlmRequest>>,
}

impl FakeTransport {
    fn replying(content: &str) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(VecDeque::from([LlmResponse::text(content)])),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<LlmRequest> {
        self.requests.lock().unwrap().clone()
    }

    fn only_request(&self) -> LlmRequest {
        let requests = self.requests();
        assert_eq!(requests.len(), 1, "one turn, one request");
        requests[0].clone()
    }
}

#[async_trait]
impl LlmTransport for FakeTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.requests.lock().unwrap().push(req);
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no scripted reply".into()))
    }
}

/// Tags every turn's system prompt and optionally appends text to the prompt and the reply.
#[derive(Default)]
struct MarkerStage {
    add_to_prompt: Option<&'static str>,
    add_to_reply: Option<String>,
    seen_prompts: Mutex<Vec<String>>,
}

#[async_trait]
impl MiddlewareStage for MarkerStage {
    fn name(&self) -> &'static str {
        "embed_marker"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        assert_eq!(stage.kind, LlmCallKind::Turn);
        let request = stage.request;
        self.seen_prompts
            .lock()
            .unwrap()
            .push(request.prompt.to_string());
        let system = request.system.as_deref().unwrap_or_default();
        request.system = Some(format!("{system}\n{STAGE_MARKER}").into());
        if let Some(extra) = self.add_to_prompt {
            request.prompt = format!("{} {extra}", request.prompt).into();
        }
        StageOutcome::Continue
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        if let Some(extra) = &self.add_to_reply {
            stage.response.content.push_str(extra);
        }
        StageOutcome::Continue
    }
}

fn policy() -> AgentPolicy {
    serde_json::from_value(json!({
        "max_iterations": 2,
        "max_total_tokens": 10_000,
        "max_tool_calls": 0,
        "max_subagent_depth": 0,
        "allow_mutations": false,
        "allow_network": false,
        "max_parse_retries": 0,
    }))
    .expect("valid policy")
}

fn request(prompt: &str, middleware: Arc<ResolvedMiddleware>) -> AgentRequest {
    AgentRequest {
        agent_name: "embedder".into(),
        initial_prompt: prompt.into(),
        history: Vec::new(),
        system: Some("You review storyboards.".into()),
        provider: "fake".into(),
        model: "fake-model".into(),
        effort: None,
        policy: policy(),
        middleware,
        allowed_tools: Vec::new(),
        depth: 0,
        parent_budget: None,
        ancestor_roots: Vec::new(),
        output_schema: None,
        endpoint: None,
        retry: RetryPolicy::default(),
        deadline: None,
        price: None,
        cancel: None,
        stream: None,
        workspace: None,
    }
}

fn pii(action: &str) -> Arc<ResolvedMiddleware> {
    let config: MiddlewareConfig = serde_json::from_value(json!({"pii": {"recognizers": [
        {"id": "synthetic_email", "kind": "email", "action": action},
        {"id": "synthetic_card", "kind": "luhn", "action": action},
    ]}}))
    .expect("valid pii declaration");
    Arc::new(config.resolve(None))
}

async fn run_with_stages(
    transport: Arc<FakeTransport>,
    stages: Vec<Arc<dyn MiddlewareStage>>,
    req: AgentRequest,
) -> AgentRun {
    run_into(Arc::new(InMemorySink::new()), transport, stages, req).await
}

async fn run_into(
    sink: Arc<InMemorySink>,
    transport: Arc<FakeTransport>,
    stages: Vec<Arc<dyn MiddlewareStage>>,
    req: AgentRequest,
) -> AgentRun {
    let agent = LoopAgent::new(LoopAgentConfig {
        transport,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 2048,
        tools: Vec::new(),
    });
    stages
        .into_iter()
        .fold(agent, LoopAgent::with_middleware_stage)
        .run("run_embed", "embedder#1", req)
        .await
}

async fn run_with_stage(
    transport: Arc<FakeTransport>,
    stage: Arc<MarkerStage>,
    req: AgentRequest,
) -> AgentRun {
    run_with_stages(transport, vec![stage], req).await
}

#[test]
fn resolved_middleware_struct_update_compiles_outside_the_crate() {
    let resolved = ResolvedMiddleware {
        prompt_cache: Some(PromptCacheSettings {
            ttl: Some(CacheTtl::OneHour),
        }),
        ..ResolvedMiddleware::default()
    };

    assert!(!resolved.is_empty());
    assert_eq!(
        resolved.prompt_cache.and_then(|cache| cache.ttl),
        Some(CacheTtl::OneHour)
    );
    assert!(resolved.pii.is_none() && resolved.context_budget.is_none());
}

#[test]
fn builtin_stage_labels_keep_their_order() {
    assert_eq!(
        STAGE_ORDER,
        [
            "tool_privacy",
            "command_filter",
            "tool_selection",
            "compression",
            "request_privacy",
            "context_budget",
            "final_egress",
            "prompt_cache",
            "cache_telemetry",
        ]
    );
}

/// One redacting turn: the stage's marker edits reach the wire and the returned turn, input
/// privacy runs before and after the stage, and final egress runs on what the stage returns.
#[tokio::test]
async fn custom_stage_edits_pass_input_privacy_and_final_egress() {
    let transport = FakeTransport::replying(&format!("Sent to {SYNTHETIC_EMAIL}."));
    let stage = Arc::new(MarkerStage {
        add_to_prompt: Some(SYNTHETIC_CARD),
        add_to_reply: Some(format!("{REPLY_MARKER} Card {SYNTHETIC_CARD}.")),
        ..MarkerStage::default()
    });

    let run = run_with_stage(
        transport.clone(),
        stage.clone(),
        request(&format!("Email {SYNTHETIC_EMAIL} the cut."), pii("redact")),
    )
    .await;

    let output = run.result.expect("redacted turn completes");
    assert_eq!(
        *stage.seen_prompts.lock().unwrap(),
        ["Email [REDACTED:EMAIL] the cut."],
        "the stage sees protected input"
    );
    let sent = transport.only_request();
    assert_eq!(
        sent.system.as_deref(),
        Some(format!("You review storyboards.\n{STAGE_MARKER}").as_str())
    );
    assert_eq!(
        sent.prompt.as_ref(),
        "Email [REDACTED:EMAIL] the cut. [REDACTED:LUHN]"
    );
    assert_eq!(
        output.content,
        format!("Sent to [REDACTED:EMAIL].{REPLY_MARKER} Card [REDACTED:LUHN].")
    );
    // The transcript keeps the caller's own prompt as given; the reply in it is protected.
    let transcript = format!("{:?}", run.transcript);
    assert!(
        transcript.contains(&format!("Sent to [REDACTED:EMAIL].{REPLY_MARKER}")),
        "{transcript}"
    );
    assert!(!transcript.contains(SYNTHETIC_CARD_PREFIX), "{transcript}");
}

#[tokio::test]
async fn final_egress_blocks_a_stage_reply_under_a_block_rule() {
    let transport = FakeTransport::replying("All clear.");
    let stage = Arc::new(MarkerStage {
        add_to_reply: Some(format!(" Contact {SYNTHETIC_EMAIL}.")),
        ..MarkerStage::default()
    });

    let run = run_with_stage(transport, stage, request("Wrap up.", pii("block"))).await;

    let err = run
        .result
        .expect_err("a blocked reply must not be released");
    assert!(
        matches!(err, AgentError::PrivacyBlocked { .. }),
        "got {err:?}"
    );
    assert!(!format!("{err:?}").contains(SYNTHETIC_EMAIL));
    assert!(!format!("{:?}", run.transcript).contains(SYNTHETIC_EMAIL));
}

/// Logs each hook call and appends its name to the system prompt and the reply.
struct OrderStage {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl MiddlewareStage for OrderStage {
    fn name(&self) -> &str {
        self.name
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        self.log
            .lock()
            .unwrap()
            .push(format!("{}:request", self.name));
        let system = stage.request.system.as_deref().unwrap_or_default();
        stage.request.system = Some(format!("{system}\n{}", self.name).into());
        StageOutcome::Continue
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        self.log
            .lock()
            .unwrap()
            .push(format!("{}:response", self.name));
        stage.response.content.push(' ');
        stage.response.content.push_str(self.name);
        StageOutcome::Continue
    }
}

fn order_stage(name: &'static str, log: &Arc<Mutex<Vec<String>>>) -> Arc<dyn MiddlewareStage> {
    Arc::new(OrderStage {
        name,
        log: Arc::clone(log),
    })
}

/// Both hooks run in registration order, each seeing the previous stage's changes.
#[tokio::test]
async fn stages_run_in_registration_order_on_requests_and_replies() {
    let transport = FakeTransport::replying("done");
    let log = Arc::new(Mutex::new(Vec::new()));

    let run = run_with_stages(
        transport.clone(),
        vec![order_stage("first", &log), order_stage("second", &log)],
        request("Plan three shots.", Arc::default()),
    )
    .await;

    assert_eq!(
        run.result.expect("turn completes").content,
        "done first second"
    );
    assert_eq!(
        transport.only_request().system.as_deref(),
        Some("You review storyboards.\nfirst\nsecond")
    );
    assert_eq!(
        *log.lock().unwrap(),
        [
            "first:request",
            "second:request",
            "first:response",
            "second:response"
        ]
    );
}

struct RefusingStage;

#[async_trait]
impl MiddlewareStage for RefusingStage {
    fn name(&self) -> &'static str {
        "refuser"
    }

    async fn on_request(&self, _stage: StageRequest<'_>) -> StageOutcome {
        StageOutcome::Abort {
            reason: "storyboard review refused".into(),
        }
    }
}

/// An abort ends the turn with a typed error before anything is sent or any later stage runs.
#[tokio::test]
async fn a_stage_abort_stops_the_turn_before_dispatch() {
    let transport = FakeTransport::replying("never released");
    let log = Arc::new(Mutex::new(Vec::new()));

    let run = run_with_stages(
        transport.clone(),
        vec![Arc::new(RefusingStage), order_stage("later", &log)],
        request(&format!("Email {SYNTHETIC_EMAIL} the cut."), Arc::default()),
    )
    .await;

    let err = run.result.expect_err("an aborted turn must fail");
    assert!(
        matches!(&err, AgentError::HookAborted { hook, reason, .. }
            if hook == "refuser" && reason == "storyboard review refused"),
        "got {err:?}"
    );
    assert!(transport.requests().is_empty(), "nothing may be sent");
    assert!(log.lock().unwrap().is_empty(), "later stages must not run");
    for shown in [err.to_string(), format!("{err:?}")] {
        assert!(!shown.contains(SYNTHETIC_EMAIL), "{shown}");
    }
}

/// A block rule refuses what a stage adds, even when the input it was given was clean.
#[tokio::test]
async fn input_privacy_blocks_what_a_stage_injects_under_a_block_rule() {
    let transport = FakeTransport::replying("never released");
    let stage = Arc::new(MarkerStage {
        add_to_prompt: Some(SYNTHETIC_EMAIL),
        ..MarkerStage::default()
    });

    let run = run_with_stage(
        transport.clone(),
        stage.clone(),
        request("Plan three shots.", pii("block")),
    )
    .await;

    let err = run.result.expect_err("a blocked request must not be sent");
    assert!(
        matches!(&err, AgentError::PrivacyBlocked { decision }
            if decision.disposition == Disposition::Blocked(BlockReason::Rule)),
        "got {err:?}"
    );
    assert_eq!(stage.seen_prompts.lock().unwrap().len(), 1, "the stage ran");
    assert!(transport.requests().is_empty(), "nothing may be sent");
    for shown in [err.to_string(), format!("{err:?}")] {
        assert!(!shown.contains(SYNTHETIC_EMAIL), "{shown}");
    }
}

/// Lets requests through and refuses every reply.
struct ReplyRefusingStage;

#[async_trait]
impl MiddlewareStage for ReplyRefusingStage {
    fn name(&self) -> &'static str {
        "reply_refuser"
    }

    async fn on_response(&self, _stage: StageResponse<'_>) -> StageOutcome {
        StageOutcome::Abort {
            reason: "reply withheld".into(),
        }
    }
}

/// An abort on the reply keeps it out of the returned turn and the transcript. The paired
/// response event still carries the reply as the response check left it, as the guide says.
#[tokio::test]
async fn a_stage_abort_on_the_reply_keeps_it_out_of_the_turn() {
    const DRAFT: &str = "unreleased-draft-91c2";
    let transport = FakeTransport::replying(&format!("{DRAFT} for {SYNTHETIC_EMAIL}"));
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::new(InMemorySink::new());

    let run = run_into(
        sink.clone(),
        transport.clone(),
        vec![Arc::new(ReplyRefusingStage), order_stage("later", &log)],
        request("Wrap up.", pii("redact")),
    )
    .await;

    let err = run.result.expect_err("an aborted reply must fail the turn");
    assert!(
        matches!(&err, AgentError::HookAborted { hook, reason, .. }
            if hook == "reply_refuser" && reason == "reply withheld"),
        "got {err:?}"
    );
    assert_eq!(transport.requests().len(), 1, "the request was sent");
    assert_eq!(
        *log.lock().unwrap(),
        ["later:request"],
        "later stages skip the refused reply"
    );
    let transcript = format!("{:?}", run.transcript);
    for shown in [err.to_string(), format!("{err:?}"), transcript] {
        assert!(!shown.contains(DRAFT), "{shown}");
        assert!(!shown.contains(SYNTHETIC_EMAIL), "{shown}");
    }
    let events = sink.snapshot();
    let started = events
        .iter()
        .filter(|env| matches!(env.event, Event::LlmRequestStarted { .. }))
        .count();
    let excerpts: Vec<_> = events
        .iter()
        .filter_map(|env| match &env.event {
            Event::LlmResponseReceived {
                content_excerpt, ..
            } => Some(content_excerpt.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(started, 1);
    assert_eq!(excerpts, [format!("{DRAFT} for [REDACTED:EMAIL]")]);
}

struct AppendBlockedText;

#[async_trait]
impl MiddlewareStage for AppendBlockedText {
    fn name(&self) -> &'static str {
        "append_blocked_text"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        Arc::make_mut(&mut stage.request.messages).push(OrnoChatMessage::user(SYNTHETIC_EMAIL));
        StageOutcome::Continue
    }
}

#[tokio::test]
async fn input_privacy_blocks_an_appended_message_before_dispatch() {
    let transport = FakeTransport::replying("done");
    let run = run_with_stages(
        transport.clone(),
        vec![Arc::new(AppendBlockedText)],
        request("Plan three shots.", pii("block")),
    )
    .await;

    assert!(
        matches!(run.result, Err(AgentError::PrivacyBlocked { decision })
        if decision.disposition == Disposition::Blocked(BlockReason::Rule))
    );
    assert!(transport.requests().is_empty());
}

/// Adds a history message and system text carrying synthetic personal data.
struct InjectingStage;

#[async_trait]
impl MiddlewareStage for InjectingStage {
    fn name(&self) -> &'static str {
        "injector"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        let request = stage.request;
        Arc::make_mut(&mut request.messages)
            .push(OrnoChatMessage::user(format!("cc {SYNTHETIC_EMAIL}")));
        let system = request.system.as_deref().unwrap_or_default();
        request.system = Some(format!("{system} Card {SYNTHETIC_CARD}.").into());
        StageOutcome::Continue
    }
}

#[tokio::test]
async fn input_privacy_protects_messages_and_system_a_stage_adds() {
    let transport = FakeTransport::replying("done");

    run_with_stages(
        transport.clone(),
        vec![Arc::new(InjectingStage)],
        request("Plan three shots.", pii("redact")),
    )
    .await
    .result
    .expect("redacted turn completes");

    let sent = transport.only_request();
    let system = sent.system.as_deref().unwrap_or_default();
    assert!(system.contains("[REDACTED:LUHN]"), "{system}");
    assert!(!system.contains(SYNTHETIC_CARD_PREFIX), "{system}");
    let messages = format!("{:?}", sent.messages);
    assert_eq!(sent.messages.len(), 1, "{messages}");
    assert!(messages.contains("cc [REDACTED:EMAIL]"), "{messages}");
    assert!(!messages.contains(SYNTHETIC_EMAIL), "{messages}");
}
