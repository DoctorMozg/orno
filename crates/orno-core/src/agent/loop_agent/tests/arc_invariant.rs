mod compile_once;
mod sharing;
mod stages;

use crate::agent::loop_agent::{
    AssistantTurn, HookAbort, HookContext, LoopAgent, LoopAgentConfig, LoopHooks,
};
use crate::agent::{Agent, AgentRequest, AgentRun, LlmCallKind};
use crate::error::{AgentError, LlmError};
use crate::events::{Event, InMemorySink, Redactor};
use crate::llm::dummy::ScriptedTransport;
use crate::llm::{
    EndpointOverride, ImagePart, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage,
    OrnoChatTool, OrnoChatToolCall, RawBlock, ReasoningPart, Usage,
};
use crate::middleware::cache::ReportedUsage;
use crate::middleware::pipeline::counters;
use crate::middleware::privacy::{BlockReason, Disposition, PrivacyAction, Recognizer};
use crate::middleware::{
    MiddlewareConfig, MiddlewareStage, ResolvedMiddleware, StageOutcome, StageRequest,
    StageResponse,
};
use crate::test_support::agent::{
    CapturingTransport, EchoTool, QueuedOutputTool, SYNTHETIC_EMAIL, email_rule, literal_pii,
    regex_rule, request, resolved_pii, text_response, tool_calls_response,
};
use crate::tool::ToolEffect;
use async_trait::async_trait;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const PATTERNS: [&str; 5] = [
    r"ticket-[0-9]{6}",
    r"acct-[A-Z]{4}-[0-9]{4}",
    r"token_[0-9a-f]{16}",
    r"badge#[0-9]{5}",
    r"ref:[A-Z]{3}[0-9]{3}",
];
const FIXTURE_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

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
