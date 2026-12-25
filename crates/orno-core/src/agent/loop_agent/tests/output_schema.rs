use std::sync::{Arc, Weak};

use rstest::rstest;
use serde_json::{Value, json};

use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, AgentOutput, AgentRequest};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, EventSink, InMemorySink, Redactor, ToolDenialCode};
use crate::llm::{LlmResponse, LlmTransport, OrnoChatMessage, Usage};
use crate::pipeline::AgentConfig;
use crate::test_support::agent::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
    tool_calls_response,
};
use crate::tool::{SubagentHandler, ToolEffect, ToolHandler};

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" }, "score": { "type": "integer" } },
        "required": ["verdict", "score"],
        "additionalProperties": false,
    })
}

fn respond(call_id: &str, args: Value) -> LlmResponse {
    tool_calls_response(&[(call_id, "Respond", args)])
}

fn good() -> Value {
    json!({ "verdict": "ok", "score": 3 })
}

fn schema_request() -> AgentRequest {
    let mut req = request();
    req.output_schema = Some(schema());
    req.policy.max_iterations = 6;
    req.policy.max_tool_calls = 6;
    req
}

async fn run_with(
    script: Vec<LlmResponse>,
    req: AgentRequest,
) -> (
    Result<AgentOutput, AgentError>,
    Arc<RecordingScriptedTransport>,
    Arc<InMemorySink>,
) {
    let transport = Arc::new(RecordingScriptedTransport::new(script));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let result = agent.run("run_test", "n", req).await.result;
    (result, transport, sink)
}

fn tool_result_texts(messages: &[OrnoChatMessage]) -> Vec<&str> {
    messages
        .iter()
        .filter_map(|m| match m {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn valid_respond_on_first_try_returns_typed_json() {
    let (result, transport, sink) = run_with(vec![respond("c1", good())], schema_request()).await;

    let out = result.expect("a valid Respond must finish the run");
    assert_eq!(out.json, Some(good()));
    assert_eq!(out.content, good().to_string());
    assert_eq!(transport.tools_seen(), vec![vec!["Respond".to_string()]]);

    let recorded = sink
        .snapshot()
        .into_iter()
        .filter(|e| matches!(&e.event, Event::ToolCallRecorded { tool_name, .. } if tool_name == "Respond"))
        .count();
    assert_eq!(recorded, 1, "Respond is recorded like any tool call");
}

#[rstest]
#[case::invalid_arguments(
    vec![respond("c1", json!({ "verdict": "ok", "score": "high" })), respond("c2", good())],
    "score",
)]
#[case::missing_required_field(
    vec![respond("c1", json!({ "verdict": "ok" })), respond("c2", good())],
    "required",
)]
#[tokio::test]
async fn invalid_respond_is_fed_back_then_fixed(
    #[case] script: Vec<LlmResponse>,
    #[case] mentions: &str,
) {
    let (result, transport, _) = run_with(script, schema_request()).await;

    let out = result.expect("the corrected Respond must finish the run");
    assert_eq!(out.json, Some(good()));
    let seen = transport.messages_seen();
    let feedback = tool_result_texts(&seen[1]);
    assert_eq!(feedback.len(), 1);
    assert!(
        feedback[0].starts_with("error:") && feedback[0].contains(mentions),
        "{feedback:?}",
    );
}

#[tokio::test]
async fn plain_text_finish_gets_one_corrective_message_then_fixed() {
    let (result, transport, _) = run_with(
        vec![text_response("here is my answer"), respond("c1", good())],
        schema_request(),
    )
    .await;

    let out = result.expect("Respond after the reminder must finish the run");
    assert_eq!(out.json, Some(good()));
    let seen = transport.messages_seen();
    let second = &seen[1];
    assert!(
        matches!(&second[0], OrnoChatMessage::Assistant { content, .. } if content == "here is my answer"),
        "{second:?}",
    );
    assert!(
        matches!(&second[1], OrnoChatMessage::User { content, .. } if content.contains("Respond")),
        "{second:?}",
    );
}

#[rstest]
#[case::three_invalid(vec![
    respond("c1", json!({})),
    respond("c2", json!({ "verdict": 1, "score": 1 })),
    respond("c3", json!({ "verdict": "ok" })),
])]
#[case::three_plain_texts(vec![text_response("a"), text_response("b"), text_response("c")])]
#[case::mixed_kinds(vec![
    respond("c1", json!({})),
    text_response("no tool"),
    respond("c2", json!({ "extra": true })),
])]
#[tokio::test]
async fn third_correction_fails_with_output_schema_violation(#[case] script: Vec<LlmResponse>) {
    let (result, transport, _) = run_with(script, schema_request()).await;

    let err = result.expect_err("the third failed attempt is terminal");
    let AgentError::OutputSchemaViolation { errors } = err else {
        panic!("expected OutputSchemaViolation, got {err:?}");
    };
    assert!(!errors.is_empty());
    assert_eq!(
        transport.tools_seen().len(),
        3,
        "no fourth request after the cap",
    );
}

#[rstest]
#[case::none(0)]
#[case::four(4)]
#[tokio::test]
async fn max_output_corrections_sets_the_cap(#[case] corrections: u8) {
    let script = (0..=corrections)
        .map(|i| text_response(&format!("t{i}")))
        .collect();
    let mut req = schema_request();
    req.policy.max_output_corrections = Some(corrections);

    let (result, transport, _) = run_with(script, req).await;

    assert!(
        matches!(result, Err(AgentError::OutputSchemaViolation { .. })),
        "{result:?}"
    );
    assert_eq!(transport.tools_seen().len(), usize::from(corrections) + 1);
}

fn empty_reply() -> LlmResponse {
    LlmResponse {
        finish_reason: Some("length".to_string()),
        usage: Some(Usage {
            input_tokens: 40,
            output_tokens: 900,
            total_tokens: 940,
            ..Default::default()
        }),
        ..LlmResponse::default()
    }
}

#[tokio::test]
async fn empty_reply_is_charged_and_corrected_like_plain_text() {
    let (result, transport, _) =
        run_with(vec![empty_reply(), respond("c1", good())], schema_request()).await;

    let out = result.expect("Respond after the reminder must finish the run");
    assert_eq!(out.json, Some(good()));
    assert_eq!(out.total_tokens, 940, "the empty reply was billed");
    let second = &transport.messages_seen()[1];
    assert!(
        matches!(&second[..], [OrnoChatMessage::User { content, .. }] if content.contains("Respond")),
        "only the reminder follows an empty reply: {second:?}",
    );
}

#[tokio::test]
async fn empty_reply_without_a_schema_fails_after_it_is_charged() {
    let (result, _, sink) = run_with(vec![empty_reply()], request()).await;

    let err = result.expect_err("an empty answer is unusable");
    assert!(
        matches!(&err, AgentError::Llm(LlmError::ParseError(m)) if m.contains("finish_reason: length")),
        "got {err:?}",
    );
    let billed = sink.snapshot().into_iter().any(|e| {
        matches!(&e.event, Event::LlmResponseReceived { usage: Some(u), .. } if u.total_tokens == 940)
    });
    assert!(
        billed,
        "the reply's usage must be recorded before the failure"
    );
}

#[tokio::test]
async fn a_valid_answer_after_two_corrections_is_still_accepted() {
    let (result, _, _) = run_with(
        vec![
            text_response("a"),
            respond("c1", json!({})),
            respond("c2", good()),
        ],
        schema_request(),
    )
    .await;

    assert_eq!(
        result.expect("two corrections are allowed").json,
        Some(good())
    );
}

#[tokio::test]
async fn respond_counts_toward_max_tool_calls() {
    let mut req = schema_request();
    req.policy.max_tool_calls = 1;
    let (result, _, _) = run_with(vec![respond("c1", json!({})), respond("c2", good())], req).await;

    assert!(
        matches!(
            result,
            Err(AgentError::BudgetExceeded {
                kind: BudgetKind::ToolCalls
            })
        ),
        "{result:?}",
    );
}

#[tokio::test]
async fn respond_is_unknown_when_no_schema_is_set() {
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 2;
    let (result, transport, sink) = run_with(vec![respond("c1", good())], req).await;

    assert!(
        matches!(result, Err(AgentError::UnknownToolCalled { ref name }) if name == "Respond"),
        "{result:?}",
    );
    assert!(transport.tools_seen()[0].is_empty());
    let denials: Vec<_> = sink
        .snapshot()
        .into_iter()
        .filter_map(|e| match e.event {
            Event::ToolDenied {
                tool_name,
                reason_code,
                terminal,
                ..
            } => Some((tool_name, reason_code, terminal)),
            _ => None,
        })
        .collect();
    assert_eq!(
        denials,
        [("Respond".to_owned(), ToolDenialCode::NotListed, true)]
    );
}

#[tokio::test]
async fn schema_without_tool_call_budget_is_an_invalid_policy() {
    let mut req = schema_request();
    req.policy.max_tool_calls = 0;
    let (result, transport, _) = run_with(Vec::new(), req).await;

    assert!(
        matches!(result, Err(AgentError::InvalidPolicy(_))),
        "{result:?}"
    );
    assert!(
        transport.tools_seen().is_empty(),
        "no LLM call before the check"
    );
}

#[tokio::test]
async fn uncompilable_schema_is_an_invalid_policy() {
    let mut req = schema_request();
    req.output_schema = Some(json!({ "type": "array" }));
    let (result, _, _) = run_with(Vec::new(), req).await;

    let Err(AgentError::InvalidPolicy(msg)) = result else {
        panic!("expected InvalidPolicy, got {result:?}");
    };
    assert!(msg.contains("greeter"), "{msg}");
}

fn child_config() -> AgentConfig {
    AgentConfig {
        model: "gpt-5".into(),
        effort: None,
        provider: "openai".into(),
        system: None,
        allowed_tools: Vec::new(),
        output_schema: Some(schema()),
        base_url: None,
        headers: std::collections::BTreeMap::new(),
        price: None,
        retry: None,
        middleware: crate::middleware::MiddlewareConfig::default(),
        policy: {
            let mut p = request().policy;
            p.max_iterations = 3;
            p.max_tool_calls = 3;
            p
        },
    }
}

#[tokio::test]
async fn subagent_with_schema_hands_the_parent_the_json_string() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("p1", "subagent_child", json!({ "prompt": "judge it" }))]),
        respond("k1", good()),
        text_response("parent done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let event_sink: Arc<dyn EventSink> = sink.clone();
    let transport_dyn: Arc<dyn LlmTransport> = transport.clone();
    let agent: Arc<LoopAgent> = Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let child: Arc<dyn ToolHandler> = Arc::new(SubagentHandler::new(
            "subagent.child".into(),
            "child".into(),
            child_config(),
            weak.clone(),
            event_sink.clone(),
        ));
        LoopAgent::new(LoopAgentConfig {
            transport: transport_dyn,
            sink: event_sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            tools: vec![child],
        })
    });

    let mut req = request();
    req.policy.max_iterations = 4;
    req.policy.max_tool_calls = 4;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];
    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the parent finishes after the child answers");

    assert_eq!(out.json, None, "the parent declared no schema");
    let seen = transport.messages_seen();
    let parent_second = seen.last().expect("parent resumed");
    assert_eq!(tool_result_texts(parent_second), vec![good().to_string()]);
    assert_eq!(
        transport.tools_seen()[1],
        vec!["Respond".to_string()],
        "the child is offered Respond, the parent is not",
    );
    assert!(!transport.tools_seen()[0].contains(&"Respond".to_string()));
}

const NOT_RUN: &str = "not run: only `Respond` can run now";
const NOTICE: &str = "on your next turn only `Respond` will run";

fn echo(call_id: &str) -> (&str, &'static str, Value) {
    (call_id, "EchoTool", json!({}))
}

async fn run_with_echo(
    script: Vec<LlmResponse>,
    max_iterations: u32,
    max_tool_calls: u32,
) -> (
    Result<AgentOutput, AgentError>,
    Arc<RecordingScriptedTransport>,
) {
    let mut req = schema_request();
    req.allowed_tools = vec!["EchoTool".to_string()];
    req.policy.max_iterations = max_iterations;
    req.policy.max_tool_calls = max_tool_calls;
    let transport = Arc::new(RecordingScriptedTransport::new(script));
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), vec![tool]);
    (agent.run("run_test", "n", req).await.result, transport)
}

#[tokio::test]
async fn the_last_tool_call_is_kept_for_respond() {
    let script = vec![
        tool_calls_response(&[echo("c1")]),
        tool_calls_response(&[echo("c2"), echo("c3")]),
        respond("c4", good()),
    ];
    let (result, transport) = run_with_echo(script, 6, 3).await;

    assert_eq!(result.unwrap().json, Some(good()));
    let seen = transport.messages_seen();
    let texts = tool_result_texts(&seen[2]);
    assert_eq!(texts[1], "echoed", "the second call still fits");
    assert!(texts[2].starts_with(NOT_RUN), "{texts:?}");
    assert!(
        texts[2].contains(NOTICE),
        "the notice rides on the last result"
    );
    assert!(!texts[1].contains(NOTICE));
}

#[tokio::test]
async fn the_last_iteration_runs_only_respond() {
    let script = vec![
        tool_calls_response(&[echo("c1")]),
        tool_calls_response(&[echo("c2"), ("c3", "Respond", good())]),
    ];
    let (result, transport) = run_with_echo(script, 2, 10).await;

    assert_eq!(result.unwrap().json, Some(good()));
    let seen = transport.messages_seen();
    assert!(tool_result_texts(&seen[1])[0].contains(NOTICE));
}

#[tokio::test]
async fn a_model_that_keeps_exploring_still_stops_at_the_iteration_limit() {
    let script = vec![
        tool_calls_response(&[echo("c1")]),
        tool_calls_response(&[echo("c2")]),
    ];
    let (result, transport) = run_with_echo(script, 2, 10).await;

    assert!(
        matches!(result, Err(AgentError::IterationLimitExceeded { max: 2 })),
        "{result:?}",
    );
    assert_eq!(transport.messages_seen().len(), 2);
}

#[tokio::test]
async fn without_a_schema_every_call_runs_until_the_budget_fails() {
    let mut req = request();
    req.allowed_tools = vec!["EchoTool".to_string()];
    req.policy.max_iterations = 6;
    req.policy.max_tool_calls = 1;
    let script = vec![tool_calls_response(&[echo("c1"), echo("c2")])];
    let transport = Arc::new(RecordingScriptedTransport::new(script));
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    let agent = agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool]);
    let result = agent.run("run_test", "n", req).await.result;

    assert!(
        matches!(
            result,
            Err(AgentError::BudgetExceeded {
                kind: BudgetKind::ToolCalls
            })
        ),
        "{result:?}",
    );
}

/// Parent with an `output_schema` over a child that can call `EchoTool`.
async fn run_tree(
    script: Vec<LlmResponse>,
    child_schema: Option<Value>,
    parent_tool_calls: u32,
) -> (
    Result<AgentOutput, AgentError>,
    Arc<RecordingScriptedTransport>,
) {
    let transport = Arc::new(RecordingScriptedTransport::new(script));
    let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
    let transport_dyn: Arc<dyn LlmTransport> = transport.clone();
    let mut config = child_config();
    config.output_schema = child_schema;
    config.allowed_tools = vec!["EchoTool".into()];
    let agent: Arc<LoopAgent> = Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let child: Arc<dyn ToolHandler> = Arc::new(SubagentHandler::new(
            "subagent.child".into(),
            "child".into(),
            config,
            weak.clone(),
            sink.clone(),
        ));
        let echo: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
        LoopAgent::new(LoopAgentConfig {
            transport: transport_dyn,
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            tools: vec![child, echo],
        })
    });
    let mut req = schema_request();
    req.policy.max_tool_calls = parent_tool_calls;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];
    (agent.run("run_test", "n", req).await.result, transport)
}

fn call_child() -> LlmResponse {
    tool_calls_response(&[("p1", "subagent_child", json!({ "prompt": "look" }))])
}

#[tokio::test]
async fn a_child_cannot_spend_its_parents_answer() {
    let script = vec![
        call_child(),
        tool_calls_response(&[echo("c1")]),
        respond("c2", good()),
        respond("p2", good()),
    ];
    let (result, transport) = run_tree(script, Some(schema()), 3).await;

    assert_eq!(result.unwrap().json, Some(good()));
    let child_turn = &transport.messages_seen()[2];
    assert!(tool_result_texts(child_turn)[0].starts_with(NOT_RUN));
}

#[tokio::test]
async fn a_child_without_a_schema_is_told_to_reply() {
    let script = vec![
        call_child(),
        tool_calls_response(&[echo("c1"), echo("c2")]),
        text_response("partial findings"),
        respond("p2", good()),
    ];
    let (result, transport) = run_tree(script, None, 3).await;

    assert_eq!(result.unwrap().json, Some(good()));
    let texts = transport.messages_seen()[2]
        .iter()
        .filter_map(|m| match m {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(texts[0], "echoed", "the first call fits");
    assert!(
        texts[1].starts_with("not run: the tool calls left are kept for the calling agent"),
        "{texts:?}",
    );
}

#[tokio::test]
async fn a_subagent_call_needs_room_for_the_child_to_answer() {
    let script = vec![call_child(), respond("p2", good())];
    let (result, transport) = run_tree(script, Some(schema()), 2).await;

    assert_eq!(result.unwrap().json, Some(good()));
    assert!(tool_result_texts(&transport.messages_seen()[1])[0].starts_with(NOT_RUN));
}

#[tokio::test]
async fn a_correction_turn_keeps_its_reasoning_in_history_and_the_transcript() {
    let reasoning = vec![
        crate::llm::ReasoningPart::Text {
            text: "answer in prose first".into(),
        },
        crate::llm::ReasoningPart::Signature {
            signature: "sig-correction".into(),
        },
    ];
    let mut correction = text_response("let me think");
    correction.reasoning = reasoning.clone();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        correction,
        respond("c1", good()),
    ]));
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new());

    let run = agent.run("run_test", "n", schema_request()).await;

    assert_eq!(
        run.result
            .expect("the retried Respond must finish the run")
            .json,
        Some(good())
    );
    let kept = |messages: &[OrnoChatMessage]| {
        messages.iter().find_map(|m| match m {
            OrnoChatMessage::Assistant {
                content, reasoning, ..
            } if content == "let me think" => Some(reasoning.clone()),
            _ => None,
        })
    };
    assert_eq!(kept(&transport.messages_seen()[1]), Some(reasoning.clone()));
    assert_eq!(kept(&run.transcript), Some(reasoning));
}
