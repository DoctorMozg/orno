//! Images on `User` and `ToolResult` messages: validated when seeded, counted in the
//! history, named in compaction summaries, and refused under `pii` since they cannot be scanned.

use std::sync::Arc;

use rstest::rstest;
use serde_json::json;

use crate::agent::loop_agent::LoopAgent;
use crate::agent::loop_agent::history::History;
use crate::agent::{Agent, AgentRequest};
use crate::error::AgentError;
use crate::events::InMemorySink;
use crate::llm::{ImagePart, LlmResponse, OrnoChatMessage, OrnoChatToolCall};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{Disposition, PiiSettings, PrivacyAction, Recognizer};
use crate::pipeline::OnHistoryOverflow;
use crate::test_support::agent::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
};
use crate::tool::{ToolEffect, ToolHandler};

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

fn png() -> ImagePart {
    ImagePart {
        media_type: "image/png".into(),
        data: PNG.into(),
    }
}

fn user_with(content: &str, images: Vec<ImagePart>) -> OrnoChatMessage {
    OrnoChatMessage::User {
        content: content.into(),
        images,
    }
}

fn echo_call() -> OrnoChatMessage {
    OrnoChatMessage::tool_calls(
        vec![OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "EchoTool".into(),
            fn_arguments: json!({}),
        }],
        Vec::new(),
    )
}

fn tool_result_with(content: &str, images: Vec<ImagePart>) -> OrnoChatMessage {
    OrnoChatMessage::ToolResult {
        call_id: "c1".into(),
        content: content.into(),
        images,
    }
}

#[derive(Debug, Clone, Copy)]
enum Carrier {
    User,
    ToolResult,
}

/// A seeded history whose first turn carries `images`, closed by an assistant reply.
fn seeded(carrier: Carrier, content: &str, images: Vec<ImagePart>) -> Vec<OrnoChatMessage> {
    let mut history = match carrier {
        Carrier::User => vec![user_with(content, images)],
        Carrier::ToolResult => vec![echo_call(), tool_result_with(content, images)],
    };
    history.push(OrnoChatMessage::assistant("seen it"));
    history
}

fn images_of(message: &OrnoChatMessage) -> &[ImagePart] {
    match message {
        OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => images,
        _ => &[],
    }
}

fn scripted(script: Vec<LlmResponse>) -> Arc<RecordingScriptedTransport> {
    Arc::new(RecordingScriptedTransport::new(script))
}

fn echo_agent(transport: Arc<RecordingScriptedTransport>) -> LoopAgent {
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool])
}

fn seeded_request(history: Vec<OrnoChatMessage>) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = 2;
    req.allowed_tools = vec!["EchoTool".into()];
    req.history = history;
    req
}

fn email_privacy() -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "email".into(),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}

#[rstest]
#[case::user(Carrier::User)]
#[case::tool_result(Carrier::ToolResult)]
#[tokio::test]
async fn seeded_image_reaches_the_provider_without_pii(#[case] carrier: Carrier) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());

    let run = agent
        .run(
            "run_test",
            "n",
            seeded_request(seeded(carrier, "look", vec![png()])),
        )
        .await;

    run.result.expect("the run must finish");
    let first = &transport.messages_seen()[0];
    let sent: Vec<&ImagePart> = first.iter().flat_map(images_of).collect();
    assert_eq!(sent.len(), 1, "{first:?}");
    assert_eq!(
        (sent[0].media_type.as_str(), sent[0].data.as_str()),
        ("image/png", PNG)
    );
}

// Images cannot be scanned, so `pii` refuses them even when the text is clean.
#[rstest]
#[case::user(Carrier::User)]
#[case::tool_result(Carrier::ToolResult)]
#[tokio::test]
async fn seeded_image_under_pii_blocks_the_run(#[case] carrier: Carrier) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());
    let mut req = seeded_request(seeded(carrier, "look", vec![png()]));
    req.middleware = email_privacy();

    let run = agent.run("run_test", "n", req).await;

    match &run.result {
        Err(AgentError::PrivacyBlocked { decision }) => assert!(
            matches!(decision.disposition, Disposition::Blocked(_)),
            "{decision:?}"
        ),
        other => panic!("expected PrivacyBlocked, got {other:?}"),
    }
    assert!(
        transport.messages_seen().is_empty(),
        "no request may carry the image"
    );
}

#[rstest]
#[case::user(Carrier::User)]
#[case::tool_result(Carrier::ToolResult)]
#[tokio::test]
async fn text_only_history_under_pii_still_reaches_the_provider(#[case] carrier: Carrier) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());
    let mut req = seeded_request(seeded(carrier, "look", Vec::new()));
    req.middleware = email_privacy();

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("clean text must not fail the run");
    assert_eq!(transport.messages_seen().len(), 1);
}

#[rstest]
#[case::user(Carrier::User)]
#[case::tool_result(Carrier::ToolResult)]
#[tokio::test]
async fn seeded_image_with_an_unsupported_media_type_is_an_invalid_policy(
    #[case] carrier: Carrier,
) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());
    let bmp = ImagePart {
        media_type: "image/bmp".into(),
        data: "AA==".into(),
    };

    let run = agent
        .run(
            "run_test",
            "n",
            seeded_request(seeded(carrier, "look", vec![bmp])),
        )
        .await;

    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(_))),
        "{:?}",
        run.result
    );
    assert!(transport.messages_seen().is_empty());
}

#[rstest]
#[case::user(user_with("look", vec![png()]), user_with("look", Vec::new()))]
#[case::tool_result(
    tool_result_with("shot", vec![png()]),
    tool_result_with("shot", Vec::new())
)]
fn history_counts_an_image_as_its_base64_length(
    #[case] with_image: OrnoChatMessage,
    #[case] plain: OrnoChatMessage,
) {
    let mut imaged = History::new();
    imaged.push(with_image);
    let mut text_only = History::new();
    text_only.push(plain);

    assert_eq!(imaged.bytes(), text_only.bytes() + PNG.len());
}

// The text alone overflows the cap, so the evicted turn is summarized whatever the image costs.
#[rstest]
#[case::user(Carrier::User)]
#[case::tool_result(Carrier::ToolResult)]
#[tokio::test]
async fn summary_prompt_names_an_evicted_image_without_its_data(#[case] carrier: Carrier) {
    let transport = scripted(vec![
        text_response("a png was shown"),
        text_response("done"),
    ]);
    let agent = echo_agent(transport.clone());
    let mut req = seeded_request(seeded(carrier, &"x".repeat(600), vec![png()]));
    req.policy.max_message_history_bytes = Some(400);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    let prompt = &transport.prompts_seen()[0];
    let line = format!("[image image/png, {} bytes]", PNG.len());
    assert!(prompt.contains(&line), "missing {line:?} in {prompt}");
    assert!(!prompt.contains(PNG), "image data leaked into {prompt}");
}
