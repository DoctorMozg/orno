//! Images a handler returns from `invoke_output`: they reach the next request, the transcript
//! and `after_result` whole, stay out of events, and are refused under `pii`; invalid ones
//! turn the call into a tool error.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use crate::agent::loop_agent::policy::{
    MAX_TOOL_IMAGE_BYTES, MAX_TOOL_IMAGES, MAX_TOOL_IMAGES_TOTAL_BYTES,
};
use crate::agent::{Agent, AgentRequest, AgentRun, HookAbort, HookContext, LoopHooks};
use crate::error::{AgentError, ToolError};
use crate::events::{Event, InMemorySink};
use crate::llm::{ImagePart, OrnoChatMessage, OrnoChatToolCall};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{
    BlockReason, Disposition, PiiSettings, PrivacyAction, Recognizer,
};
use crate::test_support::agent::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
    tool_calls_response,
};
use crate::tool::{ToolEffect, ToolHandler, ToolInvocation, ToolOutput};

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
const SHOT: &str = "screenshot taken";

fn png() -> ImagePart {
    ImagePart::base64("image/png", PNG).expect("a 1x1 png is a valid image")
}

/// A png whose base64 data is `len` bytes; `validate` checks only the media type and emptiness.
fn png_of_len(len: usize) -> ImagePart {
    ImagePart::base64("image/png", "A".repeat(len)).expect("non-empty png data is valid")
}

/// Five of these fill the per-call total exactly while each stays under the per-image bound.
const FIFTH_OF_TOTAL: usize = MAX_TOOL_IMAGES_TOTAL_BYTES / 5;
const _: () = assert!(
    FIFTH_OF_TOTAL * 5 == MAX_TOOL_IMAGES_TOTAL_BYTES
        && FIFTH_OF_TOTAL < MAX_TOOL_IMAGE_BYTES
        && 5 < MAX_TOOL_IMAGES
);

/// Four `FIFTH_OF_TOTAL` images followed by one of `last_len` bytes.
fn four_fifths_and(last_len: usize) -> Vec<ImagePart> {
    let mut images = vec![png_of_len(FIFTH_OF_TOTAL); 4];
    images.push(png_of_len(last_len));
    images
}

/// Lengths only, so a failing comparison never prints megabytes of base64.
fn data_lens(images: &[ImagePart]) -> Vec<usize> {
    images.iter().map(ImagePart::byte_len).collect()
}

/// Returns its text from `invoke` and the same text plus `images` (one PNG by default) from
/// `invoke_output`.
struct ImageTool {
    text: String,
    effect: ToolEffect,
    images: Vec<ImagePart>,
}

impl ImageTool {
    fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            effect: ToolEffect::ReadOnly,
            images: vec![png()],
        }
    }
}

#[async_trait]
impl ToolHandler for ImageTool {
    fn name(&self) -> &str {
        "ImageTool"
    }
    fn description(&self) -> &str {
        "Takes a screenshot."
    }
    fn schema(&self) -> Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        self.effect
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        Ok(self.text.clone())
    }
    async fn invoke_output(
        &self,
        _inv: ToolInvocation<'_>,
        _args: Value,
        _model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        Ok(ToolOutput {
            text: self.text.clone(),
            images: self.images.clone(),
        })
    }
}

/// Keeps every `ToolResult` handed to `after_result`.
#[derive(Default)]
struct ResultLog(Mutex<Vec<OrnoChatMessage>>);

impl ResultLog {
    fn results(&self) -> Vec<OrnoChatMessage> {
        self.0.lock().expect("ResultLog mutex poisoned").clone()
    }
}

#[async_trait]
impl LoopHooks for ResultLog {
    async fn after_result(
        &self,
        _ctx: &HookContext<'_>,
        _call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        self.0
            .lock()
            .expect("ResultLog mutex poisoned")
            .push(result.clone());
        Ok(())
    }
}

struct Outcome {
    run: AgentRun,
    transport: Arc<RecordingScriptedTransport>,
    sink: Arc<InMemorySink>,
    hooks: Arc<ResultLog>,
}

/// One call of `tool` as `c1`, then a final answer; `tune` adjusts the request.
async fn run_tool(tool: Arc<dyn ToolHandler>, tune: impl FnOnce(&mut AgentRequest)) -> Outcome {
    let name = tool.name().to_owned();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", name.as_str(), json!({}))]),
        text_response("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let hooks = Arc::new(ResultLog::default());
    let agent =
        agent_with_tools(transport.clone(), sink.clone(), vec![tool]).with_hooks(hooks.clone());
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.allowed_tools = vec![name];
    tune(&mut req);
    let run = agent.run("run_test", "n", req).await;
    Outcome {
        run,
        transport,
        sink,
        hooks,
    }
}

/// Content and images of the `c1` result in `messages`.
fn c1_result(messages: &[OrnoChatMessage]) -> (String, Vec<ImagePart>) {
    messages
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolResult {
                call_id,
                content,
                images,
            } if call_id == "c1" => Some((content.clone(), images.clone())),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no c1 tool result in {messages:?}"))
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

#[derive(Debug, Clone, Copy)]
enum Observer {
    NextRequest,
    Transcript,
    AfterResult,
}

#[rstest]
#[case::next_request(Observer::NextRequest)]
#[case::transcript(Observer::Transcript)]
#[case::after_result(Observer::AfterResult)]
#[tokio::test]
async fn tool_image_reaches_every_observer_unchanged(#[case] observer: Observer) {
    let out = run_tool(Arc::new(ImageTool::new(SHOT)), |_| {}).await;

    out.run.result.as_ref().expect("the run must finish");
    let messages = match observer {
        Observer::NextRequest => {
            let seen = out.transport.messages_seen();
            assert_eq!(seen.len(), 2, "{seen:?}");
            seen[1].clone()
        },
        Observer::Transcript => out.run.transcript.clone(),
        Observer::AfterResult => out.hooks.results(),
    };
    assert_eq!(c1_result(&messages), (SHOT.to_owned(), vec![png()]));
}

// 96 bytes of base64 overflow a 10-byte cap, so a cap applied to images would cut them.
#[tokio::test]
async fn text_cap_truncates_the_text_but_not_the_image() {
    let out = run_tool(Arc::new(ImageTool::new("a".repeat(1_000))), |req| {
        req.policy.max_tool_output_bytes = Some(10);
    })
    .await;

    out.run.result.as_ref().expect("the run must finish");
    let (content, images) = c1_result(&out.transport.messages_seen()[1]);
    assert_eq!(content, format!("{}…", "a".repeat(7)));
    assert_eq!(images, [png()]);
}

// Images cannot be scanned, so `pii` refuses the request the tool result would join.
#[tokio::test]
async fn tool_image_under_pii_blocks_the_run_before_it_is_sent() {
    let out = run_tool(Arc::new(ImageTool::new(SHOT)), |req| {
        req.middleware = email_privacy();
    })
    .await;

    match &out.run.result {
        Err(AgentError::PrivacyBlocked { decision }) => assert!(
            matches!(
                decision.disposition,
                Disposition::Blocked(BlockReason::RequiredType)
            ),
            "{decision:?}"
        ),
        other => panic!("expected PrivacyBlocked, got {other:?}"),
    }
    let seen = out.transport.messages_seen();
    assert_eq!(
        seen.len(),
        1,
        "only the request before the tool call may go out"
    );
    assert!(
        seen.iter().flatten().all(|m| !matches!(
            m,
            OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. }
                if !images.is_empty()
        )),
        "no request may carry the image: {seen:?}"
    );
}

// A text-only handler and a denied image handler both feed back text alone.
#[rstest]
#[case::text_only_handler(Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed")), "echoed")]
#[case::denied_image_handler(
    Arc::new(ImageTool { effect: ToolEffect::Network, ..ImageTool::new(SHOT) }),
    "allow_network=false"
)]
#[tokio::test]
async fn result_without_a_returned_image_has_no_images(
    #[case] tool: Arc<dyn ToolHandler>,
    #[case] expected_text: &str,
) {
    let out = run_tool(tool, |_| {}).await;

    out.run.result.as_ref().expect("the run must finish");
    let (content, images) = c1_result(&out.transport.messages_seen()[1]);
    assert!(content.contains(expected_text), "{content:?}");
    assert!(images.is_empty(), "{images:?}");
}

#[tokio::test]
async fn tool_call_event_carries_the_text_but_not_the_image() {
    let out = run_tool(Arc::new(ImageTool::new(SHOT)), |_| {}).await;

    out.run.result.as_ref().expect("the run must finish");
    let excerpt = out
        .sink
        .snapshot()
        .into_iter()
        .find_map(|e| match e.event {
            Event::ToolCallRecorded { output_excerpt, .. } => Some(output_excerpt),
            _ => None,
        })
        .expect("the image tool call must be recorded");
    assert!(excerpt.contains(SHOT), "{excerpt:?}");
    assert!(!excerpt.contains(PNG), "image data leaked into {excerpt:?}");
}

// Struct literals, since `ImagePart::base64` refuses both; the valid PNG at index 0 shows the
// whole call is refused, not just the bad image.
#[rstest]
#[case::bmp_media_type(ImagePart { media_type: "image/bmp".into(), data: PNG.into() }, "image/bmp")]
#[case::empty_data(ImagePart { media_type: "image/png".into(), data: String::new() }, "empty data")]
#[tokio::test]
async fn invalid_tool_image_becomes_a_tool_error_and_the_run_continues(
    #[case] invalid: ImagePart,
    #[case] reason: &str,
) {
    let tool = ImageTool {
        images: vec![png(), invalid],
        ..ImageTool::new(SHOT)
    };
    let out = run_tool(Arc::new(tool), |_| {}).await;

    let output = out.run.result.as_ref().expect("the run must continue");
    assert_eq!(output.content, "done");
    let seen = out.transport.messages_seen();
    assert_eq!(seen.len(), 2, "{seen:?}");
    let (content, images) = c1_result(&seen[1]);
    assert!(content.starts_with("error: "), "{content:?}");
    assert!(content.contains("ImageTool"), "{content:?}");
    assert!(content.contains("index 1"), "{content:?}");
    assert!(content.contains(reason), "{content:?}");
    assert!(
        !content.contains(SHOT),
        "the call must not succeed: {content:?}"
    );
    assert!(!content.contains(PNG), "image data leaked into {content:?}");
    assert!(images.is_empty(), "{images:?}");
    for messages in [out.run.transcript.clone(), out.hooks.results()] {
        let (other_content, other_images) = c1_result(&messages);
        assert_eq!(other_content, content);
        assert!(other_images.is_empty(), "{other_images:?}");
    }
}

#[rstest]
#[case::image_of_max_bytes(vec![png(), png_of_len(MAX_TOOL_IMAGE_BYTES)])]
#[case::max_images(vec![png(); MAX_TOOL_IMAGES])]
#[case::max_total_bytes(four_fifths_and(FIFTH_OF_TOTAL))]
#[tokio::test]
async fn tool_images_at_the_bound_are_accepted(#[case] returned: Vec<ImagePart>) {
    let tool = ImageTool {
        images: returned.clone(),
        ..ImageTool::new(SHOT)
    };
    let out = run_tool(Arc::new(tool), |_| {}).await;

    let output = out.run.result.as_ref().expect("the run must finish");
    assert_eq!(output.content, "done");
    let seen = out.transport.messages_seen();
    assert_eq!(seen.len(), 2, "one request before the call, one after");
    for messages in [
        seen[1].clone(),
        out.run.transcript.clone(),
        out.hooks.results(),
    ] {
        let (content, images) = c1_result(&messages);
        assert_eq!(content, SHOT);
        assert_eq!(data_lens(&images), data_lens(&returned));
        assert!(images == returned, "images changed on the way to the model");
    }
}

// The valid PNG at index 0 of the size case shows the whole call is refused, not just one image.
#[rstest]
#[case::image_over_max_bytes(
    vec![png(), png_of_len(MAX_TOOL_IMAGE_BYTES + 1)],
    vec!["index 1".to_owned(), MAX_TOOL_IMAGE_BYTES.to_string()]
)]
#[case::over_max_images(
    vec![png(); MAX_TOOL_IMAGES + 1],
    vec![(MAX_TOOL_IMAGES + 1).to_string(), MAX_TOOL_IMAGES.to_string()]
)]
#[case::over_max_total_bytes(
    four_fifths_and(FIFTH_OF_TOTAL + 1),
    vec![(MAX_TOOL_IMAGES_TOTAL_BYTES + 1).to_string(), MAX_TOOL_IMAGES_TOTAL_BYTES.to_string()]
)]
// The last image is also over the per-image bound; naming the total shows it is checked first.
#[case::over_max_total_bytes_before_image_size(
    four_fifths_and(MAX_TOOL_IMAGE_BYTES + 1),
    vec![
        (4 * FIFTH_OF_TOTAL + MAX_TOOL_IMAGE_BYTES + 1).to_string(),
        MAX_TOOL_IMAGES_TOTAL_BYTES.to_string(),
    ]
)]
#[tokio::test]
async fn tool_images_over_the_bound_become_a_tool_error_and_the_run_continues(
    #[case] returned: Vec<ImagePart>,
    #[case] markers: Vec<String>,
) {
    let tool = ImageTool {
        images: returned,
        ..ImageTool::new(SHOT)
    };
    let out = run_tool(Arc::new(tool), |_| {}).await;

    let output = out.run.result.as_ref().expect("the run must continue");
    assert_eq!(output.content, "done");
    let seen = out.transport.messages_seen();
    assert_eq!(seen.len(), 2, "one request before the call, one after");
    let (content, images) = c1_result(&seen[1]);
    assert!(content.starts_with("error: "), "{content:?}");
    assert!(content.contains("ImageTool"), "{content:?}");
    for marker in &markers {
        assert!(
            content.contains(marker.as_str()),
            "no {marker:?} in {content:?}"
        );
    }
    assert!(
        !content.contains(SHOT),
        "the call must not succeed: {content:?}"
    );
    // The oversize image alone is 5 MiB, and `PNG` covers a leak in the count case.
    assert!(
        content.len() < 1024,
        "image data leaked: {} bytes",
        content.len()
    );
    assert!(!content.contains(PNG), "image data leaked into {content:?}");
    assert!(images.is_empty(), "{:?}", data_lens(&images));
    for messages in [out.run.transcript.clone(), out.hooks.results()] {
        let (other_content, other_images) = c1_result(&messages);
        assert_eq!(other_content, content);
        assert!(other_images.is_empty(), "{:?}", data_lens(&other_images));
    }
}
