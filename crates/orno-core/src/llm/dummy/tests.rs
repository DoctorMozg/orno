use super::*;
use crate::llm::{OrnoChatMessage, RawBlock, ReasoningPart};
use crate::test_support::observer::RecordingObserver;
use rstest::rstest;
use serde_json::json;

fn sample_request() -> LlmRequest {
    LlmRequest::from_prompt("openai", "gpt-5", "hello")
}

// Scripted stream content preservation tests begin.
fn signed_reasoning() -> Vec<ReasoningPart> {
    vec![
        ReasoningPart::Text {
            text: "plan the reply ".into(),
        },
        ReasoningPart::Signature {
            signature: "sig".into(),
        },
        ReasoningPart::Text {
            text: "then answer".into(),
        },
    ]
}

fn search_call() -> RawBlock {
    RawBlock {
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        data: json!({"type": "server_tool_use", "id": "srvtoolu_1",
            "name": "web_search", "input": {"query": "q"}}),
    }
}

#[rstest]
#[case("1234567", &["123", "456", "7"])]
#[case("aé世🍎x", &["aé世", "🍎x"])]
#[case("", &[])]
#[tokio::test]
async fn scripted_stream_emits_character_chunks_and_keeps_raw_blocks(
    #[case] content: &str,
    #[case] chunks: &[&str],
) {
    let mut response = ScriptedTransport::text_response(content);
    response.raw_blocks = vec![search_call()];
    response.reasoning = signed_reasoning();
    let transport = ScriptedTransport::new(vec![response]);
    let observer = RecordingObserver::default();

    let reply = transport.stream(sample_request(), &observer).await.unwrap();

    assert_eq!(observer.texts(), chunks);
    assert_eq!(observer.texts().concat(), reply.content);
    assert_eq!(observer.reasoning().concat(), "plan the reply then answer");
    assert_eq!(reply.reasoning, signed_reasoning());
    assert_eq!(reply.raw_blocks, [search_call()]);
}

/// Every delta in arrival order, of either kind.
#[derive(Default)]
struct DeltaLog(Mutex<Vec<StreamDelta>>);

impl StreamObserver for DeltaLog {
    fn on_delta(&self, delta: &StreamDelta) {
        self.0.lock().unwrap().push(delta.clone());
    }
}

#[tokio::test]
async fn scripted_stream_sends_reasoning_before_the_reply_text() {
    let mut response = ScriptedTransport::text_response("Готово ✓");
    response.reasoning = signed_reasoning();
    let transport = ScriptedTransport::new(vec![response]);
    let log = DeltaLog::default();

    transport.stream(sample_request(), &log).await.unwrap();

    let deltas = log.0.lock().unwrap().clone();
    let first_text = deltas
        .iter()
        .position(|d| matches!(d, StreamDelta::Text { .. }))
        .expect("the reply text streams");
    let last_reasoning = deltas
        .iter()
        .rposition(|d| matches!(d, StreamDelta::Reasoning { .. }))
        .expect("the reasoning text streams");
    assert!(last_reasoning < first_text, "{deltas:?}");
    let text: String = deltas
        .iter()
        .filter_map(|d| match d {
            StreamDelta::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "Готово ✓");
}

fn read_lines(path: &std::path::Path) -> Vec<LlmRequest> {
    std::fs::read_to_string(path)
        .expect("the sink file exists")
        .lines()
        .map(|line| serde_json::from_str(line).expect("each line is one LlmRequest"))
        .collect()
}

fn follow_up_request() -> LlmRequest {
    let mut req = LlmRequest::from_prompt("anthropic", "claude-opus-4-1", "");
    req.messages = std::sync::Arc::new(vec![
        OrnoChatMessage::user("When do we ship?"),
        OrnoChatMessage::Assistant {
            content: "Friday.".into(),
            reasoning: signed_reasoning(),
            raw: vec![search_call()],
        },
        OrnoChatMessage::user("And the week after?"),
    ]);
    req
}

#[tokio::test]
async fn request_sink_writes_one_record_per_complete_and_stream_call() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("requests.jsonl");
    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::text_response("first"),
        ScriptedTransport::text_response("second"),
    ])
    .with_request_sink(path.clone());

    transport.complete(sample_request()).await.unwrap();
    let after_complete = read_lines(&path);
    transport
        .stream(follow_up_request(), &RecordingObserver::default())
        .await
        .unwrap();
    let recorded = read_lines(&path);

    assert_eq!(after_complete.len(), 1);
    assert_eq!(recorded.len(), 2, "one record per request, stream included");
    assert_eq!(
        serde_json::to_value(&recorded[0]).unwrap(),
        serde_json::to_value(sample_request()).unwrap()
    );
    assert_eq!(&*recorded[0].prompt, "hello");
    assert_eq!(&*recorded[1].provider, "anthropic");
    assert_eq!(&*recorded[1].model, "claude-opus-4-1");
    assert_eq!(&*recorded[1].prompt, "");
    assert_eq!(
        serde_json::to_value(&*recorded[1].messages).unwrap(),
        serde_json::to_value(&*follow_up_request().messages).unwrap()
    );
}

// Scripted stream content preservation tests end.

#[tokio::test]
async fn scripted_returns_responses_in_order() {
    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::text_response("first"),
        ScriptedTransport::tool_call_response("call_1", "bash", json!({"cmd": "ls"})),
        ScriptedTransport::text_response("third"),
    ]);

    let first = transport.complete(sample_request()).await.unwrap();
    assert_eq!(first.content, "first");
    assert!(first.tool_calls.is_empty());

    let second = transport.complete(sample_request()).await.unwrap();
    assert!(second.content.is_empty());
    assert_eq!(second.tool_calls.len(), 1);
    assert_eq!(second.tool_calls[0].call_id, "call_1");
    assert_eq!(second.tool_calls[0].fn_name, "bash");
    assert_eq!(second.tool_calls[0].fn_arguments, json!({"cmd": "ls"}));

    let third = transport.complete(sample_request()).await.unwrap();
    assert_eq!(third.content, "third");
}

fn dummy_request(prompt: &str) -> LlmRequest {
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", prompt);
    req.messages = std::sync::Arc::new(vec![
        OrnoChatMessage::user("older"),
        OrnoChatMessage::assistant("reply"),
        OrnoChatMessage::user("hi"),
    ]);
    req
}

#[tokio::test]
async fn dummy_echoes_the_last_user_message_when_the_prompt_is_empty() {
    let reply = DummyTransport.complete(dummy_request("")).await.unwrap();
    assert_eq!(reply.content, r#"[dummy] model=gpt-5 prompt="hi""#);
}

#[tokio::test]
async fn dummy_echoes_a_non_empty_prompt() {
    let reply = DummyTransport
        .complete(dummy_request("hello"))
        .await
        .unwrap();
    assert_eq!(reply.content, r#"[dummy] model=gpt-5 prompt="hello""#);
}

#[tokio::test]
async fn scripted_returns_error_when_exhausted() {
    let transport = ScriptedTransport::new(vec![ScriptedTransport::text_response("only one")]);

    transport.complete(sample_request()).await.unwrap();

    let err = transport.complete(sample_request()).await.unwrap_err();
    match err {
        LlmError::Rejected(msg) => assert_eq!(msg, "no more scripted responses"),
        other => panic!("expected LlmError::Rejected, got {other:?}"),
    }
}
