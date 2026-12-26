use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::json;

use super::*;
use crate::error::McpError;
use crate::events::InMemorySink;
use crate::mcp::{McpTool, McpToolCallResult, McpToolReply};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{
    BlockReason, Disposition, PiiSettings, PrivacyAction, Recognizer,
};
use crate::util::render_error_chain;

#[rstest::rstest]
#[case::copy_before_stalled_scan(true)]
#[case::copy_after_stalled_scan(false)]
fn plain_reply_deduplicates_across_scan_limits(#[case] copy_first: bool) {
    let copy = r#"{"a":1}"#.to_owned();
    let malformed = "[".repeat(4096);
    let mut text_blocks = vec![copy, malformed];
    if !copy_first {
        text_blocks.reverse();
    }
    let expected = text_blocks.join("\n");
    let reply = flatten_reply(McpToolReply {
        ok: true,
        text_blocks,
        structured_content: Some(json!({"a": 1})),
    });
    assert!(reply.content == expected, "structured copy was appended");
}

#[test]
fn plain_reply_deduplicates_before_a_scan_limit_in_the_same_block() {
    let expected = format!("copy {{\"a\":1}} {}", "[".repeat(4096));
    let reply = flatten_reply(McpToolReply {
        ok: true,
        text_blocks: vec![expected.clone()],
        structured_content: Some(json!({"a": 1})),
    });
    assert!(reply.content == expected, "structured copy was appended");
}

#[test]
fn plain_reply_deduplicates_a_document_split_across_blocks() {
    let reply = flatten_reply(McpToolReply {
        ok: true,
        text_blocks: vec!["{".into(), "  \"a\": 1".into(), "}".into()],
        structured_content: Some(json!({"a": 1})),
    });
    assert_eq!(reply.content, "{\n  \"a\": 1\n}");
}

#[test]
fn failed_value_and_syntax_checks_share_the_same_read_budget() {
    use serde::de::IgnoredAny;

    use crate::privacy::mcp_json::scan_error_decision;
    use crate::util::json_scan::scan_prefix;

    let incomplete = r#"{"label":"unfinished"#;
    let mut remaining = incomplete.len() + 2;
    assert!(
        scan_prefix::<Value>(incomplete, &mut remaining)
            .unwrap()
            .is_none()
    );
    assert_eq!(remaining, 2);
    let error = scan_prefix::<IgnoredAny>(incomplete, &mut remaining).unwrap_err();
    assert_eq!(
        scan_error_decision(error).disposition,
        Disposition::Blocked(BlockReason::Limit)
    );
    assert_eq!(remaining, 0);

    let mut remaining = 40;
    let (value, length) = scan_prefix::<Value>("[1,2] ordinary text", &mut remaining)
        .unwrap()
        .unwrap();
    assert_eq!(value, json!([1, 2]));
    assert_eq!(length, "[1,2]".len());
    assert!(remaining >= 34);
}

struct AlwaysOkClient {
    server_name: String,
}

impl std::fmt::Debug for AlwaysOkClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlwaysOkClient").finish()
    }
}

#[async_trait::async_trait]
impl McpClient for AlwaysOkClient {
    fn server_name(&self) -> &str {
        &self.server_name
    }
    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(vec![])
    }
    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult {
            ok: true,
            content: "hello from mcp".to_string(),
        })
    }
    async fn shutdown(&self) -> Result<(), McpError> {
        Ok(())
    }
}

struct AlwaysErrClient {
    server_name: String,
}

impl std::fmt::Debug for AlwaysErrClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlwaysErrClient").finish()
    }
}

#[async_trait::async_trait]
impl McpClient for AlwaysErrClient {
    fn server_name(&self) -> &str {
        &self.server_name
    }
    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(vec![])
    }
    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Err(McpError::CallFailed {
            server: "fs".to_string(),
            tool: "read_file".to_string(),
            source: Box::new(std::io::Error::other("connection refused")),
        })
    }
    async fn shutdown(&self) -> Result<(), McpError> {
        Ok(())
    }
}

struct ToolReportedErrClient;

impl std::fmt::Debug for ToolReportedErrClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolReportedErrClient").finish()
    }
}

#[async_trait::async_trait]
impl McpClient for ToolReportedErrClient {
    fn server_name(&self) -> &str {
        "fs"
    }
    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(vec![])
    }
    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult {
            ok: false,
            content: "no such directory".to_string(),
        })
    }
    async fn shutdown(&self) -> Result<(), McpError> {
        Ok(())
    }
}

fn make_handler(client: Arc<dyn McpClient>) -> (McpToolHandler, Arc<InMemorySink>) {
    make_handler_with_effect(client, ToolEffect::MutationsAndNetwork)
}

fn make_handler_with_effect(
    client: Arc<dyn McpClient>,
    effect: ToolEffect,
) -> (McpToolHandler, Arc<InMemorySink>) {
    let sink = Arc::new(InMemorySink::new());
    let handler = McpToolHandler::new(
        McpToolHandlerConfig {
            tool_name: "mcp.fs.read_file".to_string(),
            server: "fs".to_string(),
            tool: "read_file".to_string(),
            description: "Read a file".to_string(),
            schema: json!({"type": "object"}),
            body_excerpt_max_bytes: 512,
            redactor: Arc::new(Redactor::default()),
            effect,
        },
        client,
        sink.clone(),
    );
    (handler, sink)
}

#[tokio::test]
async fn successful_call_emits_paired_events_and_returns_content() {
    let client: Arc<dyn McpClient> = Arc::new(AlwaysOkClient {
        server_name: "fs".to_string(),
    });
    let (handler, sink) = make_handler(client);

    let result = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({"path": "/tmp/x"}),
        )
        .await
        .unwrap();

    assert_eq!(result, "hello from mcp");

    let events = sink.snapshot();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, Event::McpToolCallSent { .. }));
    assert!(matches!(
        events[1].event,
        Event::McpToolCallCompleted { ok: true, .. }
    ));
}

#[tokio::test]
async fn transport_error_emits_completed_ok_false_and_returns_tool_error() {
    let client: Arc<dyn McpClient> = Arc::new(AlwaysErrClient {
        server_name: "fs".to_string(),
    });
    let (handler, sink) = make_handler(client);

    let err = handler
        .invoke(ToolInvocation::for_test("call-2"), json!({}))
        .await
        .unwrap_err();

    assert!(matches!(err, ToolError::Invocation { .. }));

    let events = sink.snapshot();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, Event::McpToolCallSent { .. }));
    assert!(matches!(
        events[1].event,
        Event::McpToolCallCompleted { ok: false, .. }
    ));
}

#[tokio::test]
async fn is_error_result_becomes_recoverable_failure_and_records_ok_false() {
    let (handler, sink) = make_handler(Arc::new(ToolReportedErrClient));

    let err = handler
        .invoke(ToolInvocation::for_test("call-3"), json!({}))
        .await
        .unwrap_err();

    assert!(
        matches!(
            &err,
            ToolError::Recoverable { kind: RecoverableKind::ToolReported, message, .. }
                if message == "no such directory"
        ),
        "got {err:?}",
    );
    assert!(matches!(
        sink.snapshot()[1].event,
        Event::McpToolCallCompleted { ok: false, .. }
    ));
}

#[tokio::test]
async fn event_excerpts_are_redacted() {
    let secrets = BTreeMap::from([("t".to_string(), "tok-abcdef123".to_string())]);
    let sink = Arc::new(InMemorySink::new());
    let handler = McpToolHandler::new(
        McpToolHandlerConfig {
            tool_name: "mcp.fs.read_file".to_string(),
            server: "fs".to_string(),
            tool: "read_file".to_string(),
            description: String::new(),
            schema: json!({}),
            body_excerpt_max_bytes: 512,
            redactor: Arc::new(Redactor::new(&secrets)),
            effect: ToolEffect::MutationsAndNetwork,
        },
        Arc::new(AlwaysErrClient {
            server_name: "fs".to_string(),
        }),
        sink.clone(),
    );

    drop(
        handler
            .invoke(
                ToolInvocation::for_test("c"),
                json!({"auth": "tok-abcdef123"}),
            )
            .await,
    );

    match &sink.snapshot()[0].event {
        Event::McpToolCallSent { input_excerpt, .. } => {
            assert!(!input_excerpt.contains("tok-abcdef123"), "{input_excerpt}");
            assert!(input_excerpt.contains("***"), "{input_excerpt}");
        },
        other => panic!("expected McpToolCallSent, got {other:?}"),
    }
}

fn mcp_failure(kind: &str, text: &str) -> McpError {
    let server = "fs".to_owned();
    let tool = "read_file".to_owned();
    let source = Box::new(std::io::Error::other(text.to_owned()));
    match kind {
        "spawn" => McpError::SpawnFailed { server, source },
        "handshake" => McpError::HandshakeFailed { server, source },
        "call" => McpError::CallFailed {
            server,
            tool,
            source,
        },
        "timeout" => McpError::CallTimedOut {
            server,
            tool: text.to_owned(),
            after_secs: 3,
        },
        other => panic!("no such MCP failure: {other}"),
    }
}

/// A blocked text cannot be shown in part, so none of it is.
#[rstest::rstest]
fn every_mcp_failure_keeps_its_kind_and_loses_private_text(
    #[values("spawn", "handshake", "call", "timeout")] kind: &str,
    #[values(
        (PrivacyAction::Redact, "refused [REDACTED:EMAIL]"),
        (PrivacyAction::Block, "")
    )]
    (action, shown): (PrivacyAction, &str),
) {
    let (handler, _) = make_handler(Arc::new(ToolReportedErrClient));
    let middleware = ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "contact".into(),
                action,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };
    let mut error = mcp_failure(kind, "refused someone@example.test");

    let reason = handler
        .protect_error(&mut error, &middleware)
        .expect("a failure stays reportable");

    let expected = mcp_failure(kind, shown);
    assert_eq!(format!("{error:?}"), format!("{expected:?}"));
    assert_eq!(reason, render_error_chain(&expected));
}

#[test]
fn effect_is_mutations_and_network() {
    let client: Arc<dyn McpClient> = Arc::new(AlwaysOkClient {
        server_name: "fs".to_string(),
    });
    let (handler, _sink) = make_handler(client);
    assert_eq!(handler.effect(), ToolEffect::MutationsAndNetwork);
}

#[rstest::rstest]
#[case::read_only(ToolEffect::ReadOnly)]
#[case::network(ToolEffect::Network)]
#[case::mutations(ToolEffect::Mutations)]
fn mcp_handler_effect_is_the_server_declared_effect(#[case] declared: ToolEffect) {
    let client: Arc<dyn McpClient> = Arc::new(AlwaysOkClient {
        server_name: "fs".to_string(),
    });
    let (handler, _sink) = make_handler_with_effect(client, declared);
    assert_eq!(handler.effect(), declared);
}

struct TimedOutClient {
    after_secs: u64,
    time_left: bool,
}

impl std::fmt::Debug for TimedOutClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TimedOutClient").finish()
    }
}

#[async_trait::async_trait]
impl McpClient for TimedOutClient {
    fn server_name(&self) -> &str {
        "fs"
    }
    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(vec![])
    }
    async fn has_time_left(&self) -> bool {
        self.time_left
    }
    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Err(McpError::CallTimedOut {
            server: "fs".to_string(),
            tool: "read_file".to_string(),
            after_secs: self.after_secs,
        })
    }
    async fn shutdown(&self) -> Result<(), McpError> {
        Ok(())
    }
}

#[tokio::test]
async fn mcp_call_timeout_becomes_recoverable_timeout_feedback() {
    let (handler, sink) = make_handler(Arc::new(TimedOutClient {
        after_secs: 7,
        time_left: true,
    }));

    let err = handler
        .invoke(ToolInvocation::for_test("call-timeout"), json!({}))
        .await
        .unwrap_err();

    let ToolError::Recoverable {
        name,
        kind: RecoverableKind::Timeout,
        message,
    } = &err
    else {
        panic!("a call timeout must be recoverable with kind timeout, got {err:?}");
    };
    assert_eq!(name, "mcp.fs.read_file");
    assert!(message.contains("timed out after 7s"), "{message}");
    assert!(
        message.contains("cancel"),
        "must say a cancel was sent: {message}"
    );
    assert!(
        message.contains("partly"),
        "must warn of partial effects: {message}"
    );
    assert!(matches!(
        sink.snapshot()[1].event,
        Event::McpToolCallCompleted { ok: false, .. }
    ));
}

#[tokio::test]
async fn mcp_call_past_run_deadline_is_recoverable_and_says_nothing_was_sent() {
    let (handler, sink) = make_handler(Arc::new(TimedOutClient {
        after_secs: 0,
        time_left: false,
    }));

    let err = handler
        .invoke(ToolInvocation::for_test("call-past-deadline"), json!({}))
        .await
        .unwrap_err();

    let ToolError::Recoverable {
        kind: RecoverableKind::Timeout,
        message,
        ..
    } = &err
    else {
        panic!("a call past the run deadline must be a recoverable timeout, got {err:?}");
    };
    assert!(!message.contains("after 0s"), "{message}");
    // The server was never contacted, so no cancel and no partial effects to warn about.
    assert!(!message.contains("cancel"), "{message}");
    assert!(!message.contains("partly run"), "{message}");
    assert!(
        message.to_lowercase().contains("time budget"),
        "must name the run's time budget: {message}"
    );
    let events = sink.snapshot();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.event, Event::McpToolCallSent { .. })),
        "a call never sent must not record mcp_tool_call_sent: {events:?}"
    );
}

#[tokio::test]
async fn mcp_transport_failure_stays_a_terminal_invocation_error() {
    let (handler, _sink) = make_handler(Arc::new(AlwaysErrClient {
        server_name: "fs".to_string(),
    }));

    let err = handler
        .invoke(ToolInvocation::for_test("call-dropped"), json!({}))
        .await
        .unwrap_err();

    assert!(matches!(err, ToolError::Invocation { .. }), "{err:?}");
    assert!(!err.is_recoverable(), "{err:?}");
}
