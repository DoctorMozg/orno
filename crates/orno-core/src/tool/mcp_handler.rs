//! `McpToolHandler` — bridges the `ToolHandler` seam to a live MCP server.
//! One instance per (server, tool) pair; plugged into the executor's
//! dispatch table at run start by `orno run`.
//!
//! Effect class is conservatively `MutationsAndNetwork` because MCP servers
//! are arbitrary programs that may mutate files and issue network calls; orno
//! cannot inspect their internals at load time.

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Deserializer, Value};
use tracing::instrument;

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{McpError, RecoverableKind, ToolError};
use crate::events::redactor::Keep;
use crate::events::{Event, EventSink, Redactor};
use crate::execution::render_error_chain;
use crate::mcp::{McpClient, McpToolCallResult, McpToolReply};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};

/// Static metadata for one MCP tool. Grouped so `McpToolHandler::new` stays
/// under the project's four-parameter threshold (clippy.toml §too-many-arguments).
pub struct McpToolHandlerConfig {
    /// Tool name as the LLM sees it: `mcp.<server>.<tool>`. Built by the
    /// caller with `format!("mcp.{server}.{tool}")`.
    pub tool_name: String,
    /// MCP server name — the key in `Pipeline.mcp_servers`. Echoed verbatim
    /// in `McpToolCallSent / Completed` events for correlation.
    pub server: String,
    /// MCP tool name exactly as advertised by the server's `tools/list`.
    pub tool: String,
    /// Tool description from `tools/list`, shown to the model.
    pub description: String,
    /// JSON Schema received from the server's `tools/list` response.
    pub schema: Value,
    /// How many bytes of input/output JSON to include in excerpt events.
    /// Shared from the runner's `max_output_bytes` cap.
    pub body_excerpt_max_bytes: usize,
    /// Scrubs secrets from the excerpts before they reach the event stream.
    pub redactor: Arc<Redactor>,
}

/// One handler per `(mcp_server_name, tool_name)` pair. Constructed by
/// `orno run` after each MCP server returns its `tools/list`. The `client`
/// is shared across all tools from the same server (wrapped in `Arc`) so
/// only one TCP/stdio connection exists per server per run.
pub struct McpToolHandler {
    config: McpToolHandlerConfig,
    /// Shared client for the owning MCP server. `call_tool` takes `&self`
    /// so sharing via `Arc` is sound.
    client: Arc<dyn McpClient>,
    sink: Arc<dyn EventSink>,
}

impl std::fmt::Debug for McpToolHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpToolHandler")
            .field("tool_name", &self.config.tool_name)
            .field("server", &self.config.server)
            .field("tool", &self.config.tool)
            .finish_non_exhaustive()
    }
}

impl McpToolHandler {
    fn excerpt(&self, text: &str) -> String {
        self.config
            .redactor
            .redact_bounded(text, self.config.body_excerpt_max_bytes, Keep::Head)
    }

    fn protect_payload(
        &self,
        payload: Payload<'_>,
        middleware: &ResolvedMiddleware,
    ) -> Result<(), ToolError> {
        let decision = privacy::apply(
            payload,
            Boundary::Content,
            middleware,
            Some(&self.config.redactor),
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            tracing::warn!(?decision, "MCP payload blocked by privacy policy");
            return Err(ToolError::PrivacyBlocked { decision });
        }
        Ok(())
    }

    fn protect_json_block(
        &self,
        original: &Value,
        text: &mut String,
        middleware: &ResolvedMiddleware,
    ) -> Result<Value, ToolError> {
        let mut value = match serde_json::from_str(text) {
            Ok(candidate) if same_json_shape(original, &candidate) => candidate,
            _ => return Err(self.malformed_payload(middleware)),
        };
        if *original != value {
            // A text edit must not hide a block decision on the original fields.
            self.protect_payload(Payload::Json(&mut original.clone()), middleware)?;
        }
        self.protect_payload(Payload::Json(&mut value), middleware)?;
        // The serialized value is the one the policy saw, even if the wire
        // text had multiple occurrences of the same object key.
        *text = value.to_string();
        Ok(value)
    }

    fn malformed_payload(&self, middleware: &ResolvedMiddleware) -> ToolError {
        self.protect_payload(Payload::Malformed, middleware)
            .expect_err("MCP reply protection requires an active policy")
    }

    fn protect_reply(
        &self,
        mut reply: McpToolReply,
        middleware: &ResolvedMiddleware,
    ) -> Result<McpToolCallResult, ToolError> {
        let original_structured = reply.structured_content.clone();
        if let Some(value) = &mut reply.structured_content {
            self.protect_payload(Payload::Json(value), middleware)?;
        }

        // Evaluate wire layout before compact serialization erases boundaries
        // that a text recognizer can depend on.
        let original = reply.text_blocks.join("\n");
        let mut content = original.clone();
        self.protect_payload(Payload::Text(&mut content), middleware)?;
        let parts = text_parts(&reply.text_blocks, &original);
        let json_values = parts.iter().filter_map(|(_, value)| value.as_ref());
        let has_json = json_values.clone().next().is_some();
        let mut has_structured_copy = false;
        if has_json {
            let ranges = json_ranges(&parts, &original, &content)
                .ok_or_else(|| self.malformed_payload(middleware))?;
            for (range, original) in ranges.into_iter().rev().zip(json_values.rev()) {
                let mut text = content[range.clone()].to_owned();
                let value = self.protect_json_block(original, &mut text, middleware)?;
                has_structured_copy |= original_structured.as_ref() == Some(original)
                    || reply.structured_content.as_ref() == Some(&value);
                content.replace_range(range, &text);
            }
        }
        let has_structured_content = reply.structured_content.is_some();
        if let Some(value) = reply.structured_content
            && !has_structured_copy
        {
            if !reply.text_blocks.is_empty() {
                content.push('\n');
            }
            content.push_str(&value.to_string());
        }

        // A recognizer may first match after serialization or across
        // rendered parts. Verify any edit against the same JSON boundaries.
        let rendered_json = (has_json || has_structured_content).then(|| content.clone());
        self.protect_payload(Payload::Text(&mut content), middleware)?;
        if let Some(rendered) = rendered_json
            && rendered != content
        {
            check_rendered_json(&rendered, &content, middleware, &self.config.redactor)
                .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
        }
        Ok(McpToolCallResult {
            ok: reply.ok,
            content,
        })
    }

    fn protect_error(
        &self,
        error: &mut McpError,
        middleware: &ResolvedMiddleware,
    ) -> Result<(), ToolError> {
        let protect = |text: &mut String| {
            if self
                .protect_payload(Payload::Text(text), middleware)
                .is_err()
            {
                text.clear();
            }
        };
        let protect_source = |source: &mut Box<dyn std::error::Error + Send + Sync>| {
            // The original transport error can expose its payload through Debug and source().
            let mut diagnostic = render_error_chain(source.as_ref());
            protect(&mut diagnostic);
            *source = Box::new(std::io::Error::other(diagnostic));
        };
        match error {
            McpError::SpawnFailed { server, source }
            | McpError::HandshakeFailed { server, source } => {
                protect(server);
                protect_source(source);
            },
            McpError::CallFailed {
                server,
                tool,
                source,
            } => {
                protect(server);
                protect(tool);
                protect_source(source);
            },
            McpError::ToolError {
                server,
                tool,
                message,
            } => {
                protect(server);
                protect(tool);
                let reply = McpToolReply {
                    ok: false,
                    text_blocks: vec![std::mem::take(message)],
                    structured_content: None,
                };
                *message = self.protect_reply(reply, middleware)?.content;
            },
        }
        Ok(())
    }

    async fn record_completion(&self, inv: &ToolInvocation<'_>, ok: bool, text: &str) {
        self.sink
            .record(Event::McpToolCallCompleted {
                run_id: inv.run_id.to_string(),
                node_id: inv.node_id.to_string(),
                server: self.config.server.clone(),
                tool: self.config.tool.clone(),
                call_id: inv.call_id.to_string(),
                ok,
                output_excerpt: self.excerpt(text),
            })
            .await;
    }

    /// Bind one MCP tool to the shared `client`; calls emit events on `sink`.
    #[must_use]
    pub fn new(
        config: McpToolHandlerConfig,
        client: Arc<dyn McpClient>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        Self {
            config,
            client,
            sink,
        }
    }
}

/// Validate a text rewrite of an already-protected MCP rendering.
pub(crate) fn check_rendered_json(
    rendered: &str,
    protected: &str,
    middleware: &ResolvedMiddleware,
    redactor: &Redactor,
) -> Result<(), Decision> {
    let original_lines = rendered.split('\n');
    let protected_lines = protected.split('\n');
    let malformed = || Decision {
        disposition: Disposition::Blocked(BlockReason::Malformed),
        rules: Vec::new(),
    };
    // Compact JSON occupies one line. Redaction markers never introduce
    // line breaks, so equal line counts retain each document's boundary.
    if original_lines.clone().count() != protected_lines.clone().count() {
        let documents = original_lines.filter(|line| serde_json::from_str::<Value>(line).is_ok());
        return unchanged_json_ranges(documents, protected)
            .map(|_| ())
            .ok_or_else(malformed);
    }
    for (original, candidate) in original_lines.zip(protected_lines) {
        if original == candidate {
            continue;
        }
        let Ok(original) = serde_json::from_str(original) else {
            continue;
        };
        let mut value = serde_json::from_str(candidate).map_err(|_| malformed())?;
        if !same_json_shape(&original, &value) {
            return Err(malformed());
        }
        let mut decision = privacy::apply(
            Payload::Json(&mut value),
            Boundary::Content,
            middleware,
            Some(redactor),
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(decision);
        }
        let canonical = value.to_string();
        if decision.disposition == Disposition::Redacted || canonical != candidate {
            decision.disposition = Disposition::Blocked(BlockReason::Unstable);
            return Err(decision);
        }
    }
    Ok(())
}

fn json_ranges(
    parts: &[(&str, Option<Value>)],
    original: &str,
    protected: &str,
) -> Option<Vec<Range<usize>>> {
    if parts.len() == 1 {
        return Some(std::iter::once(0..protected.len()).collect());
    }
    if original.matches('\n').count() != protected.matches('\n').count() {
        let documents = parts
            .iter()
            .filter_map(|(raw, value)| value.as_ref().map(|_| *raw));
        return unchanged_json_ranges(documents, protected);
    }

    // Keep the whole-reply edits rather than re-evaluating anchored rules
    // on slices. Equal line counts let us reuse the original part boundaries.
    let mut start = 0;
    let mut boundaries = protected.match_indices('\n').map(|(index, _)| index);
    let mut ranges = Vec::new();
    for (raw, value) in parts {
        let end = boundaries
            .nth(raw.matches('\n').count())
            .unwrap_or(protected.len());
        if value.is_some() {
            ranges.push(start..end);
        }
        start = end + 1;
    }
    Some(ranges)
}

fn unchanged_json_ranges<'a>(
    documents: impl Iterator<Item = &'a str>,
    protected: &str,
) -> Option<Vec<Range<usize>>> {
    // When prose loses a newline, keep JSON only if its original documents
    // still appear byte for byte, in order, at complete line boundaries.
    let mut cursor = 0;
    documents
        .map(|document| {
            let range = protected[cursor..]
                .match_indices(document)
                .map(|(index, _)| cursor + index)
                .map(|start| start..start + document.len())
                .find(|range| {
                    (range.start == 0 || protected.as_bytes()[range.start - 1] == b'\n')
                        && (range.end == protected.len()
                            || protected.as_bytes()[range.end] == b'\n')
                })?;
            cursor = range.end;
            Some(range)
        })
        .collect()
}

fn same_json_shape(original: &Value, candidate: &Value) -> bool {
    match (original, candidate) {
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| same_json_shape(value, other))
                })
        },
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(value, other)| same_json_shape(value, other))
        },
        _ => std::mem::discriminant(original) == std::mem::discriminant(candidate),
    }
}

fn text_parts<'a>(blocks: &[String], mut joined: &'a str) -> Vec<(&'a str, Option<Value>)> {
    let mut parts = Vec::new();
    let mut blocks = blocks.iter();
    while let Some(block) = blocks.next() {
        let mut parsed = Deserializer::from_str(joined).into_iter::<Value>();
        let mut end = block.len();
        let mut document = None;
        if let Some(Ok(value)) = parsed.next() {
            let offset = parsed.byte_offset();
            let mut extra = blocks.clone();
            while offset > end {
                let Some(block) = extra.next() else { break };
                end += 1 + block.len();
            }
            if offset <= end && joined[offset..end].trim().is_empty() {
                blocks = extra;
                document = Some(value);
            } else {
                end = block.len();
            }
        }
        parts.push((&joined[..end], document));
        joined = joined.get(end + 1..).unwrap_or_default();
    }
    parts
}

#[async_trait]
impl ToolHandler for McpToolHandler {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    fn description(&self) -> &str {
        &self.config.description
    }

    fn schema(&self) -> Value {
        self.config.schema.clone()
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::MutationsAndNetwork
    }

    #[instrument(
        skip(self, args),
        fields(
            mcp.server = %self.config.server,
            mcp.tool = %self.config.tool,
            tool.call_id = %inv.call_id
        )
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        // The loop has already checked and transformed the dispatched arguments.
        let input_excerpt = self.excerpt(&serde_json::to_string(&args).unwrap_or_default());

        self.sink
            .record(Event::McpToolCallSent {
                run_id: inv.run_id.to_string(),
                node_id: inv.node_id.to_string(),
                server: self.config.server.clone(),
                tool: self.config.tool.clone(),
                call_id: inv.call_id.to_string(),
                input_excerpt,
            })
            .await;

        let pii = inv.middleware.filter(|middleware| middleware.pii.is_some());
        let result = if let Some(middleware) = pii {
            self.client
                .call_tool_with_content(&self.config.tool, args)
                .await
                .map(|reply| self.protect_reply(reply, middleware))
        } else {
            self.client.call_tool(&self.config.tool, args).await.map(Ok)
        };

        match result {
            Ok(Err(error)) => {
                self.record_completion(&inv, false, "").await;
                Err(error)
            },
            Ok(Ok(result)) => {
                self.record_completion(&inv, result.ok, &result.content)
                    .await;
                if result.ok {
                    Ok(result.content)
                } else {
                    Err(ToolError::Recoverable {
                        name: self.config.tool_name.clone(),
                        kind: RecoverableKind::ToolReported,
                        message: result.content,
                    })
                }
            },
            Err(mut error) => {
                let reason = if let Some(middleware) = pii {
                    if let Err(refusal) = self.protect_error(&mut error, middleware) {
                        self.record_completion(&inv, false, "").await;
                        return Err(refusal);
                    }
                    render_error_chain(&error)
                } else {
                    error.to_string()
                };
                self.record_completion(&inv, false, &reason).await;
                Err(ToolError::Invocation {
                    name: self.config.tool_name.clone(),
                    source: Box::new(error),
                })
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::error::McpError;
    use crate::events::InMemorySink;
    use crate::mcp::{McpTool, McpToolCallResult};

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
        async fn initialize(&mut self) -> Result<Vec<McpTool>, McpError> {
            Ok(vec![])
        }
        async fn call_tool(
            &self,
            _tool: &str,
            _args: Value,
        ) -> Result<McpToolCallResult, McpError> {
            Ok(McpToolCallResult {
                ok: true,
                content: "hello from mcp".to_string(),
            })
        }
        async fn shutdown(&mut self) -> Result<(), McpError> {
            Ok(())
        }
    }

    const LEGACY_ERROR_JSON: &str = r#"{ "label" : "legacy-synthetic-json" }"#;

    struct AlwaysErrClient {
        server_name: String,
        tool_reported: bool,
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
        async fn initialize(&mut self) -> Result<Vec<McpTool>, McpError> {
            Ok(vec![])
        }
        async fn call_tool(
            &self,
            _tool: &str,
            _args: Value,
        ) -> Result<McpToolCallResult, McpError> {
            if self.tool_reported {
                return Err(McpError::ToolError {
                    server: self.server_name.clone(),
                    tool: "read_file".to_owned(),
                    message: LEGACY_ERROR_JSON.to_owned(),
                });
            }
            Err(McpError::CallFailed {
                server: "fs".to_string(),
                tool: "read_file".to_string(),
                source: Box::new(std::io::Error::other("connection refused")),
            })
        }
        async fn shutdown(&mut self) -> Result<(), McpError> {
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
        async fn initialize(&mut self) -> Result<Vec<McpTool>, McpError> {
            Ok(vec![])
        }
        async fn call_tool(
            &self,
            _tool: &str,
            _args: Value,
        ) -> Result<McpToolCallResult, McpError> {
            Ok(McpToolCallResult {
                ok: false,
                content: "no such directory".to_string(),
            })
        }
        async fn shutdown(&mut self) -> Result<(), McpError> {
            Ok(())
        }
    }

    fn make_handler(client: Arc<dyn McpClient>) -> (McpToolHandler, Arc<InMemorySink>) {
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
            tool_reported: false,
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
    async fn legacy_json_tool_error_keeps_the_typed_privacy_refusal() {
        let middleware = ResolvedMiddleware {
            pii: Some(serde_json::from_value(json!({"recognizers":[{
                "id":"fixture_legacy_json","kind":"regex","action":"redact","pattern":r#""label" :"#
            }]})).unwrap()),
            ..ResolvedMiddleware::default()
        };
        for pii in [None, Some(&middleware)] {
            let (handler, sink) = make_handler(Arc::new(AlwaysErrClient {
                server_name: "fs".to_string(),
                tool_reported: true,
            }));
            let err = handler
                .invoke(
                    ToolInvocation {
                        middleware: pii,
                        ..ToolInvocation::for_test("legacy-json")
                    },
                    json!({}),
                )
                .await
                .unwrap_err();
            let events = sink.snapshot();
            assert_eq!(events.len(), 2);
            let Event::McpToolCallCompleted {
                ok,
                output_excerpt,
                call_id,
                ..
            } = &events[1].event
            else {
                panic!("expected failed completion");
            };
            assert!(!ok);
            assert_eq!(call_id, "legacy-json");
            if pii.is_some() {
                assert!(matches!(err, ToolError::PrivacyBlocked { .. }), "{err:?}");
                assert!(!format!("{err:?}").contains("legacy-synthetic-json"));
                assert!(output_excerpt.is_empty());
            } else {
                let ToolError::Invocation { source, .. } = err else {
                    panic!("expected the legacy invocation error");
                };
                let source = source.downcast_ref::<McpError>().unwrap();
                assert!(
                    matches!(source, McpError::ToolError { message, .. } if message == LEGACY_ERROR_JSON)
                );
                assert_eq!(
                    output_excerpt,
                    &format!(
                        "MCP server `fs` tool `read_file` reported error: {LEGACY_ERROR_JSON}"
                    )
                );
            }
        }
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
        let secrets =
            std::collections::BTreeMap::from([("t".to_string(), "tok-abcdef123".to_string())]);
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
            },
            Arc::new(AlwaysErrClient {
                server_name: "fs".to_string(),
                tool_reported: false,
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

    #[test]
    fn effect_is_mutations_and_network() {
        let client: Arc<dyn McpClient> = Arc::new(AlwaysOkClient {
            server_name: "fs".to_string(),
        });
        let (handler, _sink) = make_handler(client);
        assert_eq!(handler.effect(), ToolEffect::MutationsAndNetwork);
    }
}
