//! `McpToolHandler` — bridges the `ToolHandler` seam to a live MCP server.
//! One instance per (server, tool) pair; plugged into the executor's
//! dispatch table at run start by `orno run`.
//!
//! The effect class is the one the pipeline declares for the server (default
//! `MutationsAndNetwork`): orno cannot inspect an MCP server's internals.

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::{
    Deserialize, DeserializeOwned, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor,
};
use serde_json::value::RawValue;
use serde_json::{Deserializer, Value};
use tracing::instrument;

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{McpError, RecoverableKind, ToolError};
use crate::events::redactor::Keep;
use crate::events::{Event, EventSink, Redactor};
use crate::execution::render_error_chain;
use crate::mcp::{McpClient, McpToolCallResult, McpToolReply, protocol_error};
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
    /// The effect the pipeline declares for the owning server; the loop gates
    /// each call on it.
    pub effect: ToolEffect,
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
        if let Disposition::Blocked(reason) = decision.disposition {
            tracing::warn!(
                privacy.reason = ?reason,
                privacy.rule_count = decision.rules.len(),
                "MCP payload blocked by privacy policy"
            );
            return Err(ToolError::PrivacyBlocked { decision });
        }
        Ok(())
    }

    fn protect_document(
        &self,
        original: &Value,
        mut value: Value,
        middleware: &ResolvedMiddleware,
    ) -> Result<Value, ToolError> {
        if !same_json_shape(original, &value) {
            return Err(self.malformed_payload(middleware));
        }
        if *original != value {
            // A text edit must not hide a block decision on the original fields.
            self.protect_payload(Payload::Json(&mut original.clone()), middleware)?;
        }
        self.protect_payload(Payload::Json(&mut value), middleware)?;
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
        let documents =
            json_documents(&original).map_err(|decision| ToolError::PrivacyBlocked { decision })?;
        let protected_documents =
            json_documents(&content).map_err(|decision| ToolError::PrivacyBlocked { decision })?;
        if documents.len() != protected_documents.len() {
            return Err(self.malformed_payload(middleware));
        }
        let mut has_structured_copy = false;
        let mut canonical = content.clone();
        for (before, protected) in documents.iter().zip(protected_documents).rev() {
            let value =
                self.protect_document(&before.value, protected.value.clone(), middleware)?;
            has_structured_copy |= original_structured.as_ref().is_some_and(|structured| {
                matches_structured_copy(&original[before.range.clone()], structured)
            });
            if before.value.is_number() {
                // A finite number can round during Value decoding. Preserve
                // the checked text token instead of serializing that Value.
                if value != before.value
                    || original[before.range.clone()] != content[protected.range]
                {
                    return Err(self.malformed_payload(middleware));
                }
                continue;
            }
            let serialized = value.to_string();
            canonical.replace_range(protected.range.clone(), &serialized);
            if value != protected.value {
                content.replace_range(protected.range, &serialized);
            }
        }
        if let Some(value) = reply.structured_content
            && !has_structured_copy
        {
            let serialized = value.to_string();
            let has_text = !reply.text_blocks.is_empty();
            append_structured(&mut content, &serialized, has_text);
            append_structured(&mut canonical, &serialized, has_text);
        }

        if canonical != content {
            self.protect_compact_reply(&mut content, &canonical, middleware)?;
        }

        // A recognizer may first match after serialization or across
        // rendered parts. Verify any edit against the same JSON boundaries.
        let rendered = content.clone();
        self.protect_payload(Payload::Text(&mut content), middleware)?;
        check_rendered_json(&rendered, &content, middleware, &self.config.redactor)
            .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
        Ok(McpToolCallResult {
            ok: reply.ok,
            content,
        })
    }

    fn protect_compact_reply(
        &self,
        content: &mut String,
        canonical: &str,
        middleware: &ResolvedMiddleware,
    ) -> Result<(), ToolError> {
        // Text rules can match only after downstream serialization.
        let mut checked = canonical.to_owned();
        self.protect_payload(Payload::Text(&mut checked), middleware)?;
        if checked != canonical {
            check_rendered_json(canonical, &checked, middleware, &self.config.redactor)
                .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
            let patched = apply_compact_edits(content, canonical, &checked)
                .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
            // Only the mapper may retain source layout in a rewritten document.
            verify_rendered_json(content, &patched, middleware, &self.config.redactor, false)
                .map_err(|decision| ToolError::PrivacyBlocked { decision })?;
            *content = patched;
        }
        Ok(())
    }

    fn protect_error(
        &self,
        error: &mut McpError,
        middleware: &ResolvedMiddleware,
    ) -> Result<String, ToolError> {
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
        let mut metadata_only = false;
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
                if let Some(protocol_metadata_only) =
                    self.protect_protocol_source(source, middleware)?
                {
                    metadata_only = protocol_metadata_only;
                } else {
                    protect_source(source);
                }
            },
            McpError::CallTimedOut { server, tool, .. } => {
                protect(server);
                protect(tool);
            },
        }
        Ok(if metadata_only {
            error.to_string()
        } else {
            render_error_chain(error)
        })
    }

    fn protect_protocol_source(
        &self,
        source: &mut Box<dyn std::error::Error + Send + Sync>,
        middleware: &ResolvedMiddleware,
    ) -> Result<Option<bool>, ToolError> {
        let Some(rejection) = protocol_error(source.as_ref()) else {
            return Ok(None);
        };
        let metadata_only = rejection.data.is_some();
        let reply = McpToolReply {
            ok: false,
            text_blocks: vec![format!(
                "Mcp error: {}: {}",
                rejection.code, rejection.message
            )],
            structured_content: rejection.data.cloned(),
        };
        let diagnostic = self.protect_reply(reply, middleware)?.content;
        let reason = if metadata_only {
            // Keep structured protocol data on the diagnostic surface.
            tracing::debug!(error = %self.excerpt(&diagnostic), "MCP protocol error details");
            "MCP protocol error".into()
        } else {
            diagnostic
        };
        *source = Box::new(std::io::Error::other(reason));
        Ok(Some(metadata_only))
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

fn append_structured(content: &mut String, serialized: &str, has_text: bool) {
    if has_text {
        content.push('\n');
    }
    content.push_str(serialized);
}

pub(crate) fn flatten_reply(reply: McpToolReply) -> McpToolCallResult {
    let mut content = reply.text_blocks.join("\n");
    if let Some(value) = reply.structured_content
        && !reply
            .text_blocks
            .iter()
            .any(|block| contains_structured_copy(block, &value))
        && !(reply.text_blocks.len() > 1 && contains_structured_copy(&content, &value))
    {
        append_structured(
            &mut content,
            &value.to_string(),
            !reply.text_blocks.is_empty(),
        );
    }
    McpToolCallResult {
        ok: reply.ok,
        content,
    }
}

fn contains_structured_copy(text: &str, structured: &Value) -> bool {
    scan_json_documents(text, false, |document| {
        matches_structured_copy(&text[document.range], structured)
    })
    .unwrap_or(false)
}

fn matches_structured_copy(text: &str, structured: &Value) -> bool {
    match structured {
        Value::Object(object) => serde_json::from_str::<BTreeMap<String, &RawValue>>(text)
            .is_ok_and(|raw| {
                raw.len() == object.len()
                    && object.iter().all(|(key, value)| {
                        raw.get(key)
                            .is_some_and(|raw| matches_structured_copy(raw.get(), value))
                    })
            }),
        Value::Array(array) => serde_json::from_str::<Vec<&RawValue>>(text).is_ok_and(|raw| {
            raw.len() == array.len()
                && raw
                    .iter()
                    .zip(array)
                    .all(|(raw, value)| matches_structured_copy(raw.get(), value))
        }),
        Value::Number(number) => {
            let rendered = number.to_string();
            text == rendered
                || exact_decimal(text)
                    .is_some_and(|decimal| exact_decimal(&rendered).as_ref() == Some(&decimal))
        },
        _ => serde_json::from_str::<Value>(text).is_ok_and(|raw| raw == *structured),
    }
}

fn exact_decimal(text: &str) -> Option<(bool, String, i64)> {
    // Compare coefficient and scale before Value decoding can round the wire digits.
    let (negative, unsigned) = text
        .strip_prefix('-')
        .map_or((false, text), |rest| (true, rest));
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if integer.is_empty()
        || !integer
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{integer}{fraction}");
    let significant = digits.trim_start_matches('0').trim_end_matches('0');
    if significant.is_empty() {
        return Some((false, String::new(), 0));
    }
    let trailing = i64::try_from(digits.len() - digits.trim_end_matches('0').len()).ok()?;
    let scale = exponent
        .checked_sub(i64::try_from(fraction.len()).ok()?)?
        .checked_add(trailing)?;
    Some((negative, significant.to_owned(), scale))
}

fn apply_compact_edits(content: &str, compact: &str, checked: &str) -> Result<String, Decision> {
    let documents = json_documents(content)?;
    let compact_docs = json_documents(compact)?;
    let checked_docs = json_documents(checked)?;
    if documents.len() != compact_docs.len() || compact_docs.len() != checked_docs.len() {
        return Err(malformed());
    }

    let mut result = content.to_owned();
    let (mut content_end, mut compact_end, mut checked_end) =
        (content.len(), compact.len(), checked.len());
    for ((original, compact_doc), checked_doc) in documents
        .into_iter()
        .zip(compact_docs)
        .zip(checked_docs)
        .rev()
    {
        let gap = &compact[compact_doc.range.end..compact_end];
        if content[original.range.end..content_end] != *gap
            || checked[checked_doc.range.end..checked_end] != *gap
        {
            return Err(malformed());
        }
        (content_end, compact_end, checked_end) = (
            original.range.start,
            compact_doc.range.start,
            checked_doc.range.start,
        );
        if compact[compact_doc.range] != checked[checked_doc.range.clone()] {
            if original.value != compact_doc.value
                || !same_json_shape(&compact_doc.value, &checked_doc.value)
            {
                return Err(malformed());
            }
            let source = &content[original.range.clone()];
            let mut edits = Vec::new();
            collect_compact_edits(source, &compact_doc.value, &checked_doc.value, &mut edits)?;
            let base = source.as_ptr() as usize;
            let mut edits: Vec<_> = edits
                .into_iter()
                .map(|(leaf, replacement)| {
                    let start = original.range.start + (leaf.as_ptr() as usize - base);
                    (start..start + leaf.len(), replacement)
                })
                .collect();
            edits.sort_unstable_by_key(|(range, _)| std::cmp::Reverse(range.start));
            for (range, replacement) in edits {
                result.replace_range(range, &replacement);
            }
        }
    }
    if content[..content_end] != compact[..compact_end]
        || checked[..checked_end] != compact[..compact_end]
    {
        return Err(malformed());
    }
    Ok(result)
}

fn collect_compact_edits<'a>(
    source: &'a str,
    before: &Value,
    after: &Value,
    edits: &mut Vec<(&'a str, String)>,
) -> Result<(), Decision> {
    if before == after {
        return Ok(());
    }

    // RawValue borrows the exact wire span, including any original escapes.
    match (before, after) {
        (Value::Object(before), Value::Object(after)) => {
            let members: BTreeMap<String, &RawValue> =
                serde_json::from_str(source).map_err(|_| malformed())?;
            for (key, raw) in members {
                let before = before.get(&key).ok_or_else(malformed)?;
                let after = after.get(&key).ok_or_else(malformed)?;
                collect_compact_edits(raw.get(), before, after, edits)?;
            }
        },
        (Value::Array(before), Value::Array(after)) => {
            let elements: Vec<&RawValue> = serde_json::from_str(source).map_err(|_| malformed())?;
            for ((raw, before), after) in elements.into_iter().zip(before).zip(after) {
                collect_compact_edits(raw.get(), before, after, edits)?;
            }
        },
        _ => {
            if before.is_number() && !matches_structured_copy(source, before) {
                return Err(malformed());
            }
            edits.push((source, after.to_string()));
        },
    }
    Ok(())
}

/// Validate the JSON documents in rewritten or bounded MCP feedback.
pub(crate) fn check_rendered_json(
    rendered: &str,
    protected: &str,
    middleware: &ResolvedMiddleware,
    redactor: &Redactor,
) -> Result<(), Decision> {
    verify_rendered_json(rendered, protected, middleware, redactor, true)
}

fn verify_rendered_json(
    rendered: &str,
    protected: &str,
    middleware: &ResolvedMiddleware,
    redactor: &Redactor,
    require_canonical: bool,
) -> Result<(), Decision> {
    if rendered == protected {
        return Ok(());
    }
    let original = json_documents(rendered)?;
    let rewritten = json_documents(protected)?;
    if original.len() != rewritten.len() {
        return Err(malformed());
    }
    for (before, after) in original.into_iter().zip(rewritten) {
        let candidate = &protected[after.range];
        if rendered[before.range] == *candidate {
            continue;
        }
        let mut value = after.value;
        if before.value.is_number() || !same_json_shape(&before.value, &value) {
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
        if decision.disposition == Disposition::Redacted
            || (require_canonical && canonical != candidate)
        {
            decision.disposition = Disposition::Blocked(BlockReason::Unstable);
            return Err(decision);
        }
    }
    Ok(())
}

struct JsonDocument {
    range: Range<usize>,
    value: Value,
}

pub(crate) fn check_json_cap(rendered: &str, bounded: &str) -> Result<(), Decision> {
    for document in json_documents(rendered)? {
        if bounded.get(document.range.clone()) != Some(&rendered[document.range]) {
            return Err(scan_limit());
        }
    }
    Ok(())
}

fn scan_limit() -> Decision {
    Decision {
        disposition: Disposition::Blocked(BlockReason::Limit),
        rules: Vec::new(),
    }
}

fn malformed() -> Decision {
    Decision {
        disposition: Disposition::Blocked(BlockReason::Malformed),
        rules: Vec::new(),
    }
}

fn json_documents(text: &str) -> Result<Vec<JsonDocument>, Decision> {
    let mut documents = Vec::new();
    scan_json_documents(text, true, |document| {
        documents.push(document);
        false
    })?;
    Ok(documents)
}

fn scan_json_documents(
    text: &str,
    strict: bool,
    mut visit: impl FnMut(JsonDocument) -> bool,
) -> Result<bool, Decision> {
    let mut visit_unique = |range: Range<usize>, value| {
        visit_unique_document(text, JsonDocument { range, value }, strict, &mut visit)
    };
    let mut offset = 0;
    // Charge bytes read by both decoders, including failed attempts at
    // overlapping openers. Line checks and successful spans are disjoint.
    let mut scan_bytes = text.len().saturating_mul(8);
    while offset < text.len() {
        let rest = &text[offset..];
        if offset == 0 || text.as_bytes()[offset - 1] == b'\n' {
            let line = rest.split('\n').next().unwrap_or_default();
            // Agent feedback can wrap an already-prefixed tool error.
            let body = line.trim_start_matches("error: ");
            let candidate = body.trim();
            match serde_json::from_str(candidate) {
                Ok(value) => {
                    let start =
                        offset + (line.len() - body.len()) + (body.len() - body.trim_start().len());
                    if visit_unique(start..start + candidate.len(), value)? {
                        return Ok(true);
                    }
                    offset += line.len() + 1;
                    continue;
                },
                Err(_) if serde_json::from_str::<IgnoredAny>(candidate).is_ok() => {
                    if strict {
                        return Err(malformed());
                    }
                    offset += line.len() + 1;
                    continue;
                },
                Err(_) => {},
            }
        }
        let Some(next) = rest.find(['\n', '{', '[']) else {
            break;
        };
        offset += next;
        if text.as_bytes()[offset] == b'\n' {
            offset += 1;
            continue;
        }
        // Objects and arrays have self-delimiting boundaries, even when
        // surrounded by prose or spread over multiple MCP content blocks.
        let remaining = &text[offset..];
        if let Some((value, length)) = scan_prefix::<Value>(remaining, &mut scan_bytes)? {
            let end = offset + length;
            if visit_unique(offset..end, value)? {
                return Ok(true);
            }
            offset = end;
        } else if let Some((_, length)) = scan_prefix::<IgnoredAny>(remaining, &mut scan_bytes)? {
            // A document outside Value's range cannot safely use text rules alone.
            if strict {
                return Err(malformed());
            }
            offset += length;
        } else {
            offset += 1;
        }
    }
    Ok(false)
}

fn visit_unique_document(
    text: &str,
    document: JsonDocument,
    strict: bool,
    visit: &mut impl FnMut(JsonDocument) -> bool,
) -> Result<bool, Decision> {
    match check_unique_keys(&text[document.range.clone()], &document.value) {
        Ok(()) => Ok(visit(document)),
        Err(decision) if strict => Err(decision),
        Err(_) => Ok(false),
    }
}

fn scan_prefix<T: DeserializeOwned>(
    text: &str,
    scan_bytes: &mut usize,
) -> Result<Option<(T, usize)>, Decision> {
    let supplied = text.len().min(*scan_bytes);
    let mut reader = &text.as_bytes()[..supplied];
    let mut stream = Deserializer::from_reader(&mut reader).into_iter::<T>();
    let result = stream.next().and_then(Result::ok);
    let length = stream.byte_offset();
    let consumed = supplied - reader.len();
    *scan_bytes -= consumed;
    if result.is_none() && *scan_bytes == 0 && consumed < text.len() {
        return Err(scan_limit());
    }
    Ok(result.map(|value| (value, length)))
}

fn check_unique_keys(text: &str, value: &Value) -> Result<(), Decision> {
    if value.is_object() || value.is_array() {
        // Value keeps the last duplicate key; a pointer might have matched
        // only an earlier member. Reject ambiguity before any policy decision.
        serde_json::from_str::<UniqueKeys>(text).map_err(|_| malformed())?;
    }
    Ok(())
}

struct UniqueKeys;

impl<'de> Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for UniqueKeys {
    type Value = Self;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JSON with unique object member names")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut keys = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(A::Error::custom("duplicate JSON member name"));
            }
            map.next_value::<Self>()?;
        }
        Ok(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self, E> {
        Ok(self)
    }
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

impl McpToolHandler {
    /// `after_secs == 0` means the run deadline stopped the call before it was sent.
    fn timed_out(&self, after_secs: u64) -> ToolError {
        let message = if after_secs == 0 {
            "MCP tool call was not sent: the run's time budget ran out".to_string()
        } else {
            format!(
                "MCP tool call timed out after {after_secs}s; the server was sent a cancel, \
                 but the call may have partly run, so check its effects before retrying"
            )
        };
        ToolError::Recoverable {
            name: self.config.tool_name.clone(),
            kind: RecoverableKind::Timeout,
            message,
        }
    }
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
        self.config.effect
    }

    fn protect_target_paths(&self) -> bool {
        true
    }

    fn structured_output(&self) -> bool {
        true
    }

    fn validate_protected_arguments(&self) -> bool {
        true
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
        if !self.client.has_time_left().await {
            tracing::warn!(sent = false, "MCP tool call not sent: run deadline passed");
            return Err(self.timed_out(0));
        }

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
            self.client
                .call_tool_with_content(&self.config.tool, args)
                .await
                .map(|reply| Ok(flatten_reply(reply)))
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
            Err(McpError::CallTimedOut { after_secs, .. }) => {
                tracing::warn!(
                    timeout_secs = after_secs,
                    sent = after_secs > 0,
                    "MCP tool call timed out"
                );
                let error = self.timed_out(after_secs);
                if let ToolError::Recoverable { message, .. } = &error {
                    self.record_completion(&inv, false, message).await;
                }
                Err(error)
            },
            Err(mut error) => {
                let reason = if let Some(middleware) = pii {
                    match self.protect_error(&mut error, middleware) {
                        Ok(reason) => reason,
                        Err(refusal) => {
                            self.record_completion(&inv, false, "").await;
                            return Err(refusal);
                        },
                    }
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
    use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};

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
        let incomplete = r#"{"label":"unfinished"#;
        let mut remaining = incomplete.len() + 2;
        assert!(
            scan_prefix::<Value>(incomplete, &mut remaining)
                .unwrap()
                .is_none()
        );
        assert_eq!(remaining, 2);
        let decision = scan_prefix::<IgnoredAny>(incomplete, &mut remaining).unwrap_err();
        assert_eq!(
            decision.disposition,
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
        async fn call_tool(
            &self,
            _tool: &str,
            _args: Value,
        ) -> Result<McpToolCallResult, McpError> {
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
        async fn call_tool(
            &self,
            _tool: &str,
            _args: Value,
        ) -> Result<McpToolCallResult, McpError> {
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
}
