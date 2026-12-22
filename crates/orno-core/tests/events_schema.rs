//! The events JSON Schema must describe what serde actually writes: every
//! variant validates, no serialized field is undeclared, and every variant
//! the schema names has a sample here.

use std::any::TypeId;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::io::{self, ErrorKind, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use orno_core::error::LlmError;
use orno_core::events::{
    BudgetKind, CallMetadata, Event, EventEnvelope, EventSink, GitEventSink, InMemorySink,
    LlmFailure, MergeStatus, NodeFailure, Redactor, RunFailure, RunUsage, StreamingSink,
    ToolDenialCode, Usage,
};
use orno_core::llm::{Effort, EffortResolution};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::cache::ReportedUsage;
use orno_core::middleware::privacy::{FieldRule, PiiSettings, PrivacyAction, Recognizer};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::{Barrier, Notify};

fn s(v: &str) -> String {
    v.to_string()
}

fn node_failures() -> Vec<NodeFailure> {
    vec![
        NodeFailure::NoExecutorRegistered {
            node_kind: s("agent"),
        },
        NodeFailure::ExecutorError { error: s("boom") },
        NodeFailure::NodePayloadFailure {
            exit_code: Some(2),
            signal: None,
            stderr_tail: Some(s("tail")),
        },
        NodeFailure::NodePayloadFailure {
            exit_code: None,
            signal: Some(9),
            stderr_tail: None,
        },
        NodeFailure::IterationLimitExceeded { max_iterations: 3 },
        NodeFailure::BudgetExceeded {
            budget_kind: BudgetKind::Tokens,
        },
        NodeFailure::ToolDenied {
            tool_name: s("Bash"),
            reason: s("not listed"),
            reason_code: ToolDenialCode::NotListed,
        },
        NodeFailure::OutputSchemaViolation {
            errors: vec![s("missing field")],
        },
        NodeFailure::PrivacyBlocked,
        NodeFailure::ContextOverflow {
            reason: s("too long"),
        },
        NodeFailure::TimedOut {
            limit_secs: 5,
            stderr_tail: Some(s("tail")),
        },
        NodeFailure::TimedOut {
            limit_secs: 5,
            stderr_tail: None,
        },
        NodeFailure::Cancelled {
            reason: s("budget"),
        },
    ]
}

fn run_failures() -> Vec<RunFailure> {
    vec![
        RunFailure::Exception {
            message: s("boom"),
            stack_tail: s("at run"),
        },
        RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::Worktrees,
        },
        RunFailure::InvalidOutput { reason: s("cycle") },
        RunFailure::MemoryLimit { limit_bytes: 1024 },
        RunFailure::Internal { message: s("oops") },
        RunFailure::ReplayMiss {
            node_id: s("a#1"),
            reason: s("hash"),
        },
        RunFailure::McpServerFailed {
            server: s("fs"),
            reason: s("exit"),
        },
    ]
}

fn llm_failures() -> Vec<LlmFailure> {
    vec![
        LlmFailure::AuthFailed,
        LlmFailure::RateLimited,
        LlmFailure::ModelNotFound,
        LlmFailure::ApiError {
            status: 500,
            body_excerpt: s("{}"),
        },
        LlmFailure::Transport { error: s("reset") },
        LlmFailure::ConfigError { message: s("key") },
        LlmFailure::ParseError { message: s("json") },
        LlmFailure::Other { message: s("?") },
    ]
}

fn metadata() -> CallMetadata {
    CallMetadata {
        phase: Some(s("plan")),
        label: Some(s("first")),
    }
}

#[expect(clippy::too_many_lines, reason = "one sample per wire variant")]
fn events() -> Vec<Event> {
    let run_id = || s("run_1");
    let node_id = || s("a#1");
    let mut events = vec![
        Event::RunStarted {
            run_id: run_id(),
            orno_version: s(env!("CARGO_PKG_VERSION")),
        },
        Event::NodeStarted {
            run_id: run_id(),
            node_id: node_id(),
            node_kind: s("agent"),
            metadata: metadata(),
        },
        Event::NodeStarted {
            run_id: run_id(),
            node_id: node_id(),
            node_kind: s("cmd"),
            metadata: CallMetadata::default(),
        },
        Event::NodeFinished {
            run_id: run_id(),
            node_id: node_id(),
            node_kind: s("agent"),
            metadata: metadata(),
            ok: true,
            failure: None,
        },
        Event::AgentIterationStarted {
            run_id: run_id(),
            node_id: node_id(),
            node_kind: s("agent"),
            iteration: 0,
        },
        Event::ToolCallRecorded {
            run_id: run_id(),
            node_id: node_id(),
            tool_name: s("Read"),
            call_id: s("c1"),
            input_excerpt: s("{}"),
            output_excerpt: s("ok"),
            reason_code: None,
        },
        Event::ToolCallRecorded {
            run_id: run_id(),
            node_id: node_id(),
            tool_name: s("Bash"),
            call_id: s("c2"),
            input_excerpt: s("{}"),
            output_excerpt: s("denied: allow_mutations=false"),
            reason_code: Some(ToolDenialCode::EffectDisallowed),
        },
        Event::LlmRequestStarted {
            run_id: run_id(),
            node_id: node_id(),
            provider: s("anthropic"),
            model: s("m"),
            prompt_excerpt: s("hi"),
            system_excerpt: None,
            effort: None,
        },
        Event::LlmRequestStarted {
            run_id: run_id(),
            node_id: node_id(),
            provider: s("anthropic"),
            model: s("m"),
            prompt_excerpt: s("hi"),
            system_excerpt: Some(s("be brief")),
            effort: Some(EffortResolution {
                requested: Effort::XHigh,
                resolved: Some(s("high")),
            }),
        },
        Event::LlmRequestStarted {
            run_id: run_id(),
            node_id: node_id(),
            provider: s("openai"),
            model: s("custom"),
            prompt_excerpt: s("hi"),
            system_excerpt: None,
            effort: Some(EffortResolution {
                requested: Effort::High,
                resolved: None,
            }),
        },
        Event::LlmResponseReceived {
            run_id: run_id(),
            node_id: node_id(),
            finish_reason: Some(s("stop")),
            usage: Some(Usage {
                input_tokens: 1,
                output_tokens: 2,
                total_tokens: 3,
                ..Default::default()
            }),
            reported_usage: Some(ReportedUsage {
                input_tokens: Some(1),
                output_tokens: None,
                cache_read_tokens: Some(0),
                cache_write_tokens: None,
            }),
            cost_usd: Some(0.25),
            content_excerpt: s("hello"),
        },
        Event::LlmResponseReceived {
            run_id: run_id(),
            node_id: node_id(),
            finish_reason: Some(s("stop")),
            usage: Some(Usage {
                input_tokens: 100,
                output_tokens: 2,
                total_tokens: 102,
                cache_read_tokens: Some(30),
                cache_write_tokens: Some(20),
                cache_write_1h_tokens: Some(5),
            }),
            reported_usage: None,
            cost_usd: Some(0.5),
            content_excerpt: s("cached"),
        },
        Event::LlmResponseReceived {
            run_id: run_id(),
            node_id: node_id(),
            finish_reason: None,
            usage: None,
            reported_usage: None,
            cost_usd: None,
            content_excerpt: String::new(),
        },
        Event::RunFinished {
            run_id: run_id(),
            ok: true,
            failed_nodes: vec![],
            output: Some(json!({"answer": [1, "two", null]})),
            error: None,
            kept_worktrees: vec![],
            usage: RunUsage {
                input_tokens: 100,
                output_tokens: 5,
                total_tokens: 105,
                cache_read_tokens: Some(30),
                cache_write_tokens: Some(20),
                cost_usd: Some(0.5),
            },
        },
        Event::RunFinished {
            run_id: run_id(),
            ok: false,
            failed_nodes: vec![node_id()],
            output: None,
            error: None,
            kept_worktrees: vec![s("/tmp/wt")],
            usage: RunUsage {
                input_tokens: 7,
                output_tokens: 3,
                total_tokens: 10,
                ..RunUsage::default()
            },
        },
        Event::WorktreeCreated {
            run_id: run_id(),
            node_id: s("worktree#1"),
            name: s("fix"),
            path: s("/tmp/wt"),
            branch: s("orno/run_1/fix"),
            base: s("HEAD"),
            base_sha: s("abc"),
        },
        Event::MergeStep {
            run_id: run_id(),
            node_id: s("merge#1"),
            into: s("main"),
            branch: s("orno/run_1/fix"),
            status: MergeStatus::Merged,
            sha: Some(s("def")),
            stderr_tail: None,
        },
        Event::MergeStep {
            run_id: run_id(),
            node_id: s("merge#1"),
            into: s("main"),
            branch: s("orno/run_1/other"),
            status: MergeStatus::VerifyFailed,
            sha: None,
            stderr_tail: Some(s("tests failed")),
        },
        Event::SubagentStarted {
            run_id: run_id(),
            parent_node_id: node_id(),
            child_agent: s("child"),
            depth: 1,
        },
        Event::SubagentCompleted {
            run_id: run_id(),
            parent_node_id: node_id(),
            child_agent: s("child"),
            depth: 1,
            iterations: 2,
            total_tokens: 30,
        },
        Event::SubagentFailed {
            run_id: run_id(),
            parent_node_id: node_id(),
            child_agent: s("child"),
            depth: 1,
            error: s("boom"),
        },
        Event::SubagentDepthExceeded {
            run_id: run_id(),
            parent_node_id: node_id(),
            attempted_child_agent: s("child"),
            depth_attempted: 2,
            max_depth: 1,
        },
        Event::ToolDenied {
            run_id: run_id(),
            node_id: node_id(),
            tool_name: s("WebFetch"),
            reason: s("allow_network=false"),
            reason_code: ToolDenialCode::EffectDisallowed,
            terminal: false,
        },
        Event::NodeTimedOut {
            run_id: run_id(),
            node_id: node_id(),
            limit_secs: 5,
            elapsed_ms: 5001,
        },
        Event::McpServerStarting {
            run_id: run_id(),
            server: s("fs"),
            transport: s("stdio"),
        },
        Event::McpServerHandshaked {
            run_id: run_id(),
            server: s("fs"),
            tool_count: 4,
        },
        Event::McpToolCallSent {
            run_id: run_id(),
            node_id: node_id(),
            server: s("fs"),
            tool: s("read"),
            call_id: s("c2"),
            input_excerpt: s("{}"),
        },
        Event::McpToolCallCompleted {
            run_id: run_id(),
            node_id: node_id(),
            server: s("fs"),
            tool: s("read"),
            call_id: s("c2"),
            ok: true,
            output_excerpt: s("data"),
        },
        Event::McpServerShuttingDown {
            run_id: run_id(),
            server: s("fs"),
        },
        Event::McpServerExited {
            run_id: run_id(),
            server: s("fs"),
        },
        Event::McpServerCrashed {
            run_id: run_id(),
            server: s("fs"),
            reason: s("exit 1"),
        },
        Event::NodeOutputTruncated {
            run_id: run_id(),
            node_id: s("build#1"),
            node_kind: s("cmd"),
            stream: s("stdout"),
            total_bytes: 20,
            cap_bytes: 10,
        },
        Event::HistoryCompacted {
            run_id: run_id(),
            node_id: node_id(),
            strategy: s("truncate"),
            evicted_messages: 4,
            bytes_before: 100,
            bytes_after: 50,
            cap_bytes: 64,
        },
    ];
    events.extend(
        node_failures()
            .into_iter()
            .map(|failure| Event::NodeFinished {
                run_id: run_id(),
                node_id: node_id(),
                node_kind: s("agent"),
                metadata: CallMetadata::default(),
                ok: false,
                failure: Some(failure),
            }),
    );
    events.extend(run_failures().into_iter().map(|error| Event::RunFinished {
        run_id: run_id(),
        ok: false,
        failed_nodes: vec![],
        output: None,
        error: Some(error),
        kept_worktrees: vec![],
        usage: RunUsage::default(),
    }));
    events.extend(
        llm_failures()
            .into_iter()
            .map(|failure| Event::LlmRequestFailed {
                run_id: run_id(),
                node_id: node_id(),
                provider: s("anthropic"),
                model: s("m"),
                failure,
            }),
    );
    events
}

fn schema() -> Value {
    serde_json::from_str(&orno_core::events_json_schema_string().expect("renders"))
        .expect("schema is JSON")
}

/// Close every object schema so a serialized field the schema does not
/// declare fails validation instead of passing as an extra property.
fn close_objects(schema: &mut Value) {
    match schema {
        Value::Object(map) => {
            if map.contains_key("properties") && !map.contains_key("additionalProperties") {
                map.insert("additionalProperties".into(), Value::Bool(false));
            }
            map.values_mut().for_each(close_objects);
        },
        Value::Array(items) => items.iter_mut().for_each(close_objects),
        _ => {},
    }
}

/// The discriminator values a tagged enum's `oneOf` declares.
fn tags(schema: &Value, def: &str, tag: &str) -> BTreeSet<String> {
    schema["$defs"][def]["oneOf"]
        .as_array()
        .unwrap_or_else(|| panic!("$defs.{def} has no oneOf"))
        .iter()
        .map(|variant| {
            variant["properties"][tag]["const"]
                .as_str()
                .unwrap_or_else(|| panic!("{def} variant without a {tag} const: {variant}"))
                .to_string()
        })
        .collect()
}

fn sample_tags<T: serde::Serialize>(samples: &[T], tag: &str) -> BTreeSet<String> {
    samples
        .iter()
        .map(|sample| {
            serde_json::to_value(sample).expect("serializes")[tag]
                .as_str()
                .expect("tagged")
                .to_string()
        })
        .collect()
}

#[test]
fn every_event_variant_validates_against_the_schema() {
    let mut schema = schema();
    close_objects(&mut schema);
    let validator = jsonschema::validator_for(&schema).expect("schema compiles");
    for (seq, event) in events().into_iter().enumerate() {
        let envelope = EventEnvelope::new(seq as u64, event);
        let wire = serde_json::to_value(&envelope).expect("serializes");
        let errors: Vec<String> = validator
            .iter_errors(&wire)
            .map(|error| format!("{} at {}", error, error.instance_path()))
            .collect();
        assert!(errors.is_empty(), "{wire}\n{}", errors.join("\n"));
    }
}

#[test]
fn interrupted_run_preserves_the_wire_shape_and_measured_usage() {
    let event = Event::RunFinished {
        run_id: s("run_1"),
        ok: false,
        failed_nodes: vec![s("agent#1"), s("<interrupted>")],
        output: None,
        error: None,
        kept_worktrees: vec![s("/tmp/wt")],
        usage: RunUsage {
            input_tokens: 4,
            output_tokens: 3,
            total_tokens: 7,
            ..RunUsage::default()
        },
    };
    let wire = serde_json::to_value(EventEnvelope::new(1, event)).expect("serializes");
    let validator = jsonschema::validator_for(&schema()).expect("schema compiles");
    assert!(validator.is_valid(&wire), "{wire}");
    assert_eq!(wire["event"]["usage"]["total_tokens"], 7);
    assert_eq!(wire["event"]["failed_nodes"][1], "<interrupted>");
    assert!(wire["event"].get("error").is_none());
    assert!(wire["event"].get("output").is_none());
}

#[test]
fn schema_rejects_undeclared_types_and_fields_and_missing_fields() {
    let mut schema = schema();
    close_objects(&mut schema);
    let validator = jsonschema::validator_for(&schema).expect("schema compiles");
    let envelope = |event: Value| json!({"schema_version": 7, "seq": 0, "timestamp": "2026-12-07T00:00:00Z", "event": event});
    assert!(validator.is_valid(&envelope(
        json!({"type": "run_started", "run_id": "r", "orno_version": "3.0.0"})
    )));
    assert!(!validator.is_valid(&envelope(json!({"type": "run_started"}))));
    assert!(!validator.is_valid(&envelope(
        json!({"type": "run_started", "run_id": "r", "orno_version": "3.0.0", "extra": 1})
    )));
    assert!(!validator.is_valid(&envelope(json!({"type": "no_such_event", "run_id": "r"}))));
}

#[test]
fn every_schema_variant_has_a_sample() {
    let schema = schema();
    assert_eq!(
        tags(&schema, "Event", "type"),
        sample_tags(&events(), "type")
    );
    assert_eq!(
        tags(&schema, "NodeFailure", "kind"),
        sample_tags(&node_failures(), "kind")
    );
    assert_eq!(
        tags(&schema, "RunFailure", "kind"),
        sample_tags(&run_failures(), "kind")
    );
    assert_eq!(
        tags(&schema, "LlmFailure", "kind"),
        sample_tags(&llm_failures(), "kind")
    );
}

#[test]
fn schema_requires_the_always_present_v10_fields() {
    let mut schema = schema();
    close_objects(&mut schema);
    let validator = jsonschema::validator_for(&schema).expect("schema compiles");
    let envelope = |event: Value| json!({"schema_version": 10, "seq": 0, "timestamp": "2026-12-09T00:00:00Z", "event": event});
    let usage = json!({"input_tokens": 0, "output_tokens": 0, "total_tokens": 0});
    let finished = |extra: Value| {
        let mut event =
            json!({"type": "run_finished", "run_id": "r", "ok": true, "failed_nodes": []});
        event
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        envelope(event)
    };

    assert!(!validator.is_valid(&envelope(json!({"type": "run_started", "run_id": "r"}))));
    assert!(validator.is_valid(&finished(json!({"usage": usage}))));
    assert!(!validator.is_valid(&finished(json!({}))));
    assert!(!validator.is_valid(&finished(
        json!({"usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}})
    )));
}

#[test]
fn changed_v10_events_carry_schema_version_10() {
    let v10 = [
        "run_started",
        "run_finished",
        "llm_request_started",
        "llm_response_received",
        "tool_call_recorded",
    ];
    for (seq, event) in events().into_iter().enumerate() {
        let envelope = serde_json::to_value(EventEnvelope::new(seq as u64, event)).unwrap();
        let kind = envelope["event"]["type"].as_str().unwrap().to_string();
        if v10.contains(&kind.as_str()) {
            assert_eq!(envelope["schema_version"], 10, "{envelope}");
        } else {
            assert!(
                envelope["schema_version"].as_u64().unwrap() < 10,
                "{envelope}"
            );
        }
    }
}

fn expected_node_failure_schema_version(failure_kind: &str) -> u64 {
    match failure_kind {
        "tool_denied" => 9,
        "privacy_blocked" | "context_overflow" => 8,
        "no_executor_registered"
        | "executor_error"
        | "node_payload_failure"
        | "iteration_limit_exceeded"
        | "budget_exceeded"
        | "output_schema_violation"
        | "timed_out"
        | "cancelled" => 7,
        other => panic!("unclassified NodeFailure kind: {other}"),
    }
}

fn expected_event_schema_version(event_type: &str) -> u64 {
    match event_type {
        "run_started"
        | "run_finished"
        | "llm_request_started"
        | "llm_response_received"
        | "tool_call_recorded" => 10,
        "tool_denied" => 9,
        "node_started"
        | "agent_iteration_started"
        | "llm_request_failed"
        | "worktree_created"
        | "merge_step"
        | "subagent_started"
        | "subagent_completed"
        | "subagent_failed"
        | "subagent_depth_exceeded"
        | "node_timed_out"
        | "mcp_server_starting"
        | "mcp_server_handshaked"
        | "mcp_tool_call_sent"
        | "mcp_tool_call_completed"
        | "mcp_server_shutting_down"
        | "mcp_server_exited"
        | "mcp_server_crashed"
        | "node_output_truncated"
        | "history_compacted" => 7,
        other => panic!("unclassified Event type: {other}"),
    }
}

#[test]
fn every_event_and_node_failure_carries_exact_schema_version() {
    let mut checked_event_types = BTreeSet::new();
    let mut checked_node_failure_kinds = BTreeSet::new();
    let mut checked_node_finished_ok = false;

    for (seq, event) in events().into_iter().enumerate() {
        let envelope = serde_json::to_value(EventEnvelope::new(seq as u64, event)).unwrap();
        let event_type = envelope["event"]["type"].as_str().unwrap();
        checked_event_types.insert(event_type.to_string());

        let expected_version = if event_type == "node_finished" {
            match envelope["event"].get("failure") {
                None | Some(Value::Null) => {
                    checked_node_finished_ok = true;
                    7
                },
                Some(failure) => {
                    let failure_kind = failure["kind"].as_str().unwrap();
                    checked_node_failure_kinds.insert(failure_kind.to_string());
                    expected_node_failure_schema_version(failure_kind)
                },
            }
        } else {
            expected_event_schema_version(event_type)
        };

        assert_eq!(
            envelope["schema_version"], expected_version,
            "unexpected schema_version for {envelope}"
        );
    }

    let schema = schema();
    assert_eq!(
        checked_event_types,
        tags(&schema, "Event", "type"),
        "every schema-declared Event type must be verified"
    );
    assert_eq!(
        checked_node_failure_kinds,
        tags(&schema, "NodeFailure", "kind"),
        "every schema-declared NodeFailure kind must be verified"
    );
    assert!(
        checked_node_finished_ok,
        "node_finished with failure: null must be verified"
    );
}

fn sample_run_started(run_id: &str) -> Event {
    Event::RunStarted {
        run_id: s(run_id),
        orno_version: s(env!("CARGO_PKG_VERSION")),
    }
}

struct SharedBufferWriter {
    buf: Arc<Mutex<Vec<u8>>>,
    flushes: Arc<AtomicUsize>,
}

impl Write for SharedBufferWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes.fetch_add(1, Ordering::Release);
        Ok(())
    }
}

fn parse_envelopes(buf: &Mutex<Vec<u8>>) -> Vec<EventEnvelope> {
    let bytes = buf.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let text = String::from_utf8(bytes).expect("NDJSON output is valid UTF-8");
    text.lines()
        .map(|line| serde_json::from_str::<EventEnvelope>(line).expect("valid envelope line"))
        .collect()
}

struct SlowWriter {
    started: Arc<Notify>,
    write_in_progress: Arc<AtomicBool>,
    write_finished: Arc<AtomicBool>,
    flush_finished: Arc<AtomicBool>,
    timed_out: Arc<AtomicBool>,
    gate: Arc<(Mutex<bool>, Condvar)>,
}

impl Write for SlowWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !self.write_finished.load(Ordering::Acquire) {
            self.write_in_progress.store(true, Ordering::Release);
            self.started.notify_one();
            let (lock, cvar) = &*self.gate;
            let guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            let (guard, _) = cvar
                .wait_timeout_while(guard, Duration::from_secs(1), |allow| !*allow)
                .unwrap_or_else(PoisonError::into_inner);
            let hit_timeout = !*guard;
            drop(guard);
            if hit_timeout {
                self.timed_out.store(true, Ordering::Release);
            }
            self.write_in_progress.store(false, Ordering::Release);
            self.write_finished.store(true, Ordering::Release);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_finished.store(true, Ordering::Release);
        Ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn streaming_sink_slow_writer_does_not_block_async_heartbeat() {
    let started = Arc::new(Notify::new());
    let write_in_progress = Arc::new(AtomicBool::new(false));
    let write_finished = Arc::new(AtomicBool::new(false));
    let flush_finished = Arc::new(AtomicBool::new(false));
    let timed_out = Arc::new(AtomicBool::new(false));
    let gate = Arc::new((Mutex::new(false), Condvar::new()));

    let sink = StreamingSink::new(Box::new(SlowWriter {
        started: Arc::clone(&started),
        write_in_progress: Arc::clone(&write_in_progress),
        write_finished: Arc::clone(&write_finished),
        flush_finished: Arc::clone(&flush_finished),
        timed_out: Arc::clone(&timed_out),
        gate: Arc::clone(&gate),
    }));

    let heartbeat = tokio::spawn({
        let started = Arc::clone(&started);
        let write_in_progress = Arc::clone(&write_in_progress);
        let gate = Arc::clone(&gate);
        async move {
            started.notified().await;
            let mut ticks_during_write = 0u32;
            while write_in_progress.load(Ordering::Acquire) {
                ticks_during_write += 1;
                tokio::task::yield_now().await;
                if ticks_during_write >= 3 {
                    let (lock, cvar) = &*gate;
                    {
                        let mut allow = lock.lock().unwrap_or_else(PoisonError::into_inner);
                        *allow = true;
                    }
                    cvar.notify_all();
                    break;
                }
            }
            ticks_during_write
        }
    });

    sink.record(sample_run_started("run_slow")).await;
    assert!(
        write_finished.load(Ordering::Acquire),
        "record().await must settle write before returning"
    );
    assert!(
        flush_finished.load(Ordering::Acquire),
        "record().await must settle flush before returning"
    );

    let ticks = heartbeat.await.expect("heartbeat task completes");
    assert!(
        !timed_out.load(Ordering::Acquire),
        "slow writer hit safety timeout because async heartbeat was starved"
    );
    assert!(
        ticks >= 3,
        "expected at least 3 heartbeat ticks during slow write, got {ticks}"
    );
    assert!(!sink.is_broken());
}

#[tokio::test]
async fn streaming_sink_sequential_writes_are_ordered_monotonic_and_flushed_before_return() {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let flushes = Arc::new(AtomicUsize::new(0));
    let sink = StreamingSink::new(Box::new(SharedBufferWriter {
        buf: Arc::clone(&buf),
        flushes: Arc::clone(&flushes),
    }));

    for (index, run_id) in ["run_1", "run_2", "run_3"].into_iter().enumerate() {
        let expected_count = index + 1;
        sink.record(sample_run_started(run_id)).await;

        assert_eq!(
            flushes.load(Ordering::Acquire),
            expected_count,
            "event {expected_count} must be flushed before record().await returns"
        );
        let envelopes = parse_envelopes(&buf);
        assert_eq!(envelopes.len(), expected_count);
        let seqs: Vec<u64> = envelopes.iter().map(|env| env.seq).collect();
        let expected_end = u64::try_from(expected_count).expect("fits u64");
        assert_eq!(seqs, (1..=expected_end).collect::<Vec<_>>());
        assert!(matches!(
            &envelopes[index].event,
            Event::RunStarted { run_id: recorded, .. } if recorded == run_id
        ));
    }

    assert!(!sink.is_broken());
}

#[rstest]
#[case::concurrent(24, "run")]
#[case::bounded_burst(128, "burst")]
#[tokio::test]
async fn streaming_sink_concurrent_writes_preserve_monotonic_seq_and_wire_order(
    #[case] count: usize,
    #[case] prefix: &str,
) {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let flushes = Arc::new(AtomicUsize::new(0));
    let sink = Arc::new(StreamingSink::new(Box::new(SharedBufferWriter {
        buf: Arc::clone(&buf),
        flushes: Arc::clone(&flushes),
    })));
    let barrier = Arc::new(Barrier::new(count));

    let mut handles = Vec::with_capacity(count);
    for i in 0..count {
        let sink = Arc::clone(&sink);
        let barrier = Arc::clone(&barrier);
        let run_id = format!("{prefix}_{i}");
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            sink.record(sample_run_started(&run_id)).await;
        }));
    }
    for handle in handles {
        handle.await.expect("writer task succeeds");
    }

    assert!(!sink.is_broken());
    assert_eq!(flushes.load(Ordering::Acquire), count);
    let envelopes = parse_envelopes(&buf);
    assert_eq!(envelopes.len(), count);
    let seqs: Vec<u64> = envelopes.iter().map(|env| env.seq).collect();
    let expected_end = u64::try_from(count).expect("fits u64");
    assert_eq!(seqs, (1..=expected_end).collect::<Vec<_>>());

    let run_ids: BTreeSet<String> = envelopes
        .into_iter()
        .map(|env| match env.event {
            Event::RunStarted { run_id, .. } => run_id,
            other => panic!("unexpected event: {other:?}"),
        })
        .collect();
    assert_eq!(run_ids.len(), count);
}

enum FailSecondPhase {
    FirstEvent,
    FailNextEvent,
    AcceptAfterFailure,
}

struct FailOnSecondWriteWriter {
    buf: Arc<Mutex<Vec<u8>>>,
    phase: FailSecondPhase,
}

impl Write for FailOnSecondWriteWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self.phase {
            FailSecondPhase::FirstEvent | FailSecondPhase::AcceptAfterFailure => {
                self.buf
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend_from_slice(data);
                Ok(data.len())
            },
            FailSecondPhase::FailNextEvent => {
                self.phase = FailSecondPhase::AcceptAfterFailure;
                Err(io::Error::new(ErrorKind::BrokenPipe, "second write failed"))
            },
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if matches!(self.phase, FailSecondPhase::FirstEvent) {
            self.phase = FailSecondPhase::FailNextEvent;
        }
        Ok(())
    }
}

#[tokio::test]
async fn streaming_sink_write_error_latches_sticky_broken_state() {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sink = StreamingSink::new(Box::new(FailOnSecondWriteWriter {
        buf: Arc::clone(&buf),
        phase: FailSecondPhase::FirstEvent,
    }));

    assert!(!sink.is_broken(), "fresh sink must not report broken");

    sink.record(sample_run_started("run_1")).await;
    assert!(!sink.is_broken(), "first write should succeed");

    sink.record(sample_run_started("run_2")).await;
    assert!(sink.is_broken(), "write error must latch broken state");

    sink.record(sample_run_started("run_3")).await;
    assert!(
        sink.is_broken(),
        "broken state must remain latched even after subsequent successful writes"
    );

    let envelopes = parse_envelopes(&buf);
    assert!(!envelopes.is_empty(), "first event must have been written");
    assert_eq!(envelopes[0].seq, 1);
    assert!(matches!(
        &envelopes[0].event,
        Event::RunStarted { run_id, .. } if run_id == "run_1"
    ));
}

struct FailOnSecondFlushWriter {
    buf: Arc<Mutex<Vec<u8>>>,
    flushes: usize,
}

impl Write for FailOnSecondFlushWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        if self.flushes == 2 {
            return Err(io::Error::new(ErrorKind::BrokenPipe, "second flush failed"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn streaming_sink_flush_error_latches_sticky_broken_state() {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sink = StreamingSink::new(Box::new(FailOnSecondFlushWriter {
        buf: Arc::clone(&buf),
        flushes: 0,
    }));

    assert!(!sink.is_broken(), "fresh sink must not report broken");

    sink.record(sample_run_started("run_1")).await;
    assert!(!sink.is_broken(), "first event write and flush should pass");

    sink.record(sample_run_started("run_2")).await;
    assert!(sink.is_broken(), "flush error must latch broken state");

    sink.record(sample_run_started("run_3")).await;
    assert!(
        sink.is_broken(),
        "broken state must remain latched after flush failure even if later writes succeed"
    );

    let envelopes = parse_envelopes(&buf);
    assert!(
        envelopes.len() >= 2,
        "first two writes succeeded before second flush failed: {envelopes:?}"
    );
    assert_eq!(envelopes[0].seq, 1);
    assert_eq!(envelopes[1].seq, 2);
}

fn secret_redactor(secret: &str) -> Redactor {
    Redactor::new(&BTreeMap::from([("TOKEN".to_string(), secret.to_string())]))
}

fn sample_worktree(name: &str, path: &str, branch: &str, base: &str) -> Event {
    Event::WorktreeCreated {
        run_id: s("run_1"),
        node_id: s("worktree#1"),
        name: s(name),
        path: s(path),
        branch: s(branch),
        base: s(base),
        base_sha: s("abc123"),
    }
}

fn sample_interrupted_run_finished(kept_worktrees: &[&str]) -> Event {
    Event::RunFinished {
        run_id: s("run_1"),
        ok: false,
        failed_nodes: vec![],
        output: None,
        error: None,
        kept_worktrees: kept_worktrees.iter().copied().map(s).collect(),
        usage: RunUsage::default(),
    }
}

fn sample_merge_step(status: MergeStatus, sha: Option<&str>, stderr_tail: Option<&str>) -> Event {
    Event::MergeStep {
        run_id: s("run_1"),
        node_id: s("merge#1"),
        into: s("main"),
        branch: s("orno/run_1/fix"),
        status,
        sha: sha.map(s),
        stderr_tail: stderr_tail.map(s),
    }
}

fn email_redact_defaults() -> ResolvedMiddleware {
    ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![],
            recognizers: vec![Recognizer::Email {
                id: s("redact_email"),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    }
}

async fn record_with_git_sink(
    defaults: ResolvedMiddleware,
    redactor: Redactor,
    event: Event,
) -> Event {
    let inner = InMemorySink::new();
    let sink = GitEventSink::new(Arc::new(inner.clone()), defaults, Arc::new(redactor));
    sink.record(event).await;
    let mut recorded = inner.snapshot();
    assert_eq!(recorded.len(), 1);
    recorded.remove(0).event
}

#[tokio::test]
async fn git_event_sink_is_exported_from_events_and_git_sink() {
    use orno_core::events::GitEventSink as FacadeGitEventSink;
    use orno_core::events::git_sink::GitEventSink as ModuleGitEventSink;

    assert_eq!(
        TypeId::of::<FacadeGitEventSink>(),
        TypeId::of::<ModuleGitEventSink>()
    );

    let inner = InMemorySink::new();
    let redactor = Arc::new(Redactor::default());

    let facade_sink = FacadeGitEventSink::new(
        Arc::new(inner.clone()),
        ResolvedMiddleware::default(),
        Arc::clone(&redactor),
    );
    let module_sink = ModuleGitEventSink::new(
        Arc::new(inner.clone()),
        ResolvedMiddleware::default(),
        redactor,
    );

    facade_sink
        .record(sample_worktree("a", "/tmp/a", "orno/run_1/a", "HEAD"))
        .await;
    module_sink
        .record(sample_worktree("b", "/tmp/b", "orno/run_1/b", "HEAD"))
        .await;

    assert_eq!(inner.snapshot().len(), 2);
}

#[tokio::test]
async fn git_event_sink_applies_pointer_field_redact_rules() {
    let defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![
                FieldRule {
                    id: s("redact_branch"),
                    pointer: s("/branch"),
                    action: PrivacyAction::Redact,
                },
                FieldRule {
                    id: s("redact_first_wt"),
                    pointer: s("/kept_worktrees/0"),
                    action: PrivacyAction::Redact,
                },
            ],
            recognizers: vec![],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let wt = record_with_git_sink(
        defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/wt", "orno/run_1/secret-branch", "HEAD"),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "fix");
            assert_eq!(path, "/tmp/wt");
            assert_eq!(branch, "[REDACTED:FIELD]");
            assert_eq!(base, "HEAD");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/wt-0", "/tmp/wt-1"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert_eq!(kept_worktrees, ["[REDACTED:FIELD]", "/tmp/wt-1"]);
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_applies_pointer_field_block_rules() {
    let defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![
                FieldRule {
                    id: s("block_branch"),
                    pointer: s("/branch"),
                    action: PrivacyAction::Block,
                },
                FieldRule {
                    id: s("block_first_wt"),
                    pointer: s("/kept_worktrees/0"),
                    action: PrivacyAction::Block,
                },
            ],
            recognizers: vec![],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let wt = record_with_git_sink(
        defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "[omitted by privacy policy]");
            assert_eq!(path, "[omitted by privacy policy]");
            assert_eq!(branch, "[omitted by privacy policy]");
            assert_eq!(base, "[omitted by privacy policy]");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/wt-0", "/tmp/wt-1"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert!(kept_worktrees.is_empty(), "{kept_worktrees:?}");
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_redacts_secrets_without_field_rules() {
    let policies = [
        ResolvedMiddleware::default(),
        ResolvedMiddleware {
            pii: Some(PiiSettings {
                fields: vec![],
                recognizers: vec![],
                ..PiiSettings::default()
            }),
            ..ResolvedMiddleware::default()
        },
    ];

    for defaults in policies {
        let wt = record_with_git_sink(
            defaults.clone(),
            secret_redactor("s3cr3t-tok"),
            sample_worktree(
                "wt-s3cr3t-tok",
                "/tmp/s3cr3t-tok/wt",
                "orno/run_1/s3cr3t-tok",
                "refs/s3cr3t-tok",
            ),
        )
        .await;
        match wt {
            Event::WorktreeCreated {
                name,
                path,
                branch,
                base,
                base_sha,
                ..
            } => {
                assert_eq!(name, "wt-***");
                assert_eq!(path, "/tmp/***/wt");
                assert_eq!(branch, "orno/run_1/***");
                assert_eq!(base, "refs/***");
                assert_eq!(base_sha, "abc123");
            },
            other => panic!("expected WorktreeCreated, got {other:?}"),
        }

        let finished = record_with_git_sink(
            defaults,
            secret_redactor("s3cr3t-tok"),
            sample_interrupted_run_finished(&["/tmp/s3cr3t-tok/wt", "/tmp/clean"]),
        )
        .await;
        match finished {
            Event::RunFinished { kept_worktrees, .. } => {
                assert_eq!(kept_worktrees, ["/tmp/***/wt", "/tmp/clean"]);
            },
            other => panic!("expected RunFinished, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn git_event_sink_redacts_pii_recognizers_without_field_rules() {
    let redact_defaults = email_redact_defaults();

    let wt = record_with_git_sink(
        redact_defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/alice@example.com/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            ..
        } => {
            assert_eq!(name, "fix");
            assert_eq!(path, "/tmp/[REDACTED:EMAIL]/wt");
            assert_eq!(branch, "orno/run_1/fix");
            assert_eq!(base, "HEAD");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        redact_defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/alice@example.com/wt"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert_eq!(kept_worktrees, ["/tmp/[REDACTED:EMAIL]/wt"]);
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_blocks_pii_recognizers_without_field_rules() {
    let block_defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![],
            recognizers: vec![Recognizer::Email {
                id: s("block_email"),
                action: PrivacyAction::Block,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let blocked_wt = record_with_git_sink(
        block_defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/alice@example.com/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match blocked_wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "[omitted by privacy policy]");
            assert_eq!(path, "[omitted by privacy policy]");
            assert_eq!(branch, "[omitted by privacy policy]");
            assert_eq!(base, "[omitted by privacy policy]");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let blocked_finished = record_with_git_sink(
        block_defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/clean", "/tmp/alice@example.com/wt"]),
    )
    .await;
    match blocked_finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert!(kept_worktrees.is_empty(), "{kept_worktrees:?}");
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_collapses_leaf_when_secret_and_redact_recognizer_cooccur() {
    let redact_defaults = email_redact_defaults();

    let wt = record_with_git_sink(
        redact_defaults.clone(),
        secret_redactor("tok-999"),
        sample_worktree(
            "fix",
            "/tmp/tok-999/alice@example.com/wt",
            "orno/run_1/fix",
            "HEAD",
        ),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "fix");
            assert_eq!(path, "[REDACTED:EMAIL]");
            assert_eq!(branch, "orno/run_1/fix");
            assert_eq!(base, "HEAD");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        redact_defaults,
        secret_redactor("tok-999"),
        sample_interrupted_run_finished(&["/tmp/tok-999/alice@example.com/wt", "/tmp/clean"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert_eq!(kept_worktrees, ["[REDACTED:EMAIL]", "/tmp/clean"]);
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_blocks_when_secret_overlaps_block_recognizer() {
    let block_defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![],
            recognizers: vec![Recognizer::Email {
                id: s("block_email"),
                action: PrivacyAction::Block,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let blocked_wt = record_with_git_sink(
        block_defaults.clone(),
        secret_redactor("example.com"),
        sample_worktree("fix", "/tmp/alice@example.com/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match blocked_wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "[omitted by privacy policy]");
            assert_eq!(path, "[omitted by privacy policy]");
            assert_eq!(branch, "[omitted by privacy policy]");
            assert_eq!(base, "[omitted by privacy policy]");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let blocked_finished = record_with_git_sink(
        block_defaults,
        secret_redactor("example.com"),
        sample_interrupted_run_finished(&["/tmp/clean", "/tmp/alice@example.com/wt"]),
    )
    .await;
    match blocked_finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert!(kept_worktrees.is_empty(), "{kept_worktrees:?}");
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_omits_merge_step_stderr_when_pii_is_enabled() {
    let pii_defaults = ResolvedMiddleware {
        pii: Some(PiiSettings::default()),
        ..ResolvedMiddleware::default()
    };

    let failed = record_with_git_sink(
        pii_defaults.clone(),
        Redactor::default(),
        sample_merge_step(
            MergeStatus::VerifyFailed,
            None,
            Some("fatal: tests failed for alice@example.com"),
        ),
    )
    .await;
    assert!(matches!(
        failed,
        Event::MergeStep {
            ref into,
            ref branch,
            status: MergeStatus::VerifyFailed,
            sha: None,
            ref stderr_tail,
            ..
        } if into == "main"
            && branch == "orno/run_1/fix"
            && stderr_tail.as_deref() == Some("[output omitted: incomplete git diagnostic]")
    ));

    let merged = record_with_git_sink(
        pii_defaults,
        Redactor::default(),
        sample_merge_step(MergeStatus::Merged, Some("def456"), None),
    )
    .await;
    assert!(matches!(
        merged,
        Event::MergeStep {
            ref into,
            ref branch,
            status: MergeStatus::Merged,
            ref sha,
            stderr_tail: None,
            ..
        } if into == "main" && branch == "orno/run_1/fix" && sha.as_deref() == Some("def456")
    ));
}

#[tokio::test]
async fn git_event_sink_preserves_merge_step_when_pii_is_disabled() {
    let failed = record_with_git_sink(
        ResolvedMiddleware::default(),
        secret_redactor("unrelated-secret"),
        sample_merge_step(
            MergeStatus::VerifyFailed,
            None,
            Some("fatal: tests failed for alice@example.com"),
        ),
    )
    .await;
    assert!(matches!(
        failed,
        Event::MergeStep {
            ref into,
            ref branch,
            status: MergeStatus::VerifyFailed,
            sha: None,
            ref stderr_tail,
            ..
        } if into == "main"
            && branch == "orno/run_1/fix"
            && stderr_tail.as_deref() == Some("fatal: tests failed for alice@example.com")
    ));

    let merged = record_with_git_sink(
        ResolvedMiddleware::default(),
        Redactor::default(),
        sample_merge_step(MergeStatus::Merged, Some("def456"), None),
    )
    .await;
    assert!(matches!(
        merged,
        Event::MergeStep {
            status: MergeStatus::Merged,
            ref sha,
            stderr_tail: None,
            ..
        } if sha.as_deref() == Some("def456")
    ));
}

#[tokio::test]
async fn git_event_sink_preserves_ordinary_worktree_and_non_git_events() {
    let defaults = email_redact_defaults();

    let wt = record_with_git_sink(
        defaults.clone(),
        secret_redactor("s3cr3t-tok"),
        sample_worktree("fix", "/tmp/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    assert!(matches!(
        wt,
        Event::WorktreeCreated {
            ref name,
            ref path,
            ref branch,
            ref base,
            ref base_sha,
            ..
        } if name == "fix"
            && path == "/tmp/wt"
            && branch == "orno/run_1/fix"
            && base == "HEAD"
            && base_sha == "abc123"
    ));

    let node_started = record_with_git_sink(
        defaults,
        secret_redactor("s3cr3t-tok"),
        Event::NodeStarted {
            run_id: s("run_1"),
            node_id: s("a#1"),
            node_kind: s("agent"),
            metadata: metadata(),
        },
    )
    .await;
    assert!(matches!(
        node_started,
        Event::NodeStarted {
            ref run_id,
            ref node_id,
            ref node_kind,
            metadata: ref meta,
        } if run_id == "run_1"
            && node_id == "a#1"
            && node_kind == "agent"
            && meta.phase.as_deref() == Some("plan")
            && meta.label.as_deref() == Some("first")
    ));
}

#[tokio::test]
async fn git_event_sink_preserves_non_interrupted_run_finished_payloads() {
    let defaults = email_redact_defaults();

    let ok_finished = record_with_git_sink(
        defaults.clone(),
        secret_redactor("s3cr3t-tok"),
        Event::RunFinished {
            run_id: s("run_1"),
            ok: true,
            failed_nodes: vec![],
            output: Some(json!({"done": true})),
            error: None,
            kept_worktrees: vec![s("/tmp/wt-ok")],
            usage: RunUsage::default(),
        },
    )
    .await;
    assert!(matches!(
        ok_finished,
        Event::RunFinished {
            ok: true,
            ref output,
            error: None,
            ref kept_worktrees,
            ..
        } if *output == Some(json!({"done": true})) && kept_worktrees == &["/tmp/wt-ok"]
    ));

    let errored_finished = record_with_git_sink(
        defaults,
        secret_redactor("s3cr3t-tok"),
        Event::RunFinished {
            run_id: s("run_1"),
            ok: false,
            failed_nodes: vec![s("a#1")],
            output: None,
            error: Some(RunFailure::Internal {
                message: s("runner failed"),
            }),
            kept_worktrees: vec![s("/tmp/wt-err")],
            usage: RunUsage::default(),
        },
    )
    .await;
    assert!(matches!(
        errored_finished,
        Event::RunFinished {
            ok: false,
            error: Some(RunFailure::Internal { ref message }),
            ref kept_worktrees,
            ..
        } if message == "runner failed" && kept_worktrees == &["/tmp/wt-err"]
    ));
}

#[derive(Debug)]
struct ChainedError {
    message: String,
    source: Option<Box<dyn Error + Send + Sync>>,
}

impl fmt::Display for ChainedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for ChainedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source
            .as_deref()
            .map(|err| err as &(dyn Error + 'static))
    }
}

fn chained_transport_error() -> LlmError {
    let inner = ChainedError {
        message: s("tls handshake unexpected eof"),
        source: None,
    };
    let middle = ChainedError {
        message: s("proxy auth sk-secret-token denied"),
        source: Some(Box::new(inner)),
    };
    let outer = ChainedError {
        message: s("http request failed"),
        source: Some(Box::new(middle)),
    };
    LlmError::Transport(Box::new(outer))
}

#[test]
fn llm_failure_transport_preserves_nested_source_chain_redacts_and_bounds() {
    let err = chained_transport_error();
    let redactor = secret_redactor("sk-secret-token");

    match LlmFailure::from_llm_error(&err, &redactor, 256) {
        LlmFailure::Transport { error } => {
            assert!(
                error.contains("http request failed"),
                "missing outer error: {error}"
            );
            assert!(
                error.contains("proxy auth *** denied"),
                "missing redacted middle cause: {error}"
            );
            assert!(
                error.contains("tls handshake unexpected eof"),
                "missing inner root cause: {error}"
            );
            assert!(
                !error.contains("sk-secret-token"),
                "raw secret leaked: {error}"
            );
        },
        other => panic!("expected Transport, got {other:?}"),
    }

    match LlmFailure::from_llm_error(&err, &redactor, 48) {
        LlmFailure::Transport { error } => {
            assert!(
                error.len() <= 48,
                "bounded error exceeded cap: {} bytes ({error})",
                error.len()
            );
            assert!(
                error.starts_with("http request failed"),
                "head context lost: {error}"
            );
            assert!(
                error.contains("proxy auth ***"),
                "redaction must precede truncation: {error}"
            );
            assert!(error.ends_with('…'), "truncation marker missing: {error}");
            assert!(
                !error.contains("sk-secret"),
                "raw secret leaked after truncation: {error}"
            );
        },
        other => panic!("expected Transport, got {other:?}"),
    }
}

#[test]
fn llm_failure_transport_truncates_multibyte_utf8_chain_on_char_boundary() {
    let inner = ChainedError {
        message: s("sk-tok-42 🦀🦀🦀🦀"),
        source: None,
    };
    let outer = ChainedError {
        message: s("ééé"),
        source: Some(Box::new(inner)),
    };
    let err = LlmError::Transport(Box::new(outer));
    let redactor = secret_redactor("sk-tok-42");

    match LlmFailure::from_llm_error(&err, &redactor, 21) {
        LlmFailure::Transport { error } => {
            assert_eq!(error, "ééé: *** 🦀…");
            assert!(
                error.len() <= 21,
                "multibyte bounded error exceeded cap: {} bytes ({error})",
                error.len()
            );
            assert!(error.ends_with('…'), "truncation marker missing: {error}");
            assert!(
                !error.contains("sk-tok-42"),
                "raw secret leaked in multibyte chain: {error}"
            );
        },
        other => panic!("expected Transport, got {other:?}"),
    }
}

#[rstest]
#[case::config(
    LlmError::ConfigError(format!("cfg secret-tok-999 {}", "z".repeat(200))),
    "config_error",
)]
#[case::parse(
    LlmError::ParseError(format!("parse secret-tok-999 {}", "z".repeat(200))),
    "parse_error",
)]
#[case::rejected_other(
    LlmError::Rejected(format!("rejected secret-tok-999 {}", "z".repeat(200))),
    "other",
)]
fn llm_failure_non_api_variants_redact_before_bounding_to_cap(
    #[case] err: LlmError,
    #[case] expected_kind: &str,
) {
    let redactor = secret_redactor("secret-tok-999");

    let failure = LlmFailure::from_llm_error(&err, &redactor, 64);
    let (kind, message) = match &failure {
        LlmFailure::ConfigError { message } => ("config_error", message.as_str()),
        LlmFailure::ParseError { message } => ("parse_error", message.as_str()),
        LlmFailure::Other { message } => ("other", message.as_str()),
        other => panic!("unexpected failure variant: {other:?}"),
    };

    assert_eq!(kind, expected_kind);
    assert!(message.contains("***"), "secret marker missing: {message}");
    assert!(
        !message.contains("secret-tok-999"),
        "raw secret leaked: {message}"
    );
    assert!(
        message.len() <= 64,
        "message exceeded cap: {} bytes ({message})",
        message.len()
    );
    assert!(
        message.ends_with('…'),
        "truncation marker missing: {message}"
    );
}

#[test]
fn llm_failure_preserves_classification_and_bounded_redacted_api_error() {
    let redactor = secret_redactor("sk-api-secret");
    let classify = |err: &LlmError, cap| LlmFailure::from_llm_error(err, &redactor, cap);

    let auth = LlmError::AuthFailed {
        provider: s("openai"),
    };
    let rate = LlmError::RateLimited {
        provider: s("openai"),
    };
    let missing = LlmError::ModelNotFound {
        provider: s("openai"),
        model: s("gpt-9"),
    };
    assert!(matches!(classify(&auth, 64), LlmFailure::AuthFailed));
    assert!(matches!(classify(&rate, 64), LlmFailure::RateLimited));
    assert!(matches!(classify(&missing, 64), LlmFailure::ModelNotFound));

    let api = LlmError::ApiError {
        provider: s("anthropic"),
        status: 502,
        body: format!("unauthorized sk-api-secret {}", "x".repeat(200)),
    };
    let (status, body_excerpt) = match classify(&api, 48) {
        LlmFailure::ApiError {
            status,
            body_excerpt,
        } => (status, body_excerpt),
        other => panic!("expected ApiError, got {other:?}"),
    };
    assert_eq!(status, 502);
    assert!(
        body_excerpt.starts_with("unauthorized *** "),
        "redaction must precede truncation: {body_excerpt}"
    );
    assert!(
        !body_excerpt.contains("sk-api-secret"),
        "raw secret leaked: {body_excerpt}"
    );
    assert!(
        body_excerpt.len() <= 48,
        "excerpt exceeded cap: {} bytes ({body_excerpt})",
        body_excerpt.len()
    );
    assert!(
        body_excerpt.ends_with('…'),
        "truncation marker missing: {body_excerpt}"
    );
}
