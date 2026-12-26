//! Sample events checked against the published schema.

use super::*;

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
