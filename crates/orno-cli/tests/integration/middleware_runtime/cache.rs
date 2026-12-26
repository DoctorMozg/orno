//! Prompt cache usage and the request shape it needs.

use super::*;

#[test]
fn opt_in_cache_usage_is_separate_from_charge_and_disabled_wire_shape() {
    let dir = tempfile::tempdir().unwrap();
    for (read, write) in [(Some(2), Some(1)), (Some(0), Some(0)), (None, None)] {
        let mut provider_reply = text("done complete@fixture.test", 4, 2);
        let usage = provider_reply["usage"].as_object_mut().unwrap();
        if let (Some(read), Some(write)) = (read, write) {
            usage.insert(
                "prompt_tokens_details".into(),
                json!({"cached_tokens":read,"cache_creation_tokens":write}),
            );
        } else {
            usage.remove("prompt_tokens_details");
        }
        let expected = expected_usage(read, write);
        let mut observed = Vec::new();
        for enabled in [None, Some(false), Some(true)] {
            let result = run_cache_telemetry(dir.path(), enabled, provider_reply.clone());
            result.require_success();
            assert_eq!(result.requests.len(), 1);
            assert_eq!(result.events("llm_request_started").len(), 1);
            let events = result.events("llm_response_received");
            assert_eq!(events.len(), 1);
            let response = events[0];
            assert_eq!(response["usage"], expected);
            assert_eq!(response["cost_usd"], 8.0);
            // Without pii, the AgentResult carries the same nonzero cache counts as the event.
            let mut agent_usage = expected.clone();
            agent_usage["cost_usd"] = json!(8);
            assert_eq!(result.output()["usage"], agent_usage);
            if enabled == Some(true) {
                assert_eq!(
                    response["reported_usage"],
                    json!({
                        "input_tokens":4,"output_tokens":2,
                        "cache_read_tokens":read,"cache_write_tokens":write
                    })
                );
            } else {
                assert_legacy_llm_wire_shape(&result, &expected);
            }
            let wire_events: Vec<_> = result
                .envelopes
                .iter()
                .map(|envelope| {
                    let mut event = envelope["event"].clone();
                    event.as_object_mut().unwrap().remove("run_id");
                    (envelope["schema_version"].clone(), event)
                })
                .collect();
            observed.push((result.requests[0].clone(), wire_events));
        }
        assert_eq!(
            observed[0], observed[1],
            "explicit disable preserves legacy wire shape"
        );
        assert_eq!(
            observed[0].0, observed[2].0,
            "telemetry leaves provider request intact"
        );
    }
}

/// Cache counts reach `usage` whatever `cache_telemetry` says; a None or zero count is omitted.
fn expected_usage(read: Option<u32>, write: Option<u32>) -> Value {
    let mut usage = json!({"input_tokens":4,"output_tokens":2,"total_tokens":6});
    for (field, count) in [("cache_read_tokens", read), ("cache_write_tokens", write)] {
        if let Some(count) = count.filter(|&count| count > 0) {
            usage[field] = json!(count);
        }
    }
    usage
}

fn run_cache_telemetry(cwd: &Path, enabled: Option<bool>, provider_reply: Value) -> Run {
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &[]);
    plan["agents"]["a"]["price"] =
        json!({"input_usd_per_mtok":1_000_000,"output_usd_per_mtok":2_000_000});
    if let Some(enabled) = enabled {
        plan["middleware"]["cache_telemetry"] = json!({});
        if !enabled {
            plan["agents"]["a"]["middleware"]["cache_telemetry"] = json!(false);
        }
    }
    run(upstream, &plan, vec![provider_reply], cwd)
}

fn assert_legacy_llm_wire_shape(run: &Run, usage: &Value) {
    assert_eq!(provider_cap(&run.requests[0]), 8192);
    assert!(run.requests[0].get("max_tokens").is_none());
    for envelope in &run.envelopes {
        let v10 = V10_EVENTS.contains(&envelope["event"]["type"].as_str().unwrap());
        assert_eq!(
            envelope["schema_version"],
            if v10 { 10 } else { 7 },
            "{envelope}"
        );
    }
    let events = run.llm_lifecycle();
    let [start, response] = events.as_slice() else {
        panic!("a legacy one-request run emits a start and a response");
    };
    let run_id = run.events("run_started")[0]["run_id"].as_str().unwrap();
    assert!(!run_id.is_empty());
    assert_eq!(
        **start,
        json!({
            "type":"llm_request_started","run_id":run_id,"node_id":"a#1",
            "provider":"openai","model":MODEL,
            "prompt_excerpt":"Synthetic task safe@example.test",
            "system_excerpt":"Synthetic runtime fixture."
        })
    );
    assert_eq!(
        **response,
        json!({
            "type":"llm_response_received","run_id":run_id,"node_id":"a#1",
            "finish_reason":"stop","usage":usage,
            "cost_usd":8.0,"content_excerpt":"done complete@fixture.test"
        })
    );
}
