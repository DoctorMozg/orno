use super::*;

fn spec_with_headers(headers: &[(&str, Value)]) -> PipelineSpec {
    let headers: serde_json::Map<String, Value> = headers
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    let value = serde_json::json!({
        "budget": { "max_agent_calls": 1, "timeout_secs": 60 },
        "agents": { "a": {
            "model": "m", "provider": "ollama", "headers": headers,
            "policy": {
                "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false,
                "allow_network": false, "max_parse_retries": 0
            }
        } }
    });
    PipelineSpec::from_plan_value(value, &["TENANT".to_string()]).expect("spec is valid")
}

#[test]
fn literal_agent_header_values_join_the_redaction_set() {
    let spec = spec_with_headers(&[
        ("X-Literal", serde_json::json!("literal-hdr-value")),
        ("X-Ref", serde_json::json!({ "$secret": "TENANT" })),
    ]);

    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), |_| None);
    assert_ne!(redactor.redact("literal-hdr-value"), "literal-hdr-value");
    assert_eq!(redactor.redact("TENANT"), "TENANT");
}

#[test]
fn redactor_scrubs_a_literal_header_value_from_event_text() {
    let spec = spec_with_headers(&[("X-Literal", serde_json::json!("literal-hdr-value"))]);
    let redactor = Redactor::for_pipeline(&spec, &BTreeMap::new(), |_| None);

    let redacted = redactor.redact("upstream said: bad header literal-hdr-value");

    assert!(!redacted.contains("literal-hdr-value"), "{redacted}");
}
