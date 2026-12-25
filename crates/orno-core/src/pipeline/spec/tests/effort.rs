//! The effort setting and model suffixes.

use super::*;

#[test]
fn effort_is_canonicalized_in_the_plan() {
    for (input, canonical) in [
        ("none", "NONE"),
        ("low", "LOW"),
        ("Medium", "MEDIUM"),
        ("HiGh", "HIGH"),
        ("xhigh", "XHIGH"),
        ("MAX", "MAX"),
    ] {
        let mut value = minimal();
        value["agents"] = json!({ "a": agent() });
        value["agents"]["a"]["effort"] = json!(input);
        let plan = parse(value).unwrap().to_plan_value().unwrap();
        assert_eq!(plan["agents"]["a"]["effort"], canonical);
    }
}

#[test]
fn invalid_effort_reports_the_field_path() {
    let mut value = minimal();
    value["agents"] = json!({ "a": agent() });
    value["agents"]["a"]["effort"] = json!("heavy");
    assert!(parse(value).unwrap_err().contains("agents.a.effort"));
}

#[test]
fn explicit_effort_conflicts_with_a_model_effort_suffix() {
    for (provider, model) in [
        ("openai", "gpt-5-high"),
        ("anthropic", "claude-sonnet-4-6-low"),
        ("openrouter", "openai/gpt-5-medium"),
    ] {
        let mut value = minimal();
        value["agents"] = json!({ "a": agent() });
        value["agents"]["a"]["provider"] = json!(provider);
        value["agents"]["a"]["model"] = json!(model);
        let plan = parse(value.clone()).unwrap().to_plan_value().unwrap();
        assert!(plan["agents"]["a"].get("effort").is_none());

        value["agents"]["a"]["effort"] = json!("LOW");
        assert!(parse(value).unwrap_err().contains("model effort suffix"));
    }
}

#[test]
fn explicit_effort_accepts_literal_model_suffixes() {
    for (provider, model) in [("ollama", "my-model-high"), ("openai", "deepseek-r1-zero")] {
        let mut value = minimal();
        value["agents"] = json!({ "a": agent() });
        value["agents"]["a"]["provider"] = json!(provider);
        value["agents"]["a"]["model"] = json!(model);
        value["agents"]["a"]["effort"] = json!("LOW");
        assert_eq!(parse(value).unwrap().agents["a"].model, model);
    }
}
