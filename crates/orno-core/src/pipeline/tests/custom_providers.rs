//! Providers registered by an embedder.

use super::*;
use crate::llm::ProviderDescriptor;
use crate::pipeline::ValidationOptions;

const BUILTIN_REJECTION: &str =
    "agent `a`: unknown provider `mycorp`; known: openai, anthropic, ollama, openrouter";

fn with_mycorp() -> ValidationOptions {
    ValidationOptions::default().with_provider(ProviderDescriptor::custom("mycorp"))
}

fn agent_on(provider: &str, model: &str, effort: Option<&str>) -> Value {
    let mut cfg = agent(&[]);
    cfg["provider"] = json!(provider);
    cfg["model"] = json!(model);
    if let Some(effort) = effort {
        cfg["effort"] = json!(effort);
    }
    cfg
}

fn plan_on(provider: &str, model: &str, effort: Option<&str>) -> Value {
    spec(json!({ "a": agent_on(provider, model, effort) }), json!({}))
}

fn check_with(value: Value, options: &ValidationOptions) -> Result<PipelineSpec, String> {
    PipelineSpec::from_plan_value_with(value, &[], options).map_err(|e| e.to_string())
}

#[test]
fn registered_custom_provider_is_accepted_from_the_plan() {
    let spec = check_with(plan_on("mycorp", "house-model", None), &with_mycorp())
        .expect("a registered custom provider validates");

    assert_eq!(spec.agents["a"].provider, "mycorp");
}

#[test]
fn registered_custom_provider_passes_validate_with_but_not_the_default_validate() {
    let spec = check_with(plan_on("mycorp", "house-model", None), &with_mycorp())
        .expect("a registered custom provider validates");

    spec.validate_with(&with_mycorp())
        .expect("the same options accept it again");
    let err = spec
        .validate()
        .expect_err("default options know only the built-ins")
        .to_string();
    assert!(err.contains(BUILTIN_REJECTION), "{err}");
}

#[test]
fn unregistered_typo_is_rejected_listing_builtins_then_custom_names() {
    let err = check_with(plan_on("mycrop", "house-model", None), &with_mycorp())
        .expect_err("a typo of a registered name stays unknown");

    assert!(
        err.contains(
            "agent `a`: unknown provider `mycrop`; known: openai, anthropic, ollama, openrouter, mycorp"
        ),
        "{err}"
    );
}

#[test]
fn default_from_plan_value_still_rejects_a_custom_provider_with_the_unchanged_message() {
    let err = rejection(plan_on("mycorp", "house-model", None));

    assert!(err.contains(BUILTIN_REJECTION), "{err}");
}

#[test]
fn default_options_match_the_default_entry_points() {
    let err = check_with(
        plan_on("mycorp", "house-model", None),
        &ValidationOptions::default(),
    )
    .expect_err("default options register nothing");

    assert!(err.contains(BUILTIN_REJECTION), "{err}");
    check_with(
        plan_on("openai", "gpt-5", None),
        &ValidationOptions::default(),
    )
    .expect("built-ins need no registration");
}

#[rstest]
#[case::max_suffix("house-model-max")]
#[case::none_suffix("house-model-None")]
fn custom_provider_never_triggers_the_legacy_effort_suffix_check(#[case] model: &str) {
    let spec = check_with(plan_on("mycorp", model, Some("LOW")), &with_mycorp())
        .expect("custom providers have no legacy suffixes");

    assert_eq!(spec.agents["a"].model, model);
}

#[test]
fn custom_descriptor_named_like_a_builtin_keeps_the_builtin_suffix_check() {
    let options = ValidationOptions::default().with_provider(ProviderDescriptor::custom("openai"));

    let err = check_with(plan_on("openai", "gpt-5-max", Some("LOW")), &options)
        .expect_err("the built-in openai entry wins over a same-named custom one");

    assert!(err.contains("model effort suffix"), "{err}");
}
