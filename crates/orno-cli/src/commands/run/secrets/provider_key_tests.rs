use super::*;

#[test]
fn env_keys_of_used_providers_join_the_redaction_set() {
    let lookup = |n: &str| match n {
        "OPENAI_API_KEY" => Some("sk-from-env".to_string()),
        "ANTHROPIC_API_KEY" => Some("unused-provider-key".to_string()),
        _ => None,
    };
    let declared = BTreeMap::from([("OWN".to_string(), "own-secret".to_string())]);
    let out = provider_key_values(&declared, ["openai", "ollama"].into_iter(), lookup);
    assert_eq!(
        out.get("OPENAI_API_KEY").map(String::as_str),
        Some("sk-from-env")
    );
    assert_eq!(out.get("OWN").map(String::as_str), Some("own-secret"));
    assert!(
        !out.contains_key("ANTHROPIC_API_KEY"),
        "only used providers"
    );
}
