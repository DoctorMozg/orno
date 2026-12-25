use std::cell::RefCell;
use std::collections::BTreeMap;

use genai::adapter::AdapterKind;
use genai::resolver::AuthData;

use super::client::{override_target, provider_target};

fn key_of(auth: &AuthData) -> &str {
    match auth {
        AuthData::Key(key) => key,
        other => panic!("expected AuthData::Key, got {other:?}"),
    }
}

/// `override_target` with an env lookup that records every name it is asked for.
fn override_auth(
    provider: &str,
    secrets: &BTreeMap<String, String>,
    env_key_fallback: bool,
) -> (AuthData, Vec<String>) {
    let asked = RefCell::new(Vec::new());
    let lookup = |name: &str| {
        asked.borrow_mut().push(name.to_string());
        Some("sk-from-env".to_string())
    };
    let (_, auth, _) = override_target(
        provider,
        "https://proxy.example/v1",
        secrets,
        env_key_fallback,
        lookup,
    )
    .expect("known provider");
    (auth, asked.into_inner())
}

#[rstest::rstest]
#[case::openai("openai", "OPENAI_API_KEY")]
#[case::anthropic("anthropic", "ANTHROPIC_API_KEY")]
#[case::openrouter("openrouter", "OPENROUTER_API_KEY")]
fn override_target_without_env_fallback_never_reads_the_env(
    #[case] provider: &str,
    #[case] env_name: &str,
) {
    // Control: with the fallback on, the recorder does see the lookup.
    let (auth, asked) = override_auth(provider, &BTreeMap::new(), true);
    assert_eq!(key_of(&auth), "sk-from-env");
    assert_eq!(asked, [env_name]);

    let (auth, asked) = override_auth(provider, &BTreeMap::new(), false);
    assert!(asked.is_empty(), "env lookup consulted: {asked:?}");
    assert_eq!(key_of(&auth), "", "no secret means an empty key");

    let secrets = BTreeMap::from([(env_name.to_string(), "sk-from-map".to_string())]);
    let (auth, asked) = override_auth(provider, &secrets, false);
    assert!(asked.is_empty(), "env lookup consulted: {asked:?}");
    assert_eq!(key_of(&auth), "sk-from-map");
}

#[rstest::rstest]
#[case::openai("openai", "OPENAI_API_KEY")]
#[case::anthropic("anthropic", "ANTHROPIC_API_KEY")]
#[case::openrouter("openrouter", "OPENROUTER_API_KEY")]
fn provider_target_without_env_fallback_never_defers_to_the_env(
    #[case] provider: &str,
    #[case] env_name: &str,
) {
    let (_, auth, _) =
        provider_target(provider, &BTreeMap::new(), None, false).expect("known provider");
    assert!(
        !matches!(auth, AuthData::FromEnv(_)),
        "a missing secret must not defer to `{env_name}` in the env: {auth:?}"
    );

    let secrets = BTreeMap::from([(env_name.to_string(), "sk-from-map".to_string())]);
    let (_, auth, _) = provider_target(provider, &secrets, None, false).expect("known provider");
    assert_eq!(key_of(&auth), "sk-from-map");
}

#[test]
fn provider_target_without_env_fallback_keeps_ollama_keyless_and_its_host() {
    let (endpoint, auth, adapter) =
        provider_target("ollama", &BTreeMap::new(), Some("gpu-box:9000"), false)
            .expect("ollama is known");
    assert_eq!(endpoint.base_url(), "http://gpu-box:9000/");
    assert!(matches!(auth, AuthData::None), "{auth:?}");
    assert_eq!(adapter, AdapterKind::Ollama);
}
