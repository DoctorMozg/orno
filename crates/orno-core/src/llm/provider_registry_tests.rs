use rstest::rstest;

use crate::llm::{
    KNOWN_PROVIDERS, ProviderDescriptor, ProviderProtocol, is_credential_header,
    provider_api_key_env,
};

#[rstest]
#[case("openai", ProviderProtocol::OpenAi, Some("OPENAI_API_KEY"))]
#[case("anthropic", ProviderProtocol::Anthropic, Some("ANTHROPIC_API_KEY"))]
#[case("ollama", ProviderProtocol::Ollama, None)]
#[case("openrouter", ProviderProtocol::OpenAi, Some("OPENROUTER_API_KEY"))]
fn builtin_descriptor_reproduces_the_provider_table(
    #[case] name: &str,
    #[case] protocol: ProviderProtocol,
    #[case] key_env: Option<&str>,
) {
    let descriptor = ProviderDescriptor::builtin(name).expect("a built-in provider");

    assert_eq!(descriptor.name(), name);
    assert_eq!(descriptor.protocol(), Some(protocol));
    assert_eq!(descriptor.key_env(), key_env);
    assert!(descriptor.is_builtin());
    assert_eq!(provider_api_key_env(name), key_env);
}

#[test]
fn builtins_keep_the_known_provider_order() {
    let names: Vec<&str> = ProviderDescriptor::builtins()
        .iter()
        .map(ProviderDescriptor::name)
        .collect();

    assert_eq!(names, ["openai", "anthropic", "ollama", "openrouter"]);
    assert_eq!(KNOWN_PROVIDERS, names.as_slice());
}

#[rstest]
#[case::custom("mycorp")]
#[case::typo("opneai")]
#[case::wrong_case("OpenAI")]
fn unknown_names_are_not_builtins(#[case] name: &str) {
    assert!(ProviderDescriptor::builtin(name).is_none());
    assert_eq!(provider_api_key_env(name), None);
}

#[test]
fn custom_descriptor_carries_no_builtin_decisions() {
    let descriptor = ProviderDescriptor::custom("mycorp");

    assert_eq!(descriptor.name(), "mycorp");
    assert_eq!(descriptor.protocol(), None);
    assert_eq!(descriptor.key_env(), None);
    assert!(!descriptor.is_builtin());
}

#[rstest]
#[case("authorization")]
#[case("Authorization")]
#[case("PROXY-AUTHORIZATION")]
#[case("proxy-authorization")]
#[case("x-api-key")]
#[case("X-Api-Key")]
#[case("api-key")]
#[case("Api-Key")]
fn credential_headers_are_recognized_in_any_case(#[case] name: &str) {
    assert!(is_credential_header(name), "{name}");
}

#[rstest]
#[case("content-type")]
#[case("x-request-id")]
#[case("x-api-key-id")]
#[case("anthropic-version")]
fn other_headers_are_not_credentials(#[case] name: &str) {
    assert!(!is_credential_header(name), "{name}");
}
