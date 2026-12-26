//! The effect a command tool declares.

use super::*;
use crate::pipeline::DeclaredEffect;
use crate::tool::ToolEffect;

#[test]
fn declared_effect_defaults_to_mutations_and_network() {
    let effect = DeclaredEffect::default();
    assert!(
        matches!(effect, DeclaredEffect::MutationsAndNetwork),
        "{effect:?}"
    );
}

#[rstest]
#[case::read_only("read_only", ToolEffect::ReadOnly)]
#[case::network("network", ToolEffect::Network)]
#[case::mutations("mutations", ToolEffect::Mutations)]
#[case::mutations_and_network("mutations_and_network", ToolEffect::MutationsAndNetwork)]
fn declared_effect_maps_to_the_tool_effect(#[case] name: &str, #[case] expected: ToolEffect) {
    let declared: DeclaredEffect = serde_json::from_value(json!(name)).expect("known effect name");
    assert_eq!(ToolEffect::from(declared), expected);
}

#[test]
fn declared_effect_unknown_name_is_rejected() {
    let server = json!({ "transport": "stdio", "command": ["srv"], "effect": "write" });
    let err = rejection(spec(json!({}), json!({ "srv": server })));
    assert!(err.contains("write"), "{err}");
}
