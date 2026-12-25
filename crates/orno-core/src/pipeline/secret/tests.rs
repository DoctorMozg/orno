use serde_json::json;

use super::*;

#[test]
fn handle_and_text_round_trip_through_json() {
    let handle: SecretString = serde_json::from_value(json!({ "$secret": "TOKEN" })).unwrap();
    let text: SecretString = serde_json::from_value(json!("plain")).unwrap();

    assert_eq!(handle.secret_name(), Some("TOKEN"));
    assert_eq!(text.literal(), Some("plain"));
    assert_eq!(
        serde_json::to_value(&handle).unwrap(),
        json!({ "$secret": "TOKEN" })
    );
    assert_eq!(serde_json::to_value(&text).unwrap(), json!("plain"));
}

#[test]
fn a_prefixed_handle_resolves_to_prefix_and_value() {
    let handle: SecretString =
        serde_json::from_value(json!({ "$secret": "TOKEN", "prefix": "Bearer " })).unwrap();
    let secrets = BTreeMap::from([("TOKEN".to_string(), "abc".to_string())]);
    assert_eq!(
        handle.resolved(&secrets).unwrap().expose().unwrap(),
        "Bearer abc"
    );
    assert_eq!(
        serde_json::to_value(&handle).unwrap(),
        json!({ "$secret": "TOKEN", "prefix": "Bearer " })
    );
}

#[test]
fn a_handle_with_extra_keys_is_rejected() {
    let parsed = serde_json::from_value::<SecretString>(json!({ "$secret": "T", "x": 1 }));
    assert!(parsed.is_err());
}

#[test]
fn braces_in_text_stay_literal() {
    let text = SecretString::from("{{ secrets.TOKEN }}");
    assert_eq!(text.expose().unwrap(), "{{ secrets.TOKEN }}");
}

#[test]
fn exposing_an_unresolved_reference_names_it() {
    let err = SecretString::secret("TOKEN").expose().unwrap_err();
    assert!(matches!(err, PipelineError::UnresolvedSecret { name } if name == "TOKEN"));
}

#[test]
fn resolving_replaces_a_reference_and_reports_a_missing_one() {
    let secrets = BTreeMap::from([("TOKEN".to_string(), "abc".to_string())]);
    let found = SecretString::secret("TOKEN").resolved(&secrets).unwrap();
    assert_eq!(found.expose().unwrap(), "abc");
    assert!(SecretString::secret("OTHER").resolved(&secrets).is_none());
}

#[test]
fn debug_never_prints_text() {
    let out = format!(
        "{:?} {:?}",
        SecretString::from("hunter2"),
        SecretString::secret("TOKEN")
    );
    assert!(!out.contains("hunter2"), "{out}");
    assert!(out.contains("TOKEN"), "{out}");
}
