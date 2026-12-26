//! Settings of the search tools.

use super::*;

#[rstest]
#[case::omitted(None, &[])]
#[case::empty(Some(json!({})), &[])]
#[case::hidden(Some(json!({ "hidden": true })), &[])]
#[case::ignore_off(Some(json!({ "respect_ignore": false })), &[])]
#[case::both(Some(json!({ "hidden": true, "respect_ignore": false })), &[])]
#[case::unknown_key(Some(json!({ "follow_links": true })), &["follow_links"])]
#[case::wrong_type(Some(json!({ "hidden": "yes" })), &["search.hidden"])]
fn search_policy_is_validated(#[case] search: Option<Value>, #[case] rejected_for: &[&str]) {
    let mut patch = json!({ "roots": ["/work"] });
    if let Some(search) = search {
        patch["search"] = search;
    }
    let cfg = agent_with(&["Grep", "Glob"], patch);
    assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
}
