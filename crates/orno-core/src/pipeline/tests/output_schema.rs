//! Output schemas that do not compile.

use super::*;

#[test]
fn a_schema_that_does_not_compile_is_rejected() {
    let mut cfg = agent(&[]);
    cfg["output_schema"] = json!({ "type": "nonsense" });
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("agent `a`"), "{err}");
}
