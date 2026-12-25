//! Cost caps and the prices they need.

use super::*;

#[test]
fn a_cost_cap_needs_a_price_on_every_agent() {
    let mut value = spec(json!({ "a": agent(&[]) }), json!({}));
    value["budget"]["max_cost_usd"] = json!(1.0);
    let err = rejection(value);
    assert!(
        err.contains("agents.a") && err.contains("no `price`"),
        "{err}"
    );
}

#[test]
fn a_priced_agent_satisfies_the_cost_cap() {
    let mut cfg = agent(&[]);
    cfg["price"] = json!({ "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 });
    let mut value = spec(json!({ "a": cfg }), json!({}));
    value["budget"]["max_cost_usd"] = json!(1.0);
    check(value).expect("priced");
}

#[test]
fn a_negative_cache_read_price_is_rejected() {
    let mut cfg = agent(&[]);
    cfg["price"] = json!({
        "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0, "cache_read_usd_per_mtok": -0.1,
    });
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("cache_read_usd_per_mtok"), "{err}");
}
