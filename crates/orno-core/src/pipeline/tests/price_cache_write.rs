//! Prices for cache writes.

use super::*;

fn with_price(rates: Value) -> Value {
    let mut price = json!({ "input_usd_per_mtok": 3.0, "output_usd_per_mtok": 15.0 });
    for (key, value) in rates.as_object().expect("rates are an object") {
        price[key] = value.clone();
    }
    let mut cfg = agent(&[]);
    cfg["price"] = price;
    spec(json!({ "a": cfg }), json!({}))
}

fn priced(rates: Value) -> PipelineSpec {
    check(with_price(rates)).expect("valid price")
}

#[test]
fn price_cache_write_rates_are_parsed() {
    let parsed = priced(json!({
        "cache_write_usd_per_mtok": 3.75, "cache_write_1h_usd_per_mtok": 6.0,
    }));
    let price = parsed.agents["a"].price.expect("price is set");
    assert_eq!(price.cache_write_usd_per_mtok, Some(3.75));
    assert_eq!(price.cache_write_1h_usd_per_mtok, Some(6.0));
}

#[test]
fn price_cache_write_rates_default_to_unset() {
    let price = priced(json!({})).agents["a"].price.expect("price is set");
    assert_eq!(price.cache_write_usd_per_mtok, None);
    assert_eq!(price.cache_write_1h_usd_per_mtok, None);
}

#[test]
fn price_cache_write_zero_rates_are_accepted() {
    let parsed = priced(json!({
        "cache_write_usd_per_mtok": 0.0, "cache_write_1h_usd_per_mtok": 0.0,
    }));
    let price = parsed.agents["a"].price.expect("price is set");
    assert_eq!(price.cache_write_usd_per_mtok, Some(0.0));
    assert_eq!(price.cache_write_1h_usd_per_mtok, Some(0.0));
}

#[rstest]
fn price_cache_write_negative_rate_is_rejected(
    #[values("cache_write_usd_per_mtok", "cache_write_1h_usd_per_mtok")] field: &str,
) {
    let err = rejection(with_price(json!({ field: -0.1 })));
    assert!(
        err.contains(&format!("price.{field} must be a finite number >= 0")),
        "{err}"
    );
}
