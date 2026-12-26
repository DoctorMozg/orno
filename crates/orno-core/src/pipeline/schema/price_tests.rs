use super::*;
use crate::middleware::cache::CacheTtl;
use crate::vocab::Usage;
use rstest::rstest;

const CACHED: Price = Price {
    input_usd_per_mtok: 10.0,
    output_usd_per_mtok: 20.0,
    cache_read_usd_per_mtok: Some(1.0),
    cache_write_usd_per_mtok: None,
    cache_write_1h_usd_per_mtok: None,
};
const UNCACHED: Price = Price {
    cache_read_usd_per_mtok: None,
    ..CACHED
};

/// 100k prompt tokens and 10k completion tokens with the given cache reads, writes and 1h writes.
fn usage(reads: Option<u32>, writes: Option<u32>, writes_1h: Option<u32>) -> Usage {
    Usage {
        input_tokens: 100_000,
        output_tokens: 10_000,
        total_tokens: 110_000,
        cache_read_tokens: reads,
        cache_write_tokens: writes,
        cache_write_1h_tokens: writes_1h,
    }
}

#[rstest]
#[case::cache_priced(CACHED, Some(80_000), 0.2 + 0.08 + 0.2, 20_000 + 8_000 + 10_000)]
#[case::no_cache_price(UNCACHED, Some(80_000), 1.0 + 0.2, 110_000)]
#[case::no_cache_reported(CACHED, None, 1.0 + 0.2, 110_000)]
fn cache_reads_cost_and_count_at_the_cache_price(
    #[case] price: Price,
    #[case] cached: Option<u32>,
    #[case] cost: f64,
    #[case] tokens: u64,
) {
    let usage = usage(cached, None, None);
    assert!(
        (price.cost_usd(&usage) - cost).abs() < 1e-9,
        "{}",
        price.cost_usd(&usage)
    );
    assert_eq!(price.budget_tokens(&usage), tokens);
}

#[test]
fn a_cache_count_above_the_prompt_is_capped_at_the_prompt() {
    let usage = usage(Some(500_000), None, None);
    assert_eq!(CACHED.budget_tokens(&usage), 10_000 + 10_000);
    assert!((CACHED.cost_usd(&usage) - (0.1 + 0.2)).abs() < 1e-9);
}

/// Anthropic-style premiums: 5m writes at 1.25x input, 1h writes at 2x.
const WRITE_PRICED: Price = Price {
    cache_write_usd_per_mtok: Some(12.5),
    cache_write_1h_usd_per_mtok: Some(20.0),
    ..CACHED
};
const FIVE_MINUTE_PRICED: Price = Price {
    cache_write_1h_usd_per_mtok: None,
    ..WRITE_PRICED
};

// Per million tokens: input 10, output 20, read 1, 5m write 12.5, 1h write 20.
// Output is always 10k * 20 = 0.2.
#[rstest]
// fresh 70k * 10 = 0.7, reads 30k * 1 = 0.03.
#[case::reads(WRITE_PRICED, usage(Some(30_000), None, None), CacheTtl::FiveMinutes, 0.7 + 0.03 + 0.2)]
// fresh 80k * 10 = 0.8, writes 20k * 12.5 = 0.25.
#[case::five_minute_writes(WRITE_PRICED, usage(None, Some(20_000), None), CacheTtl::FiveMinutes, 0.8 + 0.25 + 0.2)]
// The 1h split wins over the TTL: fresh 0.8, 1h writes 20k * 20 = 0.4.
#[case::one_hour_writes(WRITE_PRICED, usage(None, Some(20_000), Some(20_000)), CacheTtl::FiveMinutes, 0.8 + 0.4 + 0.2)]
// fresh 50k * 10 = 0.5, reads 0.03, 5m writes 15k * 12.5 = 0.1875, 1h writes 5k * 20 = 0.1.
#[case::mixed_split(WRITE_PRICED, usage(Some(30_000), Some(20_000), Some(5_000)), CacheTtl::OneHour, 0.5 + 0.03 + 0.1875 + 0.1 + 0.2)]
// No split reported, 5m TTL: all 20k writes at 12.5 = 0.25.
#[case::missing_split_ttl_5m(WRITE_PRICED, usage(None, Some(20_000), None), CacheTtl::FiveMinutes, 0.8 + 0.25 + 0.2)]
// No split reported, 1h TTL: all 20k writes at 20 = 0.4.
#[case::missing_split_ttl_1h(WRITE_PRICED, usage(None, Some(20_000), None), CacheTtl::OneHour, 0.8 + 0.4 + 0.2)]
// An unset 1h price falls back to input: 20k * 10 = 0.2.
#[case::unset_1h_price(FIVE_MINUTE_PRICED, usage(None, Some(20_000), Some(20_000)), CacheTtl::OneHour, 0.8 + 0.2 + 0.2)]
// 2.3.0 formula: (100k - 30k reads) * 10 = 0.7, reads 30k * 1 = 0.03; writes at input.
#[case::unset_write_prices_5m(CACHED, usage(Some(30_000), Some(20_000), Some(5_000)), CacheTtl::FiveMinutes, 0.7 + 0.03 + 0.2)]
#[case::unset_write_prices_1h(CACHED, usage(Some(30_000), Some(20_000), None), CacheTtl::OneHour, 0.7 + 0.03 + 0.2)]
// 2.3.0 formula without any cache price: 100k * 10 = 1.0.
#[case::unset_cache_prices(UNCACHED, usage(Some(30_000), Some(20_000), Some(5_000)), CacheTtl::OneHour, 1.0 + 0.2)]
// Writes are capped at the prompt: 100k * 12.5 = 1.25, nothing fresh.
#[case::writes_above_the_prompt(WRITE_PRICED, usage(None, Some(200_000), None), CacheTtl::FiveMinutes, 1.25 + 0.2)]
fn cache_write_cost_uses_the_write_prices(
    #[case] price: Price,
    #[case] usage: Usage,
    #[case] ttl: CacheTtl,
    #[case] cost: f64,
) {
    let priced = price.cost_usd_with_write_ttl(&usage, ttl);
    assert!(
        (priced - cost).abs() < 1e-9,
        "expected {cost}, got {priced}"
    );
    let default_ttl = price.cost_usd_with_write_ttl(&usage, CacheTtl::FiveMinutes);
    assert!(
        (price.cost_usd(&usage) - default_ttl).abs() < 1e-9,
        "cost_usd prices unsplit writes as 5m: {} vs {default_ttl}",
        price.cost_usd(&usage)
    );
}

#[rstest]
// Writes cost more than input but still count 1:1.
#[case::writes_only(WRITE_PRICED, usage(None, Some(20_000), Some(5_000)), 110_000)]
// Reads keep the 1/10 ratio: 110k - 30k + 3k; writes 1:1.
#[case::reads_and_writes(WRITE_PRICED, usage(Some(30_000), Some(20_000), Some(5_000)), 83_000)]
#[case::unset_write_prices(CACHED, usage(Some(30_000), Some(20_000), None), 83_000)]
fn cache_write_tokens_count_one_to_one_against_the_token_budget(
    #[case] price: Price,
    #[case] usage: Usage,
    #[case] tokens: u64,
) {
    assert_eq!(price.budget_tokens(&usage), tokens);
}

fn split(input: u32, output: u32, total: u32, reads: Option<u32>) -> Usage {
    Usage {
        input_tokens: input,
        output_tokens: output,
        total_tokens: total,
        cache_read_tokens: reads,
        cache_write_tokens: None,
        cache_write_1h_tokens: None,
    }
}

const BIG: u64 = 4_294_967_295;

#[rstest]
// 15k raw minus 9k reads plus 9k / 10.
#[case::discounted_fixture(CACHED, split(12_000, 3_000, 15_000, Some(9_000)), 6_900)]
// The reads exceed the reported total: raw is widened to the 100-token split first.
#[case::reads_above_the_total(CACHED, split(100, 0, 50, Some(100)), 10)]
#[case::reads_with_a_zero_total(CACHED, split(100, 10, 0, Some(100)), 20)]
#[case::total_below_the_split_cached(CACHED, split(100, 25, 50, None), 125)]
#[case::total_below_the_split_uncached(UNCACHED, split(100, 25, 50, Some(80)), 125)]
#[case::split_beyond_u32(UNCACHED, split(u32::MAX, u32::MAX, u32::MAX, None), 2 * BIG)]
// 2 * BIG raw minus BIG reads plus ceil(BIG / 10).
#[case::split_beyond_u32_cached(
    CACHED,
    split(u32::MAX, u32::MAX, u32::MAX, Some(u32::MAX)),
    BIG + 429_496_730
)]
fn budget_tokens_start_from_the_widened_raw_total(
    #[case] price: Price,
    #[case] usage: Usage,
    #[case] tokens: u64,
) {
    assert_eq!(price.budget_tokens(&usage), tokens);
}
