use super::parse_max_parallel;

#[test]
fn parse_max_parallel_accepts_positive_and_rejects_non_numeric_or_zero() {
    assert_eq!(parse_max_parallel("4").expect("valid"), 4);
    assert!(parse_max_parallel("0").is_err());
    assert!(parse_max_parallel("abc").is_err());
}
