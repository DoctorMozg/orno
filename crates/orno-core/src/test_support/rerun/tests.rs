use super::{is_rerun, with_env};

#[tokio::test]
async fn a_test_finds_its_own_name_and_sees_the_added_environment() {
    if is_rerun() {
        assert_eq!(std::env::var("ORNO_TEST_ADDED").as_deref(), Ok("yes"));
        return;
    }
    with_env(&current_test!(), &[("ORNO_TEST_ADDED", "yes".as_ref())]);
}

#[test]
#[should_panic(expected = "did not pass in its own process")]
fn a_name_that_matches_no_test_is_a_failure() {
    with_env("test_support::rerun::tests::no_such_test", &[]);
}
