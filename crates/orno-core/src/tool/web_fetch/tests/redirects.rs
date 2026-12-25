//! Redirects: allowed hosts, hop limit and logged text.

use super::*;

#[expect(
    clippy::await_holding_lock,
    reason = "TRACE_CAPTURE_LOCK guards a `()` and serializes readers of the global capture buffer; the current_thread runtime has no other task to contend for it."
)]
#[tokio::test(flavor = "current_thread")]
async fn denied_redirect_log_omits_userinfo_and_query() {
    use crate::test_support::trace_capture::{
        TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
    };
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let server = server_redirecting_to("http://user:s3cret@ms5-evil.example/p?token=abc").await;
    let allowed = vec!["good.test".to_string()];
    let mut inv = ToolInvocation::for_test("call-redirect-log");
    inv.domains = DomainRules {
        allowed: &allowed,
        blocked: &[],
    };
    // Literal loopback IPs stay blocked, so the start host is a name the
    // fake resolver sends to wiremock.
    let url = format!("http://good.test:{}/start", server.address().port());
    let buf = install_global_capture();

    let err = loopback_handler()
        .invoke(inv, json!({ "url": url }))
        .await
        .expect_err("redirect outside the allowlist must be denied");

    let logs = capture_drain(&buf);
    assert!(
        logs.contains("ms5-evil.example"),
        "denied redirect must log the target host: {logs}"
    );
    assert!(
        !logs.contains("s3cret") && !logs.contains("token=abc"),
        "redirect log leaked userinfo or query: {logs}"
    );
    let msg = failure_message(err);
    assert!(!msg.contains("s3cret"), "error leaked userinfo: {msg}");
}

fn failure_message(err: ToolError) -> String {
    match err {
        ToolError::Invocation { name, source } => {
            assert_eq!(name, "WebFetch");
            source.to_string()
        },
        ToolError::Denied { reason, .. } => reason,
        other => panic!("expected Invocation or Denied, got {other:?}"),
    }
}

#[rstest]
#[case::outside_allowlist("http://other.test/x", &["good.test"], &[], "outside allowed_domains")]
#[case::blocked_domain("http://evil.test/x", &["good.test", "evil.test"], &["evil.test"], "blocked_domains")]
#[case::blocked_domain_trailing_dot("http://evil.test./x", &[], &["evil.test"], "blocked_domains")]
#[case::metadata_ip("http://169.254.169.254/x", &[], &[], "blocked address")]
#[case::ipv6_loopback("http://[::1]/x", &[], &[], "blocked address")]
#[tokio::test]
async fn redirect_from_allowlisted_host_is_denied(
    #[case] target: &str,
    #[case] allowed: &[&str],
    #[case] blocked: &[&str],
    #[case] expected: &str,
) {
    let server = server_redirecting_to(target).await;
    let allowed: Vec<String> = allowed.iter().map(ToString::to_string).collect();
    let blocked: Vec<String> = blocked.iter().map(ToString::to_string).collect();
    let mut inv = ToolInvocation::for_test("call-redirect");
    inv.domains = DomainRules {
        allowed: &allowed,
        blocked: &blocked,
    };
    // `good.test` is allowlisted; the fake resolver sends it to wiremock.
    let url = format!("http://good.test:{}/start", server.address().port());

    let err = loopback_handler()
        .invoke(inv, json!({ "url": url }))
        .await
        .expect_err("redirect off the policy must be denied");

    let msg = failure_message(err);
    assert!(msg.contains(expected), "got: {msg}");
    let requests = server.received_requests().await.expect("recording is on");
    assert_eq!(requests.len(), 1, "the redirect target must not be fetched");
}

/// GitHub's API answers 403 to any request without a User-Agent.
#[tokio::test]
async fn requests_carry_an_orno_user_agent() {
    use wiremock::matchers::{header_regex, method};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(header_regex("user-agent", r"^orno/\d+\.\d+\.\d+"))
        .respond_with(ResponseTemplate::new(200).set_body_string("hello"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&server)
        .await;

    let port = server.address().port();
    let out = loopback_handler()
        .invoke(
            ToolInvocation::for_test("call-ua"),
            json!({ "url": format!("http://api.test:{port}/zen") }),
        )
        .await
        .expect("fetch succeeds");
    assert!(out.starts_with("status: 200"), "{out}");
}

#[tokio::test]
async fn allowlisted_redirect_within_the_allowlist_is_followed() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    let port = server.address().port();
    Mock::given(method("GET"))
        .and(path("/start"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("Location", format!("http://api.good.test:{port}/end")),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/end"))
        .respond_with(ResponseTemplate::new(200).set_body_string("arrived"))
        .mount(&server)
        .await;

    let allowed = vec!["good.test".to_string()];
    let mut inv = ToolInvocation::for_test("call-ok");
    inv.domains = DomainRules {
        allowed: &allowed,
        blocked: &[],
    };
    let out = loopback_handler()
        .invoke(
            inv,
            json!({ "url": format!("http://good.test:{port}/start") }),
        )
        .await
        .expect("in-policy redirect must be followed");
    assert!(
        out.starts_with("status: 200") && out.contains("arrived"),
        "{out}"
    );
}

#[tokio::test]
async fn redirect_chain_stops_at_the_hop_limit() {
    // Every request 302s to itself, so only MAX_REDIRECTS ends the walk.
    let server = server_redirecting_to("http://loop.test:{port}/next").await;
    let url = format!("http://loop.test:{}/start", server.address().port());

    let err = loopback_handler()
        .invoke(ToolInvocation::for_test("call-loop"), json!({ "url": url }))
        .await
        .expect_err("a redirect loop must not return Ok");

    let msg = failure_message(err);
    assert!(msg.contains("too many redirects"), "got: {msg}");
    let requests = server.received_requests().await.expect("recording is on");
    assert_eq!(requests.len(), MAX_REDIRECTS + 1);
}

#[rstest]
#[case::within_limit(5)]
#[case::over_limit(6)]
#[tokio::test]
async fn u14_preserves_the_redirect_hop_limit(#[case] redirects: usize) {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

    let server = MockServer::start().await;
    for hop in 0..redirects {
        Mock::given(path(format!("/page/{hop}")))
            .respond_with(
                ResponseTemplate::new(302).insert_header("Location", format!("/page/{}", hop + 1)),
            )
            .mount(&server)
            .await;
    }
    Mock::given(path(format!("/page/{redirects}")))
        .respond_with(ResponseTemplate::new(200).set_body_string("last page"))
        .mount(&server)
        .await;

    let url = format!("http://fixture.test:{}/page/0", server.address().port());
    let result = loopback_handler()
        .invoke(ToolInvocation::for_test("hop-limit"), json!({"url": url}))
        .await;

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 6);
    if redirects == 5 {
        assert!(result.unwrap().ends_with("last page"));
    } else {
        let error = result.unwrap_err();
        assert!(matches!(error, ToolError::Invocation { .. }), "{error:?}");
        assert!(failure_message(error).contains("too many redirects (>5)"));
    }
}
