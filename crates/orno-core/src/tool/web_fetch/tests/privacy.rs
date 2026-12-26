//! Secrets and personal data in a target or a redirect.

use super::*;

const REDIRECT_CANARY: &str = "redirect-sensitive@example.test";
const ENCODED_REDIRECT_CANARY: &str = "redirect-sensitive%40example.test";
const REDIRECT_HOST_CANARY: &str = "privacy-host-canary.test";

async fn privacy_redirect_server(query: &str, multiple_hops: bool) -> wiremock::MockServer {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    let location = format!("end?tag={query}");
    let first_location = if multiple_hops {
        "/changed/deeper/step"
    } else {
        &location
    };
    Mock::given(method("GET"))
        .and(path("/nested/start"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", first_location))
        .mount(&server)
        .await;
    let final_path = if multiple_hops {
        Mock::given(method("GET"))
            .and(path("/changed/deeper/step"))
            .respond_with(ResponseTemplate::new(302).insert_header("Location", location))
            .mount(&server)
            .await;
        "/changed/deeper/end"
    } else {
        "/nested/end"
    };
    Mock::given(method("GET"))
        .and(path(final_path))
        .respond_with(ResponseTemplate::new(200).set_body_string("arrived"))
        .mount(&server)
        .await;
    server
}

#[rstest]
#[case(REDIRECT_CANARY)]
#[case(ENCODED_REDIRECT_CANARY)]
#[tokio::test]
async fn review_regression_redirect_protects_secrets_with_pii_off(#[case] query: &str) {
    use std::collections::BTreeMap;

    let server = privacy_redirect_server(query, false).await;
    let redactor = crate::events::Redactor::new(&BTreeMap::from([(
        "FIXTURE_SECRET".to_owned(),
        REDIRECT_CANARY.to_owned(),
    )]));
    let allowed = vec!["good.test".to_owned()];
    let mut invocation = ToolInvocation::for_test("credential-only");
    invocation.redactor = Some(&redactor);
    invocation.domains = DomainRules {
        allowed: &allowed,
        blocked: &[],
    };
    let port = server.address().port();
    let result = loopback_handler()
        .invoke(
            invocation,
            json!({"url":format!("http://good.test:{port}/nested/start")}),
        )
        .await;
    let requests = server.received_requests().await.unwrap();
    let paths: Vec<_> = requests.iter().map(|request| request.url.path()).collect();
    assert_eq!(paths, ["/nested/start"]);
    let error = result.expect_err("configured secret must block the next request");
    assert!(matches!(error, ToolError::PrivacyBlocked { .. }));
    assert!(!error.to_string().contains(REDIRECT_CANARY));
}

fn privacy_redirect_request(pattern: &str) -> crate::agent::AgentRequest {
    use crate::middleware::MiddlewareConfig;
    use crate::test_support::agent;

    let policy = serde_json::from_value(json!({
        "max_iterations":2,"max_total_tokens":1000,"max_tool_calls":1,
        "max_subagent_depth":0,"allow_mutations":false,"allow_network":true,
        "max_parse_retries":0,"allowed_domains":["good.test"]
    }))
    .unwrap();
    let middleware: MiddlewareConfig = serde_json::from_value(json!({
        "pii":{"recognizers":[{
            "id":"resolved_effect_target","kind":"regex","action":"redact",
            "pattern":pattern
        }]}
    }))
    .unwrap();
    let mut req = agent::request();
    req.agent_name = "redirect_fixture".into();
    req.initial_prompt = Arc::from("Read the synthetic redirect");
    req.model = Arc::from("gpt-5-mini");
    req.policy = policy;
    req.allowed_tools = vec!["WebFetch".into()];
    req.middleware = Arc::new(middleware.resolve(None));
    req
}

async fn fetch_through_agent(
    url: &str,
    sink: Arc<crate::events::InMemorySink>,
    pattern: &str,
) -> (
    Result<crate::agent::AgentOutput, crate::error::AgentError>,
    String,
) {
    use crate::agent::{Agent, LoopAgent, LoopAgentConfig};
    use crate::events::Redactor;
    use crate::llm::ScriptedTransport;
    use std::io::{Read as _, Seek as _};
    use tracing::instrument::WithSubscriber as _;

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("redirect", "WebFetch", json!({"url":url})),
        ScriptedTransport::text_response("done"),
    ]);
    // The policy pre-check receives a fake routable address. Only the
    // handler's separate test resolver controls the actual loopback send.
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 2048,
        tools: vec![Arc::new(loopback_handler())],
    })
    .with_resolver(Arc::new(FixedResolver(IpAddr::from([93, 184, 216, 34]))));
    let mut trace = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
        .with_writer(trace.try_clone().unwrap())
        .finish();
    let result = async {
        tracing::trace!("redirect fixture trace capture");
        agent
            .run(
                "redirect_run",
                "redirect_node",
                privacy_redirect_request(pattern),
            )
            .await
            .result
    }
    .with_subscriber(scoped_dispatch(subscriber))
    .await;
    trace.rewind().unwrap();
    let mut logs = String::new();
    trace.read_to_string(&mut logs).unwrap();
    assert!(logs.contains("redirect fixture trace capture"));
    (result, logs)
}

#[rstest]
#[case::clean("clean", false, false, &["/nested/start", "/nested/end"])]
#[case::protected_target(REDIRECT_CANARY, true, false, &["/nested/start"])]
#[case::clean_later_hop("clean", false, true, &[
    "/nested/start", "/changed/deeper/step", "/changed/deeper/end"
])]
#[case::protected_later_hop(REDIRECT_CANARY, true, true, &[
    "/nested/start", "/changed/deeper/step"
])]
#[tokio::test]
async fn effective_privacy_checks_each_resolved_redirect_before_sending(
    #[case] query: &str,
    #[case] blocked: bool,
    #[case] multiple_hops: bool,
    #[case] expected_paths: &[&str],
) {
    use crate::error::AgentError;
    use crate::events::InMemorySink;

    let server = privacy_redirect_server(query, multiple_hops).await;
    let final_dir = if multiple_hops {
        "/changed/deeper"
    } else {
        "/nested"
    };
    let canary = regex::escape(REDIRECT_CANARY);
    let pattern = format!(r"good\.test:\d+{final_dir}/end\?tag={canary}");
    let port = server.address().port();
    let url = format!("http://good.test:{port}/nested/start");
    let sink = Arc::new(InMemorySink::new());
    let (result, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;
    let requests = server.received_requests().await.unwrap();
    let paths: Vec<_> = requests.iter().map(|r| r.url.path()).collect();
    assert_eq!(paths, expected_paths);
    let events = serde_json::to_string(&sink.snapshot()).unwrap();
    if blocked {
        let error = result.expect_err("protected redirect must fail closed");
        assert!(
            matches!(error, AgentError::PrivacyBlocked { .. }),
            "{error:?}"
        );
        let refusal = format!("{error:?} {error:#}");
        assert!(!refusal.contains(REDIRECT_CANARY), "{refusal}");
        assert!(!events.contains(REDIRECT_CANARY), "{events}");
        assert!(!traces.contains(REDIRECT_CANARY), "{traces}");
    } else {
        assert_eq!(result.unwrap().content, "done");
        assert!(events.contains("arrived"), "{events}");
        assert_eq!(requests.last().unwrap().url.query(), Some("tag=clean"));
    }
}

#[rstest]
#[case::encoded(false)]
#[case::decoded(true)]
#[tokio::test]
async fn checks_both_representations_of_resolved_redirect_before_sending(
    #[case] match_decoded: bool,
) {
    use crate::error::AgentError;
    use crate::events::InMemorySink;

    for protect in [false, true] {
        let server = privacy_redirect_server(ENCODED_REDIRECT_CANARY, match_decoded).await;
        let port = server.address().port();
        let url = format!("http://good.test:{port}/nested/start");
        let end_path = if match_decoded {
            "/changed/deeper/end"
        } else {
            "/nested/end"
        };
        let target = format!("http://good.test:{port}{end_path}?tag={ENCODED_REDIRECT_CANARY}");
        let decoded = format!("http://good.test:{port}{end_path}?tag={REDIRECT_CANARY}");
        let (matched, unmatched) = if match_decoded {
            (&decoded, &target)
        } else {
            (&target, &decoded)
        };
        let pattern = if protect {
            format!("^{}$", regex::escape(matched))
        } else {
            "unrelated".into()
        };
        assert!(!regex::Regex::new(&pattern).unwrap().is_match(unmatched));
        let sink = Arc::new(InMemorySink::new());
        let (outcome, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;
        let requests = server.received_requests().await.unwrap();
        let mut expected_paths = vec!["/nested/start"];
        if match_decoded {
            expected_paths.push("/changed/deeper/step");
        }
        if !protect {
            expected_paths.push(end_path);
        }
        let paths: Vec<_> = requests.iter().map(|request| request.url.path()).collect();
        assert_eq!(paths, expected_paths);
        if protect {
            let error = outcome.expect_err("the matched redirect must be blocked");
            assert!(
                matches!(error, AgentError::PrivacyBlocked { .. }),
                "{error:?}"
            );
            let events = serde_json::to_string(&sink.snapshot()).unwrap();
            for raw in [
                target.as_str(),
                decoded.as_str(),
                ENCODED_REDIRECT_CANARY,
                REDIRECT_CANARY,
            ] {
                let mut cause: Option<&dyn std::error::Error> = Some(&error);
                while let Some(current) = cause {
                    let diagnostic = format!("{current:?} {current:#}");
                    assert!(!diagnostic.contains(raw), "{diagnostic}");
                    cause = current.source();
                }
                assert!(!events.contains(raw), "{events}");
                assert!(!traces.contains(raw), "{traces}");
            }
        } else {
            assert_eq!(outcome.unwrap().content, "done");
            let final_url = &requests.last().unwrap().url;
            assert_eq!(
                final_url.query(),
                Some("tag=redirect-sensitive%40example.test")
            );
            assert_eq!(final_url.query_pairs().next().unwrap().1, REDIRECT_CANARY);
        }
    }
}

#[rstest]
#[case::raw(REDIRECT_CANARY)]
#[case::encoded(ENCODED_REDIRECT_CANARY)]
#[tokio::test]
async fn effective_privacy_allows_unmatched_initial_query(#[case] query: &str) {
    let server = privacy_redirect_server("clean", false).await;
    let port = server.address().port();
    let url = format!("http://good.test:{port}/nested/start?tag={query}");
    let sink = Arc::new(crate::events::InMemorySink::new());
    let (result, _) = fetch_through_agent(&url, sink, "unrelated-canary").await;

    assert_eq!(result.unwrap().content, "done");
    let requests = server.received_requests().await.unwrap();
    let [initial, end] = requests.as_slice() else {
        panic!("expected initial hit and redirect: {requests:?}");
    };
    assert_eq!(initial.url.path(), "/nested/start");
    assert_eq!(initial.url.query().unwrap(), format!("tag={query}"));
    assert_eq!(end.url.path(), "/nested/end");
}

#[rstest]
#[case::authorized_query("good.test", REDIRECT_CANARY, REDIRECT_CANARY)]
#[case::decoded_query("good.test", ENCODED_REDIRECT_CANARY, REDIRECT_CANARY)]
#[case::encoded_query("good.test", ENCODED_REDIRECT_CANARY, ENCODED_REDIRECT_CANARY)]
#[case::denied_host(REDIRECT_HOST_CANARY, "clean", REDIRECT_HOST_CANARY)]
#[tokio::test]
async fn effective_privacy_refuses_the_initial_web_fetch_target_before_sending(
    #[case] host: &str,
    #[case] query: &str,
    #[case] canary: &str,
) {
    use crate::error::AgentError;
    use crate::events::InMemorySink;

    let server = privacy_redirect_server("clean", false).await;
    let port = server.address().port();
    let url = format!("http://{host}:{port}/nested/start?tag={query}");
    let pattern = regex::escape(canary);
    let sink = Arc::new(InMemorySink::new());
    let (result, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;

    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "the protected initial URL must never reach the listener"
    );
    let error = result.expect_err("the protected initial URL must fail closed");
    assert!(
        matches!(error, AgentError::PrivacyBlocked { .. }),
        "{error:?}"
    );
    let events = serde_json::to_string(&sink.snapshot()).unwrap();
    for raw in [
        url.as_str(),
        canary,
        REDIRECT_CANARY,
        ENCODED_REDIRECT_CANARY,
    ] {
        let mut cause: Option<&dyn std::error::Error> = Some(&error);
        while let Some(error) = cause {
            let diagnostic = format!("{error:?} {error:#}");
            assert!(!diagnostic.contains(raw), "{diagnostic}");
            cause = error.source();
        }
        assert!(!events.contains(raw), "{events}");
        assert!(!traces.contains(raw), "{traces}");
    }
}

#[rstest]
#[case::clean_host("other.test", false)]
#[case::protected_host(REDIRECT_HOST_CANARY, true)]
#[tokio::test]
async fn privacy_enabled_redirect_still_checks_the_resolved_domain(
    #[case] target_host: &str,
    #[case] matches_pii: bool,
) {
    use crate::error::AgentError;
    use crate::events::InMemorySink;

    let location = format!("//{target_host}:{{port}}/nested/end?tag=clean");
    let server = server_redirecting_to(&location).await;
    let port = server.address().port();
    let url = format!("http://good.test:{port}/nested/start");
    let sink = Arc::new(InMemorySink::new());
    let pattern = regex::escape(REDIRECT_HOST_CANARY);
    let (result, traces) = fetch_through_agent(&url, sink.clone(), &pattern).await;
    let requests = server.received_requests().await.unwrap();
    let [initial] = requests.as_slice() else {
        panic!("only the authorized initial request should reach the listener: {requests:?}");
    };
    assert_eq!(initial.url.path(), "/nested/start");
    assert_eq!(
        initial.headers["host"].to_str().unwrap(),
        format!("good.test:{port}")
    );
    let error = result.expect_err("the redirect domain must be denied");
    match &error {
        AgentError::Tool {
            name,
            source: ToolError::Denied { code, reason },
        } => {
            assert_eq!(name, "WebFetch");
            assert_eq!(*code, ToolDenialCode::DomainNotAllowed);
            assert!(reason.contains("outside allowed_domains"), "{reason}");
        },
        AgentError::PrivacyBlocked { .. } if matches_pii => {},
        other => panic!("expected WebFetch to refuse the redirect, got {other:?}"),
    }
    if matches_pii {
        let mut cause: Option<&dyn std::error::Error> = Some(&error);
        while let Some(error) = cause {
            let diagnostic = format!("{error:?} {error:#}");
            assert!(!diagnostic.contains(REDIRECT_HOST_CANARY), "{diagnostic}");
            cause = error.source();
        }
        let events = serde_json::to_string(&sink.snapshot()).unwrap();
        assert!(!events.contains(REDIRECT_HOST_CANARY), "{events}");
        assert!(!traces.contains(REDIRECT_HOST_CANARY), "{traces}");
    }
}
