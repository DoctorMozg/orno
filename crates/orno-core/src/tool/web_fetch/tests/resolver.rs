//! Names that resolve to blocked addresses.

use super::*;

/// A connect-time DNS refusal is a `BlockedAddress` denial naming host and IP.
#[tokio::test]
async fn default_resolver_refuses_loopback_hostnames() {
    // `localhost` passes check_url as a name; only the connect-time
    // DNS guard can stop it.
    let err = WebFetchHandler::default()
        .invoke(
            ToolInvocation::for_test("call-localhost"),
            json!({ "url": "http://localhost:9/" }),
        )
        .await
        .expect_err("loopback hostname must not connect");
    let ToolError::Denied { code, reason } = err else {
        panic!("expected Denied, got {err:?}");
    };
    assert_eq!(code, ToolDenialCode::BlockedAddress, "reason: {reason}");
    let ip = reason
        .strip_prefix("host `localhost` resolved to blocked IP `")
        .and_then(|rest| rest.strip_suffix('`'))
        .unwrap_or_else(|| panic!("reason must name host and IP, got: {reason}"));
    let ip: IpAddr = ip.parse().expect("reason must carry a parseable IP");
    assert!(
        ip.is_loopback(),
        "localhost must resolve to loopback, got {ip}"
    );
}

/// Maps each listed hostname to its address; unknown names fail like NXDOMAIN.
#[derive(Debug)]
struct MapResolver(Vec<(&'static str, IpAddr)>);

#[async_trait]
impl HostResolver for MapResolver {
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
        self.0
            .iter()
            .find(|(name, _)| *name == host)
            .map(|(_, ip)| vec![*ip])
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, host.to_string()))
    }
}

/// A redirect hop to a name resolving to a blocked IP is a `BlockedAddress` denial.
#[tokio::test]
async fn redirect_to_name_resolving_to_blocked_ip_is_denied_as_blocked_address() {
    // Only wiremock's 127.0.0.1 is dialable, so the first hop connects and
    // the redirect target (127.0.0.2) is refused by the guard, not check_url.
    fn only_wiremock_allowed(ip: IpAddr) -> bool {
        ip != IpAddr::from([127, 0, 0, 1])
    }
    let resolver = MapResolver(vec![
        ("start.test", IpAddr::from([127, 0, 0, 1])),
        ("internal.test", IpAddr::from([127, 0, 0, 2])),
    ]);
    let handler = WebFetchHandler::build(
        None,
        GuardedDns::with_filter(Arc::new(resolver), only_wiremock_allowed),
    );
    let server = server_redirecting_to("http://internal.test:{port}/secret").await;
    let url = format!("http://start.test:{}/start", server.address().port());

    let err = handler
        .invoke(
            ToolInvocation::for_test("call-rebind"),
            json!({ "url": url }),
        )
        .await
        .expect_err("redirect to a blocked-resolving name must not connect");

    let ToolError::Denied { code, reason } = err else {
        panic!("expected Denied, got {err:?}");
    };
    assert_eq!(code, ToolDenialCode::BlockedAddress, "reason: {reason}");
    assert_eq!(
        reason,
        "host `internal.test` resolved to blocked IP `127.0.0.2`"
    );
    let requests = server.received_requests().await.expect("recording is on");
    assert_eq!(requests.len(), 1, "only the first hop may reach the server");
}

/// A refused connection to an allowed host stays an `Invocation` failure.
#[tokio::test]
async fn connection_refused_to_allowed_host_stays_invocation() {
    // Bind then drop to get a loopback port with no listener.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("bind ephemeral port")
        .port();

    let err = loopback_handler()
        .invoke(
            ToolInvocation::for_test("call-refused"),
            json!({ "url": format!("http://closed.test:{port}/") }),
        )
        .await
        .expect_err("closed port must fail");

    assert!(
        matches!(&err, ToolError::Invocation { name, .. } if name == "WebFetch"),
        "connection refused must stay Invocation, got {err:?}"
    );
}

#[rstest]
#[case::denies_mixed(&["1.1.1.1", "127.0.0.1"], true)]
#[case::accepts_safe(&["1.1.1.1", "2606:4700:4700::1111"], false)]
#[case::blocks_mapped(&["::ffff:101:101"], true)]
#[case::allows_next_to_mapped(&["::1:0:0:0"], false)]
#[case::blocks_discard(&["100::ffff:ffff:ffff:ffff"], true)]
#[case::allows_next_to_discard(&["100:0:0:1::"], false)]
#[case::blocks_benchmark(&["2001:2:0:ffff:ffff:ffff:ffff:ffff"], true)]
#[case::allows_next_to_benchmark(&["2001:2:1::"], false)]
#[case::blocks_site_local(&["feff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"], true)]
#[case::blocks_adjacent_multicast(&["ff00::"], true)]
#[case::blocks_documentation(&["3fff:fff:ffff:ffff:ffff:ffff:ffff:ffff"], true)]
#[case::allows_next_to_documentation(&["3fff:1000::"], false)]
#[tokio::test]
async fn u14_policy_classifies_stub_answers(#[case] ips: &[&str], #[case] blocked: bool) {
    use crate::agent::{Agent, LoopAgent, LoopAgentConfig};
    use crate::events::{Event, InMemorySink, Redactor};
    use crate::llm::ScriptedTransport;
    use crate::test_support::agent;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

    let server = MockServer::start().await;
    Mock::given(path("/summary"))
        .respond_with(ResponseTemplate::new(200).set_body_string("fixture response"))
        .mount(&server)
        .await;
    let url = format!("http://fixture.test:{}/summary", server.address().port());
    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("fetch", "WebFetch", json!({"url": url})),
        ScriptedTransport::text_response("done"),
    ]);
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 2048,
        tools: vec![Arc::new(loopback_handler())],
    })
    .with_resolver(Arc::new(SyntheticAnswers {
        ips: ips.iter().map(|ip| ip.parse().unwrap()).collect(),
        delay: Duration::ZERO,
        completed: Default::default(),
    }));
    let mut request = agent::request();
    request.policy.max_iterations = 2;
    request.policy.max_tool_calls = 1;
    request.policy.allow_network = true;
    request.allowed_tools = vec!["WebFetch".into()];

    let result = agent.run("fetch_run", "fetch_node", request).await.result;
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), usize::from(!blocked));
    let events = sink.snapshot();
    assert_eq!(
        events.iter().any(|envelope| matches!(
            &envelope.event,
            Event::ToolDenied {
                tool_name,
                reason_code: ToolDenialCode::BlockedAddress,
                ..
            } if tool_name == "WebFetch"
        )),
        blocked
    );
    if !blocked {
        assert_eq!(result.unwrap().content, "done");
        assert!(events.iter().any(|envelope| matches!(
            &envelope.event,
            Event::ToolCallRecorded { tool_name, call_id, output_excerpt, .. }
                if tool_name == "WebFetch" && call_id == "fetch"
                    && output_excerpt.contains("fixture response")
        )));
    }
}
