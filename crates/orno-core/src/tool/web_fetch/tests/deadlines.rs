//! The fetch deadline over DNS, redirects and the body.

use super::*;

fn u14_timeout(error: ToolError) -> String {
    match error {
        ToolError::Recoverable {
            name,
            kind: RecoverableKind::Timeout,
            message,
        } => {
            assert_eq!(name, "WebFetch");
            message
        },
        other => panic!("expected recoverable fetch timeout, got {other:?}"),
    }
}

#[rstest]
#[case::request_shorter(3, 5, true)]
#[case::invocation_shorter(5, 3, true)]
#[case::sufficient_budget(5, 5, false)]
#[tokio::test]
async fn u14_deadline_spans_dns_redirect_and_body(
    #[case] request_secs: u64,
    #[case] invocation_secs: u64,
    #[case] expires: bool,
) {
    use std::sync::atomic::Ordering;
    use std::time::Instant;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

    // All four waits total 3.45 s. Omitting any one leaves at most 2.60 s.
    let (body_url, headers_sent, write_started, mut body_task) = u14_body_fixture(
        vec![b"ready".to_vec()],
        Duration::from_millis(900),
        Some(b"0\r\n\r\n"),
    )
    .await;
    let server = MockServer::start().await;
    Mock::given(path("/summary"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("Location", body_url)
                .set_delay(Duration::from_millis(850)),
        )
        .mount(&server)
        .await;
    let resolver = Arc::new(SyntheticAnswers {
        ips: vec![IpAddr::from([127, 0, 0, 1])],
        delay: Duration::from_millis(850),
        completed: Default::default(),
    });
    let handler = WebFetchHandler::for_test(resolver.clone());
    let mut inv = ToolInvocation::for_test("shared-fetch-deadline");
    inv.deadline = Some(Instant::now() + Duration::from_secs(invocation_secs));
    let fetch = handler.invoke(
        inv,
        json!({
            "url": format!("http://fixture.test:{}/summary", server.address().port()),
            "timeout_secs": request_secs,
        }),
    );

    let outcomes = tokio::time::timeout(Duration::from_secs(7), async {
        tokio::join!(headers_sent, write_started, &mut body_task, async {
            (fetch.await, Instant::now())
        })
    })
    .await;
    let Ok((headers, write, body_result, (result, settled_at))) = outcomes else {
        if !body_task.is_finished() {
            body_task.abort();
            drop(body_task.await);
        }
        panic!("fetch and fixture did not settle before the watchdog");
    };
    headers.expect("the redirect target must start body streaming");
    let write_at = write.expect("the body fixture must attempt to write the response");
    let body_result = body_result.expect("body task must not panic");
    assert_eq!(resolver.completed.load(Ordering::Relaxed), 2);
    assert_eq!(server.received_requests().await.unwrap().len(), 1);

    if expires {
        assert!(
            settled_at < write_at,
            "fetch must expire before the body write"
        );
        if let Err(error) = body_result {
            assert!(
                matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                ),
                "unexpected body write failure: {error}"
            );
        }
        u14_timeout(result.unwrap_err());
    } else {
        body_result.unwrap();
        assert_eq!(
            result.unwrap(),
            "status: 200\ncontent-type: text/plain\n\nready"
        );
    }
}

#[derive(Debug, Default)]
struct HeldResolver {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    completed: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl HostResolver for HeldResolver {
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
        assert_eq!(host, "fixture.test");
        self.entered.notify_one();
        self.release.notified().await;
        self.completed
            .store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(vec![IpAddr::from([127, 0, 0, 1])])
    }
}

#[rstest]
#[case::request_shorter(1, 4)]
#[case::invocation_shorter(4, 1)]
#[tokio::test]
async fn u14_short_deadline_applies_to_dns_with_safe_diagnostics(
    #[case] request_secs: u64,
    #[case] invocation_secs: u64,
) {
    use std::io::{Read as _, Seek as _};
    use std::sync::atomic::Ordering;
    use std::time::Instant;
    use tracing::instrument::WithSubscriber as _;

    let server = wiremock::MockServer::start().await;
    let resolver = Arc::new(HeldResolver::default());
    let handler = WebFetchHandler::for_test(resolver.clone());
    let mut inv = ToolInvocation::for_test("short-fetch-deadline");
    let mut trace = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("orno_core=trace")
        .json()
        .with_writer(trace.try_clone().unwrap())
        .finish();
    inv.deadline = Some(Instant::now() + Duration::from_secs(invocation_secs));
    let path = format!("path-canary-{}", "x".repeat(1024));
    let url = format!(
        "http://username-canary:password-canary@fixture.test:{}/{path}?tag=query-canary#fragment-canary",
        server.address().port(),
    );
    let fetch = handler
        .invoke(inv, json!({"url": url, "timeout_secs": request_secs}))
        .with_subscriber(scoped_dispatch(subscriber));
    let ((), result) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(resolver.entered.notified(), fetch)
    })
    .await
    .expect("the shorter deadline must expire while the lookup is held");

    assert!(!resolver.completed.load(Ordering::Relaxed));
    assert!(server.received_requests().await.unwrap().is_empty());
    let message = u14_timeout(result.unwrap_err());
    trace.rewind().unwrap();
    let mut logs = String::new();
    trace.read_to_string(&mut logs).unwrap();
    let decision = logs
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|record| record["fields"]["fetch.outcome"] == "timeout")
        .expect("expected structured timeout decision trace");
    assert_eq!(decision["span"]["tool.name"], "WebFetch");
    let fields = decision["fields"].as_object().unwrap();
    assert!(
        fields
            .keys()
            .all(|name| matches!(name.as_str(), "message" | "fetch.outcome")),
        "unexpected timeout decision fields: {fields:?}"
    );
    for canary in [
        "username-canary",
        "password-canary",
        "path-canary",
        "query-canary",
        "fragment-canary",
    ] {
        assert!(!message.contains(canary), "{message}");
        assert!(!logs.contains(canary), "{logs}");
    }
    assert!(logs.len() <= 1024, "timeout diagnostics exceed 1 KiB");
    assert!(message.len() <= 256, "timeout error exceeds 256 bytes");
}

#[derive(Debug)]
struct DeadlineFixtureDns {
    delay: Duration,
    answer: Option<IpAddr>,
    entered: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl HostResolver for DeadlineFixtureDns {
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
        assert_eq!(host, "fixture.test");
        self.entered
            .store(true, std::sync::atomic::Ordering::Relaxed);
        tokio::time::sleep(self.delay).await;
        self.answer
            .map(|ip| vec![ip])
            .ok_or_else(|| std::io::Error::other("fixture lookup failure"))
    }
}

#[rstest]
#[case::expired(true)]
#[case::unrepresentable_default(false)]
#[tokio::test]
async fn u14_repair_direct_fetch_preserves_timeout_edges(#[case] expired: bool) {
    let dns = Arc::new(DeadlineFixtureDns {
        delay: Duration::ZERO,
        answer: None,
        entered: Default::default(),
    });
    let handler = WebFetchHandler::build(Some(Duration::MAX), GuardedDns::new(dns.clone()));
    let mut inv = ToolInvocation::for_test("direct-fetch");
    inv.deadline = expired.then(std::time::Instant::now);

    let error = handler
        .invoke(inv, json!({"url": "http://fixture.test/summary"}))
        .await
        .expect_err("the deadline or the fake resolver refuses the request");

    assert_eq!(
        dns.entered.load(std::sync::atomic::Ordering::Relaxed),
        !expired
    );
    if expired {
        assert_eq!(
            u14_timeout(error),
            "not started: the calling agent's deadline has passed"
        );
    } else {
        assert!(matches!(error, ToolError::Invocation { .. }), "{error:?}");
    }
}

#[rstest]
#[case::explicit((1500, None), Some(1), None, None, false)]
#[case::default((500, None), None, None, None, false)]
#[case::agent_deadline((1500, None), Some(4), Some(500), None, false)]
#[case::shared((1300, Some(1300)), Some(2), None, None, false)]
#[case::dns_failure((0, None), Some(1), None, Some(ToolDenialCode::DnsFailed), false)]
#[case::invalid_timeout((500, Some(0)), Some(0), None, None, false)]
#[case::positional_shared((500, Some(1300)), Some(1), None, None, true)]
#[case::positional_invalid_timeout((500, Some(0)), Some(0), None, None, true)]
#[tokio::test]
async fn u14_repair_agent_policy_dns_uses_the_fetch_deadline(
    #[case] dns_delays: (u64, Option<u64>),
    #[case] timeout_secs: Option<u64>,
    #[case] agent_deadline_ms: Option<u64>,
    #[case] reason_code: Option<ToolDenialCode>,
    #[case] positional: bool,
) {
    use crate::agent::{Agent, LoopAgent, LoopAgentConfig};
    use crate::events::{Event, InMemorySink, Redactor};
    use crate::llm::ScriptedTransport;
    use crate::test_support::agent;
    use std::sync::atomic::Ordering;

    let (policy_ms, connect_ms) = dns_delays;
    let policy_dns = Arc::new(DeadlineFixtureDns {
        delay: Duration::from_millis(policy_ms),
        answer: connect_ms.map(|_| IpAddr::from([93, 184, 216, 34])),
        entered: Default::default(),
    });
    let connect_dns = Arc::new(DeadlineFixtureDns {
        delay: Duration::from_millis(connect_ms.unwrap_or_default()),
        answer: None,
        entered: Default::default(),
    });
    let handler = WebFetchHandler::build(
        Some(Duration::from_millis(100)),
        GuardedDns::new(connect_dns.clone()),
    );
    let args = if positional {
        match timeout_secs {
            Some(secs) => json!(["http://fixture.test/summary", secs]),
            None => json!(["http://fixture.test/summary"]),
        }
    } else {
        let mut args = json!({"url": "http://fixture.test/summary"});
        if let Some(secs) = timeout_secs {
            args["timeout_secs"] = json!(secs);
        }
        args
    };
    let sink = Arc::new(InMemorySink::new());
    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("fetch", "WebFetch", args),
        ScriptedTransport::text_response("done"),
    ]);
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(handler)],
    })
    .with_resolver(policy_dns.clone());
    let mut req = agent::request();
    req.policy.allow_network = true;
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.allowed_tools = vec!["WebFetch".into()];
    req.deadline =
        agent_deadline_ms.map(|ms| std::time::Instant::now() + Duration::from_millis(ms));

    let result = tokio::time::timeout(
        Duration::from_secs(4),
        agent.run("fetch_run", "fetch_node", req),
    )
    .await
    .expect("the agent should settle")
    .result;

    assert!(policy_dns.entered.load(Ordering::Relaxed));
    if timeout_secs == Some(0) {
        assert!(!connect_dns.entered.load(Ordering::Relaxed));
        assert!(matches!(
            result,
            Err(crate::error::AgentError::ParseFailed { tool, error })
                if tool == "WebFetch" && error.contains("timeout_secs must be between")
        ));
        return;
    }
    assert_eq!(
        connect_dns.entered.load(Ordering::Relaxed),
        connect_ms.is_some()
    );
    assert_eq!(result.expect("the loop continues").content, "done");
    let events = sink.snapshot();
    let denials: Vec<_> = events
        .iter()
        .filter_map(|envelope| match &envelope.event {
            Event::ToolDenied {
                reason_code,
                terminal,
                ..
            } => Some((*reason_code, *terminal)),
            _ => None,
        })
        .collect();
    assert_eq!(denials, reason_code.map(|code| (code, false)).as_slice());
    assert!(events.iter().any(|envelope| matches!(
        &envelope.event,
        Event::ToolCallRecorded { tool_name, output_excerpt, reason_code: recorded, .. }
            if tool_name == "WebFetch" && *recorded == reason_code
                && match reason_code {
                    Some(_) => output_excerpt.starts_with("denied: tool `WebFetch`"),
                    None => output_excerpt == "error: request timed out",
                }
    )));
}

#[rstest]
#[case::after_cap(true)]
#[case::before_cap(false)]
#[tokio::test]
async fn u14_stalled_body_deadline(#[case] crosses_cap: bool) {
    let chunk = if crosses_cap {
        let mut chunk = vec![b'a'; MAX_BODY_BYTES - 1];
        chunk.extend_from_slice(b"\xf0\x9f");
        chunk
    } else {
        b"partial".to_vec()
    };
    let (url, _, write_started, task) = u14_body_fixture(vec![chunk], Duration::ZERO, None).await;
    let handler = loopback_handler();
    let mut inv = ToolInvocation::for_test("stalled-body");
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    inv.deadline = Some(deadline);
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        handler.invoke(inv, json!({"url": url})),
    )
    .await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let result = result.expect("fetch must settle while the socket is held open");
    assert!(write_started.await.unwrap() < deadline);
    assert!(std::time::Instant::now() >= deadline);

    if crosses_cap {
        let body = result.expect("the capped body must survive a lookahead timeout");
        let expected = format!(
            "status: 200\ncontent-type: text/plain\n\n{}\u{FFFD}\n[truncated at 1 MiB]",
            "a".repeat(MAX_BODY_BYTES - 1)
        );
        assert!(body == expected, "unexpected bytes in the capped response");
    } else {
        let error = result.expect_err("a pre-cap stall must time out");
        assert_eq!(u14_timeout(error), "request timed out");
    }
}
