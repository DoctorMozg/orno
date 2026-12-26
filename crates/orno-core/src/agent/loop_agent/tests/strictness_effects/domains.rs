//! Domain lists.

use super::*;

#[tokio::test]
async fn domain_blocked_feeds_back_and_emits_tool_denied_event() {
    let sink = Arc::new(InMemorySink::new());
    let handler: Arc<dyn ToolHandler> = Arc::new(WebFetchHandler::default());

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response(
            "c1",
            "WebFetch",
            serde_json::json!({ "url": "https://evil.com/data" }),
        ),
        ScriptedTransport::text_response("acknowledging domain denial"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![handler]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = true;
    req.policy.blocked_domains = vec!["evil.com".into()];
    req.allowed_tools = vec!["WebFetch".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("domain denial must feed back, not terminate");
    assert!(
        out.content.contains("acknowledging domain denial"),
        "parent should continue after denial: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let reasons = denial_reasons(&sink);
    let [reason] = reasons.as_slice() else {
        panic!("exactly one ToolDenied must fire: {reasons:?}");
    };
    assert!(
        reason.contains("evil.com"),
        "reason should name the domain: {reason:?}",
    );
    assert!(
        reason.contains("blocked_domains"),
        "reason should name the gate: {reason:?}",
    );

    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must still fire for a domain-blocked call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.starts_with("denied: tool `WebFetch`"),
            "denial string must route through the tool result: {output_excerpt:?}",
        );
    }
}

fn network_agent(
    tool: Arc<dyn ToolHandler>,
    calls: Vec<serde_json::Value>,
    name: &str,
) -> (LoopAgent, Arc<InMemorySink>) {
    let sink = Arc::new(InMemorySink::new());
    let mut script: Vec<_> = calls
        .into_iter()
        .map(|args| ScriptedTransport::tool_call_response("c1", name, args))
        .collect();
    script.push(ScriptedTransport::text_response("done"));
    let agent = agent_with_tools(
        Arc::new(ScriptedTransport::new(script)),
        sink.clone(),
        vec![tool],
    )
    .with_resolver(FixedResolver::public());
    (agent, sink)
}

fn denial_reasons(sink: &InMemorySink) -> Vec<String> {
    sink.snapshot()
        .iter()
        .filter_map(|e| match &e.event {
            Event::ToolDenied { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum GateTool {
    WebFetch,
    NetworkEcho,
}

/// Domain lists the agent policy carries for one gate case.
struct Domains {
    allowed: &'static [&'static str],
    blocked: &'static [&'static str],
}

const NO_LISTS: Domains = Domains {
    allowed: &[],
    blocked: &[],
};
const BLOCK_EVIL: Domains = Domains {
    allowed: &[],
    blocked: &["evil.com"],
};
const ALLOW_TRUSTED: Domains = Domains {
    allowed: &["api.trusted.com"],
    blocked: &[],
};

/// `expect_denied_with`: `None` means no `ToolDenied` may fire; `Some` lists
/// substrings the denial reason must contain.
#[rstest]
#[case::allowed_domains_allowlist_denies_host_not_in_list(
    GateTool::WebFetch,
    "https://random.example/data",
    ALLOW_TRUSTED,
    Some(&["allowed_domains", "random.example"][..]),
)]
// Suffix matching: `evil.com` must deny `sub.evil.com`.
#[case::blocked_domains_matches_subdomain_by_suffix(
    GateTool::WebFetch,
    "https://sub.evil.com/data",
    BLOCK_EVIL,
    Some(&["sub.evil.com", "blocked_domains"][..]),
)]
// Suffix matching needs a `.` boundary, so a sibling name like `notevil.com` passes.
#[case::blocked_domains_does_not_match_unrelated_host_with_shared_suffix(
    GateTool::NetworkEcho,
    "https://notevil.com/data",
    Domains { allowed: &["notevil.com"], blocked: &["evil.com"] },
    None,
)]
// An exact-match allowlist would force operators to enumerate every subdomain.
#[case::allowed_domains_matches_subdomain_by_suffix(
    GateTool::NetworkEcho,
    "https://sub.api.trusted.com/data",
    ALLOW_TRUSTED,
    None
)]
// Non-HTTP schemes are refused regardless of domain lists.
#[case::non_http_scheme_denied(
    GateTool::NetworkEcho,
    "file:///etc/passwd",
    NO_LISTS,
    Some(&["`file`"][..]),
)]
#[case::loopback_ip_denied(
    GateTool::NetworkEcho,
    "http://127.0.0.1/secret",
    NO_LISTS,
    Some(&["127.0.0.1"][..]),
)]
#[case::private_ip_denied(
    GateTool::NetworkEcho,
    "http://192.168.1.100/internal",
    NO_LISTS,
    Some(&["192.168.1.100"][..]),
)]
#[tokio::test]
async fn url_destination_gate(
    #[case] gate_tool: GateTool,
    #[case] url: &str,
    #[case] domains: Domains,
    #[case] expect_denied_with: Option<&[&str]>,
) {
    // `NetworkEcho` runs the gate on its `url` arg without touching the
    // network; the fixed resolver keeps DNS hermetic for every case.
    let (handler, name): (Arc<dyn ToolHandler>, &str) = match gate_tool {
        GateTool::WebFetch => (Arc::new(WebFetchHandler::default()), "WebFetch"),
        GateTool::NetworkEcho => (
            Arc::new(EchoTool::new(ToolEffect::Network, "ok")),
            "EchoTool",
        ),
    };
    let (agent, sink) = network_agent(handler, vec![serde_json::json!({ "url": url })], name);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = true;
    req.policy.allowed_domains = domains.allowed.iter().map(|d| (*d).into()).collect();
    req.policy.blocked_domains = domains.blocked.iter().map(|d| (*d).into()).collect();
    req.allowed_tools = vec![name.into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("a gate decision must feed back, not terminate");

    let reasons = denial_reasons(&sink);
    match expect_denied_with {
        None => assert!(
            reasons.is_empty(),
            "ToolDenied must NOT fire for {url}: {reasons:?}",
        ),
        Some(needles) => {
            let [reason] = reasons.as_slice() else {
                panic!("exactly one ToolDenied must fire for {url}: {reasons:?}");
            };
            for needle in needles {
                assert!(
                    reason.contains(needle),
                    "reason should contain {needle:?}: {reason:?}",
                );
            }
        },
    }
}

#[tokio::test]
async fn url_nested_in_arguments_is_gated() {
    let tool = Arc::new(EchoTool::new(ToolEffect::Network, "should not run"));
    let args = serde_json::json!({ "opts": { "dest": "HTTP://169.254.169.254/latest" } });
    let (agent, sink) = network_agent(tool, vec![args], "EchoTool");

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["EchoTool".into()];
    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("denial is non-terminal");

    let reasons = denial_reasons(&sink);
    assert!(
        reasons.iter().any(|r| r.contains("169.254.169.254")),
        "nested metadata URL must be denied: {reasons:?}",
    );
}

#[tokio::test]
async fn subagent_prompt_that_looks_like_a_url_is_not_gated() {
    let tool = Arc::new(EchoTool {
        effect: ToolEffect::Network,
        output: "child ran",
        name: "subagent.net",
    });
    let args = serde_json::json!({ "prompt": "http://127.0.0.1/summarise-this" });
    let (agent, sink) = network_agent(tool, vec![args], "subagent_net");

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.allow_network = true;
    req.allowed_tools = vec!["subagent.net".into()];
    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("prompt is not a destination");

    assert!(
        denial_reasons(&sink).is_empty(),
        "prompt text must not be gated"
    );
}

#[tokio::test]
async fn agent_domain_lists_reach_the_handler() {
    use crate::error::ToolError;
    use crate::tool::ToolInvocation;
    use std::sync::Mutex;

    type Seen = (Vec<String>, Vec<String>);
    struct DomainSpy(Mutex<Option<Seen>>);

    #[async_trait::async_trait]
    impl ToolHandler for DomainSpy {
        fn name(&self) -> &str {
            "Spy"
        }
        fn description(&self) -> &str {
            "records the domain lists it was invoked with"
        }
        fn schema(&self) -> serde_json::Value {
            serde_json::json!({})
        }
        fn effect(&self) -> ToolEffect {
            ToolEffect::ReadOnly
        }
        async fn invoke(
            &self,
            inv: ToolInvocation<'_>,
            _args: serde_json::Value,
        ) -> Result<String, ToolError> {
            *self.0.lock().expect("spy lock") =
                Some((inv.domains.allowed.to_vec(), inv.domains.blocked.to_vec()));
            Ok("ok".into())
        }
    }

    let spy = Arc::new(DomainSpy(Mutex::new(None)));
    let (agent, _sink) = network_agent(spy.clone(), vec![serde_json::json!({})], "Spy");
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allowed_domains = vec!["good.test".into()];
    req.policy.blocked_domains = vec!["evil.test".into()];
    req.allowed_tools = vec!["Spy".into()];
    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    let seen = spy.0.lock().expect("spy lock").clone();
    assert_eq!(
        seen,
        Some((vec!["good.test".to_string()], vec!["evil.test".to_string()]))
    );
}
