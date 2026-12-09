//! Every refusal path emits exactly one typed `ToolDenied` event, and the
//! `feedback` recovery policies keep the loop going only on fixable ones.

use std::sync::Arc;

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use super::helpers::{
    DottedMutationTool, EchoTool, FixedResolver, RecordingScriptedTransport, agent_with_tools,
    request, text_response, tool_calls_response,
};
use crate::agent::Agent;
use crate::error::{AgentError, ToolError};
use crate::events::{BudgetKind, Event, InMemorySink, ToolDenialCode};
use crate::llm::OrnoChatMessage;
use crate::llm::dummy::ScriptedTransport;
use crate::pipeline::{AgentPolicy, DenialRecovery};
use crate::tool::net_guard::HostResolver;
use crate::tool::{ReadHandler, ToolEffect, ToolHandler, ToolInvocation};

#[derive(Debug)]
struct FailingResolver;

#[async_trait]
impl HostResolver for FailingResolver {
    async fn resolve(&self, _host: &str) -> std::io::Result<Vec<std::net::IpAddr>> {
        Err(std::io::Error::other("no such host"))
    }
}

/// Handler whose every call hits a terminal denial with `code`.
struct DenyingTool(ToolDenialCode);

#[async_trait]
impl ToolHandler for DenyingTool {
    fn name(&self) -> &str {
        "DenyingTool"
    }
    fn description(&self) -> &str {
        "Always denied."
    }
    fn schema(&self) -> Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        Err(ToolError::Denied {
            code: self.0,
            reason: "refused".into(),
        })
    }
}

struct Refusal {
    tool: Arc<dyn ToolHandler>,
    called: &'static str,
    args: Value,
    policy: fn(&mut AgentPolicy),
    resolver: Arc<dyn HostResolver>,
}

fn echo(effect: ToolEffect) -> Arc<dyn ToolHandler> {
    Arc::new(EchoTool::new(effect, "ok"))
}

fn refusal(tool: Arc<dyn ToolHandler>, called: &'static str, args: Value) -> Refusal {
    Refusal {
        tool,
        called,
        args,
        policy: |_| {},
        resolver: FixedResolver::public(),
    }
}

fn network(url: &str, policy: fn(&mut AgentPolicy)) -> Refusal {
    Refusal {
        policy,
        ..refusal(echo(ToolEffect::Network), "EchoTool", json!({ "url": url }))
    }
}

fn open_network(policy: &mut AgentPolicy) {
    policy.allow_network = true;
}

#[rstest]
#[case::not_listed(refusal(echo(ToolEffect::ReadOnly), "HackerTool", json!({})), "HackerTool", ToolDenialCode::NotListed, true)]
#[case::mutations(refusal(echo(ToolEffect::Mutations), "EchoTool", json!({})), "EchoTool", ToolDenialCode::EffectDisallowed, false)]
#[case::network(refusal(echo(ToolEffect::Network), "EchoTool", json!({})), "EchoTool", ToolDenialCode::EffectDisallowed, false)]
#[case::context_writes(refusal(echo(ToolEffect::ContextSelf), "EchoTool", json!({})), "EchoTool", ToolDenialCode::EffectDisallowed, false)]
#[case::dotted_declared_name(Refusal { policy: |p| p.max_subagent_depth = 1, ..refusal(Arc::new(DottedMutationTool), "subagent_child", json!({})) }, "subagent.child", ToolDenialCode::EffectDisallowed, false)]
#[case::scheme(
    network("file:///etc/passwd", open_network),
    "EchoTool",
    ToolDenialCode::SchemeNotPermitted,
    false
)]
#[case::literal_ip(
    network("http://127.0.0.1/", open_network),
    "EchoTool",
    ToolDenialCode::BlockedAddress,
    false
)]
#[case::domain_blocked(network("http://evil.test/", |p| { open_network(p); p.blocked_domains = vec!["evil.test".into()]; }), "EchoTool", ToolDenialCode::DomainBlocked, false)]
#[case::domain_not_allowed(network("http://other.test/", |p| { open_network(p); p.allowed_domains = vec!["good.test".into()]; }), "EchoTool", ToolDenialCode::DomainNotAllowed, false)]
#[case::resolved_ip(Refusal { resolver: Arc::new(FixedResolver(std::net::IpAddr::from([10, 0, 0, 1]))), ..network("http://inside.test/", open_network) }, "EchoTool", ToolDenialCode::BlockedAddress, false)]
#[case::dns_failed(Refusal { resolver: Arc::new(FailingResolver), ..network("http://gone.test/", open_network) }, "EchoTool", ToolDenialCode::DnsFailed, false)]
#[case::outside_roots(Refusal { policy: |p| p.roots = vec![std::env::temp_dir()], ..refusal(Arc::new(ReadHandler), "Read", json!({ "path": "../secret.txt" })) }, "Read", ToolDenialCode::OutsideRoots, true)]
#[case::symlink(refusal(Arc::new(DenyingTool(ToolDenialCode::Symlink)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::Symlink, true)]
#[case::no_roots(refusal(Arc::new(DenyingTool(ToolDenialCode::NoRoots)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::NoRoots, true)]
#[case::sandbox(refusal(Arc::new(DenyingTool(ToolDenialCode::SandboxUnavailable)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::SandboxUnavailable, true)]
#[case::subagent_root(refusal(Arc::new(DenyingTool(ToolDenialCode::SubagentRootEscape)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::SubagentRootEscape, true)]
#[tokio::test]
async fn every_refusal_emits_one_typed_tool_denied(
    #[case] case: Refusal,
    #[case] declared: &str,
    #[case] code: ToolDenialCode,
    #[case] terminal: bool,
) {
    assert_refusal(case, DenialRecovery::Fail, declared, code, terminal).await;
}

#[rstest]
#[case::not_listed(refusal(echo(ToolEffect::ReadOnly), "HackerTool", json!({})), "HackerTool", ToolDenialCode::NotListed, false)]
#[case::outside_roots(Refusal { policy: |p| p.roots = vec![std::env::temp_dir()], ..refusal(Arc::new(ReadHandler), "Read", json!({ "path": "../secret.txt" })) }, "Read", ToolDenialCode::OutsideRoots, false)]
#[case::symlink(refusal(Arc::new(DenyingTool(ToolDenialCode::Symlink)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::Symlink, false)]
#[case::invalid_path(refusal(Arc::new(DenyingTool(ToolDenialCode::InvalidPath)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::InvalidPath, false)]
#[case::blocked_address(refusal(Arc::new(DenyingTool(ToolDenialCode::BlockedAddress)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::BlockedAddress, false)]
#[case::no_roots(refusal(Arc::new(DenyingTool(ToolDenialCode::NoRoots)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::NoRoots, true)]
#[case::sandbox(refusal(Arc::new(DenyingTool(ToolDenialCode::SandboxUnavailable)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::SandboxUnavailable, true)]
#[case::subagent_root(refusal(Arc::new(DenyingTool(ToolDenialCode::SubagentRootEscape)), "DenyingTool", json!({})), "DenyingTool", ToolDenialCode::SubagentRootEscape, true)]
#[tokio::test]
async fn feedback_recovers_only_denials_the_model_can_fix(
    #[case] case: Refusal,
    #[case] declared: &str,
    #[case] code: ToolDenialCode,
    #[case] terminal: bool,
) {
    assert_refusal(case, DenialRecovery::Feedback, declared, code, terminal).await;
}

#[tokio::test]
async fn fed_back_denial_reaches_the_model_and_still_costs_a_tool_call() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "HackerTool", json!({}))]),
        tool_calls_response(&[("c2", "HackerTool", json!({}))]),
        text_response("unreachable"),
    ]));
    let agent = agent_with_tools(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![echo(ToolEffect::ReadOnly)],
    );
    let mut req = request();
    req.policy.on_unknown_tool = DenialRecovery::Feedback;
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 1;
    req.allowed_tools = vec!["EchoTool".to_owned()];

    let err = agent
        .run("run_test", "review#1", req)
        .await
        .expect_err("the second unknown call has no tool call left");

    assert!(
        matches!(
            err,
            AgentError::BudgetExceeded {
                kind: BudgetKind::ToolCalls
            }
        ),
        "{err:?}"
    );
    let second_turn = &transport.messages_seen()[1];
    assert!(
        second_turn.iter().any(|m| matches!(
            m,
            OrnoChatMessage::ToolResult { content, .. } if content.contains("not listed in allowed_tools")
        )),
        "{second_turn:?}"
    );
}

async fn assert_refusal(
    case: Refusal,
    recovery: DenialRecovery,
    declared: &str,
    code: ToolDenialCode,
    terminal: bool,
) {
    let sink = Arc::new(InMemorySink::new());
    let declared_tool = case.tool.name().to_owned();
    let transport = ScriptedTransport::new(vec![
        tool_calls_response(&[("c1", case.called, case.args)]),
        text_response("done"),
    ]);
    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![case.tool])
        .with_resolver(case.resolver);
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.policy.on_tool_denied = recovery;
    req.policy.on_unknown_tool = recovery;
    (case.policy)(&mut req.policy);
    req.allowed_tools = vec![declared_tool];

    let result = agent.run("run_test", "review#1", req).await;

    let denials: Vec<_> = sink
        .snapshot()
        .into_iter()
        .filter_map(|e| match e.event {
            Event::ToolDenied {
                run_id,
                node_id,
                tool_name,
                reason_code,
                terminal,
                ..
            } => Some((run_id, node_id, tool_name, reason_code, terminal)),
            _ => None,
        })
        .collect();
    assert_eq!(
        denials,
        vec![(
            "run_test".to_owned(),
            "review#1".to_owned(),
            declared.to_owned(),
            code,
            terminal
        )]
    );
    if terminal {
        let err = result.expect_err("a terminal refusal ends the loop");
        assert!(
            matches!(
                err,
                AgentError::UnknownToolCalled { .. }
                    | AgentError::Tool {
                        source: ToolError::Denied { .. },
                        ..
                    }
            ),
            "{err:?}"
        );
    } else {
        assert_eq!(result.expect("the loop continues").content, "done");
    }
}
