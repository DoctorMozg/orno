//! Every refusal path emits exactly one typed `ToolDenied` event, and the
//! `feedback` recovery policies keep the loop going only on fixable ones.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use crate::agent::Agent;
use crate::error::{AgentError, ToolError};
use crate::events::{BudgetKind, Event, InMemorySink, ToolDenialCode};
use crate::llm::OrnoChatMessage;
use crate::llm::dummy::ScriptedTransport;
use crate::pipeline::{AgentPolicy, DenialRecovery, Root};
use crate::test_support::agent::{
    DottedEchoTool, DottedMutationTool, EchoTool, FixedResolver, RecordingScriptedTransport,
    agent_with_tools, request, text_response, tool_calls_response,
};
use crate::tool::net_guard::HostResolver;
use crate::tool::{
    EditHandler, ReadHandler, ToolEffect, ToolHandler, ToolInvocation, WriteHandler,
};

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

struct MixedRoots {
    _base: tempfile::TempDir,
    rw: PathBuf,
    ro: PathBuf,
    nested_ro: PathBuf,
}

/// `rw/`, `ro/doc.txt` and `rw/vendor/doc.txt` in one temp dir per test process.
fn mixed_roots() -> &'static MixedRoots {
    static DIRS: OnceLock<MixedRoots> = OnceLock::new();
    DIRS.get_or_init(|| {
        let base = tempfile::TempDir::new().expect("create tempdir");
        let (rw, ro) = (base.path().join("rw"), base.path().join("ro"));
        let nested_ro = rw.join("vendor");
        for dir in [&ro, &nested_ro] {
            std::fs::create_dir_all(dir).expect("mkdir");
        }
        std::fs::write(ro.join("doc.txt"), "hello world").expect("seed");
        std::fs::write(nested_ro.join("doc.txt"), "hello world").expect("seed");
        MixedRoots {
            _base: base,
            rw,
            ro,
            nested_ro,
        }
    })
}

fn mutate_with_mixed_roots(policy: &mut AgentPolicy) {
    let dirs = mixed_roots();
    policy.allow_mutations = true;
    policy.roots = vec![Root::rw(&dirs.rw), Root::ro(&dirs.ro)];
}

fn mutate_with_nested_ro_root(policy: &mut AgentPolicy) {
    let dirs = mixed_roots();
    policy.allow_mutations = true;
    policy.roots = vec![Root::rw(&dirs.rw), Root::ro(&dirs.nested_ro)];
}

fn in_ro_root(name: &str) -> String {
    mixed_roots().ro.join(name).display().to_string()
}

fn in_nested_ro_root(name: &str) -> String {
    mixed_roots().nested_ro.join(name).display().to_string()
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
#[case::outside_roots(Refusal { policy: |p| p.roots = vec![Root::rw(std::env::temp_dir())], ..refusal(Arc::new(ReadHandler), "Read", json!({ "path": "../secret.txt" })) }, "Read", ToolDenialCode::OutsideRoots, true)]
#[case::read_only_root_write(Refusal { policy: mutate_with_mixed_roots, ..refusal(Arc::new(WriteHandler), "Write", json!({ "path": in_ro_root("new.txt"), "content": "x" })) }, "Write", ToolDenialCode::ReadOnlyRoot, true)]
#[case::read_only_root_edit(Refusal { policy: mutate_with_mixed_roots, ..refusal(Arc::new(EditHandler), "Edit", json!({ "path": in_ro_root("doc.txt"), "old_string": "world", "new_string": "there" })) }, "Edit", ToolDenialCode::ReadOnlyRoot, true)]
#[case::read_only_root_nested_write(Refusal { policy: mutate_with_nested_ro_root, ..refusal(Arc::new(WriteHandler), "Write", json!({ "path": in_nested_ro_root("new.txt"), "content": "x" })) }, "Write", ToolDenialCode::ReadOnlyRoot, true)]
#[case::read_only_root_nested_relative_edit(Refusal { policy: mutate_with_nested_ro_root, ..refusal(Arc::new(EditHandler), "Edit", json!({ "path": "vendor/doc.txt", "old_string": "world", "new_string": "there" })) }, "Edit", ToolDenialCode::ReadOnlyRoot, true)]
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
#[case::outside_roots(Refusal { policy: |p| p.roots = vec![Root::rw(std::env::temp_dir())], ..refusal(Arc::new(ReadHandler), "Read", json!({ "path": "../secret.txt" })) }, "Read", ToolDenialCode::OutsideRoots, false)]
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
        .result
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

    let result = agent.run("run_test", "review#1", req).await.result;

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

/// `(call_id, reason_code)` of every `tool_call_recorded`, plus its wire forms.
async fn recorded_tool_calls(case: Refusal) -> (Vec<(String, Option<ToolDenialCode>)>, Vec<Value>) {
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
    (case.policy)(&mut req.policy);
    req.allowed_tools = vec![declared_tool];

    let result = agent.run("run_test", "review#1", req).await.result;
    assert_eq!(result.expect("the loop continues").content, "done");

    sink.snapshot()
        .into_iter()
        .filter_map(|envelope| match &envelope.event {
            Event::ToolCallRecorded {
                call_id,
                reason_code,
                ..
            } => Some((
                (call_id.clone(), *reason_code),
                serde_json::to_value(&envelope.event).expect("serializes"),
            )),
            _ => None,
        })
        .unzip()
}

#[rstest]
#[case::mutations(refusal(echo(ToolEffect::Mutations), "EchoTool", json!({})), ToolDenialCode::EffectDisallowed)]
#[case::network(refusal(echo(ToolEffect::Network), "EchoTool", json!({})), ToolDenialCode::EffectDisallowed)]
#[case::context_writes(refusal(echo(ToolEffect::ContextSelf), "EchoTool", json!({})), ToolDenialCode::EffectDisallowed)]
#[case::dotted_declared_name(Refusal { policy: |p| p.max_subagent_depth = 1, ..refusal(Arc::new(DottedMutationTool), "subagent_child", json!({})) }, ToolDenialCode::EffectDisallowed)]
#[case::scheme(
    network("file:///etc/passwd", open_network),
    ToolDenialCode::SchemeNotPermitted
)]
#[case::literal_ip(
    network("http://127.0.0.1/", open_network),
    ToolDenialCode::BlockedAddress
)]
#[case::domain_blocked(network("http://evil.test/", |p| { open_network(p); p.blocked_domains = vec!["evil.test".into()]; }), ToolDenialCode::DomainBlocked)]
#[case::domain_not_allowed(network("http://other.test/", |p| { open_network(p); p.allowed_domains = vec!["good.test".into()]; }), ToolDenialCode::DomainNotAllowed)]
#[case::resolved_ip(Refusal { resolver: Arc::new(FixedResolver(std::net::IpAddr::from([10, 0, 0, 1]))), ..network("http://inside.test/", open_network) }, ToolDenialCode::BlockedAddress)]
#[case::dns_failed(Refusal { resolver: Arc::new(FailingResolver), ..network("http://gone.test/", open_network) }, ToolDenialCode::DnsFailed)]
#[tokio::test]
async fn a_policy_denial_records_its_reason_code_on_the_tool_call(
    #[case] case: Refusal,
    #[case] code: ToolDenialCode,
) {
    let (recorded, wire) = recorded_tool_calls(case).await;

    assert_eq!(recorded, vec![("c1".to_owned(), Some(code))]);
    assert_eq!(
        wire[0]["reason_code"],
        serde_json::to_value(code).expect("code serializes"),
        "{}",
        wire[0]
    );
}

#[tokio::test]
async fn an_allowed_tool_call_records_no_reason_code() {
    let (recorded, wire) =
        recorded_tool_calls(refusal(echo(ToolEffect::ReadOnly), "EchoTool", json!({}))).await;

    assert_eq!(recorded, vec![("c1".to_owned(), None)]);
    assert!(wire[0].get("reason_code").is_none(), "{}", wire[0]);
}

#[tokio::test]
async fn a_subagent_depth_denial_records_no_reason_code() {
    // The depth gate has no `ToolDenialCode`, so its feedback carries none.
    let case = Refusal {
        policy: |p| p.max_subagent_depth = 0,
        ..refusal(Arc::new(DottedEchoTool), "subagent_child", json!({}))
    };

    let (recorded, wire) = recorded_tool_calls(case).await;

    assert_eq!(recorded, vec![("c1".to_owned(), None)]);
    assert!(wire[0].get("reason_code").is_none(), "{}", wire[0]);
}

#[test]
fn read_only_root_code_has_its_wire_name() {
    assert_eq!(
        serde_json::to_value(ToolDenialCode::ReadOnlyRoot).expect("serializes"),
        json!("read_only_root")
    );
    assert!(ToolDenialCode::ALL.contains(&ToolDenialCode::ReadOnlyRoot));
}
