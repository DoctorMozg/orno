//! Tools described by an embedder.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use crate::agent::Agent;
use crate::error::{AgentError, ToolError};
use crate::events::{Event, InMemorySink, ToolDenialCode};
use crate::llm::OrnoChatMessage;
use crate::pipeline::{PipelineSpec, Root, ValidationOptions};
use crate::test_support::agent::{
    RecordingScriptedTransport, agent_with_tools, request, text_response, tool_calls_response,
};
use crate::tool::{ToolEffect, ToolEffects, ToolHandler, ToolInvocation};

struct Probe {
    name: &'static str,
    caps: u8,
    jailed: bool,
}

#[async_trait]
impl ToolHandler for Probe {
    fn name(&self) -> &'static str {
        self.name
    }

    fn description(&self) -> &'static str {
        "Checks a synthetic fixture."
    }

    fn schema(&self) -> Value {
        json!({"type":"object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn effects(&self) -> ToolEffects {
        ToolEffects {
            mutations: self.caps & 1 != 0,
            network: self.caps & 2 != 0,
            context_self: self.caps & 4 != 0,
        }
    }

    fn requires_jail(&self) -> bool {
        self.jailed
    }

    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        Ok("probe ran".into())
    }
}

fn plan(tool: &str, grants: u8) -> Value {
    json!({
        "budget":{"max_agent_calls":1,"timeout_secs":10},
        "agents":{"a":{
            "provider":"openai","model":"fixture","allowed_tools":[tool],
            "policy":{
                "max_iterations":3,"max_total_tokens":1000,"max_tool_calls":2,
                "max_subagent_depth":0,"allow_mutations":grants & 1 != 0,
                "allow_network":grants & 2 != 0,"allow_context_writes":grants & 4 != 0
            }
        }}
    })
}

fn registered(tool: &Probe) -> ValidationOptions {
    ValidationOptions::default().with_tool(tool.descriptor())
}

fn assert_effect_outcome(
    sink: &InMemorySink,
    transcript: &[OrnoChatMessage],
    probe: &Probe,
    missing_flag: Option<&str>,
) {
    let denials: Vec<_> = sink
        .snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::ToolDenied {
                tool_name,
                reason,
                reason_code,
                ..
            } => {
                assert_eq!(tool_name, probe.name());
                assert_eq!(reason_code, ToolDenialCode::EffectDisallowed);
                Some(reason)
            },
            _ => None,
        })
        .collect();
    let saw_output = transcript.iter().any(|msg| {
        matches!(
            msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                if call_id == "fixture" && content == "probe ran"
        )
    });
    if let Some(flag) = missing_flag {
        let [reason] = denials.as_slice() else {
            panic!("expected one denial: {denials:?}")
        };
        assert!(reason.contains(flag), "{reason}");
        assert!(!saw_output);
    } else {
        assert!(denials.is_empty());
        assert!(saw_output);
    }
}

#[rstest]
#[case::none(0)]
#[case::mutation(1)]
#[case::network(2)]
#[case::mutation_and_network(3)]
#[case::context(4)]
#[case::mutation_and_context(5)]
#[case::network_and_context(6)]
#[case::all(7)]
#[tokio::test]
async fn each_effect_is_required_by_static_validation_and_live_dispatch(#[case] caps: u8) {
    let probe = Arc::new(Probe {
        name: "inspect.fixture",
        caps,
        jailed: false,
    });
    let options = registered(&probe);
    for (grants, missing_flag) in std::iter::once((caps, None)).chain(
        [
            (1, "allow_mutations"),
            (2, "allow_network"),
            (4, "allow_context_writes"),
        ]
        .into_iter()
        .filter(|(bit, _)| caps & bit != 0)
        .map(|(bit, flag)| (caps & !bit, Some(flag))),
    ) {
        let value = plan(probe.name(), grants);
        let validated = PipelineSpec::from_plan_value_with(value, &[], &options);
        if let Some(flag) = missing_flag {
            let error = validated
                .expect_err("the required capability is disabled")
                .to_string();
            assert!(
                error.contains(probe.name()) && error.contains(flag),
                "{error}"
            );
        } else {
            validated.expect("exactly the required grants are sufficient");
        }
        let mut req = request();
        req.policy.allow_mutations = grants & 1 != 0;
        req.policy.allow_network = grants & 2 != 0;
        req.policy.allow_context_writes = grants & 4 != 0;

        let (run, sink, transport) = dispatch_descriptor(probe.clone(), json!({}), req).await;

        assert_eq!(
            run.result.expect("non-terminal effect gate").content,
            "done"
        );
        assert_eq!(transport.tools_seen()[0], ["inspect_fixture"]);
        assert_effect_outcome(&sink, &run.transcript, &probe, missing_flag);
    }
}

#[rstest]
#[case::no_roots(false)]
#[case::rooted(true)]
#[tokio::test]
async fn registered_jail_requirement_matches_static_and_live_policy(#[case] rooted: bool) {
    let probe = Arc::new(Probe {
        name: "inspect.fixture",
        caps: 0,
        jailed: true,
    });
    let options = registered(&probe);
    let temp = tempfile::tempdir().expect("temporary root");
    let mut value = plan(probe.name(), 0);
    let mut req = request();
    req.allowed_tools = vec![probe.name().into()];
    if rooted {
        value["agents"]["a"]["policy"]["roots"] = json!([temp.path()]);
        req.policy.roots = vec![Root::rw(temp.path())];
    }
    let validated = PipelineSpec::from_plan_value_with(value, &[], &options);
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response("done")]));
    let agent = agent_with_tools(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![probe],
    );
    let run = agent.run("run_test", "n", req).await;
    if rooted {
        validated.expect("a root satisfies the registered descriptor");
        assert_eq!(run.result.expect("rooted run").content, "done");
        assert_eq!(transport.tools_seen()[0], ["inspect_fixture"]);
    } else {
        let err = validated
            .expect_err("the custom tool needs roots")
            .to_string();
        assert!(
            err.contains("roots") && err.contains("inspect.fixture"),
            "{err}"
        );
        assert!(matches!(run.result, Err(AgentError::InvalidPolicy(msg)) if msg.contains("roots")));
        assert!(transport.prompts_seen().is_empty());
    }
}

#[test]
fn respond_is_only_reserved_for_agents_with_an_output_schema() {
    let probe = Probe {
        name: "Respond",
        caps: 0,
        jailed: false,
    };
    let options = registered(&probe);
    let mut value = plan(probe.name(), 0);
    PipelineSpec::from_plan_value_with(value.clone(), &[], &options)
        .expect("a normal agent may declare its own Respond");
    value["agents"]["a"]["output_schema"] = json!({"type":"object"});
    let err = PipelineSpec::from_plan_value_with(value, &[], &options)
        .expect_err("structured output reserves Respond")
        .to_string();
    assert!(
        err.contains("Respond") && err.contains("output_schema"),
        "{err}"
    );
}
#[derive(Default)]
struct ArgumentProbe {
    pointers: bool,
    target_paths: bool,
    network: bool,
    seen: Mutex<Vec<Value>>,
}

#[async_trait]
impl ToolHandler for ArgumentProbe {
    fn name(&self) -> &'static str {
        "fixture_arguments"
    }

    fn description(&self) -> &'static str {
        "Echoes synthetic arguments."
    }

    fn schema(&self) -> Value {
        json!({"type":"object"})
    }

    fn effect(&self) -> ToolEffect {
        if self.network {
            ToolEffect::Network
        } else {
            ToolEffect::ReadOnly
        }
    }

    fn protected_argument_pointers(&self, args: &Value) -> Vec<String> {
        if self.pointers && args.pointer("/batch/0/slot~1name").is_some() {
            vec!["/batch/0/slot~1name".into()]
        } else {
            Vec::new()
        }
    }

    fn protect_target_paths(&self) -> bool {
        self.target_paths
    }

    fn gate_network_arguments(&self) -> bool {
        false
    }

    async fn invoke(&self, _inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let feedback = args.to_string();
        self.seen.lock().unwrap().push(args);
        Ok(feedback)
    }
}

async fn dispatch_descriptor(
    handler: Arc<dyn ToolHandler>,
    args: Value,
    mut req: crate::agent::AgentRequest,
) -> (
    crate::agent::AgentRun,
    Arc<InMemorySink>,
    Arc<RecordingScriptedTransport>,
) {
    use crate::test_support::agent::FixedResolver;

    req.allowed_tools = vec![handler.name().to_owned()];
    let wire = crate::agent::loop_agent::wire_name(handler.name());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("fixture", &wire, args)]),
        text_response("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), vec![handler])
        .with_resolver(FixedResolver::public());
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    let run = agent.run("run_test", "n", req).await;
    (run, sink, transport)
}

#[derive(Clone, Copy)]
enum Field {
    Pointer,
    Path,
    Note,
}

impl Field {
    fn value_mut(self, args: &mut Value) -> &mut Value {
        match self {
            Self::Pointer => &mut args["batch"][0]["slot/name"],
            Self::Path => &mut args["batch"][0]["path"],
            Self::Note => &mut args["note"],
        }
    }
}

#[derive(Clone, Copy)]
enum Protection {
    Neither,
    Pointer,
    Path,
}

#[rstest]
#[case::redacts_open_pointer(Field::Pointer, Protection::Neither)]
#[case::blocks_protected_pointer(Field::Pointer, Protection::Pointer)]
#[case::redacts_open_path(Field::Path, Protection::Neither)]
#[case::blocks_protected_target_path(Field::Path, Protection::Path)]
#[case::redacts_note_without_protection(Field::Note, Protection::Neither)]
#[case::redacts_note_with_pointer_protection(Field::Note, Protection::Pointer)]
#[case::redacts_note_with_path_protection(Field::Note, Protection::Path)]
#[tokio::test]
async fn custom_argument_privacy_follows_the_handler(
    #[case] field: Field,
    #[case] protection: Protection,
) {
    use crate::middleware::privacy::{BlockReason, Disposition};
    use crate::test_support::agent::{SYNTHETIC_EMAIL, email_rule, resolved_pii};

    let handler = Arc::new(ArgumentProbe {
        pointers: matches!(protection, Protection::Pointer),
        target_paths: matches!(protection, Protection::Path),
        ..ArgumentProbe::default()
    });
    let protected = matches!(
        (field, protection),
        (Field::Pointer, Protection::Pointer) | (Field::Path, Protection::Path)
    );
    let mut req = request();
    req.middleware = resolved_pii(&[email_rule()]);
    let mut sensitive = json!({"batch":[{"slot/name":"public-id","path":"fixtures/public"}]});
    *field.value_mut(&mut sensitive) = json!(SYNTHETIC_EMAIL);
    let (run, _, transport) = dispatch_descriptor(handler.clone(), sensitive.clone(), req).await;
    let requests = transport.messages_seen();

    let seen = handler.seen.lock().unwrap();
    if protected {
        assert!(
            matches!(run.result, Err(AgentError::PrivacyBlocked { ref decision })
                if decision.disposition == Disposition::Blocked(BlockReason::Identity)),
            "{:?}",
            run.result
        );
        assert_eq!(requests.len(), 1);
        assert!(seen.is_empty());
    } else {
        assert_eq!(
            run.result.expect("redacted arguments dispatch").content,
            "done"
        );
        *field.value_mut(&mut sensitive) = json!("[REDACTED:EMAIL]");
        assert_eq!(reply_text(&requests[1]), sensitive.to_string());
        assert_eq!(*seen, [sensitive]);
    }
}

#[rstest]
#[case::default_gate_allows_listed_host(true, "allowed.test", None)]
#[case::default_gate_denies_unlisted_host(
    true,
    "scoped.test",
    Some(ToolDenialCode::DomainNotAllowed)
)]
#[case::disabled_gate_preserves_url_text(false, "scoped.test", None)]
#[tokio::test]
async fn custom_network_argument_gate_defaults_to_the_network_effect(
    #[case] gate: bool,
    #[case] host: &str,
    #[case] denial: Option<ToolDenialCode>,
) {
    let handler: Arc<dyn ToolHandler> = if gate {
        Arc::new(Probe {
            name: "inspect.fixture",
            caps: 2,
            jailed: false,
        })
    } else {
        Arc::new(ArgumentProbe {
            network: true,
            ..ArgumentProbe::default()
        })
    };
    let options = ValidationOptions::default().with_tool(handler.descriptor());
    PipelineSpec::from_plan_value_with(plan(handler.name(), 2), &[], &options)
        .expect("network effects are permitted");
    let error = PipelineSpec::from_plan_value_with(plan(handler.name(), 0), &[], &options)
        .expect_err("opting out of the URL gate does not waive network effects");
    assert!(error.to_string().contains("allow_network"));

    let args = json!({"batch":[{"url":format!("https://{host}/fixture")}]});
    let mut req = request();
    req.policy.allow_network = true;
    req.policy.allowed_domains = vec!["allowed.test".into()];
    let (run, sink, transport) = dispatch_descriptor(handler.clone(), args.clone(), req).await;
    let requests = transport.messages_seen();

    assert_eq!(run.result.expect("the loop finishes").content, "done");
    let denials = sink
        .snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::ToolDenied {
                tool_name,
                reason_code,
                terminal,
                ..
            } => {
                assert_eq!(tool_name, handler.name());
                assert!(!terminal);
                Some(reason_code)
            },
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(denials, denial.into_iter().collect::<Vec<_>>());
    let feedback = reply_text(&requests[1]);
    if denial.is_some() {
        assert!(feedback.contains("allowed_domains"), "{feedback}");
    } else if gate {
        assert_eq!(feedback, "probe ran");
    } else {
        assert_eq!(feedback, args.to_string());
    }
}

struct Reply {
    content: String,
    structured: bool,
    verbatim: bool,
}

#[async_trait]
impl ToolHandler for Reply {
    fn name(&self) -> &'static str {
        "fixture_reply"
    }

    fn description(&self) -> &'static str {
        "Produces synthetic tool feedback."
    }

    fn schema(&self) -> Value {
        json!({"type":"object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn structured_output(&self) -> bool {
        self.structured
    }

    fn skip_output_compression(&self) -> bool {
        self.verbatim
    }

    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        Ok(self.content.clone())
    }
}

async fn dispatch_reply(
    reply: Reply,
    cap: usize,
    middleware: Arc<crate::middleware::ResolvedMiddleware>,
) -> (crate::agent::AgentRun, Vec<Vec<OrnoChatMessage>>) {
    let mut req = request();
    req.policy.max_tool_output_bytes = Some(cap);
    req.middleware = middleware;
    let (run, _, transport) = dispatch_descriptor(Arc::new(reply), json!({}), req).await;
    (run, transport.messages_seen())
}

fn reply_text(messages: &[OrnoChatMessage]) -> &str {
    messages
        .iter()
        .find_map(|message| match message {
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } if call_id == "fixture" => Some(content.as_str()),
            _ => None,
        })
        .expect("tool feedback reaches the next request")
}

#[rstest]
#[case::default_text_is_bounded(false, 64)]
#[case::structured_document_over_the_cap(true, 64)]
#[case::structured_document_fits(true, 512)]
#[tokio::test]
async fn structured_cap_protects_json_while_default_text_can_be_truncated(
    #[case] structured: bool,
    #[case] cap: usize,
) {
    use crate::test_support::agent::{SYNTHETIC_EMAIL, email_rule, resolved_pii};

    let document = json!({"label":"x".repeat(160),"owner":SYNTHETIC_EMAIL});
    let (run, requests) = dispatch_reply(
        Reply {
            content: document.to_string(),
            structured,
            verbatim: false,
        },
        cap,
        resolved_pii(&[email_rule()]),
    )
    .await;

    if structured && cap < document.to_string().len() {
        assert!(
            matches!(run.result, Err(AgentError::PrivacyBlocked { .. })),
            "{:?}",
            run.result
        );
        assert_eq!(requests.len(), 1);
    } else {
        assert_eq!(run.result.expect("tool feedback is sent").content, "done");
        let feedback = reply_text(&requests[1]);
        assert!(feedback.len() <= cap);
        assert!(!feedback.contains(SYNTHETIC_EMAIL));
        if structured {
            assert_eq!(
                serde_json::from_str::<Value>(feedback).expect("whole JSON document"),
                json!({"label":"x".repeat(160),"owner":"[REDACTED:EMAIL]"})
            );
        } else {
            assert!(feedback.starts_with(r#"{"label":"xxx"#));
            assert!(feedback.ends_with('…'), "{feedback}");
        }
    }
}

#[rstest]
#[case::eligible(false, 2048)]
#[case::verbatim(true, 2048)]
#[case::verbatim_still_capped(true, 160)]
#[tokio::test]
async fn compression_exemption_follows_the_handler_without_waiving_the_cap(
    #[case] verbatim: bool,
    #[case] cap: usize,
) {
    use crate::middleware::{ResolvedMiddleware, compress::CompressionSettings};

    let log = "INFO production scheduler checked worker availability\n".repeat(14);
    let (run, requests) = dispatch_reply(
        Reply {
            content: log.clone(),
            structured: false,
            verbatim,
        },
        cap,
        Arc::new(ResolvedMiddleware {
            compression: Some(CompressionSettings {}),
            ..ResolvedMiddleware::default()
        }),
    )
    .await;

    assert_eq!(run.result.expect("tool feedback is sent").content, "done");
    let feedback = reply_text(&requests[1]);
    assert!(feedback.len() <= cap);
    if verbatim && log.len() <= cap {
        assert_eq!(feedback, log);
    } else if verbatim {
        assert!(
            log.starts_with(feedback.trim_end_matches('…')),
            "{feedback}"
        );
        assert!(feedback.ends_with('…'), "{feedback}");
    } else {
        assert!(
            feedback.contains("[orno: omitted 13 identical lines]"),
            "{feedback}"
        );
        assert_eq!(reply_text(&run.transcript), log);
    }
}

#[tokio::test]
async fn verbatim_feedback_is_redacted_before_reaching_the_provider() {
    use crate::middleware::{ResolvedMiddleware, compress::CompressionSettings};
    use crate::test_support::agent::{SYNTHETIC_EMAIL, email_rule, resolved_pii};

    let mut entries = vec![SYNTHETIC_EMAIL];
    entries.extend(["scheduler checked worker availability"; 14]);
    let content = json!(entries).to_string();
    let protected = content.replace(SYNTHETIC_EMAIL, "[REDACTED:EMAIL]");
    let middleware = Arc::new(ResolvedMiddleware {
        compression: Some(CompressionSettings {}),
        ..Arc::unwrap_or_clone(resolved_pii(&[email_rule()]))
    });

    for cap in [2048, 160] {
        let (run, requests) = dispatch_reply(
            Reply {
                content: content.clone(),
                structured: false,
                verbatim: true,
            },
            cap,
            middleware.clone(),
        )
        .await;

        assert_eq!(run.result.expect("tool feedback is sent").content, "done");
        let feedback = reply_text(&requests[1]);
        assert!(
            feedback.starts_with(r#"["[REDACTED:EMAIL]","#),
            "{feedback}"
        );
        assert!(!feedback.contains(SYNTHETIC_EMAIL));
        if protected.len() <= cap {
            assert_eq!(feedback, protected);
        } else {
            assert_eq!(feedback.len(), cap);
            let prefix = feedback.strip_suffix('…').expect("text was truncated");
            assert!(protected.starts_with(prefix), "{feedback}");
        }
    }
}
