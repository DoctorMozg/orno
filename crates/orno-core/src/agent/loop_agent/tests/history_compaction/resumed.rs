//! Compaction of resumed output.

use super::*;

#[rstest::rstest]
#[case::read_without_registry("Read", None, None, true)]
#[case::disabled_read("Read", None, Some("Read"), true)]
#[case::disabled_archive("fixture.archive", None, None, true)]
#[case::disabled_archive_alias("fixture_archive", None, None, true)]
#[case::ambiguous_historical_alias(
    "fixture_archive",
    Some("fixture.archive"),
    Some("fixture_archive"),
    true
)]
#[case::ordinary("EchoTool", None, Some("EchoTool"), false)]
#[tokio::test]
async fn repair_u11_historical_output_uses_its_tool_identity(
    #[case] historical_name: &str,
    #[case] allowed: Option<&str>,
    #[case] additional_tool: Option<&'static str>,
    #[case] verbatim: bool,
    #[values(false, true)] summarize: bool,
) {
    use crate::llm::OrnoChatToolCall;
    use crate::middleware::compress::CompressionSettings;
    use crate::test_support::agent::{EchoTool, agent_with_tools};
    use crate::tool::{ReadHandler, ToolEffect, ToolHandler};

    let log = "INFO checked local fixture worker availability\n".repeat(14);
    let expected = if verbatim {
        log.clone()
    } else {
        "INFO checked local fixture worker availability\n[orno: omitted 13 identical lines]\n"
            .to_owned()
    };
    let mut req = request();
    req.policy.max_tool_calls = 1;
    req.allowed_tools = allowed.into_iter().map(String::from).collect();
    req.history = vec![
        OrnoChatMessage::tool_calls(
            vec![OrnoChatToolCall {
                call_id: "historical".into(),
                fn_name: historical_name.into(),
                fn_arguments: serde_json::json!({}),
            }],
            vec![],
        ),
        OrnoChatMessage::tool_result("historical", &log),
    ];
    req.middleware = Arc::new(ResolvedMiddleware {
        compression: Some(CompressionSettings {}),
        ..ResolvedMiddleware::default()
    });
    let mut replies = vec![summary("done")];
    if summarize {
        req.history.push(OrnoChatMessage::user("x".repeat(CAP)));
        req.history.push(OrnoChatMessage::assistant("newer"));
        req.policy.max_message_history_bytes = Some(CAP);
        req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
        replies.insert(0, summary("compacted"));
    }
    let mut tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(HistoricalArchive {
        name: "fixture.archive",
        output: None,
        verbatim: true,
    })];
    match additional_tool {
        Some("Read") => tools.push(Arc::new(ReadHandler)),
        Some(name) => tools.push(Arc::new(EchoTool {
            name,
            ..EchoTool::new(ToolEffect::ReadOnly, "ordinary")
        })),
        None => {},
    }
    let transport = Arc::new(CapturingTransport::new(replies));
    let run = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools)
        .run("run_test", "n", req)
        .await;
    assert_eq!(run.result.expect("resumed agent finishes").content, "done");
    let requests = transport.requests();
    assert_eq!(requests.len(), 1 + usize::from(summarize));
    if summarize {
        let prompt = transport.summary_prompt();
        assert!(
            prompt.contains(&format!("TOOL RESULT historical:\n{expected}")),
            "{prompt}"
        );
    } else {
        assert!(
            requests[0].messages.iter().any(|msg| matches!(
                msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                    if call_id == "historical" && content == &expected
            )),
            "{:?}",
            requests[0].messages
        );
    }
}
