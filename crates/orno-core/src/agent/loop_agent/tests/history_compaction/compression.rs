//! Compression in a compacted history and in the summary request.

use super::*;
use crate::middleware::compress::CompressionSettings;
use crate::test_support::agent::{agent_with_tools, tool_calls_response};
use crate::tool::ToolHandler;
use serde_json::json;

const LOG_LINE: &str = "INFO checked local archive worker availability
";
const WIRE_NAME: &str = "fixture_archive";

fn archive(name: &'static str, verbatim: bool) -> Arc<dyn ToolHandler> {
    Arc::new(HistoricalArchive {
        name,
        output: Some(LOG_LINE.repeat(14)),
        verbatim,
    })
}

fn archive_turn(call_id: &str) -> LlmResponse {
    tool_calls_response(&[(call_id, WIRE_NAME, json!({}))])
}

fn compressed_request(allowed: &str) -> AgentRequest {
    let mut req = request();
    req.policy.max_tool_calls = 2;
    req.policy.max_iterations = 3;
    req.allowed_tools = vec![allowed.into()];
    req.middleware = Arc::new(ResolvedMiddleware {
        compression: Some(CompressionSettings {}),
        ..ResolvedMiddleware::default()
    });
    req
}

#[rstest::rstest]
#[case::turn(false)]
#[case::summary(true)]
#[tokio::test]
async fn resumed_archive_transcript_stays_verbatim_with_an_ordinary_literal(
    #[case] summarize: bool,
) {
    let tools = vec![archive("fixture.archive", true), archive(WIRE_NAME, false)];
    let sink = Arc::new(InMemorySink::new());
    let earlier = Arc::new(CapturingTransport::new(vec![
        archive_turn("archive"),
        summary("archived"),
    ]));
    let previous = agent_with_tools(earlier, sink.clone(), tools.clone())
        .run("run_prior", "n", compressed_request("fixture.archive"))
        .await;
    assert_eq!(previous.result.expect("prior run").content, "archived");
    let log = LOG_LINE.repeat(14);
    assert!(previous.transcript.iter().any(|msg| matches!(
        msg, OrnoChatMessage::ToolCalls { calls, .. }
            if calls.iter().any(|call| call.fn_name == WIRE_NAME && call.call_id == "archive")
    )));
    assert!(previous.transcript.iter().any(|msg| matches!(
        msg, OrnoChatMessage::ToolResult { call_id, content, .. }
            if call_id == "archive" && content == &log
    )));

    let mut req = compressed_request(WIRE_NAME);
    req.history = previous.transcript;
    let mut replies = vec![summary("done")];
    if summarize {
        req.policy.max_message_history_bytes = Some(CAP);
        req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
        req.initial_prompt = "current task ".repeat(60).into();
        replies.insert(0, summary("archive digest"));
    }
    let transport = Arc::new(CapturingTransport::new(replies));
    let resumed = agent_with_tools(transport.clone(), sink, tools)
        .run("run_resumed", "n", req)
        .await;
    assert_eq!(resumed.result.expect("resumed run").content, "done");
    let requests = transport.requests();
    assert_eq!(requests.len(), 1 + usize::from(summarize));
    if summarize {
        let prompt = transport.summary_prompt();
        assert!(
            prompt.contains(&format!(
                "TOOL RESULT archive:
{log}"
            )),
            "{prompt}"
        );
    } else {
        assert!(requests[0].messages.iter().any(|msg| matches!(
            msg, OrnoChatMessage::ToolResult { call_id, content, .. }
                if call_id == "archive" && content == &log
        )));
    }
}

#[tokio::test]
async fn eviction_across_the_pinned_task_summarizes_a_live_alias_with_its_active_policy() {
    let tools = vec![archive(WIRE_NAME, true), archive("fixture.archive", false)];
    let transport = Arc::new(CapturingTransport::new(vec![
        archive_turn("live-older"),
        archive_turn("live-newer"),
        summary("older digest"),
        summary("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let mut req = compressed_request("fixture.archive");
    req.history = vec![
        OrnoChatMessage::user("earlier task"),
        OrnoChatMessage::assistant("earlier reply"),
        OrnoChatMessage::user("prior follow-up"),
    ];
    req.initial_prompt = "keep this current task".into();
    req.policy.max_message_history_bytes = Some(CAP);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
    let run = agent_with_tools(transport.clone(), sink.clone(), tools)
        .run("run_test", "n", req)
        .await;

    assert_eq!(
        run.result.expect("the resumed agent finishes").content,
        "done"
    );
    assert_eq!(evicted_messages(&sink), [5]);
    let compressed_log = format!(
        "{LOG_LINE}[orno: omitted 13 identical lines]
"
    );
    let prompt = transport.summary_prompt();
    assert!(
        prompt.contains(&format!(
            "TOOL RESULT live-older:
{compressed_log}"
        )),
        "{prompt}"
    );
    assert!(!prompt.contains("TOOL RESULT live-newer:"), "{prompt}");
    let requests = transport.requests();
    let final_messages = &requests.last().expect("the final turn").messages;
    assert!(final_messages.iter().any(|msg| matches!(
        msg, OrnoChatMessage::User { content, .. } if content == "keep this current task"
    )));
    assert!(final_messages.iter().any(|msg| matches!(
        msg, OrnoChatMessage::ToolResult { call_id, content, .. }
            if call_id == "live-newer" && content == &compressed_log
    )));
}

#[tokio::test]
async fn u11_paid_summary_compresses_the_same_logs_a_read_tool_preserves() {
    let log = "INFO production scheduler checked worker availability\n".repeat(14);
    let transport = Arc::new(CapturingTransport::new(vec![
        queued_turn("older"),
        queued_turn("newer"),
        summary("summarized"),
        summary("done"),
    ]));
    let mut req = summarizing_request(CAP, 2);
    req.middleware = Arc::new(ResolvedMiddleware {
        compression: Some(CompressionSettings {}),
        ..ResolvedMiddleware::default()
    });

    let run = queued_agent(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![log.clone(), "newer local evidence\n".repeat(25)],
    )
    .run("run_test", "n", req)
    .await;

    assert_eq!(run.result.expect("the compaction finishes").content, "done");
    let prompt = transport.summary_prompt();
    assert!(
        prompt.contains("INFO production scheduler checked worker availability"),
        "{prompt}"
    );
    assert!(
        prompt.contains("[orno: omitted 13 identical lines]"),
        "{prompt}"
    );
    assert!(!prompt.contains(&log), "{prompt}");
}
