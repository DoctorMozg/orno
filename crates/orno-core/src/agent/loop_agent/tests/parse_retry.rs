use super::helpers::{
    AlwaysInvalid, RecordingScriptedTransport, request, text_response, tool_calls_response,
};
use crate::agent::Agent;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::AgentError;
use crate::error::ToolError;
use crate::events::{InMemorySink, Redactor};
use crate::llm::{LlmResponse, OrnoChatToolCall, Usage, dummy::ScriptedTransport};
use crate::pipeline::OnParseError;
use crate::tool::{ToolEffect, ToolHandler, ToolInvocation};
use async_trait::async_trait;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn retry_once_feeds_invalid_args_back_as_tool_result() {
    struct FlakyParse {
        attempts: Mutex<u32>,
    }
    #[async_trait]
    impl ToolHandler for FlakyParse {
        fn name(&self) -> &str {
            "FlakyParse"
        }
        fn description(&self) -> &str {
            "Fails with InvalidArgs once."
        }
        fn schema(&self) -> serde_json::Value {
            serde_json::json!({})
        }
        fn effect(&self) -> ToolEffect {
            ToolEffect::ReadOnly
        }
        async fn invoke(
            &self,
            _inv: ToolInvocation<'_>,
            _args: serde_json::Value,
        ) -> Result<String, ToolError> {
            let mut n = self.attempts.lock().expect("mutex");
            *n += 1;
            if *n == 1 {
                Err(ToolError::InvalidArgs {
                    name: "FlakyParse".into(),
                    message: "missing field `x`".into(),
                })
            } else {
                Ok("second call ok".into())
            }
        }
    }

    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(FlakyParse {
        attempts: Mutex::new(0),
    });

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "FlakyParse", serde_json::json!({})),
        ScriptedTransport::tool_call_response("c2", "FlakyParse", serde_json::json!({})),
        ScriptedTransport::text_response("done"),
    ]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool],
    });

    let mut req = request();
    req.policy.max_iterations = 5;
    req.policy.on_parse_error = OnParseError::RetryOnce;
    req.allowed_tools = vec!["FlakyParse".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("RetryOnce must feed back, loop continues");
    assert!(out.content.contains("done"));
}

#[tokio::test]
async fn retry_once_second_parse_error_on_same_call_id_terminates_with_parse_failed() {
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(AlwaysInvalid);

    // Both tool_calls share one call_id and ride in ONE assistant turn. The
    // retry allowance is one per agent run, so the second parse error ends the
    // run whether it lands in the same turn (here) or a later one.
    let same_call = OrnoChatToolCall {
        call_id: "same".into(),
        fn_name: "AlwaysInvalid".into(),
        fn_arguments: serde_json::json!({}),
    };
    let dual_call = LlmResponse {
        finish_reason: Some("tool_calls".to_string()),
        usage: Some(Usage {
            prompt_tokens: 10,
            completion_tokens: 5,
            total_tokens: 15,
            cache_read_tokens: None,
        }),
        tool_calls: vec![same_call.clone(), same_call],
        ..LlmResponse::default()
    };
    let transport = ScriptedTransport::new(vec![dual_call]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool],
    });

    let mut req = request();
    req.policy.max_iterations = 5;
    req.policy.on_parse_error = OnParseError::RetryOnce;
    req.allowed_tools = vec!["AlwaysInvalid".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("second InvalidArgs on same call_id must terminate");
    match err {
        AgentError::ParseFailed { tool, error } => {
            assert_eq!(tool, "AlwaysInvalid");
            assert!(error.contains("bad schema"));
        },
        other => panic!("expected ParseFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn on_parse_error_fail_terminates_on_first_invalid_args() {
    struct InvalidOnce;
    #[async_trait]
    impl ToolHandler for InvalidOnce {
        fn name(&self) -> &str {
            "InvalidOnce"
        }
        fn description(&self) -> &str {
            "InvalidArgs."
        }
        fn schema(&self) -> serde_json::Value {
            serde_json::json!({})
        }
        fn effect(&self) -> ToolEffect {
            ToolEffect::ReadOnly
        }
        async fn invoke(
            &self,
            _inv: ToolInvocation<'_>,
            _args: serde_json::Value,
        ) -> Result<String, ToolError> {
            Err(ToolError::InvalidArgs {
                name: "InvalidOnce".into(),
                message: "missing x".into(),
            })
        }
    }

    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(InvalidOnce);

    let transport = ScriptedTransport::new(vec![ScriptedTransport::tool_call_response(
        "c1",
        "InvalidOnce",
        serde_json::json!({}),
    )]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.on_parse_error = OnParseError::Fail;
    req.allowed_tools = vec!["InvalidOnce".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("OnParseError::Fail must terminate on first InvalidArgs");
    match err {
        AgentError::ParseFailed { tool, .. } => assert_eq!(tool, "InvalidOnce"),
        other => panic!("expected ParseFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn retry_once_is_spent_per_run_across_turns() {
    // The allowance belongs to the run, not the turn: the parse error in turn
    // two must terminate even though turn one fed its error back.
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "AlwaysInvalid", serde_json::json!({}))]),
        tool_calls_response(&[("c2", "AlwaysInvalid", serde_json::json!({}))]),
        text_response("never"),
    ]));
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: transport.clone(),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(AlwaysInvalid)],
    });

    let mut req = request();
    req.policy.max_iterations = 5;
    req.policy.on_parse_error = OnParseError::RetryOnce;
    req.allowed_tools = vec!["AlwaysInvalid".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("second parse error in the run must terminate");
    match err {
        AgentError::ParseFailed { tool, error } => {
            assert_eq!(tool, "AlwaysInvalid");
            assert!(error.contains("bad schema"), "{error}");
        },
        other => panic!("expected ParseFailed, got {other:?}"),
    }
    assert_eq!(
        transport.max_tokens_seen().len(),
        2,
        "the model must not get a third turn after the retry was spent",
    );
}
