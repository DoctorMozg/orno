//! What a child gets of its own, and what its parent must grant.

use super::*;

fn child_with_roots(roots: Vec<std::path::PathBuf>) -> AgentConfig {
    let mut child = child_agent_config();
    child.system = Some("You are alpha".into());
    child.allowed_tools = vec!["Read".into()];
    child.policy.max_iterations = 3;
    child.policy.roots = roots.into_iter().map(Root::rw).collect();
    child
}

#[tokio::test]
async fn child_gets_its_own_system_prompt_roots_and_effort() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::create_dir(tmp.path().join("sub")).unwrap();
    std::fs::write(tmp.path().join("sub/hello.txt"), "hello contents").unwrap();
    let root = tmp.path().to_path_buf();

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[("c2", "Read", serde_json::json!({"path": "hello.txt"}))]),
        text_response("child done"),
        text_response("parent done"),
    ]));
    let mut child = child_with_roots(vec![root.join("sub")]);
    child.effort = Some(Effort::High);
    let agent = agent_with_subagents(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![("child", child)],
        vec![Arc::new(crate::tool::ReadHandler)],
    );

    let mut req = request();
    req.effort = Some(Effort::Low);
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.roots = vec![Root::rw(root.clone())];
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    assert_eq!(out.content, "parent done");
    assert_eq!(
        transport.effort_seen(),
        [
            Some(Effort::Low),
            Some(Effort::High),
            Some(Effort::High),
            Some(Effort::Low),
        ]
    );
    assert_eq!(
        transport.systems_seen()[1].as_deref(),
        Some("You are alpha"),
        "the child runs under its own system prompt",
    );
    let child_second_request = &transport.messages_seen()[2];
    assert!(
        child_second_request.iter().any(|m| matches!(
            m,
            OrnoChatMessage::ToolResult { content, .. } if content == "hello contents"
        )),
        "the child's own root must let it read inside it: {child_second_request:?}",
    );
}

#[rstest::rstest]
#[case::sibling_directory(false)]
#[case::parent_dir_component(true)]
#[tokio::test]
async fn child_root_outside_the_parent_roots_is_rejected(#[case] dotdot: bool) {
    let parent_dir = tempfile::TempDir::new().unwrap();
    let outside = tempfile::TempDir::new().unwrap();
    let child_root = if dotdot {
        parent_dir.path().join("../escape")
    } else {
        outside.path().to_path_buf()
    };

    let transport = Arc::new(RecordingScriptedTransport::new(vec![tool_calls_response(
        &[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))],
    )]));
    let agent = agent_with_subagents(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![("child", child_with_roots(vec![child_root]))],
        vec![Arc::new(crate::tool::ReadHandler)],
    );

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.policy.roots = vec![Root::rw(parent_dir.path())];
    req.allowed_tools = vec!["subagent.child".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("a root outside the parent's must be a terminal policy error");

    assert!(
        matches!(
            &err,
            AgentError::Tool {
                source: crate::error::ToolError::Denied { .. },
                ..
            }
        ),
        "got {err:?}",
    );
    assert_eq!(
        transport.max_tokens_seen().len(),
        1,
        "the child loop must never start",
    );
}

#[tokio::test]
async fn child_run_gets_its_own_parse_retry() {
    // The parent spends its retry before delegating; the child is a separate
    // run and must still get one of its own.
    let mut child = child_agent_config();
    child.allowed_tools = vec!["AlwaysInvalid".into()];
    child.policy.max_parse_retries = 1;
    child.policy.max_iterations = 3;
    child.policy.max_subagent_depth = 0;

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "AlwaysInvalid", serde_json::json!({}))]),
        tool_calls_response(&[("c2", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[("c3", "AlwaysInvalid", serde_json::json!({}))]),
        text_response("child done"),
        text_response("parent done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("child", child)],
        vec![Arc::new(AlwaysInvalid)],
    );

    let mut req = request();
    req.policy.max_parse_retries = 1;
    req.policy.max_iterations = 5;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["AlwaysInvalid".into(), "subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the child's first parse error must be fed back, not terminate");

    assert_eq!(out.content, "parent done");
    assert_eq!(transport.max_tokens_seen().len(), 5);
    assert!(completed_depth(&sink.snapshot(), "child").is_some());
}

#[rstest::rstest]
#[case::context_only(0)]
#[case::context_and_mutations(1)]
#[case::context_and_network(2)]
#[case::all_three(3)]
#[tokio::test]
async fn u11_child_context_capability_is_independent_of_external_effects(#[case] caps: u8) {
    for grant_context in [true, false] {
        let mut child = child_agent_config();
        child.policy.allow_context_writes = true;
        child.policy.allow_mutations = caps & 1 != 0;
        child.policy.allow_network = caps & 2 != 0;
        let mut replies = vec![tool_calls_response(&[(
            "c1",
            "subagent_child",
            serde_json::json!({"prompt":"go"}),
        )])];
        if grant_context {
            replies.push(text_response("child done"));
        }
        replies.push(text_response("root done"));
        let sink = Arc::new(InMemorySink::new());
        let agent = agent_with_subagents(
            Arc::new(RecordingScriptedTransport::new(replies)),
            sink.clone(),
            vec![("child", child)],
            vec![],
        );
        let mut req = request();
        req.allowed_tools = vec!["subagent.child".into()];
        req.policy.max_subagent_depth = 1;
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        req.policy.allow_mutations = caps & 1 != 0;
        req.policy.allow_network = caps & 2 != 0;
        req.policy.allow_context_writes = grant_context;

        let run = agent.run("run_test", "n", req).await;

        let events = sink.snapshot();
        let denials: Vec<_> = events
            .iter()
            .filter_map(|env| match &env.event {
                Event::ToolDenied {
                    tool_name,
                    reason_code,
                    reason,
                    ..
                } => Some((tool_name.as_str(), *reason_code, reason.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(child_started(&events, "child"), grant_context);
        if grant_context {
            assert!(denials.is_empty(), "{denials:?}");
        } else {
            let [(name, code, reason)] = denials.as_slice() else {
                panic!("expected one context denial: {denials:?}");
            };
            assert_eq!(*name, "subagent.child");
            assert_eq!(*code, ToolDenialCode::EffectDisallowed);
            assert!(reason.contains("allow_context_writes=false"), "{reason}");
        }
        assert_eq!(
            run.result
                .expect("root completes after dispatch feedback")
                .content,
            "root done"
        );
    }
}
