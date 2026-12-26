//! Calls that continue an earlier history.

use super::*;

#[tokio::test]
async fn seeded_history_precedes_new_prompt() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let req = seeded_request(vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::assistant("b"),
    ]);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    assert_eq!(transport.prompts_seen()[0], "");
    assert_eq!(
        turns(&transport.messages_seen()[0]),
        ["user: a", "assistant: b", "user: say hi"],
    );
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

#[tokio::test]
async fn seeded_run_reports_the_new_prompt_as_excerpt() {
    let transport = scripted(vec![text_response("done")]);
    let sink = Arc::new(InMemorySink::new());
    let agent = echo_agent(transport, sink.clone());
    let req = seeded_request(vec![OrnoChatMessage::user("a")]);

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the run must finish");

    let excerpts: Vec<String> = sink
        .snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::LlmRequestStarted { prompt_excerpt, .. } => Some(prompt_excerpt),
            _ => None,
        })
        .collect();
    assert_eq!(excerpts, ["say hi"]);
}

#[tokio::test]
async fn dangling_seeded_calls_are_closed_interrupted() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    // EchoTool is not in `allowed_tools`: the allowlist applies to new calls only.
    let req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "first"),
    ]);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    assert_eq!(
        turns(&transport.messages_seen()[0]),
        [
            "user: task".to_string(),
            "calls: c1=EchoTool, c2=EchoTool".to_string(),
            "result c1: first".to_string(),
            interrupted("c2"),
            "user: say hi".to_string(),
        ],
    );
    assert_eq!(
        turns(&run.transcript),
        [
            interrupted("c2"),
            "user: say hi".to_string(),
            "assistant: done".to_string()
        ],
    );
}

#[tokio::test]
async fn closed_seeded_turn_is_sent_as_is_and_charges_nothing() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    // The default policy allows one iteration and no tool calls.
    let req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "first"),
    ]);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("seeded tool calls must not spend the tool-call budget");
    assert_eq!(
        turns(&transport.messages_seen()[0]),
        [
            "user: task",
            "calls: c1=EchoTool",
            "result c1: first",
            "user: say hi"
        ],
    );
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

#[tokio::test]
async fn empty_prompt_without_history_is_invalid() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = request();
    req.initial_prompt = Arc::from("");

    let run = agent.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(_))),
        "{:?}",
        run.result,
    );
    assert!(
        transport.prompts_seen().is_empty(),
        "an invalid request must not reach the model"
    );
}

#[tokio::test]
async fn empty_prompt_with_history_continues_the_conversation() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![OrnoChatMessage::user("a")]);
    req.initial_prompt = Arc::from("");

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("history alone is a valid conversation to continue");
    assert_eq!(transport.prompts_seen(), [""]);
    assert_eq!(turns(&transport.messages_seen()[0]), ["user: a"]);
    assert_eq!(turns(&run.transcript), ["assistant: done"]);
}

#[rstest]
#[case::orphan_result(
    vec![OrnoChatMessage::user("a"), OrnoChatMessage::tool_result("orphan-7", "r")],
    "orphan-7"
)]
#[case::orphan_after_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r"),
        OrnoChatMessage::tool_result("c9", "r"),
    ],
    "c9"
)]
#[case::open_batch_not_last(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r"),
        OrnoChatMessage::tool_calls(vec![echo_call("c3")], Vec::new()),
        OrnoChatMessage::tool_result("c3", "r"),
    ],
    "c2"
)]
#[case::late_result_for_an_earlier_closed_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::tool_calls(vec![echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c2", "r2"),
        OrnoChatMessage::tool_result("c1", "late"),
    ],
    "c1"
)]
#[case::duplicate_result_in_a_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::tool_result("c1", "again"),
        OrnoChatMessage::tool_result("c2", "r2"),
    ],
    "c1"
)]
#[case::result_after_a_message(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::user("b"),
        OrnoChatMessage::tool_result("c1", "late"),
    ],
    "c1"
)]
#[case::user_after_open_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::user("x"),
    ],
    "c2"
)]
#[case::assistant_after_open_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::assistant("b"),
    ],
    "c1"
)]
#[tokio::test]
async fn invalid_seeded_history_is_rejected(
    #[case] history: Vec<OrnoChatMessage>,
    #[case] offending_id: &str,
) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", seeded_request(history)).await;

    assert!(
        matches!(&run.result, Err(AgentError::InvalidPolicy(msg)) if msg.contains(offending_id)),
        "{:?}",
        run.result,
    );
    assert!(
        transport.prompts_seen().is_empty(),
        "an invalid history must not reach the model"
    );
    assert_eq!(turns(&run.transcript), ["user: say hi"]);
}

#[rstest]
#[case::results_out_of_order_then_open_last_batch(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1"), echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c2", "r2"),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::tool_calls(vec![echo_call("c3")], Vec::new()),
        OrnoChatMessage::tool_result("c3", "r3"),
        OrnoChatMessage::tool_calls(vec![echo_call("c4")], Vec::new()),
    ],
    vec![
        "user: a".to_string(),
        "calls: c1=EchoTool, c2=EchoTool".to_string(),
        "result c2: r2".to_string(),
        "result c1: r1".to_string(),
        "calls: c3=EchoTool".to_string(),
        "result c3: r3".to_string(),
        "calls: c4=EchoTool".to_string(),
        interrupted("c4"),
        "user: say hi".to_string(),
    ],
    vec![interrupted("c4"), "user: say hi".to_string(), "assistant: done".to_string()],
)]
#[case::messages_between_closed_batches(
    vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
        OrnoChatMessage::tool_result("c1", "r1"),
        OrnoChatMessage::assistant("b"),
        OrnoChatMessage::user("c"),
        OrnoChatMessage::tool_calls(vec![echo_call("c2")], Vec::new()),
        OrnoChatMessage::tool_result("c2", "r2"),
    ],
    vec![
        "user: a".to_string(),
        "calls: c1=EchoTool".to_string(),
        "result c1: r1".to_string(),
        "assistant: b".to_string(),
        "user: c".to_string(),
        "calls: c2=EchoTool".to_string(),
        "result c2: r2".to_string(),
        "user: say hi".to_string(),
    ],
    vec!["user: say hi".to_string(), "assistant: done".to_string()],
)]
#[tokio::test]
async fn valid_seeded_history_is_accepted(
    #[case] history: Vec<OrnoChatMessage>,
    #[case] first_request: Vec<String>,
    #[case] transcript: Vec<String>,
) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", seeded_request(history)).await;

    assert_eq!(
        run.result.expect("a valid history must run").content,
        "done"
    );
    // Only the open last batch gets a closure; answered calls are sent as they are.
    assert_eq!(turns(&transport.messages_seen()[0]), first_request);
    assert_eq!(turns(&run.transcript), transcript);
}

const FOLLOW_UP: &str = "And the week after?";

#[rstest]
#[tokio::test]
async fn resumed_call_sends_history_then_one_new_user_turn(
    #[values(Provider::Scripted, Provider::House)] provider: Provider,
    #[values(false, true)] streamed: bool,
) {
    let mut script = conversation_script();
    script.push(text_response("Ok, noted."));
    let (transport, sink) = content_transport(provider, script);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut first_req = content_request(provider);
    let mut second_req = content_request(provider);
    if streamed {
        observe(&mut first_req);
        observe(&mut second_req);
    }

    let first = agent.run("run_test", "n", first_req).await;
    first.result.expect("the first call must finish");
    assert_eq!(
        serde_json::to_value(&first.transcript).unwrap(),
        expected_transcript()
    );
    second_req.history = first.transcript.clone();
    second_req.initial_prompt = Arc::from(FOLLOW_UP);
    let second = agent.run("run_test", "n", second_req).await;

    second.result.expect("the resumed call must finish");
    let seen = seen_requests(&sink);
    assert_eq!(seen.len(), 3, "two turns, then one resumed request");
    let (prompt, messages) = (&*seen[2].prompt, &*seen[2].messages);
    assert_eq!(
        prompt, "",
        "the new turn travels in messages when history is supplied"
    );
    let mut expected = serde_json::to_value(&first.transcript).unwrap();
    expected
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": FOLLOW_UP}));
    assert_eq!(serde_json::to_value(messages).unwrap(), expected);
    let follow_ups = messages
        .iter()
        .filter(|m| matches!(m, OrnoChatMessage::User { content, .. } if content == FOLLOW_UP))
        .count();
    assert_eq!(follow_ups, 1);
    assert_eq!(
        serde_json::to_value(&second.transcript).unwrap(),
        json!([
            {"role": "user", "content": FOLLOW_UP},
            {"role": "assistant", "content": "Ok, noted."},
        ])
    );
}
