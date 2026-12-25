//! Seeded history sent through an embedder's transport.

use super::*;

/// Provider, prompt and messages of one request.
type SeenRequest = (String, String, Vec<OrnoChatMessage>);

/// An embedder's transport serving only its own provider name.
#[derive(Default)]
struct MycorpTransport {
    seen: Mutex<Vec<SeenRequest>>,
}

#[async_trait::async_trait]
impl LlmTransport for MycorpTransport {
    async fn complete(&self, req: crate::llm::LlmRequest) -> Result<LlmResponse, LlmError> {
        if &*req.provider != "mycorp" {
            return Err(LlmError::ConfigError(format!(
                "mycorp transport got `{}`",
                req.provider
            )));
        }
        self.seen.lock().unwrap().push((
            req.provider.to_string(),
            req.prompt.to_string(),
            (*req.messages).clone(),
        ));
        Ok(text_response("done"))
    }
}

#[tokio::test]
async fn seeded_history_reaches_a_custom_provider_transport_with_one_new_user_turn() {
    let transport = Arc::new(MycorpTransport::default());
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::assistant("b"),
    ]);
    req.provider = Arc::from("mycorp");
    req.model = Arc::from("house-model");

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    let seen = transport.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    let (provider, prompt, messages) = &seen[0];
    assert_eq!(provider, "mycorp");
    assert_eq!(prompt, "");
    assert_eq!(turns(messages), ["user: a", "assistant: b", "user: say hi"]);
    assert_eq!(turns(&run.transcript), ["user: say hi", "assistant: done"]);
}

/// A transport whose wire format costs `surcharge` extra bytes per message.
struct SurchargedTransport {
    surcharge: usize,
    seen: Mutex<Vec<Vec<OrnoChatMessage>>>,
}

#[async_trait::async_trait]
impl LlmTransport for SurchargedTransport {
    async fn complete(&self, req: crate::llm::LlmRequest) -> Result<LlmResponse, LlmError> {
        self.seen.lock().unwrap().push((*req.messages).clone());
        Ok(text_response("done"))
    }

    fn estimate_input_bytes(&self, req: &crate::llm::LlmRequest) -> usize {
        wire_input_bytes(req) + self.surcharge * req.messages.len()
    }
}

/// The messages of the first request a transport with this per-message surcharge receives.
async fn first_request_under_budget(surcharge: usize) -> Vec<String> {
    let transport = Arc::new(SurchargedTransport {
        surcharge,
        seen: Mutex::new(Vec::new()),
    });
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(
        ["s0", "s1", "s2", "s3"]
            .iter()
            .enumerate()
            .map(|(at, text)| {
                if at % 2 == 0 {
                    OrnoChatMessage::user(*text)
                } else {
                    OrnoChatMessage::assistant(*text)
                }
            })
            .collect(),
    );
    req.policy.max_total_tokens = 1_000_000;
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 13_000,
            completion_reserve: 1_000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the run must finish");
    let seen = transport.seen.lock().unwrap();
    turns(&seen[0])
}

// Five messages at 11_000 surcharged bytes each exceed the 12_000-token input budget, while the
// generic estimate of the same messages is tiny; only the transport's estimate can evict.
#[tokio::test]
async fn context_budget_measures_with_the_transport_estimate() {
    const SURCHARGE: usize = 11_000;

    let generic = first_request_under_budget(0).await;
    let surcharged = first_request_under_budget(SURCHARGE).await;

    assert_eq!(
        generic,
        [
            "user: s0",
            "assistant: s1",
            "user: s2",
            "assistant: s3",
            "user: say hi"
        ]
    );
    assert!(
        !surcharged.contains(&"user: s0".to_string()),
        "the oldest seeded turn was kept: {surcharged:?}"
    );
    assert_eq!(surcharged.last().map(String::as_str), Some("user: say hi"));
}
