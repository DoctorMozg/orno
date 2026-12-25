//! Hooks around model requests and replies.

use orno_core::agent::{HookAbort, HookContext, LoopHooks};

use super::*;

#[derive(Default)]
struct Payloads(Mutex<Vec<(LlmCallKind, String)>>);

#[async_trait]
impl LoopHooks for Payloads {
    async fn before_llm_request(
        &self,
        _ctx: &HookContext<'_>,
        kind: LlmCallKind,
        request: &LlmRequest,
    ) -> Result<(), HookAbort> {
        self.0
            .lock()
            .unwrap()
            .push((kind, request.prompt.to_string()));
        Ok(())
    }

    async fn after_llm_call(
        &self,
        _ctx: &HookContext<'_>,
        kind: LlmCallKind,
        response: &LlmResponse,
    ) -> Result<(), HookAbort> {
        self.0
            .lock()
            .unwrap()
            .push((kind, response.content.clone()));
        Ok(())
    }
}

#[tokio::test]
async fn u11_embedder_hooks_see_the_protected_request_and_reply() {
    let transport = FakeTransport::replying(&format!("Sent to {SYNTHETIC_EMAIL}."));
    let hooks = Arc::new(Payloads::default());
    let agent = LoopAgent::with_defaults(transport.clone(), Arc::new(InMemorySink::new()))
        .with_hooks(hooks.clone());

    let run = agent
        .run(
            "run_embed",
            "embedder#1",
            request(&format!("Notify {SYNTHETIC_EMAIL}."), pii("redact")),
        )
        .await;

    assert_eq!(
        run.result.expect("redacted turn").content,
        "Sent to [REDACTED:EMAIL]."
    );
    assert_eq!(
        *hooks.0.lock().unwrap(),
        [
            (
                LlmCallKind::Turn,
                transport.only_request().prompt.to_string()
            ),
            (LlmCallKind::Turn, "Sent to [REDACTED:EMAIL].".into()),
        ]
    );
    assert_eq!(
        transport.only_request().prompt.as_ref(),
        "Notify [REDACTED:EMAIL]."
    );
}
