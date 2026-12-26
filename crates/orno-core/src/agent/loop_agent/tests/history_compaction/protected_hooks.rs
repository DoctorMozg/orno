//! Hooks around the summary request see protected views.

use rstest::rstest;

use crate::agent::{HookAbort, HookContext, LoopHooks};

use super::super::hooks::{
    GatedHooks,
    llm_hook_precedence::{Settlement, Slot},
};
use super::*;

#[derive(Debug, PartialEq, Eq)]
enum Visit {
    Before(LlmCallKind),
    Request(LlmCallKind, String),
    Response(LlmCallKind, String),
}

#[derive(Default)]
struct Recorder(Mutex<Vec<Visit>>);

#[async_trait]
impl LoopHooks for Recorder {
    async fn before_llm_call(
        &self,
        _ctx: &HookContext<'_>,
        kind: LlmCallKind,
    ) -> Result<(), HookAbort> {
        self.0.lock().unwrap().push(Visit::Before(kind));
        Ok(())
    }

    async fn before_llm_request(
        &self,
        _ctx: &HookContext<'_>,
        kind: LlmCallKind,
        request: &LlmRequest,
    ) -> Result<(), HookAbort> {
        assert!(
            !format!("{request:?}").contains(SYNTHETIC_EMAIL),
            "hook received unprotected provider input"
        );
        self.0
            .lock()
            .unwrap()
            .push(Visit::Request(kind, request.prompt.to_string()));
        Ok(())
    }

    async fn after_llm_call(
        &self,
        _ctx: &HookContext<'_>,
        kind: LlmCallKind,
        response: &LlmResponse,
    ) -> Result<(), HookAbort> {
        assert!(
            !format!("{response:?}").contains(SYNTHETIC_EMAIL),
            "hook received an unprotected reply"
        );
        self.0
            .lock()
            .unwrap()
            .push(Visit::Response(kind, response.content.clone()));
        Ok(())
    }
}

#[tokio::test]
async fn turn_and_summary_hooks_see_protected_payloads_in_order() {
    let done = format!("finished for {SYNTHETIC_EMAIL}");
    let transport = Arc::new(CapturingTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("earlier decision"),
        summary(&done),
    ]));
    let hooks = Arc::new(Recorder::default());
    let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
    req.initial_prompt = format!("Review the storyboard for {SYNTHETIC_EMAIL}").into();
    req.middleware = resolved_pii(&[email_rule()]);

    let run = agent(transport.clone(), Arc::new(InMemorySink::new()))
        .with_hooks(hooks.clone())
        .with_middleware_stage(Arc::new(SummaryLeakStage::default()))
        .run("run_test", "n", req)
        .await;

    assert_eq!(
        run.result.expect("protected compaction succeeds").content,
        "finished for [REDACTED:EMAIL]"
    );
    let requests = transport.requests();
    let expected_kinds = [
        LlmCallKind::Turn,
        LlmCallKind::Turn,
        LlmCallKind::Summary,
        LlmCallKind::Turn,
    ];
    let expected_replies = [
        "",
        "",
        "earlier decision owner [REDACTED:EMAIL]",
        "finished for [REDACTED:EMAIL]",
    ];
    let expected = expected_kinds
        .into_iter()
        .zip(requests.iter().zip(expected_replies))
        .flat_map(|(kind, (request, reply))| {
            [
                Visit::Before(kind),
                Visit::Request(kind, request.prompt.to_string()),
                Visit::Response(kind, reply.into()),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(requests.len(), 4);
    assert!(requests[0].prompt.contains("[REDACTED:EMAIL]"));
    assert!(transport.summary_prompt().contains("[REDACTED:EMAIL]"));
    assert_eq!(*hooks.0.lock().unwrap(), expected);
}

#[rstest]
#[case::request_cancel(Slot::Request, Settlement::CancelPending)]
#[case::request_abort(Slot::Request, Settlement::Abort)]
#[case::request_ready_abort_and_cancel(Slot::Request, Settlement::AbortAndCancel)]
#[case::response_cancel(Slot::Response, Settlement::CancelPending)]
#[case::response_abort(Slot::Response, Settlement::Abort)]
#[case::response_ready_abort_and_cancel(Slot::Response, Settlement::AbortAndCancel)]
#[tokio::test(flavor = "current_thread")]
async fn summary_hooks_preserve_root_abort_and_cancel_precedence(
    #[case] slot: Slot,
    #[case] settlement: Settlement,
) {
    let transport = Arc::new(CapturingTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("unreleased summary"),
        summary("unexpected final turn"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let (hooks, answer) = GatedHooks::gating_observer(slot, LlmCallKind::Summary, 0);
    let agent = Arc::new(agent(transport.clone(), sink.clone()).with_hooks(hooks.clone()));
    let req = capped_request(OnHistoryOverflow::Summarize, 2);

    let run = hooks.run(agent, req, answer, settlement).await;

    settlement.assert_root(&run.result, slot, 0);
    let paid = 2 + slot.paid();
    assert_eq!(transport.requests().len(), paid);
    assert!(compactions(&sink).is_empty());
    assert!(!format!("{:?}", run.transcript).contains("unreleased summary"));
    super::super::subagent::assert_paired_replies(&sink.snapshot(), paid);
}
