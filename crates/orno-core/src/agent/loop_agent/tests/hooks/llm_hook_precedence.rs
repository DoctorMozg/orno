//! A cancel or a hook abort that lands while an LLM hook is still open.

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::agent::loop_agent::tests) enum Slot {
    Request,
    Response,
}

impl Slot {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Request => "before_llm_request",
            Self::Response => "after_llm_call",
        }
    }

    pub(in crate::agent::loop_agent::tests) fn paid(self) -> usize {
        usize::from(matches!(self, Self::Response))
    }
}

#[derive(Clone, Copy)]
pub(in crate::agent::loop_agent::tests) enum Settlement {
    CancelPending,
    AllowAndCancel,
    Abort,
    AbortAndCancel,
}

impl Settlement {
    // The current-thread runtime cannot poll the run between sending an answer and cancelling.
    pub(super) fn settle(self, answer: oneshot::Sender<Answer>, handle: &CancelHandle) {
        match self {
            Self::CancelPending => drop(answer),
            Self::AllowAndCancel => answer.send(Ok(())).expect("the hook is waiting"),
            Self::Abort | Self::AbortAndCancel => answer
                .send(Err(HookAbort::new(ABORT_REASON)))
                .expect("the hook is waiting"),
        }
        if !matches!(self, Self::Abort) {
            handle.cancel();
        }
    }

    pub(in crate::agent::loop_agent::tests) fn assert_root(
        self,
        result: &Result<impl std::fmt::Debug, AgentError>,
        slot: Slot,
        depth: u32,
    ) {
        if matches!(self, Self::Abort) || (matches!(self, Self::AbortAndCancel) && depth == 0) {
            assert!(
                matches!(result, Err(AgentError::HookAborted { hook, reason })
                    if hook == slot.name() && reason == ABORT_REASON),
                "{result:?}"
            );
        } else {
            Outcome::Cancelled.assert(result);
        }
    }
}

#[rstest]
#[case::pending_request(Slot::Request, Settlement::CancelPending)]
#[case::ready_request_abort(Slot::Request, Settlement::AbortAndCancel)]
#[case::pending_response(Slot::Response, Settlement::CancelPending)]
#[case::ready_response_abort(Slot::Response, Settlement::AbortAndCancel)]
#[tokio::test(flavor = "current_thread")]
async fn root_hook_readiness_wins_only_when_an_answer_is_ready(
    #[case] slot: Slot,
    #[case] settlement: Settlement,
) {
    let (hooks, answer) = GatedHooks::gating_observer(slot, LlmCallKind::Turn, 0);
    let transport = scripted(vec![text_response("provider reply")]);
    let sink = Arc::new(InMemorySink::new());
    let agent = Arc::new(
        agent_with_tools(transport.clone(), sink.clone(), vec![]).with_hooks(hooks.clone()),
    );

    let run = hooks.run(agent, request(), answer, settlement).await;

    settlement.assert_root(&run.result, slot, 0);
    assert_eq!(transport.prompts_seen().len(), slot.paid());
    assert!(
        turns(&run.transcript)
            .iter()
            .all(|entry| !entry.contains("provider reply"))
    );
    super::super::subagent::assert_paired_replies(&sink.snapshot(), slot.paid());
}

#[rstest]
#[case::request_cancel(Slot::Request, Settlement::CancelPending)]
#[case::request_abort(Slot::Request, Settlement::Abort)]
#[case::request_ready_abort_and_cancel(Slot::Request, Settlement::AbortAndCancel)]
#[case::response_cancel(Slot::Response, Settlement::CancelPending)]
#[case::response_abort(Slot::Response, Settlement::Abort)]
#[case::response_ready_abort_and_cancel(Slot::Response, Settlement::AbortAndCancel)]
#[tokio::test(flavor = "current_thread")]
async fn child_turn_hooks_settle_before_the_root_returns(
    #[case] slot: Slot,
    #[case] settlement: Settlement,
) {
    let (hooks, answer) = GatedHooks::gating_observer(slot, LlmCallKind::Turn, 1);
    let transport = child_script();
    let sink = Arc::new(InMemorySink::new());
    let agent = hooked_subagents(
        transport.clone(),
        sink.clone(),
        hooks.clone(),
        vec![("child", child_agent_config())],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 1;
    req.policy.max_subagent_depth = 1;
    req.policy.allow_context_writes = true;
    req.allowed_tools = vec!["subagent.child".into()];

    let run = hooks.run(agent, req, answer, settlement).await;

    settlement.assert_root(&run.result, slot, 1);
    let paid = 1 + slot.paid();
    assert_eq!(transport.prompts_seen().len(), paid);
    assert!(
        turns(&run.transcript)
            .iter()
            .all(|entry| !entry.contains("child done"))
    );
    let events = sink.snapshot();
    super::super::subagent::assert_paired_replies(&events, paid);
    super::super::subagent::assert_failed_descendants(&events, &["child"]);
}
