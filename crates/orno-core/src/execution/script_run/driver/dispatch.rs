//! Ready-call dispatch, custom resume checks, call-block replay, and task spawning.

use std::sync::Arc;

use tokio::time::Instant;

use super::super::call::{self, AdmittedInput, AgentCancellation, AgentDispatch, CallOutput};
use super::super::custom_timing::{CompletedCall, CustomCompletion, CustomTiming};
use super::super::tape::{CallLine, CallResult, Decision};
use super::super::{
    Divergence, End, InterruptStage, ReplayTape, Running, TerminalOutcome, custom_tape_key,
};
use super::Driver;
use super::admissions::PendingCall;
use crate::agent::{AgentPublications, CancelSignal};
use crate::events::NodeFailure;
use crate::middleware::ResolvedMiddleware;
use crate::script::{HostCall, HostKind};

macro_rules! script_run_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::script_run", tracing::Level::DEBUG, $($tt)*)
    };
}

pub(in crate::execution::script_run) struct CallStart {
    pub(in crate::execution::script_run) running: Running,
    pub(in crate::execution::script_run) decision: Decision,
    pub(super) policy: ResolvedMiddleware,
    pub(super) prepared_input: Option<Result<AdmittedInput, NodeFailure>>,
    pub(super) identity_blocked: bool,
    pub(super) legacy_line_order: Option<usize>,
}

impl Driver<'_> {
    /// Start queued calls in JS call order. Legacy and resume hits settle as
    /// call blocks, while strict replay can use the recording's publications.
    pub(in crate::execution::script_run) async fn start_ready(&mut self) -> Option<End> {
        if let Some(end) = self.replay_ready().await {
            return Some(end);
        }
        while self.tasks.len() + self.settlements.pending.len() < self.max_parallel
            && let Some((_, call)) = self.pending.by_id.pop_first()
        {
            match self.commit_replay_queue(&call.call, &call.admission) {
                Ok(true) => continue,
                Err(miss) => return Some(End::ReplayMiss(miss)),
                Ok(false) => {},
            }
            if let Some(end) = self.start_call(call).await {
                return Some(end);
            }
        }
        None
    }

    pub(super) async fn start_call(&mut self, pending: PendingCall) -> Option<End> {
        let kind = pending.call.kind;
        let pending = if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            Some(pending)
        } else {
            self.refresh_pending_call(pending)
        };
        // A rejected custom call still stops the FIFO if the deadline is due.
        if let Some(end) = self.custom_wall_clock(kind) {
            return Some(end);
        }
        let PendingCall {
            call,
            admission,
            cancel_watch,
        } = pending?;
        if let Some(watch) = &cancel_watch {
            watch.abort();
        }
        let mut start = match self.prepare_admitted_call(&call, admission, None) {
            Ok(start) => start,
            Err(miss) => return Some(End::ReplayMiss(miss)),
        };
        if start.identity_blocked {
            // Cleanup must honor this refusal even if its task is cancelled before it runs.
            self.retain_refused_worktree(&call, Some(&NodeFailure::PrivacyBlocked));
        }
        self.start_node(&start.running).await;
        self.match_custom_resume(&call, &mut start);
        if let Some(end) = self.live_dispatch_cutoff() {
            self.stage_undispatched(start, &end);
            return Some(end);
        }
        if cancel_watch.is_some()
            && call
                .controls
                .cancel
                .as_ref()
                .is_some_and(CancelSignal::is_cancelled)
        {
            script_run_debug!(node.id = %start.running.node_id, "agent call cancelled before dispatch");
            let output = if start.identity_blocked {
                CallOutput::rejected(NodeFailure::PrivacyBlocked)
            } else {
                let rejected = CallOutput::rejected(NodeFailure::Cancelled {
                    reason: "cancelled by the embedder".to_string(),
                });
                self.env.protect_settlement(&call, rejected, &start.policy)
            };
            self.diverge(Divergence::Synthesized);
            return self.settle(&start.running, call, output, false).await;
        }
        if let Decision::Replay(line) = &start.decision {
            return self.replay_call_block(call, &start, line).await;
        }
        self.spawn_call(call, start);
        None
    }

    fn stage_undispatched(&mut self, start: CallStart, end: &End) {
        let failure = if start.identity_blocked {
            NodeFailure::PrivacyBlocked
        } else {
            NodeFailure::Cancelled {
                reason: end.reason(),
            }
        };
        self.undispatched = Some(Box::new((start.running, failure)));
    }

    fn live_dispatch_cutoff(&mut self) -> Option<End> {
        if self.cancel.as_ref().is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return Some(End::Interrupted(InterruptStage::DuringScript));
        }
        if !self.replay.as_ref().is_some_and(ReplayTape::is_offline)
            && Instant::now() >= self.deadline_at
        {
            return Some(self.deadline_end(None));
        }
        None
    }

    fn match_custom_resume(&mut self, call: &HostCall, start: &mut CallStart) {
        if call.kind != HostKind::Custom || start.identity_blocked {
            return;
        }
        let Some(tape) = self.replay.as_mut().filter(|tape| tape.resumes_calls()) else {
            return;
        };
        let running = &mut start.running;
        // Publishing the start can let other calls register secrets.
        let key = self
            .env
            .admit_custom_input(call, &start.policy)
            .ok()
            .map(|input| {
                custom_tape_key(&running.request_hash, call::custom_input_hash_of(&input))
            });
        start.decision = tape.decide_custom(
            &running.node_id,
            &running.request_hash,
            key.as_deref(),
            None,
        );
        if let Decision::Replay(line) = &start.decision {
            running.request_hash.clone_from(&line.entry.request_hash);
        }
        script_run_debug!(
            node.id = %running.node_id,
            replayed = matches!(start.decision, Decision::Replay(_)),
            "checked custom resume"
        );
    }

    async fn replay_call_block(
        &mut self,
        call: HostCall,
        start: &CallStart,
        line: &CallLine,
    ) -> Option<End> {
        let entry = &line.entry;
        if matches!(entry.result, CallResult::Unsettled)
            && self
                .replay
                .as_ref()
                .is_some_and(ReplayTape::is_legacy_single_reply_queue)
        {
            self.legacy_cutoffs.push((
                start.legacy_line_order.unwrap_or(usize::MAX),
                start.running.clone(),
                Box::new(line.clone()),
            ));
            return None;
        }
        if matches!(
            entry.result,
            CallResult::Unsettled
                | CallResult::BudgetExceeded { .. }
                | CallResult::ProtocolFailure { .. }
        ) {
            self.env.replay(entry).await;
            self.finish_unsettled(
                &start.running,
                TerminalOutcome {
                    failure: entry.failure.as_ref(),
                    succeeded_before_refusal: line.terminal_succeeded,
                },
                entry.result.clone(),
                entry.usage,
            )
            .await;
            return self.unsettled_replay_end(&entry.result);
        }
        let prepared = if call.kind == HostKind::Custom
            && !start.identity_blocked
            && self.replay.as_ref().is_some_and(|tape| !tape.is_offline())
        {
            self.env.resume_custom(&call, entry, &start.policy)
        } else {
            CallOutput::from_entry(entry).map(|output| (output, true))
        };
        let Some((output, replay_events)) = prepared else {
            return Some(End::Internal(
                "call-block replay has no recorded reply".into(),
            ));
        };
        if replay_events {
            self.env.replay(entry).await;
        } else {
            self.env.replay_charge(output.usage);
        }
        self.settle(&start.running, call, output, line.terminal_succeeded)
            .await
    }

    fn unsettled_replay_end(&self, result: &CallResult) -> Option<End> {
        if self.replays_during_script_interruption() {
            return None;
        }
        match result {
            CallResult::BudgetExceeded { budget_kind } => Some(End::Breach(*budget_kind)),
            CallResult::ProtocolFailure { message } => Some(End::ProtocolFailure(message.clone())),
            _ => None,
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "executor completion stays within one task"
    )]
    fn spawn_call(&mut self, call: HostCall, start: CallStart) {
        let mut running = start.running;
        let env = Arc::clone(&self.env);
        let custom = call.kind == HostKind::Custom;
        let timing = (custom && !start.identity_blocked)
            .then(|| CustomTiming::start(call.custom_timeout(), self.deadline_at));
        running.custom_timing = timing;
        let call_budget = running.call_budget.clone();
        let agent = call.kind == HostKind::Agent && !start.identity_blocked;
        let cutoff = self.agent_cutoff.subscribe();
        let dispatch = wait_for_dispatch(self.cancel.clone(), self.deadline_at);
        let handle = self.tasks.spawn(async move {
            let mut custom_input_hash = None;
            let cancellation = agent.then(|| AgentCancellation::new(cutoff));
            let execute = async {
                dispatch.await;
                if start.identity_blocked {
                    CallOutput::rejected(NodeFailure::PrivacyBlocked)
                } else {
                    env.execute(
                        &call,
                        &start.policy,
                        AgentDispatch {
                            input: start.prepared_input,
                            budget: call_budget,
                            cancellation: cancellation.as_ref(),
                        },
                        &mut custom_input_hash,
                    )
                    .await
                }
            };
            let mut publications = AgentPublications::default();
            let (output, custom_timeout_elapsed) = if let Some(cancellation) = &cancellation {
                let (output, pending) =
                    Box::pin(cancellation.run(execute, call.controls.cancel.as_ref())).await;
                publications = pending;
                (output, None)
            } else if let Some(timing) = timing {
                match timing.execute(execute).await {
                    Ok(Ok(output)) => (output, None),
                    Ok(Err(elapsed)) => {
                        custom_input_hash = None;
                        (CallOutput::rejected(timing.failure()), Some(elapsed))
                    },
                    Err(failure) => (env.custom_panic_output(failure), None),
                }
            } else {
                (execute.await, None)
            };
            CompletedCall {
                call,
                output,
                custom: custom.then_some(CustomCompletion {
                    timeout_elapsed: custom_timeout_elapsed,
                    input_hash: custom_input_hash,
                }),
                publications,
            }
        });
        running.abort_on_cutoff = (!agent).then(|| handle.clone());
        self.running.insert(handle.id(), running);
    }
}

async fn wait_for_dispatch(cancel: Option<CancelSignal>, deadline: Instant) {
    if cancel.as_ref().is_some_and(CancelSignal::is_cancelled) || Instant::now() >= deadline {
        // The driver stops the call and publishes its terminal event.
        std::future::pending::<()>().await;
    }
}
