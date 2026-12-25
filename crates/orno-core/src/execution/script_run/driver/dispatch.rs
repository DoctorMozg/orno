//! Ready-call dispatch and live task spawning.

use std::sync::Arc;

use tokio::time::Instant;

use super::super::call::{AdmittedInput, AgentCancellation, AgentDispatch, CallOutput};
use super::super::custom_timing::{CompletedCall, CustomCompletion, CustomTiming};
use super::super::tape::Decision;
use super::super::{Divergence, End, InterruptStage, Running};
use super::admissions::PendingCall;
use super::{Driver, ReplayCursor};
use crate::agent::{AgentPublications, CancelSignal};
use crate::events::NodeFailure;
use crate::middleware::ResolvedMiddleware;
use crate::script::{HostCall, HostKind};

macro_rules! script_run_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::script_run", tracing::Level::DEBUG, $($tt)*)
    };
}

pub(super) struct CallStart {
    pub(super) running: Running,
    pub(super) decision: Decision,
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
            if let Some(replay) = &mut self.replay {
                match replay.commit_replay_queue(&self.env, &call.call, &call.admission) {
                    Ok(true) => continue,
                    Err(miss) => return Some(End::ReplayMiss(miss)),
                    Ok(false) => {},
                }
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
            .is_some_and(ReplayCursor::has_after_script_queue)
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
        if let Some(replay) = &mut self.replay {
            replay.match_custom_resume(&self.env, &call, &mut start);
        }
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
            return self.cancel_before_dispatch(call, &start).await;
        }
        if let Decision::Replay(line) = &start.decision {
            return self.replay_call_block(call, &start, line).await;
        }
        self.spawn_call(call, start);
        None
    }

    async fn cancel_before_dispatch(&mut self, call: HostCall, start: &CallStart) -> Option<End> {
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
        self.settle(&start.running, call, output, false).await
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
        if !self.is_offline_replay() && Instant::now() >= self.deadline_at {
            return Some(self.deadline_end(None));
        }
        None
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
