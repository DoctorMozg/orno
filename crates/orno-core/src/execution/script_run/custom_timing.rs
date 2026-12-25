//! Per-call deadline execution and completion records for custom host calls.

use std::future::{Future, poll_fn};
use std::task::Poll;
use std::time::Duration;

use tokio::time::Instant;

use super::call::{CallOutput, catch_custom_unwind};
use crate::agent::AgentPublications;
use crate::events::NodeFailure;
use crate::script::HostCall;

#[derive(Clone, Copy)]
pub(super) struct CustomTiming {
    pub(super) started_at: Instant,
    pub(super) limit: Duration,
    deadline_at: Instant,
    per_call: bool,
}

impl CustomTiming {
    pub(super) fn start(timeout: Option<Duration>, run_deadline: Instant) -> Self {
        let started_at = Instant::now();
        let remaining = run_deadline.saturating_duration_since(started_at);
        let per_call_limit = timeout.filter(|timeout| *timeout < remaining);
        let limit = per_call_limit.unwrap_or(remaining);
        Self {
            started_at,
            limit,
            deadline_at: started_at + limit,
            per_call: per_call_limit.is_some(),
        }
    }

    pub(super) async fn execute<T>(
        self,
        execute: impl Future<Output = T>,
    ) -> Result<Result<T, Duration>, NodeFailure> {
        let mut execute = Box::pin(execute);
        let expired = || {
            let now = Instant::now();
            (now >= self.deadline_at).then_some(now - self.started_at)
        };
        let completion = poll_fn(|cx| {
            if let Some(elapsed) = expired() {
                return Poll::Ready(Ok(Err(elapsed)));
            }
            let response = match catch_custom_unwind(|| execute.as_mut().poll(cx)) {
                Ok(response) => response,
                Err(failure) => return Poll::Ready(Err(failure)),
            };
            // An executor can cross the deadline within a single poll.
            if let Some(elapsed) = expired() {
                return Poll::Ready(Ok(Err(elapsed)));
            }
            response.map(|value| Ok(Ok(value)))
        });

        // The driver aborts still-pending work when the run deadline wins.
        let result = if self.per_call {
            let expiry = async {
                tokio::time::sleep_until(self.deadline_at).await;
                self.started_at.elapsed()
            };
            tokio::select! {
                biased;
                elapsed = expiry => Ok(Err(elapsed)),
                completion = completion => completion,
            }
        } else {
            completion.await
        };
        // A poll panic or timer win can leave executor-owned state to drop here.
        catch_custom_unwind(|| drop(execute))?;
        result
    }

    pub(super) fn failure(self) -> NodeFailure {
        NodeFailure::TimedOut {
            limit_secs: self.limit.as_secs(),
            stderr_tail: None,
        }
    }
}

pub(super) struct CompletedCall {
    pub(super) call: HostCall,
    pub(super) output: CallOutput,
    pub(super) custom: Option<CustomCompletion>,
    pub(super) publications: AgentPublications,
}

pub(super) struct CustomCompletion {
    pub(super) timeout_elapsed: Option<Duration>,
    pub(super) input_hash: Option<blake3::Hash>,
}
