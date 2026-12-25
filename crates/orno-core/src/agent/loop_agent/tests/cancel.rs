//! Embedder cancellation through `AgentRequest.cancel`: what a cancelled call
//! leaves in the transcript and the event stream, and that it can be resumed.

mod delegation;
mod descendants;
mod root;

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::subagent::{agent_with_subagents, child_agent_config};
use crate::agent::{
    Agent, AgentRun, CancelHandle, HookAbort, HookContext, INTERRUPTED_TOOL_RESULT, LoopHooks,
    cancel_pair,
};
use crate::error::{AgentError, LlmError, ToolError};
use crate::events::{Event, InMemorySink, LlmFailure};
use crate::llm::{
    LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, PreparedCompletion,
};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::test_support::agent::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
    tool_calls_response,
};
use crate::test_support::agent::{ResultLog, turns};
use crate::tool::{ToolEffect, ToolHandler, ToolInvocation};

/// Generous bound so a loop that ignores cancellation fails instead of hanging.
const DEADLINE: Duration = Duration::from_secs(10);

/// Sets its flag when the future holding it is dropped.
struct DropFlag<'a>(&'a AtomicBool);

impl Drop for DropFlag<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Tool that parks forever once invoked, like a handler awaiting a human gate.
#[derive(Default)]
struct ParkedTool {
    started: Notify,
    invocations: AtomicUsize,
    dropped: AtomicBool,
}

impl ParkedTool {
    fn invocations(&self) -> usize {
        self.invocations.load(Ordering::SeqCst)
    }

    fn was_dropped(&self) -> bool {
        self.dropped.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ToolHandler for ParkedTool {
    fn name(&self) -> &str {
        "ParkedTool"
    }
    fn description(&self) -> &str {
        "Waits until cancelled."
    }
    fn schema(&self) -> Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        let _flag = DropFlag(&self.dropped);
        self.started.notify_one();
        std::future::pending().await
    }
}

fn interrupted(call_id: &str) -> String {
    format!("result {call_id}: {INTERRUPTED_TOOL_RESULT}")
}

fn assert_cancelled(result: &Result<impl std::fmt::Debug, AgentError>) {
    assert!(matches!(result, Err(AgentError::Cancelled)), "{result:?}");
}

/// Drives `run` and cancels once `started` fires; fails if the run outlives `DEADLINE`.
async fn cancel_once_started<F>(run: F, started: &Notify, handle: CancelHandle) -> F::Output
where
    F: Future,
    F::Output: std::fmt::Debug,
{
    let drive = async {
        tokio::pin!(run);
        tokio::select! {
            output = &mut run => panic!("the run ended before the parked step started: {output:?}"),
            () = started.notified() => {},
        }
        handle.cancel();
        run.await
    };
    tokio::time::timeout(DEADLINE, drive)
        .await
        .expect("the run must park and then end on cancel within DEADLINE")
}

struct ParkedDescendantTransport {
    ancestors: RecordingScriptedTransport,
    entered: Notify,
    dropped: AtomicBool,
}

#[async_trait]
impl LlmTransport for ParkedDescendantTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        if req.system.as_deref() != Some("parked leaf") {
            return self.ancestors.complete(req).await;
        }
        let _drop = DropFlag(&self.dropped);
        self.entered.notify_one();
        std::future::pending().await
    }
}
