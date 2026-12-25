//! Run-owned lifecycle handle, cancellation forwarding, and lazy agent executor.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;

use crate::agent::CancelSignal;
use crate::error::NodeError;
use crate::node::{NodeExecutor, NodeRequest, NodeResponse};

use super::super::mcp_pool::{McpSessionPool, SHUTDOWN_GRACE};
use super::{DeferredMcpError, DeferredMcpIngredients, DeferredMcpRuntime, DeferredSlot};

/// Non-`Clone` run-owned lifecycle handle stored on [`super::super::PreparedRun`].
/// Dropping it immediately cancels any in-flight startup and drains any live pool.
pub(in crate::execution) struct DeferredMcpOwner {
    pub(super) runtime: Arc<DeferredMcpRuntime>,
}

impl DeferredMcpOwner {
    pub(in crate::execution) fn new(
        ingredients: DeferredMcpIngredients,
    ) -> (Self, Arc<DeferredMcpRuntime>) {
        let runtime = DeferredMcpRuntime::new(ingredients);
        (
            Self {
                runtime: Arc::clone(&runtime),
            },
            runtime,
        )
    }

    pub(in crate::execution) fn cancel_startup(&self, deadline: Option<Instant>) {
        self.runtime.cancel_startup(deadline);
    }

    pub(in crate::execution) fn arm_cancel_forward(
        &self,
        cancel: &CancelSignal,
    ) -> CancelForwardGuard {
        CancelForwardGuard::arm(cancel, Arc::clone(&self.runtime))
    }

    pub(in crate::execution) async fn drain(&mut self) {
        let deadline = Instant::now() + SHUTDOWN_GRACE;
        self.cancel_startup(Some(deadline));
        let (handle, immediate_pool) = self.take_drain_target();
        if let Some(pool) = immediate_pool {
            pool.shutdown_until(deadline).await;
            return;
        }
        let Some(mut handle) = handle else {
            return;
        };
        let completed = tokio::time::timeout_at(deadline, &mut handle).await.is_ok();
        if !completed {
            handle.abort();
            drop(handle.await);
        }
        let finished_pool = self.take_finished_pool_and_mark_drained();
        if let Some(pool) = finished_pool {
            if completed {
                pool.shutdown_until(deadline).await;
            } else {
                drop(pool);
            }
        }
    }

    fn take_drain_target(&self) -> (Option<JoinHandle<()>>, Option<McpSessionPool>) {
        let mut slot = self.runtime.lock_slot();
        match &mut *slot {
            DeferredSlot::Idle(_) => {
                *slot = DeferredSlot::Drained;
                (None, None)
            },
            DeferredSlot::Starting { handle, .. } => (handle.take(), None),
            DeferredSlot::Finished { pool, .. } => {
                let pool = pool.take();
                *slot = DeferredSlot::Drained;
                (None, pool)
            },
            DeferredSlot::Drained => (None, None),
        }
    }

    fn take_finished_pool_and_mark_drained(&self) -> Option<McpSessionPool> {
        let mut slot = self.runtime.lock_slot();
        let pool = match &mut *slot {
            DeferredSlot::Finished { pool, .. } => pool.take(),
            _ => None,
        };
        *slot = DeferredSlot::Drained;
        pool
    }
}

impl Drop for DeferredMcpOwner {
    fn drop(&mut self) {
        self.runtime.cancel_startup(None);
        let pool = self.take_finished_pool_and_mark_drained();
        if let Some(pool) = pool {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    pool.shutdown().await;
                });
            } else {
                drop(pool);
            }
        }
    }
}

/// Forwards a run-level [`CancelSignal`] into [`DeferredMcpRuntime::cancel_startup`]
/// while `run_deferred` executes, aborting the forwarding task on drop.
pub(in crate::execution) struct CancelForwardGuard {
    abort: Option<AbortHandle>,
    runtime: Option<Arc<DeferredMcpRuntime>>,
}

impl CancelForwardGuard {
    fn arm(cancel: &CancelSignal, runtime: Arc<DeferredMcpRuntime>) -> Self {
        *runtime.lock_run_cancel() = Some(cancel.clone());
        if cancel.is_cancelled() {
            runtime.cancel_startup(None);
            return Self {
                abort: None,
                runtime: Some(runtime),
            };
        }
        let signal = cancel.clone();
        let rt = Arc::clone(&runtime);
        let task = tokio::spawn(async move {
            signal.cancelled().await;
            rt.cancel_startup(None);
        });
        Self {
            abort: Some(task.abort_handle()),
            runtime: Some(runtime),
        }
    }

    pub(in crate::execution) fn inert() -> Self {
        Self {
            abort: None,
            runtime: None,
        }
    }
}

impl Drop for CancelForwardGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.abort.take() {
            handle.abort();
        }
        if let Some(runtime) = self.runtime.take() {
            let was_cancelled = runtime
                .lock_run_cancel()
                .take()
                .is_some_and(|signal| signal.is_cancelled());
            if was_cancelled {
                runtime.cancel_startup(None);
            }
        }
    }
}

/// Registered under `"agent"` on deferred-MCP resume runs; lazily initializes
/// MCP servers and the underlying [`crate::node::AgentExecutor`] on the first live agent call.
pub(in crate::execution) struct DeferredMcpAgentExecutor {
    runtime: Arc<DeferredMcpRuntime>,
}

impl DeferredMcpAgentExecutor {
    pub(in crate::execution) fn new(runtime: Arc<DeferredMcpRuntime>) -> Self {
        Self { runtime }
    }
}

#[async_trait]
impl NodeExecutor for DeferredMcpAgentExecutor {
    async fn execute(
        &self,
        run_id: &str,
        node_id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Agent(mut agent_node) = req else {
            return Err(NodeError::Execution {
                id: node_id.to_owned(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "DeferredMcpAgentExecutor received non-agent NodeRequest",
                )
                .into(),
            });
        };
        let initialized = self
            .runtime
            .ensure_initialized(agent_node.controls.cancel.as_ref())
            .await
            .map_err(|err| err.into_node_error(node_id))?;
        if agent_node
            .controls
            .cancel
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
            || self.runtime.is_run_cancelled()
        {
            return Err(DeferredMcpError::Cancelled.into_node_error(node_id));
        }
        if let Some(tools) = initialized.expanded_allowed_tools.get(&agent_node.agent) {
            agent_node.allowed_tools.clone_from(tools);
        }
        initialized
            .executor
            .execute(run_id, node_id, NodeRequest::Agent(agent_node))
            .await
    }
}
