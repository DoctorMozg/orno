//! Deferred MCP activation for `--resume` runs.
//!
//! Delays MCP server startup until the first live agent call after a tape miss,
//! coalescing concurrent callers onto one run-owned initialization task and
//! bounding teardown to a single `SHUTDOWN_GRACE` deadline.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use tokio::sync::watch;
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;

use crate::agent::CancelSignal;
use crate::agent::loop_agent::LoopHooks;
use crate::error::{AgentError, NodeError};
use crate::llm::LlmTransport;
use crate::node::{AgentExecutor, NodeExecutor, NodeRequest, NodeResponse};
use crate::pipeline::PipelineSpec;
use crate::tool::ToolHandler;

use super::mcp_pool::{
    McpSessionConfig, McpSessionPool, McpSessionStartError, McpStartupCancel, SHUTDOWN_GRACE,
};
use super::run_builder::{BuildLoopAgentArgs, build_agent_executor};

/// Validated inputs held until the first live agent call triggers MCP startup.
pub(super) struct DeferredMcpIngredients {
    pub(super) spec: PipelineSpec,
    pub(super) mcp_config: McpSessionConfig,
    pub(super) transport: Arc<dyn LlmTransport>,
    pub(super) builtin_tools: Vec<Arc<dyn ToolHandler>>,
    pub(super) run_deadline: Option<std::time::Instant>,
    pub(super) hooks: Option<Arc<dyn LoopHooks>>,
}

struct InitializedMcpAgent {
    executor: Arc<AgentExecutor>,
    expanded_allowed_tools: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Debug, thiserror::Error)]
enum DeferredMcpError {
    #[error("MCP session startup cancelled")]
    Cancelled,
    #[error("{message}")]
    Server { message: String },
}

impl DeferredMcpError {
    fn into_node_error(self, node_id: &str) -> NodeError {
        match self {
            Self::Cancelled => NodeError::Execution {
                id: node_id.to_owned(),
                source: Box::new(AgentError::Cancelled),
            },
            Self::Server { message } => NodeError::Execution {
                id: "mcp".to_owned(),
                source: Box::new(Self::Server { message }),
            },
        }
    }
}

type InitOutcome = Result<Arc<InitializedMcpAgent>, DeferredMcpError>;

enum DeferredSlot {
    Idle(Option<Box<DeferredMcpIngredients>>),
    Starting {
        handle: Option<JoinHandle<()>>,
        done_rx: watch::Receiver<Option<InitOutcome>>,
    },
    Finished {
        result: InitOutcome,
        pool: Option<McpSessionPool>,
    },
    Drained,
}

/// Shared state for lazy MCP startup across [`DeferredMcpOwner`], the spawned
/// initialization task, and [`DeferredMcpAgentExecutor`].
pub(super) struct DeferredMcpRuntime {
    slot: Mutex<DeferredSlot>,
    cancel_tx: watch::Sender<McpStartupCancel>,
    cancel_rx: watch::Receiver<McpStartupCancel>,
    run_cancel: Mutex<Option<CancelSignal>>,
}

impl DeferredMcpRuntime {
    fn new(ingredients: DeferredMcpIngredients) -> Arc<Self> {
        let (cancel_tx, cancel_rx) = watch::channel(McpStartupCancel::Active);
        Arc::new(Self {
            slot: Mutex::new(DeferredSlot::Idle(Some(Box::new(ingredients)))),
            cancel_tx,
            cancel_rx,
            run_cancel: Mutex::new(None),
        })
    }

    fn lock_run_cancel(&self) -> MutexGuard<'_, Option<CancelSignal>> {
        self.run_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn cancel_startup(&self, deadline: Option<Instant>) {
        self.cancel_tx.send_if_modified(|state| match *state {
            McpStartupCancel::Active => {
                *state = McpStartupCancel::Cancelled(deadline);
                true
            },
            McpStartupCancel::Cancelled(None) if deadline.is_some() => {
                *state = McpStartupCancel::Cancelled(deadline);
                true
            },
            McpStartupCancel::Cancelled(Some(current))
                if deadline.is_some_and(|limit| limit < current) =>
            {
                *state = McpStartupCancel::Cancelled(deadline);
                true
            },
            McpStartupCancel::Cancelled(_) => false,
        });
    }

    fn is_run_cancelled(&self) -> bool {
        !matches!(*self.cancel_rx.borrow(), McpStartupCancel::Active)
            || self
                .lock_run_cancel()
                .as_ref()
                .is_some_and(CancelSignal::is_cancelled)
    }

    fn cancel_deadline(&self) -> Option<Instant> {
        match *self.cancel_rx.borrow() {
            McpStartupCancel::Cancelled(deadline) => deadline,
            McpStartupCancel::Active => None,
        }
    }

    async fn wait_run_cancelled(&self) {
        let mut rx = self.cancel_rx.clone();
        let run_sig = self.lock_run_cancel().clone();
        let wait_watch = async move {
            drop(
                rx.wait_for(|state| !matches!(state, McpStartupCancel::Active))
                    .await,
            );
        };
        let wait_signal = async move {
            match run_sig {
                Some(sig) => sig.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            biased;
            () = wait_signal => {},
            () = wait_watch => {},
        }
    }

    fn lock_slot(&self) -> MutexGuard<'_, DeferredSlot> {
        self.slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn ensure_initialized(
        self: &Arc<Self>,
        call_cancel: Option<&CancelSignal>,
    ) -> InitOutcome {
        if call_cancel.is_some_and(CancelSignal::is_cancelled) || self.is_run_cancelled() {
            return Err(DeferredMcpError::Cancelled);
        }
        let mut done_rx = {
            let mut slot = self.lock_slot();
            match &mut *slot {
                DeferredSlot::Idle(ingredients) => {
                    if self.is_run_cancelled() {
                        return Err(DeferredMcpError::Cancelled);
                    }
                    let Some(ingredients) = ingredients.take() else {
                        return Err(DeferredMcpError::Cancelled);
                    };
                    let (done_tx, done_rx) = watch::channel(None);
                    let runtime = Arc::clone(self);
                    let handle = tokio::spawn(async move {
                        runtime.run_init(*ingredients, done_tx).await;
                    });
                    *slot = DeferredSlot::Starting {
                        handle: Some(handle),
                        done_rx: done_rx.clone(),
                    };
                    done_rx
                },
                DeferredSlot::Starting { done_rx, .. } => done_rx.clone(),
                DeferredSlot::Finished { result, .. } => {
                    if call_cancel.is_some_and(CancelSignal::is_cancelled)
                        || self.is_run_cancelled()
                    {
                        return Err(DeferredMcpError::Cancelled);
                    }
                    return result.clone();
                },
                DeferredSlot::Drained => return Err(DeferredMcpError::Cancelled),
            }
        };
        self.await_init(&mut done_rx, call_cancel).await
    }

    async fn await_init(
        &self,
        done_rx: &mut watch::Receiver<Option<InitOutcome>>,
        call_cancel: Option<&CancelSignal>,
    ) -> InitOutcome {
        let call_cancelled = async {
            match call_cancel {
                Some(signal) => signal.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(call_cancelled);
        loop {
            if call_cancel.is_some_and(CancelSignal::is_cancelled) || self.is_run_cancelled() {
                return Err(DeferredMcpError::Cancelled);
            }
            if let Some(outcome) = done_rx.borrow().clone() {
                return outcome;
            }
            tokio::select! {
                biased;
                () = &mut call_cancelled => return Err(DeferredMcpError::Cancelled),
                () = self.wait_run_cancelled() => return Err(DeferredMcpError::Cancelled),
                changed = done_rx.changed() => {
                    if changed.is_err() {
                        return Err(DeferredMcpError::Server {
                            message: "deferred MCP initialization terminated unexpectedly"
                                .to_owned(),
                        });
                    }
                },
            }
        }
    }

    async fn run_init(
        self: Arc<Self>,
        mut ingredients: DeferredMcpIngredients,
        done_tx: watch::Sender<Option<InitOutcome>>,
    ) {
        let sink = Arc::clone(&ingredients.mcp_config.sink);
        let redactor = Arc::clone(&ingredients.mcp_config.redactor);
        let body_excerpt_max_bytes = ingredients.mcp_config.body_excerpt_max_bytes;
        let start_result = McpSessionPool::start_with_cancel_watch(
            &mut ingredients.spec,
            ingredients.mcp_config,
            self.cancel_rx.clone(),
        )
        .await;
        match start_result {
            Ok(mut pool) => {
                ingredients.builtin_tools.extend(pool.take_tool_handlers());
                let expanded_allowed_tools = ingredients
                    .spec
                    .agents
                    .iter()
                    .map(|(name, cfg)| (name.clone(), cfg.allowed_tools.clone()))
                    .collect();
                let executor = Arc::new(build_agent_executor(BuildLoopAgentArgs {
                    transport: ingredients.transport,
                    builtin_tools: ingredients.builtin_tools,
                    spec: &ingredients.spec,
                    sink,
                    redactor,
                    body_excerpt_max_bytes,
                    run_deadline: ingredients.run_deadline,
                    hooks: ingredients.hooks,
                }));
                let initialized = Arc::new(InitializedMcpAgent {
                    executor,
                    expanded_allowed_tools,
                });
                self.finish_init_ok(initialized, pool, &done_tx).await;
            },
            Err(McpSessionStartError::Cancelled) => {
                self.finish_init_err(DeferredMcpError::Cancelled, &done_tx);
            },
            Err(error @ McpSessionStartError::Server { .. }) => {
                let message = redactor
                    .redact(&crate::util::render_error_chain(&error))
                    .into_owned();
                self.finish_init_err(DeferredMcpError::Server { message }, &done_tx);
            },
        }
    }

    async fn finish_init_ok(
        &self,
        initialized: Arc<InitializedMcpAgent>,
        pool: McpSessionPool,
        done_tx: &watch::Sender<Option<InitOutcome>>,
    ) {
        let inline_drain = {
            let mut slot = self.lock_slot();
            match &*slot {
                DeferredSlot::Drained => {
                    done_tx.send_replace(Some(Err(DeferredMcpError::Cancelled)));
                    Some((pool, self.cancel_deadline()))
                },
                _ if self.is_run_cancelled() => {
                    // Transfer the pool into `Finished` so `DeferredMcpOwner::drain()`
                    // shuts it down synchronously under the shared teardown deadline.
                    *slot = DeferredSlot::Finished {
                        result: Err(DeferredMcpError::Cancelled),
                        pool: Some(pool),
                    };
                    done_tx.send_replace(Some(Err(DeferredMcpError::Cancelled)));
                    None
                },
                _ => {
                    let outcome = Ok(initialized);
                    *slot = DeferredSlot::Finished {
                        result: outcome.clone(),
                        pool: Some(pool),
                    };
                    done_tx.send_replace(Some(outcome));
                    None
                },
            }
        };
        if let Some((pool, deadline)) = inline_drain {
            match deadline {
                Some(limit) => pool.shutdown_until(limit).await,
                None => pool.shutdown().await,
            }
        }
    }

    fn finish_init_err(&self, err: DeferredMcpError, done_tx: &watch::Sender<Option<InitOutcome>>) {
        let mut slot = self.lock_slot();
        let outcome = Err(err);
        if !matches!(*slot, DeferredSlot::Drained) {
            *slot = DeferredSlot::Finished {
                result: outcome.clone(),
                pool: None,
            };
        }
        done_tx.send_replace(Some(outcome));
    }
}

/// Non-`Clone` run-owned lifecycle handle stored on [`super::PreparedRun`].
/// Dropping it immediately cancels any in-flight startup and drains any live pool.
pub(super) struct DeferredMcpOwner {
    runtime: Arc<DeferredMcpRuntime>,
}

impl DeferredMcpOwner {
    pub(super) fn new(ingredients: DeferredMcpIngredients) -> (Self, Arc<DeferredMcpRuntime>) {
        let runtime = DeferredMcpRuntime::new(ingredients);
        (
            Self {
                runtime: Arc::clone(&runtime),
            },
            runtime,
        )
    }

    pub(super) fn cancel_startup(&self, deadline: Option<Instant>) {
        self.runtime.cancel_startup(deadline);
    }

    pub(super) fn arm_cancel_forward(&self, cancel: &CancelSignal) -> CancelForwardGuard {
        CancelForwardGuard::arm(cancel, Arc::clone(&self.runtime))
    }

    pub(super) async fn drain(&mut self) {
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
pub(super) struct CancelForwardGuard {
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

    pub(super) fn inert() -> Self {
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
/// MCP servers and the underlying [`AgentExecutor`] on the first live agent call.
pub(super) struct DeferredMcpAgentExecutor {
    runtime: Arc<DeferredMcpRuntime>,
}

impl DeferredMcpAgentExecutor {
    pub(super) fn new(runtime: Arc<DeferredMcpRuntime>) -> Self {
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

#[cfg(test)]
mod tests;
