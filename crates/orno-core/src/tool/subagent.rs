//! `Subagent` tool — delegate a sub-task to a child agent loop.
//! One handler instance is registered per
//! `subagent.<child-agent-name>` entry in the parent agent's
//! `allowed_tools` list. `invoke` recursively dispatches back into the
//! shared [`Agent`] with a child [`AgentRequest`] carrying the
//! child's own provider / model / policy / `allowed_tools` and a depth
//! counter `caller_depth + 1`.
//!
//! The handler holds a `Weak<dyn Agent>` back-pointer to break the
//! `Arc` cycle (`LoopAgent` → tools → `SubagentHandler` → `LoopAgent`).
//! The weak ref is upgraded per call; failure to upgrade means the
//! parent was dropped mid-dispatch, which is a caller bug — we surface
//! it as a `ToolError::Invocation` rather than panicking.
//!
//! Depth enforcement lives in `LoopAgent` (where policy lives), not
//! here — the handler is a single-purpose dispatcher. A parent that
//! gates a subagent call on `max_subagent_depth` (the remaining levels of
//! delegation; a call is allowed while it is >= 1) emits
//! `Event::SubagentDepthExceeded` and never reaches
//! [`SubagentHandler::invoke`].

use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Instant;

use async_trait::async_trait;
use serde_json::{Value, json};
use tracing::{debug, instrument, warn};

#[cfg(feature = "script")]
use super::CutOffCause;
#[cfg(not(feature = "script"))]
use super::callback::CutOffCause;
use super::fs_util::run_blocking;
use super::{CallbackFailure, ToolEffect, ToolEffects, ToolHandler, ToolInvocation, ToolOutput};
use crate::agent::output_schema::OutputSchema;
use crate::agent::{
    Agent, AgentOutput, AgentPublications, AgentRequest, CancelSignal, finish_delegation,
};
use crate::error::{AgentError, ToolError};
use crate::events::redactor::Keep;
use crate::events::{Event, EventSink, truncate_excerpt};
use crate::execution::render_error_chain;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};
use crate::pipeline::{AgentConfig, AgentPolicy, RetryPolicy, Root, RootMode};
use crate::sandbox::overlaps_ro_root;

const SUBAGENT_DIAGNOSTIC_BYTES: usize = 2048;

/// Dispatches a named agent as a tool and records the child's lifecycle.
#[derive(Clone)]
pub struct SubagentHandler {
    /// declared tool name, e.g. `subagent.contributor_vibes`. This
    /// is what `ToolHandler::name()` returns and what appears in a
    /// parent agent's `allowed_tools` list. `LoopAgent` translates to
    /// the wire-safe form (dots → underscores) when presenting the
    /// tool schema to the LLM.
    tool_name: String,
    /// Name of the child agent — the key in `Pipeline.agents` this
    /// handler delegates to. Carried separately from `tool_name` so
    /// `Event::SubagentStarted / Completed / Failed` can surface the
    /// raw agent identifier without re-parsing the dotted form.
    child_agent_name: String,
    /// Configuration the child loop runs under. Cloned from
    /// `Pipeline.agents.<child>` at pipeline-load time; the handler
    /// owns its copy so a mid-run pipeline mutation cannot change
    /// the child's policy.
    child_config: AgentConfig,
    child_middleware: Arc<ResolvedMiddleware>,
    /// Retry policy of the child's LLM calls; [`Self::with_retry`] sets the plan-resolved one.
    child_retry: RetryPolicy,
    /// Run's wall-clock end, capping the child's LLM retry waits; set by [`Self::with_run_deadline`].
    run_deadline: Option<Instant>,
    /// Effect class derived once from `child_config.policy` at
    /// construction. Pipeline-load compose-down already guarantees
    /// child.policy ≤ parent.policy on both axes, so returning the
    /// child's declared effect — rather than a conservative
    /// `MutationsAndNetwork` union — lets a read-only parent
    /// legitimately delegate to a read-only child.
    declared_effect: ToolEffect,
    /// Weak back-pointer to the parent [`Agent`]. Upgraded per
    /// call. Using `Weak` — rather than `Arc` — breaks the cycle that
    /// would otherwise leak `LoopAgent` forever (the parent's `tools`
    /// vector keeps an `Arc<SubagentHandler>` alive, and an `Arc`
    /// back-pointer would complete the cycle).
    parent: Weak<dyn Agent>,
    /// Shared sink used to emit `Subagent*` lifecycle events so the
    /// parent's audit trail records the child's dispatch without
    /// requiring the child's own run to surface it through
    /// `NodeFinished`.
    sink: Arc<dyn EventSink>,
}

impl std::fmt::Debug for SubagentHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `child_config` and `sink` are intentionally omitted — the
        // first carries the full AgentConfig tree (noise in logs) and
        // the second is a trait-object with no useful `Debug`. The
        // `finish_non_exhaustive` form says so explicitly.
        f.debug_struct("SubagentHandler")
            .field("tool_name", &self.tool_name)
            .field("child_agent_name", &self.child_agent_name)
            .field("parent_alive", &(self.parent.strong_count() > 0))
            .finish_non_exhaustive()
    }
}

impl SubagentHandler {
    async fn record_failure(
        &self,
        error: &mut AgentError,
        failure: Event,
        cancel: Option<&CancelSignal>,
    ) {
        #[cfg(not(feature = "script"))]
        let _ = error;
        #[cfg(feature = "script")]
        if let AgentError::Tool {
            source: ToolError::Invocation { source, .. },
            ..
        } = error
            && let Some(cutoff) = CutOffCause::of_mut(source.as_mut())
        {
            cutoff.push_subagent_failure(Arc::clone(&self.sink), failure);
            return;
        }
        AgentPublications::record(&self.sink, failure, cancel).await;
    }

    /// Build a handler that dispatches to the named child agent
    /// through the supplied `Agent`. `tool_name` must match the
    /// `allowed_tools` entry exactly — the CLI builds it as
    /// `format!("subagent.{child_agent_name}")` so the two forms stay
    /// aligned.
    #[must_use]
    pub fn new(
        tool_name: String,
        child_agent_name: String,
        child_config: AgentConfig,
        parent: Weak<dyn Agent>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        let declared_effect = effect_from_policy(&child_config.policy);
        let child_middleware = Arc::new(child_config.middleware.resolve(None));
        let child_retry = child_config.retry.unwrap_or_default();
        Self {
            tool_name,
            child_agent_name,
            child_config,
            child_middleware,
            child_retry,
            run_deadline: None,
            declared_effect,
            parent,
            sink,
        }
    }

    /// Attach the child's policy resolved against pipeline defaults.
    #[must_use]
    pub fn with_middleware(mut self, middleware: Arc<ResolvedMiddleware>) -> Self {
        self.child_middleware = middleware;
        self
    }

    /// Attach the child's retry policy resolved against the plan's.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.child_retry = retry;
        self
    }

    /// Cap the child's LLM retry waits at the run's wall-clock end.
    #[must_use]
    pub fn with_run_deadline(mut self, deadline: Instant) -> Self {
        self.run_deadline = Some(deadline);
        self
    }

    fn cancelled(&self) -> ToolError {
        ToolError::Invocation {
            name: self.tool_name.clone(),
            source: Box::new(AgentError::Cancelled),
        }
    }

    fn parent_feedback(
        &self,
        inv: &ToolInvocation<'_>,
        output: AgentOutput,
        model_cap: usize,
    ) -> Result<String, ToolError> {
        let (Some(middleware), Some(mut value)) = (inv.pii_policy(), output.json) else {
            return Ok(output.content);
        };
        let mut decision = privacy::apply(
            Payload::Json(&mut value),
            Boundary::Content,
            middleware,
            inv.redactor,
        );
        if decision.disposition == Disposition::Redacted {
            let valid = self
                .child_config
                .output_schema
                .as_ref()
                .and_then(|schema| OutputSchema::compile(schema).ok())
                .is_some_and(|schema| schema.is_valid(&value));
            if !valid {
                decision.disposition = Disposition::Blocked(BlockReason::Schema);
            }
        }
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(ToolError::PrivacyBlocked { decision });
        }

        let mut content = value.to_string();
        // A recognizer can also match the serialized form. A text rewrite
        // at this point could change the shape or invalidate the schema.
        let decision = privacy::apply(
            Payload::Text(&mut content),
            Boundary::Identity,
            middleware,
            inv.redactor,
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(ToolError::PrivacyBlocked { decision });
        }
        if content.len() > model_cap {
            return Err(ToolError::PrivacyBlocked {
                decision: Decision {
                    disposition: Disposition::Blocked(BlockReason::Limit),
                    rules: Vec::new(),
                },
            });
        }
        Ok(content)
    }

    /// Hold the child to the caller's roots and to every rooted ancestor's, and return
    /// those sets for the child to pass on. Runs off the async runtime: it canonicalizes.
    async fn check_child_roots_blocking(
        &self,
        inv: &ToolInvocation<'_>,
    ) -> Result<Vec<Arc<[Root]>>, ToolError> {
        let mut sets = inv.ancestor_roots.to_vec();
        // An unjailed caller adds no constraint of its own.
        if !inv.roots.is_empty() {
            sets.push(Arc::from(inv.roots));
        }
        if sets.is_empty() {
            return Ok(sets);
        }
        // No child roots and no shell leave nothing to check, so a parent root not created yet
        // must not refuse the child.
        let child = &self.child_config;
        if child.policy.roots.is_empty() && !child.allowed_tools.iter().any(|tool| tool == "Bash") {
            debug!(
                subagent.child = %self.child_agent_name,
                "subagent has no roots and no shell; skipping the root checks",
            );
            return Ok(sets);
        }
        let child_name = self.child_agent_name.clone();
        let child = self.child_config.clone();
        run_blocking("Subagent", move || {
            for parents in &sets {
                check_child_shell(&child_name, parents, &child)?;
                check_child_roots(&child_name, parents, &child.policy.roots)?;
            }
            Ok(sets)
        })
        .await
    }
}

/// Refuse a Bash-capable child of a parent with an `ro` root unless the child's own
/// sandboxed roots confine it: without them its shell could write into that root.
fn check_child_shell(
    child_name: &str,
    parents: &[Root],
    child: &AgentConfig,
) -> Result<(), ToolError> {
    let Some(ro) = parents.iter().find(|root| root.mode() == RootMode::Ro) else {
        return Ok(());
    };
    if !child.allowed_tools.iter().any(|tool| tool == "Bash") {
        return Ok(());
    }
    let policy = &child.policy;
    let gap = match &policy.sandbox {
        _ if policy.roots.is_empty() => "declares no `roots`",
        None => "has no `sandbox`",
        Some(_) if policy.unconfined_shell => "sets `unconfined_shell`",
        Some(sandbox) => {
            return check_child_sandbox_rw(child_name, parents, &policy.roots, &sandbox.rw);
        },
    };
    warn!(
        subagent.child = %child_name,
        subagent.parent_root = %ro.path().display(),
        "refusing a Bash subagent that could write into a parent ro root",
    );
    Err(root_escape(format!(
        "subagent `{child_name}` lists `Bash` but {gap}, so its shell could write into the parent's read-only root `{}`",
        ro.path().display(),
    )))
}

/// A confined child's shell still writes through its `sandbox.rw` mounts, so each must
/// resolve inside one of the child's `rw` roots and clear of every parent `ro` root.
fn check_child_sandbox_rw(
    child_name: &str,
    parents: &[Root],
    children: &[Root],
    sandbox_rw: &[PathBuf],
) -> Result<(), ToolError> {
    if sandbox_rw.is_empty() {
        return Ok(());
    }
    let resolve = |path: &Path, what: &str| {
        path.canonicalize().map_err(|e| {
            warn!(
                subagent.child = %child_name,
                subagent.path = %path.display(),
                "subagent sandbox check cannot resolve a path, refusing the subagent",
            );
            root_escape(format!(
                "subagent `{child_name}` cannot be checked: {what} `{}` cannot be resolved ({e})",
                path.display(),
            ))
        })
    };
    let resolve_roots = |roots: &[Root], mode: RootMode, what: &str| {
        roots
            .iter()
            .filter(|root| root.mode() == mode)
            .map(|root| resolve(root.path(), what))
            .collect::<Result<Vec<_>, _>>()
    };
    let child_rw = resolve_roots(children, RootMode::Rw, "root")?;
    let parent_ro = resolve_roots(parents, RootMode::Ro, "parent root")?;
    for path in sandbox_rw {
        let resolved = resolve(path, "sandbox `rw` path")?;
        let problem = if !child_rw.iter().any(|root| resolved.starts_with(root)) {
            "is outside every `rw` root of the subagent".to_owned()
        } else if let Some(ro) = parent_ro.iter().find(|ro| overlaps_ro_root(&resolved, ro)) {
            format!("overlaps the parent's read-only root `{}`", ro.display())
        } else {
            continue;
        };
        warn!(
            subagent.child = %child_name,
            subagent.sandbox_rw = %path.display(),
            "refusing a subagent whose sandbox could write into a parent ro root",
        );
        return Err(root_escape(format!(
            "subagent `{child_name}` sandbox `rw` path `{}` resolves to `{}`, which {problem}",
            path.display(),
            resolved.display(),
        )));
    }
    Ok(())
}

/// Refuse a child whose canonical roots escape the parent's: an `rw` child root needs an
/// `rw` parent root and must stay clear of every parent `ro` root; an `ro` one needs any parent root.
fn check_child_roots(
    child_name: &str,
    parents: &[Root],
    children: &[Root],
) -> Result<(), ToolError> {
    if parents.is_empty() {
        return Ok(());
    }
    // Canonical paths, so a symlinked child root cannot slip past the lexical spec check.
    let mut canonical_parents = Vec::with_capacity(parents.len());
    for parent in parents {
        let canonical = parent.path().canonicalize().map_err(|e| {
            warn!(
                subagent.child = %child_name,
                subagent.parent_root = %parent.path().display(),
                "parent root cannot be resolved, refusing the subagent",
            );
            root_escape(format!(
                "subagent `{child_name}` cannot be checked: parent root `{}` cannot be resolved ({e})",
                parent.path().display(),
            ))
        })?;
        canonical_parents.push((canonical, parent.mode()));
    }
    for child in children {
        let root = child.path();
        if root.components().any(|c| c == Component::ParentDir) {
            return Err(not_admitted(child_name, root));
        }
        let canonical = root.canonicalize().map_err(|e| {
            warn!(
                subagent.child = %child_name,
                subagent.root = %root.display(),
                "subagent root cannot be resolved",
            );
            root_escape(format!(
                "subagent `{child_name}` root `{}` cannot be resolved ({e})",
                root.display(),
            ))
        })?;
        if !child_root_admitted(&canonical_parents, &canonical, child.mode()) {
            return Err(not_admitted(child_name, root));
        }
    }
    Ok(())
}

fn not_admitted(child_name: &str, root: &Path) -> ToolError {
    warn!(
        subagent.child = %child_name,
        subagent.root = %root.display(),
        "subagent root is outside the parent's roots",
    );
    root_escape(format!(
        "subagent `{child_name}` root `{}` is not inside any parent root that allows its mode, or overlaps a parent `ro` root",
        root.display(),
    ))
}

fn root_escape(reason: String) -> ToolError {
    ToolError::Denied {
        code: crate::events::ToolDenialCode::SubagentRootEscape,
        reason,
    }
}

/// Mirrors validation's `overlapping_ro_root`: an `rw` child root may not equal, contain or
/// lie under a parent `ro` root, or a write through it could land in that `ro` root.
fn child_root_admitted(parents: &[(PathBuf, RootMode)], child: &Path, mode: RootMode) -> bool {
    match mode {
        RootMode::Rw => {
            parents
                .iter()
                .any(|(p, m)| *m == RootMode::Rw && child.starts_with(p))
                && !parents
                    .iter()
                    .any(|(p, m)| *m == RootMode::Ro && overlaps_ro_root(child, p))
        },
        RootMode::Ro => parents.iter().any(|(p, _)| child.starts_with(p)),
    }
}

#[async_trait]
impl ToolHandler for SubagentHandler {
    fn name(&self) -> &str {
        &self.tool_name
    }
    fn description(&self) -> &str {
        // Static phrasing keeps the prompt-surface deterministic. The
        // child agent name is captured in the tool identifier the
        // LLM already sees, so it does not need to be repeated here.
        "Delegate a sub-task to a child agent. Provide `prompt` describing the task."
    }
    fn schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "The task to delegate to the sub-agent.",
                }
            },
            "required": ["prompt"]
        })
    }
    fn effect(&self) -> ToolEffect {
        // Derived from the child agent's policy at construction.
        // Pipeline-load compose-down already guarantees child ≤ parent,
        // so the parent's gate never has to over-approximate with
        // `MutationsAndNetwork`.
        self.declared_effect
    }

    fn effects(&self) -> ToolEffects {
        ToolEffects::from_policy(&self.child_config.policy)
    }

    fn gate_network_arguments(&self) -> bool {
        false
    }

    fn delegated_agent(&self) -> Option<&str> {
        Some(&self.child_agent_name)
    }

    fn reserved_tool_calls(&self) -> u32 {
        u32::from(self.child_config.output_schema.is_some())
    }

    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        self.invoke_output(inv, args, usize::MAX)
            .await
            .map(|output| output.text)
    }

    async fn invoke_output(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        AgentPublications::run(self.run_child(inv, args, model_cap)).await
    }
}

impl SubagentHandler {
    #[instrument(
        name = "invoke",
        skip(self, args),
        fields(
            tool.name = %self.tool_name,
            subagent.child = %self.child_agent_name,
            subagent.depth = inv.depth + 1,
            tool.call_id = %inv.call_id,
        ),
    )]
    async fn run_child(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        let prompt =
            args.get("prompt")
                .and_then(Value::as_str)
                .ok_or_else(|| ToolError::InvalidArgs {
                    name: self.tool_name.clone(),
                    message: "missing or non-string `prompt`".to_string(),
                })?;
        let parent = self.parent.upgrade().ok_or_else(|| ToolError::Invocation {
            name: self.tool_name.clone(),
            source: Box::new(std::io::Error::other(
                "parent LoopAgent was dropped before subagent dispatch — this is a construction bug",
            )),
        })?;
        let child_req = self.child_request(&inv, Arc::from(prompt)).await?;
        let child_depth = child_req.depth;
        AgentPublications::record(
            &self.sink,
            Event::SubagentStarted {
                run_id: inv.run_id.to_string(),
                parent_node_id: inv.node_id.to_string(),
                child_agent: self.child_agent_name.clone(),
                depth: child_depth,
            },
            inv.cancel.as_ref(),
        )
        .await;

        debug!(
            subagent.child = %self.child_agent_name,
            subagent.depth = child_depth,
            "entering subagent loop",
        );

        // The child's transcript stays private: the parent sees only its answer.
        let child_result = if inv.cancel.as_ref().is_some_and(CancelSignal::is_cancelled) {
            Err(AgentError::Cancelled)
        } else {
            let child = parent.run(inv.run_id, inv.node_id, child_req);
            finish_delegation(inv.cancel.as_ref(), child)
                .await
                .map_or(Err(AgentError::Cancelled), |run| run.result)
        };
        match child_result {
            Ok(output) => {
                self.record_completion(&inv, &output).await;
                self.parent_feedback(&inv, output, model_cap)
                    .map(ToolOutput::from)
            },
            Err(err) => self.failure_feedback(&inv, err).await,
        }
    }

    async fn child_request(
        &self,
        inv: &ToolInvocation<'_>,
        prompt: Arc<str>,
    ) -> Result<AgentRequest, ToolError> {
        let root_check = self.check_child_roots_blocking(inv);
        let ancestor_roots = if let Some(cancel) = &inv.cancel {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(self.cancelled()),
                roots = root_check => roots?,
            }
        } else {
            root_check.await?
        };
        let endpoint = self
            .child_config
            .endpoint()
            .map_err(|e| ToolError::Invocation {
                name: self.tool_name.clone(),
                source: Box::new(e),
            })?;

        Ok(AgentRequest {
            agent_name: self.child_agent_name.clone(),
            initial_prompt: prompt,
            history: Vec::new(),
            system: self.child_config.system.clone().map(Arc::from),
            provider: Arc::from(self.child_config.provider.as_str()),
            model: Arc::from(self.child_config.model.as_str()),
            effort: self.child_config.effort,
            policy: self.child_config.policy.clone(),
            middleware: Arc::clone(&self.child_middleware),
            allowed_tools: self.child_config.allowed_tools.clone(),
            depth: inv.depth + 1,
            // Charging the parent's scope is what makes token and tool-call
            // limits hold across the whole subagent tree.
            parent_budget: inv.budget.clone(),
            ancestor_roots,
            output_schema: self.child_config.output_schema.clone(),
            endpoint,
            retry: self.child_retry,
            // The child may not outlive the parent call nor the run, whichever ends first.
            deadline: earliest(inv.deadline, self.run_deadline),
            price: self.child_config.price,
            cancel: inv.cancel.clone(),
            // The parent receives the child's answer as a tool result, never its deltas.
            stream: None,
            // A child of a workspace-bound call runs its commands in the same worktree.
            workspace: inv.workspace.map(Path::to_path_buf),
        })
    }

    async fn record_completion(&self, inv: &ToolInvocation<'_>, output: &AgentOutput) {
        AgentPublications::record(
            &self.sink,
            Event::SubagentCompleted {
                run_id: inv.run_id.to_string(),
                parent_node_id: inv.node_id.to_string(),
                child_agent: self.child_agent_name.clone(),
                depth: inv.depth + 1,
                iterations: output.iterations,
                // The child's budget spend, cache reads weighted at its cache price.
                total_tokens: output.budget_tokens,
            },
            inv.cancel.as_ref(),
        )
        .await;
    }

    fn child_diagnostic(inv: &ToolInvocation<'_>, err: &AgentError) -> String {
        let has_field_rules = inv
            .middleware
            .and_then(|policy| policy.pii.as_ref())
            .is_some_and(|settings| !settings.fields.is_empty());
        let mut rendered = match err {
            AgentError::OutputSchemaViolation { errors } if has_field_rules => {
                format!(
                    "agent output did not match output_schema ({} reported violations)",
                    errors.len()
                )
            },
            AgentError::Tool {
                source: ToolError::Invocation { source, .. },
                ..
            } if CutOffCause::of(source.as_ref()).is_some() => err.to_string(),
            _ => render_error_chain(err),
        };
        // This event belongs to the caller, including when the child opts out.
        if let Some(middleware) = inv.middleware {
            let decision = privacy::apply(
                Payload::Text(&mut rendered),
                Boundary::Content,
                middleware,
                inv.redactor,
            );
            if matches!(decision.disposition, Disposition::Blocked(_)) {
                warn!(
                    privacy.reason = ?decision.disposition,
                    privacy.rule_count = decision.rules.len(),
                    "child diagnostic blocked by parent privacy policy"
                );
                rendered.clear();
            }
        }
        if let Some(redactor) = inv.redactor {
            redactor.redact_bounded(&rendered, SUBAGENT_DIAGNOSTIC_BYTES, Keep::Head)
        } else {
            truncate_excerpt(&rendered, SUBAGENT_DIAGNOSTIC_BYTES)
        }
    }

    async fn failure_feedback(
        &self,
        inv: &ToolInvocation<'_>,
        mut err: AgentError,
    ) -> Result<ToolOutput, ToolError> {
        let rendered = Self::child_diagnostic(inv, &err);
        self.record_failure(
            &mut err,
            Event::SubagentFailed {
                run_id: inv.run_id.to_string(),
                parent_node_id: inv.node_id.to_string(),
                child_agent: self.child_agent_name.clone(),
                depth: inv.depth + 1,
                error: rendered.clone(),
            },
            inv.cancel.as_ref(),
        )
        .await;
        // The root owns cancellation and publication of cutoff failures.
        // Ordinary errors stay model feedback.
        match err {
            AgentError::HookAborted { hook, reason } => {
                Err(ToolError::HookAborted { hook, reason })
            },
            AgentError::Cancelled => Err(self.cancelled()),
            AgentError::Tool {
                source: ToolError::Invocation { source, .. },
                ..
            } if matches!(
                source.downcast_ref::<CallbackFailure>(),
                Some(CallbackFailure::Retired)
            ) || CutOffCause::of(source.as_ref()).is_some() =>
            {
                Err(ToolError::Invocation {
                    name: self.tool_name.clone(),
                    source,
                })
            },
            _ => Ok(ToolOutput::from(format!(
                "error: subagent `{}` failed: {rendered}",
                self.child_agent_name,
            ))),
        }
    }
}

/// Map a child agent's `(allow_mutations, allow_network)` pair to the
/// `ToolEffect` variant the parent's policy gate should evaluate. Any
/// future `AgentPolicy` boolean that gates an effect class must surface
/// here, never silently.
fn effect_from_policy(policy: &AgentPolicy) -> ToolEffect {
    match (policy.allow_mutations, policy.allow_network) {
        (false, false) => ToolEffect::ReadOnly,
        (true, false) => ToolEffect::Mutations,
        (false, true) => ToolEffect::Network,
        (true, true) => ToolEffect::MutationsAndNetwork,
    }
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

#[cfg(test)]
mod tests;
