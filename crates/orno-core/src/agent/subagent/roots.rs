//! Subagent root and shell-sandbox admission checks against caller and ancestor roots.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use crate::error::ToolError;
use crate::pipeline::{AgentConfig, Root, RootMode};
use crate::sandbox::overlaps_ro_root;
use crate::tool::ToolInvocation;
use crate::tool::fs_util::run_blocking;

use super::SubagentHandler;

macro_rules! subagent_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::subagent", tracing::Level::DEBUG, $($tt)*)
    };
}

macro_rules! subagent_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::subagent", tracing::Level::WARN, $($tt)*)
    };
}

impl SubagentHandler {
    /// Hold the child to the caller's roots and to every rooted ancestor's, and return
    /// those sets for the child to pass on. Runs off the async runtime: it canonicalizes.
    pub(super) async fn check_child_roots_blocking(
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
            subagent_debug!(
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
pub(super) fn check_child_shell(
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
    subagent_warn!(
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
            subagent_warn!(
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
        subagent_warn!(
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
pub(super) fn check_child_roots(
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
            subagent_warn!(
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
            subagent_warn!(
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
    subagent_warn!(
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
