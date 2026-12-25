//! Subagent compose-down, transitive root checks, and command-tool root overlap checks.

use std::collections::{BTreeSet, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::pipeline::schema::{AgentConfig, Root, RootMode};
use crate::sandbox::{canonical_or_absolute, command_root_violations};
use crate::tool::ToolEffects;
use crate::util::git;

use super::agents::{Declared, GeneratedTool};
use super::shell::overlapping_ro_root;

/// A child may not be more permissive than its parent.
pub(super) fn validate_compose_down(
    agent: &str,
    parent: &AgentConfig,
    child_name: &str,
    child: &AgentConfig,
    errors: &mut Vec<String>,
) {
    let (pp, cp) = (&parent.policy, &child.policy);
    let parent_effects = ToolEffects::from_policy(pp);
    let child_effects = ToolEffects::from_policy(cp);
    for (flag, parent_on, child_on) in [
        (
            "allow_mutations",
            parent_effects.mutations,
            child_effects.mutations,
        ),
        (
            "allow_network",
            parent_effects.network,
            child_effects.network,
        ),
        (
            "allow_context_writes",
            parent_effects.context_self,
            child_effects.context_self,
        ),
    ] {
        if !parent_on && child_on {
            errors.push(format!(
                "agent `{agent}` ({flag}=false) cannot delegate to `{child_name}` ({flag}=true)"
            ));
        }
    }
    // An unjailed parent does not constrain its children.
    if !pp.roots.is_empty() {
        let delegation = format!("agent `{agent}` cannot delegate to `{child_name}`");
        validate_child_roots(&delegation, &pp.roots, child, errors);
    }
    // Entering the child spends one unit of the parent's recursion budget.
    if cp.max_subagent_depth.saturating_add(1) > pp.max_subagent_depth {
        errors.push(format!(
            "agent `{agent}` (max_subagent_depth={}) cannot delegate to `{child_name}` \
             (max_subagent_depth={}); child must be at most parent - 1",
            pp.max_subagent_depth, cp.max_subagent_depth,
        ));
    }
}

/// Holds `child` to one delegating agent's `roots`: it may write only where that agent
/// may, read wherever it may, and run Bash beside an `ro` root only when sandboxed.
fn validate_child_roots(
    delegation: &str,
    roots: &[Root],
    child: &AgentConfig,
    errors: &mut Vec<String>,
) {
    for child_root in &child.policy.roots {
        let path = child_root.path();
        match child_root.mode() {
            RootMode::Rw => {
                if !roots
                    .iter()
                    .any(|root| root.mode() == RootMode::Rw && path.starts_with(root.path()))
                {
                    errors.push(format!(
                        "{delegation}: subagent `rw` root `{}` is not a subdirectory of any \
                         parent `rw` root",
                        path.display(),
                    ));
                } else if let Some(ro) = overlapping_ro_root(path, roots) {
                    errors.push(format!(
                        "{delegation}: subagent `rw` root `{}` overlaps parent `ro` root `{}`",
                        path.display(),
                        ro.display(),
                    ));
                }
            },
            RootMode::Ro => {
                if !roots.iter().any(|root| path.starts_with(root.path())) {
                    errors.push(format!(
                        "{delegation}: subagent root `{}` is not a subdirectory of any parent root",
                        path.display(),
                    ));
                }
            },
        }
    }
    validate_child_shell(delegation, roots, child, errors);
}

/// The child's own Bash rules only see its own roots, so its shell must be sandboxed
/// within them or it could write into the delegating agent's `ro` root.
fn validate_child_shell(
    delegation: &str,
    roots: &[Root],
    child: &AgentConfig,
    errors: &mut Vec<String>,
) {
    let cp = &child.policy;
    if let Some(ro) = roots.iter().find(|root| root.mode() == RootMode::Ro)
        && child.allowed_tools.iter().any(|tool| tool == "Bash")
    {
        let gap = if cp.roots.is_empty() {
            Some("declares no `roots`")
        } else if cp.sandbox.is_none() {
            Some("has no `sandbox`")
        } else if cp.unconfined_shell {
            Some("sets `unconfined_shell`")
        } else {
            None
        };
        if let Some(gap) = gap {
            errors.push(format!(
                "{delegation}: the child lists `Bash` but {gap}, so its shell could write into \
                 the delegating agent's `ro` root `{}`; give the child `roots` and a `sandbox` \
                 without `unconfined_shell`",
                ro.path().display(),
            ));
        }
    }
}

pub(super) fn validate_command_roots(
    at: &str,
    caller: &AgentConfig,
    roots: &[Root],
    declared: &Declared<'_>,
    errors: &mut Vec<String>,
) {
    let commands =
        caller
            .allowed_tools
            .iter()
            .filter_map(|tool| match declared.spec.generated_tool(tool) {
                Some(GeneratedTool::Command(command)) => Some((tool, command)),
                _ => None,
            });
    let mut commands = commands.peekable();
    if commands.peek().is_none() {
        return;
    }
    let locate = |path: &Path| canonical_or_absolute(path, path.canonicalize());
    let ro_roots: Vec<_> = roots
        .iter()
        .filter(|root| root.mode() == RootMode::Ro)
        .map(|root| (root.path(), locate(root.path())))
        .collect();
    if ro_roots.is_empty() {
        return;
    }
    let primary_is_read_only = roots
        .first()
        .is_some_and(|root| root.mode() == RootMode::Ro);
    let retained_roots = &ro_roots[usize::from(primary_is_read_only)..];
    let cwd = std::env::current_dir().ok().map(|path| locate(&path));
    let protects_workspaces = retained_roots.iter().any(|(_, resolved)| {
        resolved == Path::new(std::path::MAIN_SEPARATOR_STR)
            || declared
                .managed_workspace_root(cwd.as_deref())
                .is_some_and(|workspace| workspace.starts_with(resolved))
    });
    let can_relocate_to_workspace = declared.options.can_relocate_to_workspace(declared.spec);
    for (tool, command) in commands {
        let mounts = command.sandbox.as_ref().map(|sandbox| {
            sandbox
                .rw
                .iter()
                .filter_map(|mount| {
                    let resolved = declared
                        .options
                        .workspace_paths
                        .as_ref()
                        .map_or_else(|| locate(mount), |paths| locate(&paths.base.join(mount)));
                    // Runtime rebases only mounts under the process directory.
                    let may_escape_overlap = can_relocate_to_workspace
                        && !protects_workspaces
                        && cwd.as_ref().is_some_and(|cwd| resolved.starts_with(cwd));
                    (!may_escape_overlap).then_some((mount.as_path(), resolved))
                })
                .collect::<Vec<_>>()
        });
        errors.extend(
            command_root_violations(&ro_roots, mounts.as_deref())
                .map(|violation| format!("{at}: {}", violation.reason(tool))),
        );
    }
}

/// Infers placement only for a canonical standard checkout confirmed by Git discovery.
pub(super) fn managed_worktree_root(repo: &Path) -> Option<PathBuf> {
    let git_dir = git::standard_dir(repo)?;
    let worktrees = git_dir.join("orno-worktrees");
    match worktrees.symlink_metadata() {
        Ok(metadata) if metadata.is_dir() => Some(worktrees),
        Err(error) if error.kind() == ErrorKind::NotFound => Some(worktrees),
        _ => None,
    }
}

/// Holds every descendant to each rooted ancestor's roots, not just its direct parent's,
/// since a root-less or `rw`-only middle agent says nothing about the ancestor's `ro` roots.
pub(super) fn validate_transitive_roots(declared: &Declared<'_>, errors: &mut Vec<String>) {
    let agents = &declared.spec.agents;
    for (ancestor, config) in agents.iter().filter(|(_, c)| !c.policy.roots.is_empty()) {
        // Breadth-first, so a direct child (already checked by compose-down) is seen first
        // and each descendant is reported once, on its shortest chain; `seen` also ends cycles.
        let mut seen = BTreeSet::from([ancestor.as_str()]);
        let mut queue = VecDeque::from([(config, Vec::<&str>::new())]);
        while let Some((delegator, through)) = queue.pop_front() {
            for (child_name, child) in declared.spec.delegated_children(delegator) {
                if !seen.insert(child_name) {
                    continue;
                }
                if !through.is_empty() {
                    let via = through
                        .iter()
                        .map(|name| format!("`{name}`"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let delegation = format!(
                        "agent `{ancestor}` cannot delegate (through {via}) to `{child_name}`"
                    );
                    validate_child_roots(&delegation, &config.policy.roots, child, errors);
                }
                validate_command_roots(
                    &format!("agent `{child_name}` delegates from rooted agent `{ancestor}`"),
                    child,
                    &config.policy.roots,
                    declared,
                    errors,
                );
                let mut next = through.clone();
                next.push(child_name);
                queue.push_back((child, next));
            }
        }
    }
}
