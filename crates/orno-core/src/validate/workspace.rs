//! Workspace path and Git checkout discovery resolved once up front for validation.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use crate::pipeline::schema::{AgentConfig, Root, RootMode};
use crate::pipeline::spec::{PipelineSpec, ValidationOptions};
use crate::util::git;

use super::agents::GeneratedTool;

/// Pre-resolved working directory, mount base, resolved paths, and managed worktree root
/// for one validation pass. Rule checks perform no filesystem or Git I/O.
pub(super) struct WorkspaceContext {
    cwd: Option<PathBuf>,
    mount_base: Option<PathBuf>,
    managed_worktree_root: Option<PathBuf>,
    resolved_paths: HashMap<OsString, PathBuf>,
}

impl WorkspaceContext {
    /// Construct a pure context with no live filesystem or Git lookups.
    pub(super) fn pure(
        cwd: Option<PathBuf>,
        mount_base: Option<PathBuf>,
        managed_worktree_root: Option<PathBuf>,
    ) -> Self {
        Self {
            cwd,
            mount_base,
            managed_worktree_root,
            resolved_paths: HashMap::new(),
        }
    }

    /// Resolve process working directory, referenced roots and mounts, and managed worktree
    /// placement once before pure validation rules run.
    pub(super) fn resolve(spec: &PipelineSpec, options: &ValidationOptions) -> Self {
        let checks = collect_command_root_checks(spec);
        if checks.is_empty() {
            return Self::pure(None, None, None);
        }
        let cwd = std::env::current_dir()
            .ok()
            .map(|path| canonical_or_lexical(&path, None));
        let mount_base = options
            .workspace_paths
            .as_ref()
            .map(|paths| paths.base.clone());
        let (resolved_paths, needs_git_root) = resolve_check_paths(
            spec,
            options,
            &checks,
            cwd.as_deref(),
            mount_base.as_deref(),
        );
        let managed_worktree_root = if needs_git_root {
            resolve_managed_worktree_root(spec, options, cwd.as_deref())
        } else {
            None
        };
        Self {
            cwd,
            mount_base,
            managed_worktree_root,
            resolved_paths,
        }
    }

    pub(super) fn cwd(&self) -> Option<&Path> {
        self.cwd.as_deref()
    }

    pub(super) fn managed_worktree_root(&self) -> Option<&Path> {
        self.managed_worktree_root.as_deref()
    }

    pub(super) fn locate(&self, path: &Path) -> PathBuf {
        if let Some(resolved) = self.resolved_paths.get(path.as_os_str()) {
            return resolved.clone();
        }
        lexical_absolute(path, self.cwd.as_deref())
    }

    pub(super) fn locate_mount(&self, mount: &Path) -> PathBuf {
        match &self.mount_base {
            Some(base) => self.locate(&base.join(mount)),
            None => self.locate(mount),
        }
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

fn resolve_check_paths(
    spec: &PipelineSpec,
    options: &ValidationOptions,
    checks: &[(&AgentConfig, &[Root])],
    cwd: Option<&Path>,
    mount_base: Option<&Path>,
) -> (HashMap<OsString, PathBuf>, bool) {
    let mut resolved_paths: HashMap<OsString, PathBuf> = HashMap::new();
    let can_relocate = options.can_relocate_to_workspace(spec);
    let mut needs_git_root = false;
    for &(caller, roots) in checks {
        for root in roots.iter().filter(|root| root.mode() == RootMode::Ro) {
            resolve_once(&mut resolved_paths, root.path(), cwd);
        }
        let mut caller_has_relocatable_mount = false;
        for tool in &caller.allowed_tools {
            if let Some(GeneratedTool::Command(command)) = spec.generated_tool(tool)
                && let Some(sandbox) = &command.sandbox
            {
                for mount in &sandbox.rw {
                    let key = match mount_base {
                        Some(base) => base.join(mount),
                        None => mount.clone(),
                    };
                    resolve_once(&mut resolved_paths, &key, cwd);
                    if cwd.is_some_and(|cwd| resolved_paths[key.as_os_str()].starts_with(cwd)) {
                        caller_has_relocatable_mount = true;
                    }
                }
            }
        }
        let primary_is_ro = roots
            .first()
            .is_some_and(|root| root.mode() == RootMode::Ro);
        let retained_paths: Vec<&Path> = roots
            .iter()
            .filter(|root| root.mode() == RootMode::Ro)
            .skip(usize::from(primary_is_ro))
            .map(|root| resolved_paths[root.path().as_os_str()].as_path())
            .collect();
        if can_relocate
            && caller_has_relocatable_mount
            && !retained_paths.is_empty()
            && !retained_paths.contains(&Path::new(std::path::MAIN_SEPARATOR_STR))
        {
            needs_git_root = true;
        }
    }
    (resolved_paths, needs_git_root)
}

fn resolve_once(resolved_paths: &mut HashMap<OsString, PathBuf>, path: &Path, cwd: Option<&Path>) {
    if !resolved_paths.contains_key(path.as_os_str()) {
        let resolved = canonical_or_lexical(path, cwd);
        resolved_paths.insert(path.as_os_str().to_os_string(), resolved);
    }
}

fn collect_command_root_checks(spec: &PipelineSpec) -> Vec<(&AgentConfig, &[Root])> {
    let has_command = |agent: &AgentConfig| {
        agent
            .allowed_tools
            .iter()
            .any(|tool| matches!(spec.generated_tool(tool), Some(GeneratedTool::Command(_))))
    };
    let has_ro_root = |roots: &[Root]| roots.iter().any(|root| root.mode() == RootMode::Ro);

    let mut checks = Vec::new();
    for (name, config) in &spec.agents {
        if !has_ro_root(&config.policy.roots) {
            continue;
        }
        if has_command(config) {
            checks.push((config, config.policy.roots.as_slice()));
        }
        let mut seen = BTreeSet::from([name.as_str()]);
        let mut queue = VecDeque::from([config]);
        while let Some(delegator) = queue.pop_front() {
            for (child_name, child) in spec.delegated_children(delegator) {
                if !seen.insert(child_name) {
                    continue;
                }
                if has_command(child) {
                    checks.push((child, config.policy.roots.as_slice()));
                }
                queue.push_back(child);
            }
        }
    }
    checks
}

fn resolve_managed_worktree_root(
    spec: &PipelineSpec,
    options: &ValidationOptions,
    cwd: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(paths) = &options.workspace_paths {
        paths
            .managed_repo
            .as_deref()
            .and_then(managed_worktree_root)
    } else {
        cwd.zip(options.managed_git(spec))
            .and_then(|(cwd, git)| cwd.join(&git.repo).canonicalize().ok())
            .as_deref()
            .and_then(managed_worktree_root)
    }
}

/// Canonicalize the raw joined path first so trailing `/.` on a non-directory fails
/// as the OS does; fall back to lexical normalization only when canonicalization fails.
fn canonical_or_lexical(path: &Path, cwd: Option<&Path>) -> PathBuf {
    if path.as_os_str().is_empty() {
        return PathBuf::new();
    }
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else if let Some(cwd) = cwd {
        cwd.join(path)
    } else {
        path.to_path_buf()
    };
    joined
        .canonicalize()
        .unwrap_or_else(|_| lexical_absolute(&joined, None))
}

/// Join a relative path onto `cwd` and normalize using the OS's `std::path::absolute`
/// rules without reading the live process directory.
fn lexical_absolute(path: &Path, cwd: Option<&Path>) -> PathBuf {
    if path.as_os_str().is_empty() {
        return PathBuf::new();
    }
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else if let Some(cwd) = cwd {
        cwd.join(path)
    } else {
        path.to_path_buf()
    };
    if joined.is_absolute() {
        return std::path::absolute(&joined).unwrap_or(joined);
    }
    let mut out = PathBuf::new();
    for component in joined.components() {
        if component != Component::CurDir {
            out.push(component);
        }
    }
    if out.as_os_str().is_empty() {
        out.push(Component::CurDir);
    }
    out
}
