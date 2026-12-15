//! Filesystem and network confinement for commands and the `Bash` tool.
//!
//! A [`SandboxSpec`] declares what a child may touch. A [`SandboxBackend`] enforces
//! that policy, with Linux Bubblewrap as the built-in backend. [`prepare`]
//! refuses configured sandboxes without the `sandbox` feature.

mod bwrap;

use std::fmt::Debug;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::{debug, info, warn};

pub use bwrap::Bwrap;

#[cfg(test)]
use probe_test::Probe;

use crate::error::SandboxError;
use crate::pipeline::{Root, RootMode};

/// Builds a command that enforces a sandbox's filesystem and network policy.
pub trait SandboxBackend: Send + Sync + Debug {
    /// Prepare a child invocation. The caller applies its environment and spawns it.
    /// Return a sandbox error if the requested confinement cannot be provided.
    fn wrap(
        &self,
        sandbox: &SandboxSpec,
        cwd: &Path,
        program: &str,
        args: &[String],
    ) -> Result<Command, SandboxError>;
}

/// What a sandboxed child can reach. The system directories (`/usr`, `/etc`,
/// `/bin`, `/lib*`) are always mounted read-only; everything else on the host
/// is invisible unless listed here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SandboxSpec {
    /// Paths mounted read-only. A relative path resolves against the working
    /// directory, like `policy.roots`.
    #[serde(default)]
    pub ro: Vec<PathBuf>,
    /// Paths mounted writable. Defaults to none. Resolved like `ro`.
    #[serde(default)]
    pub rw: Vec<PathBuf>,
    /// Whether the child shares the host network. `false` leaves it with a
    /// loopback-only network namespace.
    pub network: bool,
}

impl SandboxSpec {
    /// Shape problems found without touching the file system, for pipeline
    /// validation. `at` names the field in each message.
    pub fn check(&self, at: &str, errors: &mut Vec<String>) {
        for (field, paths) in [("ro", &self.ro), ("rw", &self.rw)] {
            for path in paths {
                if let Some(reason) = shape_problem(path) {
                    errors.push(format!("{at}.{field}: `{}` {reason}", path.display()));
                }
            }
        }
    }

    /// True when every `rw` path is absolute and lexically inside one of
    /// `roots`. A relative path is not judged: it only becomes a location
    /// once resolved against the pipeline directory.
    #[must_use]
    pub fn rw_within(&self, roots: &[PathBuf]) -> bool {
        self.rw
            .iter()
            .all(|path| path.is_absolute() && roots.iter().any(|root| path.starts_with(root)))
    }

    /// Make every path absolute and canonical, resolving relative ones
    /// against `base`.
    ///
    /// Errors: `SandboxError::InvalidPath` for a `..` component, a missing
    /// path or one that cannot be read.
    pub fn resolve(&mut self, base: &Path) -> Result<(), SandboxError> {
        for (field, paths) in [("ro", &mut self.ro), ("rw", &mut self.rw)] {
            for path in paths.iter_mut() {
                *path = resolve_path(path, base, field)?;
            }
        }
        Ok(())
    }

    /// This spec plus root binds by [`root_write_modes`]: read-only roots bound read-only, skipped ones not
    /// at all, writable ones not when in a listed path, read-only when holding one, else writable.
    ///
    /// `bound_workspace` is the root of a worktree-bound call under a read-only sandbox: it never
    /// gets a writable bind wherever it resolves.
    ///
    /// Errors: `SandboxError::InvalidPath` for an unresolvable root or `rw` path, an `rw` path overlapping
    /// an `ro` root, an `ro` root behind a symlink Bash could replace in a writable mount, or a bound
    /// workspace mounted under its given path that now resolves elsewhere.
    pub(crate) fn with_root_binds(
        &self,
        roots: &[Root],
        bound_workspace: Option<&Path>,
    ) -> Result<Self, SandboxError> {
        self.refuse_dotdot()?;
        if let Some(root) = roots.iter().find(|root| has_dotdot(root.path())) {
            return Err(invalid_root(root.path(), DOTDOT_REASON));
        }
        let mut spec = self.clone();
        let explicit = self.ro.iter().chain(&self.rw);
        let locations = roots
            .iter()
            .map(|root| {
                probe_fs!(Probe::BashRoot, at root.path(), root.path().canonicalize())
                    .map(|location| vec![location])
                    .map_err(|e| invalid_root(root.path(), &format!("cannot be resolved ({e})")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let modes = root_write_modes(roots, &locations);
        self.check_rw_clear_of_ro_roots(roots, &locations, &modes)?;
        for ((root, location), mode) in roots.iter().zip(locations).zip(modes) {
            let path = location.into_iter().next().expect("every root was located");
            let bound = mode.is_some() && bound_workspace == Some(root.path());
            if bound {
                self.refuse_moved_workspace(root.path(), &path)?;
            }
            let mode = if bound { Some(RootMode::Ro) } else { mode };
            let bind = match mode {
                None => None,
                Some(RootMode::Ro) if self.ro.contains(&path) => None,
                // Even when `rw` lists it too: the both-listed path is bound read-only.
                Some(RootMode::Ro) => Some(&mut spec.ro),
                // The listed mount decides, so a derived bind never widens what Bash may write.
                Some(RootMode::Rw) if explicit.clone().any(|listed| path.starts_with(listed)) => {
                    None
                },
                Some(RootMode::Rw) if explicit.clone().any(|listed| listed.starts_with(&path)) => {
                    Some(&mut spec.ro)
                },
                Some(RootMode::Rw) => Some(&mut spec.rw),
            };
            debug!(
                root.path = %path.display(),
                root.mode = ?root.mode(),
                bind.mode = ?mode,
                derived = bind.is_some(),
                "root bind"
            );
            if let Some(binds) = bind {
                binds.push(path);
            }
        }
        for root in roots.iter().filter(|root| root.mode() == RootMode::Ro) {
            spec.refuse_replaceable_link(root.path())?;
        }
        Ok(spec)
    }

    /// Refuses a bound workspace that `ro` lists under its given path but that now resolves
    /// elsewhere: the read-only binding no longer names the directory Bash would open.
    fn refuse_moved_workspace(&self, root: &Path, resolved: &Path) -> Result<(), SandboxError> {
        let declared = declared_path(root);
        if declared != resolved
            && self
                .ro
                .iter()
                .any(|listed| declared_path(listed) == declared)
        {
            warn!(
                root.path = %root.display(),
                root.resolved = %resolved.display(),
                "read-only workspace resolves elsewhere than when it was bound"
            );
            return Err(invalid_root(
                root,
                &format!(
                    "was bound read-only but now resolves to `{}`",
                    resolved.display()
                ),
            ));
        }
        Ok(())
    }

    /// Refuses a listed path with `..` before any depth sort or overlap check, which compare
    /// components lexically and would misplace it; `resolve` refuses it too, but may be skipped.
    fn refuse_dotdot(&self) -> Result<(), SandboxError> {
        for (field, paths) in [("ro", &self.ro), ("rw", &self.rw)] {
            if let Some(path) = paths.iter().find(|path| has_dotdot(path)) {
                return Err(SandboxError::InvalidPath {
                    path: path.display().to_string(),
                    field,
                    reason: DOTDOT_REASON.to_string(),
                });
            }
        }
        Ok(())
    }

    /// Refuses a listed `rw` path that would mount writable inside an `ro` root at call time, so a
    /// spec that skipped `prepare` or a link made since cannot open it. Slices follow `roots`.
    fn check_rw_clear_of_ro_roots(
        &self,
        roots: &[Root],
        locations: &[Vec<PathBuf>],
        modes: &[Option<RootMode>],
    ) -> Result<(), SandboxError> {
        let located = || roots.iter().zip(locations).zip(modes);
        for listed in &self.rw {
            let resolved = probe_fs!(Probe::BashRwMount, at listed, listed.canonicalize())
                .map_err(|e| invalid_rw(listed, &format!("cannot be resolved ({e})")))?;
            let declared = declared_path(listed);
            let holds_resolved =
                |locs: &[PathBuf]| locs.iter().any(|loc| resolved.starts_with(loc));
            // An unaliased path equal to or holding an `ro` root is safe: its `ro` bind lands on top.
            let aliased = declared != resolved;
            // A link relinked since validation (by this agent or a parent) could aim the mount at
            // an `ro` root this agent does not even hold, so it must still land in a writable root.
            let in_writable_root = located().any(|((_, rw_locations), mode)| {
                *mode == Some(RootMode::Rw) && holds_resolved(rw_locations)
            });
            if aliased && !in_writable_root {
                warn!(
                    sandbox.rw = %listed.display(),
                    sandbox.resolved = %resolved.display(),
                    "sandbox rw path resolves outside every writable root at call time"
                );
                return Err(invalid_rw(
                    listed,
                    &format!(
                        "resolves to `{}`, outside every writable root",
                        resolved.display()
                    ),
                ));
            }
            let opens = |ro_location: &&PathBuf| {
                if aliased {
                    overlaps_ro_root(&resolved, ro_location)
                } else {
                    resolved != **ro_location && resolved.starts_with(ro_location)
                }
            };
            let ro_roots = located().filter(|((root, _), _)| root.mode() == RootMode::Ro);
            for ((ro, ro_locations), _) in ro_roots {
                let Some(ro_location) = ro_locations.iter().find(opens) else {
                    continue;
                };
                let ro_declared = declared_path(ro.path());
                // Only an `rw` root configured inside the `ro` root may carry a writable mount there.
                let nested_in_rw_root = located().any(|((rw, rw_locations), mode)| {
                    let inner_declared = declared_path(rw.path());
                    *mode == Some(RootMode::Rw)
                        && inner_declared != ro_declared
                        && inner_declared.starts_with(&ro_declared)
                        && declared.starts_with(&inner_declared)
                        && holds_resolved(rw_locations)
                });
                if !nested_in_rw_root {
                    warn!(
                        sandbox.rw = %listed.display(),
                        sandbox.resolved = %resolved.display(),
                        root.path = %ro.path().display(),
                        "sandbox rw path overlaps an ro root at call time"
                    );
                    return Err(ro_overlap(listed, &resolved, ro_location));
                }
            }
        }
        Ok(())
    }

    /// Refuses an `ro` root whose path runs through a symlink in a writable mount: the read-only
    /// bind sits on the target, so Bash could swap the link and fill the declared root path.
    fn refuse_replaceable_link(&self, root: &Path) -> Result<(), SandboxError> {
        let lexical = std::path::absolute(root)
            .map_err(|e| invalid_root(root, &format!("cannot be made absolute ({e})")))?;
        let mut prefix = PathBuf::new();
        for component in lexical.components() {
            prefix.push(component);
            let (Component::Normal(name), Some(parent)) = (component, prefix.parent()) else {
                continue;
            };
            let meta = probe_fs!(
                Probe::BashRootMetadata,
                at & prefix,
                prefix.symlink_metadata()
            )
            .map_err(|e| {
                invalid_root(
                    root,
                    &format!("cannot inspect `{}` ({e})", prefix.display()),
                )
            })?;
            if !meta.file_type().is_symlink() {
                continue;
            }
            let location = probe_fs!(Probe::BashLinkParent, at parent, parent.canonicalize())
                .map_err(|e| {
                    invalid_root(
                        root,
                        &format!("cannot resolve `{}` ({e})", parent.display()),
                    )
                })?
                .join(name);
            if let Some(mount) = self.writable_mount_holding(&location) {
                warn!(
                    root.path = %root.display(),
                    link.path = %location.display(),
                    mount.path = %mount.display(),
                    "ro root reached through a replaceable symlink"
                );
                return Err(invalid_root(
                    root,
                    &format!(
                        "is reached through the symlink `{}`, which Bash could replace inside the writable mount `{}`",
                        location.display(),
                        mount.display()
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The mount that decides `path`'s mode, when it is writable: the deepest bind holding it,
    /// with a path listed both ways mounted read-only as `ordered_binds` does.
    fn writable_mount_holding(&self, path: &Path) -> Option<&Path> {
        let deepest = self
            .ro
            .iter()
            .chain(&self.rw)
            .filter(|mount| path.starts_with(mount))
            .max_by_key(|mount| mount.components().count())?;
        (!self.ro.contains(deepest)).then_some(deepest.as_path())
    }
}

const DOTDOT_REASON: &str = "contains `..`, which would escape the declared location";

fn has_dotdot(path: &Path) -> bool {
    path.components().any(|c| c == Component::ParentDir)
}

fn invalid_root(path: &Path, reason: &str) -> SandboxError {
    SandboxError::InvalidPath {
        path: path.display().to_string(),
        field: "roots",
        reason: reason.to_string(),
    }
}

fn invalid_rw(path: &Path, reason: &str) -> SandboxError {
    SandboxError::InvalidPath {
        path: path.display().to_string(),
        field: "rw",
        reason: reason.to_string(),
    }
}

fn shape_problem(path: &Path) -> Option<&'static str> {
    if path.as_os_str().is_empty() {
        return Some("is empty");
    }
    if path.to_string_lossy().contains('\0') {
        return Some("contains a NUL byte");
    }
    if has_dotdot(path) {
        return Some(DOTDOT_REASON);
    }
    if path.parent().is_none() && path.is_absolute() {
        return Some("is the file system root; list the directories the command needs");
    }
    None
}

fn resolve_path(path: &Path, base: &Path, field: &'static str) -> Result<PathBuf, SandboxError> {
    let invalid = |reason: String| SandboxError::InvalidPath {
        path: path.display().to_string(),
        field,
        reason,
    };
    if let Some(reason) = shape_problem(path) {
        return Err(invalid(reason.to_string()));
    }
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    // Canonicalizing also proves existence, and a mount that is a symlink
    // would otherwise expose its target under a different name.
    joined
        .canonicalize()
        .map_err(|e| invalid(format!("cannot be resolved ({e})")))
}

/// One sandbox to resolve at run start, with the roots its `rw` paths must
/// stay inside when the agent confines its file tools to some.
#[derive(Debug)]
pub struct SandboxSite<'a> {
    pub spec: &'a mut SandboxSpec,
    pub roots: Option<&'a [Root]>,
}

/// Locate the backend and resolve each configured sandbox against `base`.
/// Returns `None` without calling `locate` when `sites` is empty.
///
/// Embedders must call this before `ScriptRunner::run`: it alone canonicalizes
/// the paths and checks `rw` against the roots. Skipping it leaves paths
/// unresolved and `rw` unchecked against the roots, and without the feature
/// defers refusal to each sandboxed call.
///
/// Errors: `SandboxError::FeatureDisabled` in a build without the `sandbox`
/// feature; otherwise `SandboxError` when `bwrap` is missing or unsupported, a
/// path does not resolve, or an `rw` path leaves its agent's roots or overlaps
/// an `ro` root once symlinks are followed.
pub fn prepare<'a, F, B>(
    sites: impl IntoIterator<Item = SandboxSite<'a>>,
    base: &Path,
    locate: F,
) -> Result<Option<Arc<dyn SandboxBackend>>, SandboxError>
where
    F: FnOnce() -> Result<B, SandboxError>,
    B: SandboxBackend + 'static,
{
    let mut sites = sites.into_iter().peekable();
    if sites.peek().is_none() {
        return Ok(None);
    }
    require_feature()?;
    let backend = locate()?;
    let mut count = 0_usize;
    for SandboxSite { spec, roots } in sites {
        let declared = spec.rw.clone();
        spec.resolve(base)?;
        if let Some(roots) = roots {
            check_rw_in_roots(&declared, &spec.rw, roots)?;
        }
        count += 1;
    }
    info!(sandbox.count = count, "sandboxes ready");
    Ok(Some(Arc::new(backend)))
}

/// Refuses in a build without the `sandbox` feature, before any host lookup.
fn require_feature() -> Result<(), SandboxError> {
    if cfg!(feature = "sandbox") {
        Ok(())
    } else {
        Err(SandboxError::FeatureDisabled)
    }
}

/// Refuse sandboxed calls when the feature or an executor's backend is unavailable.
pub(crate) fn require_prepared(
    backend: Option<&Arc<dyn SandboxBackend>>,
) -> Result<Arc<dyn SandboxBackend>, SandboxError> {
    require_feature()?;
    backend.cloned().ok_or(SandboxError::NotPrepared)
}

/// Use the result of a canonicalization, keeping the absolute spelling for missing paths.
pub(crate) fn canonical_or_absolute(path: &Path, resolved: std::io::Result<PathBuf>) -> PathBuf {
    resolved
        .or_else(|_| std::path::absolute(path))
        .unwrap_or_else(|_| path.to_path_buf())
}

/// Whether a writable `path` equals, contains or lies under `ro_root`, compared by whole
/// components; both paths must already be canonical.
pub(crate) fn overlaps_ro_root(path: &Path, ro_root: &Path) -> bool {
    path.starts_with(ro_root) || ro_root.starts_with(path)
}

fn check_rw_in_roots(
    declared: &[PathBuf],
    resolved: &[PathBuf],
    roots: &[Root],
) -> Result<(), SandboxError> {
    let roots: Vec<(PathBuf, RootMode)> = roots
        .iter()
        .map(|root| {
            root.path()
                .canonicalize()
                .map(|path| (path, root.mode()))
                .map_err(|e| invalid_root(root.path(), &format!("cannot be resolved ({e})")))
        })
        .collect::<Result<_, _>>()?;
    for (declared, resolved) in declared.iter().zip(resolved) {
        if !roots.iter().any(|(root, _)| resolved.starts_with(root)) {
            return Err(SandboxError::RwOutsideRoots {
                path: declared.display().to_string(),
                resolved: resolved.display().to_string(),
            });
        }
        // Validation compares lexically; a symlink alias would otherwise make an
        // `ro` root writable in Bash.
        let overlapped = roots
            .iter()
            .find(|(root, mode)| *mode == RootMode::Ro && overlaps_ro_root(resolved, root));
        if let Some((root, _)) = overlapped {
            return Err(ro_overlap(declared, resolved, root));
        }
    }
    Ok(())
}

fn ro_overlap(declared: &Path, resolved: &Path, ro_root: &Path) -> SandboxError {
    invalid_rw(
        declared,
        &format!(
            "resolves to `{}`, which overlaps the `ro` root `{}`",
            resolved.display(),
            ro_root.display()
        ),
    )
}

/// A root's declared path made absolute and lexically normalized (`.` dropped, `..` popped).
fn declared_path(path: &Path) -> PathBuf {
    // `absolute` fails only on an empty path, which no root location can hold anyway.
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut normal = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {},
            Component::ParentDir => {
                normal.pop();
            },
            other => normal.push(other),
        }
    }
    normal
}

/// Each root's write mode (`locations` empty when unresolved): `None` skips an `rw` root unresolved or moved
/// out of its declared parent; `Ro` demotes one a run-time link put in an `ro` root it is not declared under.
pub(crate) fn root_write_modes(
    roots: &[Root],
    locations: &[Vec<PathBuf>],
) -> Vec<Option<RootMode>> {
    let declared: Vec<PathBuf> = roots
        .iter()
        .map(|root| declared_path(root.path()))
        .collect();
    let others = |i: usize| {
        roots
            .iter()
            .zip(locations)
            .zip(&declared)
            .enumerate()
            .filter(move |(j, _)| *j != i)
            .map(|(_, ((root, locs), declared))| (root, locs, declared))
    };
    roots
        .iter()
        .zip(locations)
        .enumerate()
        .map(|(i, (root, locs))| {
            if root.mode() == RootMode::Ro {
                return Some(RootMode::Ro);
            }
            let location = locs.first()?;
            let relocated_from = others(i).find(|(_, parent_locs, parent_declared)| {
                declared[i] != **parent_declared
                    && declared[i].starts_with(parent_declared)
                    && !parent_locs.is_empty()
                    && !parent_locs.iter().any(|parent| location.starts_with(parent))
            });
            if let Some((parent, _, _)) = relocated_from {
                debug!(
                    root.path = %root.path().display(),
                    root.location = %location.display(),
                    parent.path = %parent.path().display(),
                    "skipping an rw root that no longer sits inside the root it is declared under"
                );
                return None;
            }
            let escaped_into = others(i).find(|(ro, ro_locs, ro_declared)| {
                ro.mode() == RootMode::Ro
                    && ro_locs.iter().any(|ro_location| location.starts_with(ro_location))
                    && !declared[i].starts_with(ro_declared)
            });
            if let Some((ro, _, _)) = escaped_into {
                debug!(
                    root.path = %root.path().display(),
                    root.location = %location.display(),
                    ro_root.path = %ro.path().display(),
                    "treating an rw root located in an ro root it is not declared under as read-only"
                );
                return Some(RootMode::Ro);
            }
            Some(RootMode::Rw)
        })
        .collect()
}

// Keep the operation in the same synchronous call as the test observer.
macro_rules! probe_fs {
    ($probe:expr, at $path:expr, $operation:expr $(,)?) => {{
        #[cfg(test)]
        let result = $crate::sandbox::probe_test::observe($probe, $path, || $operation);
        #[cfg(not(test))]
        let result = $operation;
        result
    }};
    ($probe:expr, in $sandbox:expr, $operation:expr $(,)?) => {{
        #[cfg(test)]
        let result =
            $crate::sandbox::probe_test::observe_for_sandbox($probe, $sandbox, || $operation);
        #[cfg(not(test))]
        let result = $operation;
        result
    }};
}

pub(crate) use probe_fs;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod probe_test {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, mpsc};
    use std::thread;
    use std::time::Duration;

    /// Distinguishes probes when several filesystem operations visit one path.
    #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
    pub(crate) enum Probe {
        RebaseCurrentDir,
        RebaseOldRoot,
        RebaseWorkspace,
        RebaseMount,
        BashRoot,
        BashRwMount,
        BashRootMetadata,
        BashLinkParent,
        BashCwdFallback,
        BashPrivateCwdFallback,
        ShellCwdFallback,
        BwrapCwd,
        #[cfg(feature = "sandbox")]
        BwrapSystemMetadata,
        #[cfg(feature = "sandbox")]
        BwrapSystemReadLink,
        #[cfg(feature = "sandbox")]
        BwrapNetworkDir,
        CommandOverlapMount,
        CommandOverlapRoot,
    }

    type Callback = Box<dyn FnOnce() + Send>;
    static OBSERVERS: Mutex<BTreeMap<(Probe, PathBuf), Callback>> = Mutex::new(BTreeMap::new());

    fn wait_for_heartbeat(probe: Probe, path: &Path) {
        let observer = {
            let mut observers = OBSERVERS.lock().expect("probe registry");
            match probe {
                // A rebase observer can register the unique fixture containing its destination.
                Probe::RebaseCurrentDir
                | Probe::RebaseOldRoot
                | Probe::RebaseWorkspace
                | Probe::RebaseMount => path
                    .ancestors()
                    .find_map(|dir| observers.remove(&(probe, dir.to_path_buf()))),
                _ => observers.remove(&(probe, path.to_path_buf())),
            }
        };
        if let Some(observer) = observer {
            observer();
        }
    }

    /// Waits outside the registry lock before the filesystem operation runs on this thread.
    pub(crate) fn observe<T>(probe: Probe, path: &Path, operation: impl FnOnce() -> T) -> T {
        wait_for_heartbeat(probe, path);
        operation()
    }

    /// Uses the invocation's private mount to identify a lookup of a shared host path.
    pub(crate) fn observe_for_sandbox<T>(
        probe: Probe,
        spec: Option<&super::SandboxSpec>,
        operation: impl FnOnce() -> T,
    ) -> T {
        if let Some(spec) = spec {
            for mount in spec.ro.iter().chain(&spec.rw) {
                wait_for_heartbeat(probe, mount);
            }
        }
        operation()
    }

    #[cfg(all(feature = "sandbox", target_os = "linux"))]
    /// Runs `action` just before the probed operation reaches `path`, so a test can
    /// change the filesystem at one exact point of a synchronous call.
    pub(crate) fn with_action<T>(
        probe: Probe,
        path: &Path,
        action: impl FnOnce() + Send + 'static,
        run: impl FnOnce() -> T,
    ) -> T {
        let key = (probe, path.to_path_buf());
        let previous = OBSERVERS
            .lock()
            .expect("probe registry")
            .insert(key.clone(), Box::new(action));
        assert!(
            previous.is_none(),
            "duplicate {probe:?} observer at {path:?}"
        );
        let result = run();
        OBSERVERS.lock().expect("probe registry").remove(&key);
        result
    }

    /// Holds a worker probe until a sibling on the current-thread runtime advances.
    pub(crate) fn with_heartbeat<T>(
        probe: Probe,
        path: &Path,
        run: impl Future<Output = T>,
    ) -> impl Future<Output = T> {
        let run = Box::pin(run);
        async move {
            let runtime = thread::current().id();
            let (entered, waiting) = tokio::sync::oneshot::channel();
            let (beat, acknowledge) = mpsc::channel();
            let observer = Box::new(move || {
                let on_worker = thread::current().id() != runtime;
                entered.send(on_worker).expect("heartbeat receiver");
                if on_worker {
                    acknowledge
                        .recv_timeout(Duration::from_secs(5))
                        .expect("runtime heartbeat while the probe is pending");
                }
            });
            let key = (probe, path.to_path_buf());
            let previous = OBSERVERS
                .lock()
                .expect("probe registry")
                .insert(key.clone(), observer);
            assert!(
                previous.is_none(),
                "duplicate {probe:?} observer at {path:?}"
            );

            let joined = tokio::time::timeout(Duration::from_secs(8), async {
                tokio::join!(run, async {
                    let on_worker = waiting.await.expect("probe observer");
                    if on_worker {
                        beat.send(()).expect("probe still waiting");
                    }
                    on_worker
                })
            })
            .await;
            OBSERVERS.lock().expect("probe registry").remove(&key);
            let (result, on_worker) = joined
                .unwrap_or_else(|_| panic!("{probe:?} at {path:?} or its operation timed out"));
            assert!(on_worker, "{probe:?} ran on the async runtime thread");
            result
        }
    }
}
