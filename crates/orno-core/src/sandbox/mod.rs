//! Filesystem and network confinement for commands and the `Bash` tool.
//!
//! A [`SandboxSpec`] declares what a child may touch; [`Bwrap`] turns it into
//! a bubblewrap invocation. Bubblewrap on Linux is the only backend, so a
//! configured sandbox on any other platform, without `bwrap` installed, or
//! in a build without the `sandbox` feature, stops the run at start-up
//! ([`prepare`]) instead of running unconfined.

mod bwrap;

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tracing::info;

pub use bwrap::Bwrap;

use crate::error::SandboxError;
use crate::pipeline::{Root, RootMode};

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

    /// This spec plus a bind for every root it does not already list: an `ro`
    /// root as `ro`, an `rw` root as `rw`. Listed paths keep their own mode.
    ///
    /// Errors: `SandboxError::InvalidPath` when a root cannot be canonicalized.
    pub(crate) fn with_root_binds(&self, roots: &[Root]) -> Result<Self, SandboxError> {
        let mut spec = self.clone();
        for root in roots {
            let path = root
                .path()
                .canonicalize()
                .map_err(|e| SandboxError::InvalidPath {
                    path: root.path().display().to_string(),
                    field: "roots",
                    reason: format!("cannot be resolved ({e})"),
                })?;
            if self.ro.contains(&path) || self.rw.contains(&path) {
                continue;
            }
            match root.mode() {
                RootMode::Ro => spec.ro.push(path),
                RootMode::Rw => spec.rw.push(path),
            }
        }
        Ok(spec)
    }
}

fn shape_problem(path: &Path) -> Option<&'static str> {
    if path.as_os_str().is_empty() {
        return Some("is empty");
    }
    if path.to_string_lossy().contains('\0') {
        return Some("contains a NUL byte");
    }
    if path.components().any(|c| c == Component::ParentDir) {
        return Some("contains `..`, which would escape the declared location");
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

/// Run-start check for every configured sandbox: find `bwrap` through
/// `locate`, then resolve each spec's paths against `base`. Returns `None`
/// without calling `locate` when `sites` is empty, so a run without sandboxes
/// never needs bubblewrap.
///
/// Embedders must call this before `ScriptRunner::run`: it alone canonicalizes
/// the paths and checks `rw` against the roots. Skipping it leaves paths
/// unresolved and `rw` unchecked against the roots, and without the feature
/// defers refusal to each sandboxed call.
///
/// Errors: `SandboxError::FeatureDisabled` in a build without the `sandbox`
/// feature; otherwise `SandboxError` when `bwrap` is missing or unsupported, a
/// path does not resolve, or an `rw` path leaves its agent's roots once
/// symlinks are followed.
pub fn prepare<'a>(
    sites: impl IntoIterator<Item = SandboxSite<'a>>,
    base: &Path,
    locate: impl FnOnce() -> Result<Bwrap, SandboxError>,
) -> Result<Option<Arc<Bwrap>>, SandboxError> {
    let mut sites = sites.into_iter().peekable();
    if sites.peek().is_none() {
        return Ok(None);
    }
    require_feature()?;
    let bwrap = locate()?;
    let mut count = 0_usize;
    for SandboxSite { spec, roots } in sites {
        let declared = spec.rw.clone();
        spec.resolve(base)?;
        if let Some(roots) = roots {
            check_rw_in_roots(&declared, &spec.rw, roots)?;
        }
        count += 1;
    }
    info!(
        sandbox.count = count,
        sandbox.bwrap = %bwrap.program().display(),
        "sandboxes ready"
    );
    Ok(Some(Arc::new(bwrap)))
}

/// Refuses in a build without the `sandbox` feature, before any host lookup.
fn require_feature() -> Result<(), SandboxError> {
    if cfg!(feature = "sandbox") {
        Ok(())
    } else {
        Err(SandboxError::FeatureDisabled)
    }
}

/// The refusal for a sandboxed call reaching an executor that holds no `Bwrap`.
pub(crate) fn missing_bwrap() -> SandboxError {
    match require_feature() {
        Ok(()) => SandboxError::NotPrepared,
        Err(disabled) => disabled,
    }
}

fn check_rw_in_roots(
    declared: &[PathBuf],
    resolved: &[PathBuf],
    roots: &[Root],
) -> Result<(), SandboxError> {
    let roots: Vec<PathBuf> = roots
        .iter()
        .map(|root| {
            root.path()
                .canonicalize()
                .map_err(|e| SandboxError::InvalidPath {
                    path: root.path().display().to_string(),
                    field: "roots",
                    reason: format!("cannot be resolved ({e})"),
                })
        })
        .collect::<Result<_, _>>()?;
    for (declared, resolved) in declared.iter().zip(resolved) {
        if !roots.iter().any(|root| resolved.starts_with(root)) {
            return Err(SandboxError::RwOutsideRoots {
                path: declared.display().to_string(),
                resolved: resolved.display().to_string(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
