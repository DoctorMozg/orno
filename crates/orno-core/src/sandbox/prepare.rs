//! Run-start sandbox preparation, feature-gate checks, and root containment.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::SandboxError;
use crate::vocab::{Root, RootMode};

use super::{SandboxBackend, SandboxSpec, invalid_root, overlaps_ro_root, ro_overlap};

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
    tracing::event!(
        target: "orno_core::sandbox",
        tracing::Level::INFO,
        sandbox.count = count,
        "sandboxes ready"
    );
    Ok(Some(Arc::new(backend)))
}

/// Refuses in a build without the `sandbox` feature, before any host lookup.
pub(super) fn require_feature() -> Result<(), SandboxError> {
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
