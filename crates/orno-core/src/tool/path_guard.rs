//! Filesystem root-jail for the `Read` / `Write` / `Edit` / `Grep` / `Glob`
//! builtin tools and the `Bash` `cwd`.
//!
//! The jail sits inside the handler, distinct from the effect-based
//! policy gate in `LoopAgent::check_policy_and_invoke`. A path-traversal
//! attempt is a runtime safety violation, not a policy mismatch the
//! model can retry around, so it returns `ToolError::Denied`.
//!
//! Resolution is symlink-safe even for targets that do not exist yet:
//! the deepest existing ancestor is canonicalized and must sit inside the
//! canonical root, then the not-yet-existing tail is re-appended. Literal
//! `..` components are rejected up front, so the tail cannot climb out.

use std::path::{Component, Path, PathBuf};

use tracing::debug;

use crate::error::{RecoverableKind, ToolError};
use crate::events::ToolDenialCode;
use crate::pipeline::{Root, RootMode};
use crate::sandbox::root_write_modes;

use super::fs_util::{path_denial, run_blocking};

pub(super) fn denied(code: ToolDenialCode, reason: String) -> ToolError {
    ToolError::Denied { code, reason }
}

fn io_err(source: std::io::Error) -> ToolError {
    ToolError::Invocation {
        name: "path_guard".to_string(),
        source: Box::new(source),
    }
}

fn path_error(path: &Path, source: std::io::Error) -> ToolError {
    path_denial(path, &source).unwrap_or_else(|| io_err(source))
}

/// Drop `.` components without touching the filesystem. `..` is NOT
/// handled here; callers reject it first.
fn normalize_path(path: &Path) -> PathBuf {
    path.components()
        .filter(|c| *c != Component::CurDir)
        .collect()
}

fn reject_malformed(requested: &str) -> Result<(), ToolError> {
    if Path::new(requested)
        .components()
        .any(|c| c == Component::ParentDir)
    {
        return Err(denied(
            ToolDenialCode::OutsideRoots,
            format!("path contains `..` components: {requested}"),
        ));
    }
    if requested.is_empty() {
        return Err(denied(
            ToolDenialCode::InvalidPath,
            "path has no file-name component: empty path".to_string(),
        ));
    }
    Ok(())
}

/// Resolve `requested` against `root` and verify the result stays inside
/// it. Returns the canonical absolute path; `ToolError::Denied` on
/// rejection. Relative inputs are joined to the canonical root (never the
/// process cwd). The target and intermediate directories need not exist.
pub(super) fn resolve_in_root(root: &Path, requested: &str) -> Result<PathBuf, ToolError> {
    reject_malformed(requested)?;
    let req_path = Path::new(requested);

    let canon_root = root.canonicalize().map_err(|e| path_error(root, e))?;
    let joined = normalize_path(&canon_root.join(req_path));

    // A dangling link is an existing entry and must never be treated as a free slot.
    let mut existing = None;
    for ancestor in joined.ancestors() {
        match ancestor.symlink_metadata() {
            Ok(_) => {
                existing = Some(ancestor);
                break;
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {},
            Err(e) => return Err(path_error(ancestor, e)),
        }
    }
    let existing = existing.ok_or_else(|| {
        denied(
            ToolDenialCode::InvalidPath,
            format!("no existing ancestor for path: {requested}"),
        )
    })?;
    let canon_existing = existing
        .canonicalize()
        .map_err(|e| path_error(existing, e))?;

    if !canon_existing.starts_with(&canon_root) {
        return Err(denied(
            ToolDenialCode::OutsideRoots,
            format!(
                "path `{}` is outside the allowed root `{}`",
                canon_existing.display(),
                canon_root.display(),
            ),
        ));
    }

    let tail = joined
        .strip_prefix(existing)
        .expect("ancestor is a prefix of the path it came from");
    if tail.as_os_str().is_empty() {
        return Ok(canon_existing);
    }
    if joined.file_name().is_none() {
        return Err(denied(
            ToolDenialCode::InvalidPath,
            format!("path has no file-name component: {requested}"),
        ));
    }
    Ok(canon_existing.join(tail))
}

/// What a jailed tool does with a path. Reads may land in any root; a write
/// needs the most specific root holding the path to be `rw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Read,
    Write,
}

fn display_roots(roots: &[Root]) -> String {
    roots
        .iter()
        .map(|r| r.path().display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Same hop bound as Linux `MAXSYMLINKS`.
const MAX_LINK_HOPS: usize = 40;

/// Every place a missing `ro` root can appear: its own path and, through each
/// dangling link on the way, the link's target. `None` when one is unknowable.
fn ro_root_locations(path: &Path) -> Option<Vec<PathBuf>> {
    let mut abs = normalize_path(&std::path::absolute(path).ok()?);
    let mut locations = Vec::new();
    for _ in 0..=MAX_LINK_HOPS {
        // Unlike `resolve_in_root`, step past a dangling link to its parent, so
        // the root still covers its own lexical path.
        let (ancestor, canon_ancestor) = abs
            .ancestors()
            .find_map(|a| a.canonicalize().ok().map(|canon| (a, canon)))?;
        let tail = abs
            .strip_prefix(ancestor)
            .expect("ancestor is a prefix of the path it came from");
        // The tail does not exist, so the OS cannot resolve `..` in it, and a
        // lexical reduction would misplace a `..` that follows a symlink.
        if tail.components().any(|c| c == Component::ParentDir) {
            return None;
        }
        locations.push(canon_ancestor.join(tail));
        match follow_dangling_link(ancestor, &canon_ancestor, tail) {
            Ok(Some(next)) => abs = next,
            Ok(None) => return Some(locations),
            Err(e) => {
                tracing::debug!(
                    root.path = %path.display(),
                    error = %e,
                    "cannot read a dangling link on the way to a read-only root",
                );
                return None;
            },
        }
    }
    tracing::debug!(
        root.path = %path.display(),
        max_hops = MAX_LINK_HOPS,
        "read-only root sits behind too many dangling links",
    );
    None
}

/// The path `ancestor/tail` would take if the dangling link at its first missing
/// component were followed; `Ok(None)` when that component is no link.
fn follow_dangling_link(
    ancestor: &Path,
    canon_ancestor: &Path,
    tail: &Path,
) -> std::io::Result<Option<PathBuf>> {
    let mut rest = tail.components();
    let Some(first) = rest.next() else {
        return Ok(None);
    };
    let link = ancestor.join(first);
    let is_link = link
        .symlink_metadata()
        .is_ok_and(|meta| meta.file_type().is_symlink());
    if !is_link {
        return Ok(None);
    }
    let target = std::fs::read_link(&link)?;
    tracing::debug!(
        link.path = %link.display(),
        link.target = %target.display(),
        "read-only root also covers a dangling link's target",
    );
    // A relative target resolves against the directory holding the link.
    Ok(Some(normalize_path(
        &canon_ancestor.join(target).join(rest.as_path()),
    )))
}

/// Where `root` sits for a write check; empty for an `rw` root that cannot be
/// resolved, which is skipped (it must not decide for paths inside an `ro` root).
fn write_root_locations(root: &Root) -> Result<Vec<PathBuf>, ToolError> {
    match root.mode() {
        RootMode::Rw => match root.path().canonicalize() {
            Ok(location) => Ok(vec![location]),
            Err(e) => {
                tracing::debug!(
                    root.path = %root.path().display(),
                    error = %e,
                    "skipping an rw root that cannot be resolved",
                );
                Ok(Vec::new())
            },
        },
        RootMode::Ro => ro_root_locations(root.path()).ok_or_else(|| {
            denied(
                ToolDenialCode::ReadOnlyRoot,
                format!(
                    "the read-only root `{}` cannot be located, so no write can be checked against it",
                    root.path().display(),
                ),
            )
        }),
    }
}

/// A missing or relocated `rw` root is skipped; an unlocatable `ro` root denies every write.
pub(super) fn check_writable(roots: &[Root], resolved: &Path) -> Result<PathBuf, ToolError> {
    let locations = roots
        .iter()
        .map(write_root_locations)
        .collect::<Result<Vec<_>, _>>()?;
    let modes = root_write_modes(roots, &locations);
    let mut deciding: Option<(&Root, RootMode, &Path)> = None;
    for ((root, root_locations), mode) in roots.iter().zip(&locations).zip(modes) {
        let Some(mode) = mode else {
            continue;
        };
        let deepest = root_locations
            .iter()
            .filter(|location| resolved.starts_with(location))
            .max_by_key(|location| location.components().count());
        let Some(location) = deepest else {
            continue;
        };
        let wins = deciding.is_none_or(|(_, best_mode, best)| {
            let depth = location.components().count();
            let best_depth = best.components().count();
            depth > best_depth || (depth == best_depth && best_mode == RootMode::Rw)
        });
        if wins {
            deciding = Some((root, mode, location));
        }
    }
    match deciding {
        Some((_, RootMode::Rw, location)) => Ok(location.to_path_buf()),
        Some((root, _, _)) => {
            tracing::debug!(
                file.path = %resolved.display(),
                root.path = %root.path().display(),
                root.mode = ?root.mode(),
                "write denied by the deepest read-only root"
            );
            let reason = if root.mode() == RootMode::Rw {
                format!(
                    "path `{}` is inside a read-only root, which the `rw` root `{}` now resolves into without being declared under it",
                    resolved.display(),
                    root.path().display(),
                )
            } else {
                format!(
                    "path `{}` is inside the read-only root `{}`; writes need an `rw` root",
                    resolved.display(),
                    root.path().display(),
                )
            };
            Err(denied(ToolDenialCode::ReadOnlyRoot, reason))
        },
        None => Err(denied(
            ToolDenialCode::OutsideRoots,
            format!(
                "path `{}` is outside the allowed roots [{}]",
                resolved.display(),
                display_roots(roots),
            ),
        )),
    }
}

/// A `..` in a root would make its lexical depth and nesting lie about where it lands,
/// so a code-built `rw` root could out-rank an `ro` one; refuse it before any resolution.
fn reject_dotdot_roots(roots: &[Root]) -> Result<(), ToolError> {
    match roots
        .iter()
        .find(|root| root.path().components().any(|c| c == Component::ParentDir))
    {
        Some(root) => Err(denied(
            ToolDenialCode::InvalidPath,
            format!(
                "root `{}` contains `..`; roots must name their directory directly",
                root.path().display(),
            ),
        )),
        None => Ok(()),
    }
}

/// Resolve `requested` against the declared `roots`. A relative path is
/// joined to `roots[0]`; an absolute path may land inside any root. A
/// [`Access::Write`] needs the deepest root holding the resolved path to be
/// `rw`, with `ro` winning a tie; a relative path takes its mode from that
/// deepest root too, not from `roots[0]`. Empty `roots` is a denial, never
/// an unrestricted pass.
pub(super) fn resolve_in_roots(
    roots: &[Root],
    requested: &str,
    access: Access,
) -> Result<PathBuf, ToolError> {
    let Some(first) = roots.first() else {
        return Err(denied(
            ToolDenialCode::NoRoots,
            "no jail boundary is configured: `roots` is empty".to_string(),
        ));
    };
    reject_dotdot_roots(roots)?;
    reject_malformed(requested)?;
    let candidates = if Path::new(requested).is_absolute() {
        roots
    } else {
        std::slice::from_ref(first)
    };

    let mut first_failure = None;
    for root in candidates {
        match resolve_in_root(root.path(), requested) {
            Ok(resolved) => {
                if access == Access::Write {
                    check_writable(roots, &resolved)?;
                }
                return Ok(resolved);
            },
            Err(e) => {
                first_failure.get_or_insert(e);
            },
        }
    }
    let failure = first_failure.expect("a candidate root either resolved or failed");
    if candidates.len() == 1 {
        return Err(failure);
    }
    // Every root refused the path. Name them all so the model sees the
    // full allowed set instead of only `roots[0]`.
    match failure {
        ToolError::Denied {
            code: ToolDenialCode::OutsideRoots,
            ..
        } => Err(denied(
            ToolDenialCode::OutsideRoots,
            format!(
                "path `{requested}` is outside the allowed roots [{}]",
                display_roots(roots),
            ),
        )),
        other => Err(other),
    }
}

/// Reject a non-regular target before any open, since opening a FIFO blocks forever.
/// A directory given to `Read` is the model's mistake, so it stays recoverable.
pub(super) fn ensure_regular_file(
    path: &Path,
    access: Access,
    protected: bool,
) -> Result<(), ToolError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() && access == Access::Read => {
            let trace_path = (!protected).then(|| path.display());
            debug!(
                file.path = trace_path.map(tracing::field::display),
                "read target is a directory"
            );
            Err(ToolError::Recoverable {
                name: "Read".to_string(),
                kind: RecoverableKind::InvalidData,
                message: format!("`{}` is a directory, not a file", path.display()),
            })
        },
        Ok(meta) if meta.is_symlink() => Err(denied(
            ToolDenialCode::Symlink,
            format!("refusing to follow a symlink at `{}`", path.display()),
        )),
        Ok(meta) if !meta.is_file() => Err(denied(
            ToolDenialCode::InvalidPath,
            format!("path `{}` is not a regular file", path.display()),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(path_error(path, e)),
    }
}

/// Resolve a directory-or-file path inside `roots` off the async runtime.
pub(super) async fn jail_path(
    roots: &[Root],
    requested: &str,
    access: Access,
) -> Result<PathBuf, ToolError> {
    let (roots, requested) = (roots.to_vec(), requested.to_string());
    run_blocking("path_guard", move || {
        resolve_in_roots(&roots, &requested, access)
    })
    .await
}

/// Like [`jail_path`], additionally rejecting non-regular existing targets.
#[cfg(test)]
pub(super) async fn jail_file(
    roots: &[Root],
    requested: &str,
    access: Access,
) -> Result<PathBuf, ToolError> {
    jail_file_with_trace(roots, requested, access, false).await
}

pub(super) async fn jail_file_with_trace(
    roots: &[Root],
    requested: &str,
    access: Access,
    protected: bool,
) -> Result<PathBuf, ToolError> {
    let (roots, requested) = (roots.to_vec(), requested.to_string());
    run_blocking("path_guard", move || {
        let resolved = resolve_in_roots(&roots, &requested, access)?;
        ensure_regular_file(&resolved, access, protected)?;
        Ok(resolved)
    })
    .await
}

#[cfg(test)]
mod tests;
