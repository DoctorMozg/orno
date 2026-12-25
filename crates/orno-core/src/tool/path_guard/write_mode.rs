//! Write-mode resolution across `ro`/`rw` roots and dangling-symlink coverage.

use std::path::{Component, Path, PathBuf};

use crate::error::ToolError;
use crate::events::ToolDenialCode;
use crate::pipeline::{Root, RootMode};
use crate::sandbox::root_write_modes;

use super::{denied, display_roots, normalize_path};

macro_rules! path_guard_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::tool::path_guard", tracing::Level::DEBUG, $($tt)*)
    };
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
                path_guard_debug!(
                    root.path = %path.display(),
                    error = %e,
                    "cannot read a dangling link on the way to a read-only root",
                );
                return None;
            },
        }
    }
    path_guard_debug!(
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
    path_guard_debug!(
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
                path_guard_debug!(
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
pub(in crate::tool) fn check_writable(
    roots: &[Root],
    resolved: &Path,
) -> Result<PathBuf, ToolError> {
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
            path_guard_debug!(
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
