//! Call-time root bind derivation, symlink checks, and root write modes.

use std::path::{Component, Path, PathBuf};

use crate::error::SandboxError;
use crate::vocab::{Root, RootMode};

#[cfg(test)]
use super::probe_test::Probe;
use super::{
    DOTDOT_REASON, SandboxSpec, has_dotdot, invalid_root, invalid_rw, overlaps_ro_root, probe_fs,
    ro_overlap,
};

macro_rules! sandbox_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::sandbox", tracing::Level::DEBUG, $($tt)*)
    };
}

macro_rules! sandbox_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::sandbox", tracing::Level::WARN, $($tt)*)
    };
}

impl SandboxSpec {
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
            sandbox_debug!(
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
            sandbox_warn!(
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
    pub(super) fn refuse_dotdot(&self) -> Result<(), SandboxError> {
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
                sandbox_warn!(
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
                    sandbox_warn!(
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
                sandbox_warn!(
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
    pub(super) fn writable_mount_holding(&self, path: &Path) -> Option<&Path> {
        let deepest = self
            .ro
            .iter()
            .chain(&self.rw)
            .filter(|mount| path.starts_with(mount))
            .max_by_key(|mount| mount.components().count())?;
        (!self.ro.contains(deepest)).then_some(deepest.as_path())
    }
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
                sandbox_debug!(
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
                sandbox_debug!(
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
