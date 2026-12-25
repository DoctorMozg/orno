//! Read-only root overlap and command-mount confinement checks.

use std::path::{Path, PathBuf};

/// Whether a writable `path` equals, contains or lies under `ro_root`, compared by whole
/// components; both paths must already be canonical.
pub(crate) fn overlaps_ro_root(path: &Path, ro_root: &Path) -> bool {
    path.starts_with(ro_root) || ro_root.starts_with(path)
}

pub(crate) struct CommandRootViolation<'a> {
    pub(crate) root: &'a Path,
    mount: Option<&'a Path>,
}

impl CommandRootViolation<'_> {
    pub(crate) fn reason(&self, tool: &str) -> String {
        let root = self.root.display();
        match self.mount {
            Some(mount) => format!(
                "`{tool}` sandbox `rw` path `{}` overlaps the read-only root `{root}`",
                mount.display(),
            ),
            None => {
                format!("`{tool}` needs a `sandbox` to keep the read-only root `{root}` read-only")
            },
        }
    }
}

/// Match each writable mount against the resolved roots. Missing mounts describe an unconfined command.
pub(crate) fn command_root_violations<'a>(
    roots: &'a [(&'a Path, PathBuf)],
    mounts: Option<&'a [(&'a Path, PathBuf)]>,
) -> impl Iterator<Item = CommandRootViolation<'a>> {
    let unconfined = roots
        .first()
        .filter(|_| mounts.is_none())
        .map(|(root, _)| CommandRootViolation { root, mount: None });
    unconfined
        .into_iter()
        .chain(mounts.unwrap_or_default().iter().filter_map(|(mount, at)| {
            let (root, _) = roots.iter().find(|(_, root)| overlaps_ro_root(at, root))?;
            Some(CommandRootViolation {
                root,
                mount: Some(mount),
            })
        }))
}
