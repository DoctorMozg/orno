//! The pipeline directory as a filesystem jail for imports and `file()`.

#[cfg(unix)]
mod anchor;
mod bounded;
#[cfg(unix)]
mod traversal;

#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::Arc;

#[cfg(unix)]
use rustix::fs::Stat;

use crate::error::ScriptError;

#[cfg(unix)]
use anchor::{
    extract_parent_and_name, inspect_expected_root, open_verified_root, resolve_entry_link,
    verify_parent_identity,
};
pub use bounded::read_bounded_regular_file;
#[cfg(unix)]
pub(crate) use bounded::read_bounded_regular_file_with_stat;
#[cfg(not(unix))]
use bounded::{BoundedReadError, read_bounded_utf8_from_file};
#[cfg(unix)]
use bounded::{open_regular_with_stat, read_bounded_utf8_from_verified_file};
#[cfg(unix)]
use traversal::{Traversal, path_requires_dir};

#[cfg(unix)]
const MAX_SYMLINK_HOPS: usize = 40;

/// The anchored directory of the pipeline file. On Unix every lookup traverses
/// component by component from the pinned root directory descriptor via
/// `openat`/`O_NOFOLLOW`, closing TOCTOU swap windows on ancestor directories.
#[derive(Debug, Clone)]
pub(crate) struct PipelineDir {
    root: PathBuf,
    #[cfg(unix)]
    root_fd: Arc<OwnedFd>,
}

impl PipelineDir {
    /// The jail of `file` plus the file's own canonical path.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "kept available in non-test builds")
    )]
    pub(crate) fn of_file(file: &Path) -> Result<(Self, PathBuf), ScriptError> {
        #[cfg(unix)]
        {
            let (jail, main, ()) = Self::acquire_entry_with_hooks(
                file,
                || {},
                |path| {
                    let (entry_file, stat, _len) = open_regular_with_stat(path)?;
                    Ok(((), stat, entry_file))
                },
                || {},
            )?;
            Ok((jail, main))
        }
        #[cfg(not(unix))]
        {
            let io_err = |source| ScriptError::Io {
                path: file.display().to_string(),
                source,
            };
            let opened = std::fs::File::open(file).map_err(io_err)?;
            if !opened.metadata().map_err(io_err)?.file_type().is_file() {
                return Err(io_err(BoundedReadError::NotRegularFile.into()));
            }
            Self::from_verified_entry(file)
        }
    }

    /// Establish the jail from an entry path already verified as a regular file.
    #[cfg(not(unix))]
    pub(crate) fn from_verified_entry(file: &Path) -> Result<(Self, PathBuf), ScriptError> {
        let io_err = |source| ScriptError::Io {
            path: file.display().to_string(),
            source,
        };
        let canonical = file.canonicalize().map_err(io_err)?;
        let root = canonical
            .parent()
            .ok_or_else(|| {
                ScriptError::Engine(format!("`{}` has no parent directory", canonical.display()))
            })?
            .to_path_buf();
        Ok((Self { root }, canonical))
    }

    /// Follow a final entry symlink to the real file, whose directory becomes the
    /// jail. Inspect that parent directory first, run `open_entry` while keeping
    /// the opened descriptor alive, re-verify the parent directory identity, and
    /// open and verify the jail root directory descriptor.
    #[cfg(unix)]
    pub(crate) fn acquire_entry_with_hooks<T>(
        file: &Path,
        after_parent_inspect: impl FnOnce(),
        open_entry: impl FnOnce(&Path) -> io::Result<(T, Stat, std::fs::File)>,
        before_root_open: impl FnOnce(),
    ) -> Result<(Self, PathBuf, T), ScriptError> {
        let io_err = |source| ScriptError::Io {
            path: file.display().to_string(),
            source,
        };
        let real = resolve_entry_link(file).map_err(io_err)?;
        let (raw_parent, entry_basename) = extract_parent_and_name(&real).map_err(io_err)?;
        let (root, expected_root) = inspect_expected_root(raw_parent).map_err(io_err)?;
        after_parent_inspect();
        let (entry_data, entry_stat, entry_file) = open_entry(&real).map_err(io_err)?;
        verify_parent_identity(raw_parent, &expected_root).map_err(io_err)?;
        before_root_open();
        let root_fd = open_verified_root(&root, entry_basename, &expected_root, &entry_stat)
            .map_err(io_err)?;
        drop(entry_file);
        let main = root.join(entry_basename);
        Ok((
            Self {
                root,
                root_fd: Arc::new(root_fd),
            },
            main,
            entry_data,
        ))
    }

    /// Resolve `rel` against `from_dir` to an existing canonical path inside
    /// the jail.
    pub(crate) fn resolve(&self, from_dir: &Path, rel: &str) -> Result<PathBuf, String> {
        if Path::new(rel).is_absolute() {
            return Err(format!("`{rel}` must be a relative path"));
        }
        #[cfg(unix)]
        {
            Traversal::new(self, rel).resolve(from_dir, Path::new(rel))
        }
        #[cfg(not(unix))]
        {
            let canonical = from_dir
                .join(rel)
                .canonicalize()
                .map_err(|e| format!("cannot resolve `{rel}`: {e}"))?;
            if !canonical.starts_with(&self.root) {
                return Err(format!("`{rel}` resolves outside the pipeline directory"));
            }
            Ok(canonical)
        }
    }

    /// Source of a module the resolver already approved. The containment
    /// check is repeated because this is the call that reads the file.
    pub(crate) fn read_module(&self, canonical: &Path) -> Result<String, String> {
        #[cfg(unix)]
        {
            let display = canonical.display().to_string();
            let require_dir = path_requires_dir(canonical);
            let Ok(rel) = canonical.strip_prefix(&self.root) else {
                return Err(format!("`{display}` is outside the pipeline directory"));
            };
            let (file, len) = Traversal::new(self, &display)
                .open_resolved_regular_no_symlinks(rel, require_dir)?;
            read_bounded_utf8_from_verified_file(&file, len, &display)
        }
        #[cfg(not(unix))]
        {
            let display = canonical.display().to_string();
            if !canonical.starts_with(&self.root) {
                return Err(format!("`{display}` is outside the pipeline directory"));
            }
            let file = std::fs::File::open(canonical)
                .map_err(|e| format!("cannot read `{display}`: {e}"))?;
            read_bounded_utf8_from_file(&file, &display)
        }
    }

    /// UTF-8 contents of the file `rel` names, relative to the jail root.
    pub(crate) fn read_text(&self, rel: &str) -> Result<String, String> {
        if Path::new(rel).is_absolute() {
            return Err(format!("`{rel}` must be a relative path"));
        }
        #[cfg(unix)]
        {
            let (file, len) = Traversal::new(self, rel).open_regular(Path::new(rel))?;
            read_bounded_utf8_from_verified_file(&file, len, rel)
        }
        #[cfg(not(unix))]
        {
            let path = self.resolve(&self.root, rel)?;
            let file =
                std::fs::File::open(&path).map_err(|e| format!("cannot read `{rel}`: {e}"))?;
            read_bounded_utf8_from_file(&file, rel)
        }
    }
}

#[cfg(test)]
mod tests;
