//! Pipeline entry-script acquisition, digesting, and declared-export metadata.

use std::path::{Path, PathBuf};

use crate::error::ScriptError;

use super::jail::PipelineDir;
#[cfg(not(unix))]
use super::jail::read_bounded_regular_file;
#[cfg(unix)]
use super::jail::read_bounded_regular_file_with_stat;

/// Names a pipeline file declares through `export const env` / `secrets`.
#[derive(Debug, Clone, Default)]
pub struct Declared {
    pub env: Vec<String>,
    pub secrets: Vec<String>,
    /// Whether the module exports a `run` function; `plan` alone loads.
    pub exports_run: bool,
}

/// A pre-read pipeline entry script bound to its raw-byte BLAKE3 digest and
/// root-anchored directory jail.
pub struct ScriptEntry {
    pub(super) jail: PipelineDir,
    pub(super) main: PathBuf,
    pub(super) file: PathBuf,
    pub(super) source: String,
    pub(super) blake3: String,
}

impl std::fmt::Debug for ScriptEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptEntry")
            .field("file", &self.file)
            .field("main", &self.main)
            .field("blake3", &self.blake3)
            .field("source_len", &self.source.len())
            .finish_non_exhaustive()
    }
}

impl ScriptEntry {
    /// Read and pin an entry as in [`Self::read`] using Tokio's blocking pool.
    #[tracing::instrument(target = "orno_core::script", skip_all)]
    pub async fn read_async(file: &Path) -> Result<Self, ScriptError> {
        let file = file.to_path_buf();
        tokio::task::spawn_blocking(move || Self::read(&file))
            .await
            .map_err(|e| ScriptError::Engine(format!("entry read task failed: {e}")))?
    }

    /// Read a `.js` or `.mjs` entry script once as a bounded regular file,
    /// hash its exact raw bytes with BLAKE3, and pin its directory jail.
    pub fn read(file: &Path) -> Result<Self, ScriptError> {
        #[cfg(unix)]
        {
            Self::read_with_pre_root_open_hook(file, || {})
        }
        #[cfg(not(unix))]
        {
            ensure_script_extension(file)?;
            let io_err = |source| ScriptError::Io {
                path: file.display().to_string(),
                source,
            };
            let bytes = read_bounded_regular_file(file).map_err(io_err)?;
            let blake3 = blake3::hash(&bytes).to_hex().to_string();
            let source = String::from_utf8(bytes).map_err(|e| {
                io_err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid UTF-8: {e}"),
                ))
            })?;
            let (jail, main) = PipelineDir::from_verified_entry(file)?;
            Ok(Self {
                jail,
                main,
                file: file.to_path_buf(),
                source,
                blake3,
            })
        }
    }

    /// Read and anchor an entry script, running `after_parent_inspect` after
    /// capturing the expected parent directory identity and `before_root_open`
    /// immediately before opening the jail root directory descriptor.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn read_with_acquisition_hooks(
        file: &Path,
        after_parent_inspect: impl FnOnce(),
        before_root_open: impl FnOnce(),
    ) -> Result<Self, ScriptError> {
        ensure_script_extension(file)?;
        let io_err = |source| ScriptError::Io {
            path: file.display().to_string(),
            source,
        };
        let (jail, main, bytes) = PipelineDir::acquire_entry_with_hooks(
            file,
            after_parent_inspect,
            read_bounded_regular_file_with_stat,
            before_root_open,
        )?;
        let blake3 = blake3::hash(&bytes).to_hex().to_string();
        let source = String::from_utf8(bytes).map_err(|e| {
            io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid UTF-8: {e}"),
            ))
        })?;
        Ok(Self {
            jail,
            main,
            file: file.to_path_buf(),
            source,
            blake3,
        })
    }

    /// Read and anchor an entry script, running `before_root_open` immediately
    /// before opening the jail root directory descriptor.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn read_with_pre_root_open_hook(
        file: &Path,
        before_root_open: impl FnOnce(),
    ) -> Result<Self, ScriptError> {
        Self::read_with_acquisition_hooks(file, || {}, before_root_open)
    }

    /// Lowercase hex BLAKE3 digest of the exact raw bytes read from disk.
    #[must_use]
    pub fn blake3(&self) -> &str {
        &self.blake3
    }
}

fn ensure_script_extension(file: &Path) -> Result<(), ScriptError> {
    let is_script = file
        .extension()
        .is_some_and(|ext| ext == "js" || ext == "mjs");
    if !is_script {
        return Err(ScriptError::NotAScript {
            path: file.display().to_string(),
        });
    }
    Ok(())
}
