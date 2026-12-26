//! Pipeline script reference resolution and BLAKE3 digesting for recordings.

use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::TapeError;
use crate::script::read_bounded_regular_file;

/// The pipeline file a recording came from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptRef {
    /// Relative to the recording's directory when the two share a root, so
    /// a recording moved together with its script still replays.
    pub path: String,
    /// Hex BLAKE3 of the file's bytes.
    pub blake3: String,
}

impl ScriptRef {
    /// Identify `script` for a recording that will be written to `recording`.
    ///
    /// Errors: `TapeError::Io` when the script or the recording's directory
    /// cannot be resolved.
    pub fn for_recording(script: &Path, recording: &Path) -> Result<Self, TapeError> {
        Self::for_recording_with_digest(script, recording, digest_of(script)?)
    }

    /// Identify an already loaded entry using the BLAKE3 digest of its evaluated bytes.
    ///
    /// Errors: `TapeError::Io` when either path cannot be resolved.
    pub fn for_recording_with_digest(
        script: &Path,
        recording: &Path,
        entry_blake3: impl Into<String>,
    ) -> Result<Self, TapeError> {
        let io = |path: &Path| {
            let path = path.display().to_string();
            move |source| TapeError::Io { path, source }
        };
        let script_abs = std::fs::canonicalize(script).map_err(io(script))?;
        let dir = recording_dir(recording);
        let dir_abs = std::fs::canonicalize(dir).map_err(io(dir))?;
        let shown = relative_to(&script_abs, &dir_abs).unwrap_or(script_abs);
        Ok(Self {
            path: shown.display().to_string(),
            blake3: entry_blake3.into(),
        })
    }

    /// Where the recorded script is, given the recording's own path.
    #[must_use]
    pub fn resolve(&self, recording: &Path) -> PathBuf {
        recording_dir(recording).join(&self.path)
    }
}

/// Hex BLAKE3 of the file at `path`, as `ScriptRef::blake3` holds it.
///
/// Errors: `TapeError::Io` when the bounded regular-file read fails.
pub fn digest_of(path: &Path) -> Result<String, TapeError> {
    let bytes = read_bounded_regular_file(path).map_err(|source| TapeError::Io {
        path: path.display().to_string(),
        source,
    })?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

fn recording_dir(recording: &Path) -> &Path {
    match recording.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }
}

/// `path` written from `base`, both absolute; `None` across Windows drives.
pub(super) fn relative_to(path: &Path, base: &Path) -> Option<PathBuf> {
    let path: Vec<Component<'_>> = path.components().collect();
    let base: Vec<Component<'_>> = base.components().collect();
    if path.first() != base.first() {
        return None;
    }
    let shared = path.iter().zip(&base).take_while(|(a, b)| a == b).count();
    let mut out: PathBuf = base[shared..]
        .iter()
        .map(|_| Component::ParentDir)
        .collect();
    out.extend(&path[shared..]);
    Some(out)
}
