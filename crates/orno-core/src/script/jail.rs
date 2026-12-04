//! The pipeline directory as a filesystem jail for imports and `file()`.

use std::path::{Path, PathBuf};

use crate::error::ScriptError;

/// `file()` refuses anything larger, so a script cannot pull a huge file
/// into the 64 MiB heap.
const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// The canonical directory of the pipeline file. Every path is canonicalized
/// before the containment check, so a symlink that leaves the directory
/// is refused.
#[derive(Debug, Clone)]
pub(crate) struct PipelineDir {
    root: PathBuf,
}

impl PipelineDir {
    /// The jail of `file` plus the file's own canonical path.
    pub(crate) fn of_file(file: &Path) -> Result<(Self, PathBuf), ScriptError> {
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

    /// Resolve `rel` against `from_dir` to an existing canonical path inside
    /// the jail.
    pub(crate) fn resolve(&self, from_dir: &Path, rel: &str) -> Result<PathBuf, String> {
        if Path::new(rel).is_absolute() {
            return Err(format!("`{rel}` must be a relative path"));
        }
        let canonical = from_dir
            .join(rel)
            .canonicalize()
            .map_err(|e| format!("cannot resolve `{rel}`: {e}"))?;
        if !canonical.starts_with(&self.root) {
            return Err(format!("`{rel}` resolves outside the pipeline directory"));
        }
        Ok(canonical)
    }

    /// Source of a module the resolver already approved. The containment
    /// check is repeated because this is the call that reads the file.
    pub(crate) fn read_module(&self, canonical: &Path) -> Result<String, String> {
        if !canonical.starts_with(&self.root) {
            return Err(format!(
                "`{}` is outside the pipeline directory",
                canonical.display()
            ));
        }
        std::fs::read_to_string(canonical)
            .map_err(|e| format!("cannot read `{}`: {e}", canonical.display()))
    }

    /// UTF-8 contents of the file `rel` names, relative to the jail root.
    pub(crate) fn read_text(&self, rel: &str) -> Result<String, String> {
        let path = self.resolve(&self.root, rel)?;
        let meta = path
            .metadata()
            .map_err(|e| format!("cannot read `{rel}`: {e}"))?;
        if !meta.is_file() {
            return Err(format!("`{rel}` is not a regular file"));
        }
        if meta.len() > MAX_FILE_BYTES {
            return Err(format!(
                "`{rel}` is {} bytes, over the {MAX_FILE_BYTES}-byte limit",
                meta.len()
            ));
        }
        std::fs::read_to_string(&path).map_err(|e| format!("cannot read `{rel}`: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn jail() -> (tempfile::TempDir, PipelineDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("p.js"), "").expect("write");
        let (jail, _) = PipelineDir::of_file(&dir.path().join("p.js")).expect("jail");
        (dir, jail)
    }

    #[test]
    fn file_inside_the_directory_is_read() {
        let (dir, jail) = jail();
        std::fs::create_dir(dir.path().join("sub")).expect("mkdir");
        std::fs::write(dir.path().join("sub/a.txt"), "hello").expect("write");
        assert_eq!(jail.read_text("sub/a.txt").expect("read"), "hello");
        assert_eq!(jail.read_text("./sub/../sub/a.txt").expect("read"), "hello");
    }

    #[test]
    fn parent_escape_and_absolute_paths_are_refused() {
        let (_dir, jail) = jail();
        let escape = jail.read_text("../../etc/passwd").expect_err("escape");
        assert!(
            escape.contains("outside") || escape.contains("cannot resolve"),
            "{escape}"
        );
        let absolute = jail.read_text("/etc/passwd").expect_err("absolute");
        assert!(absolute.contains("relative"), "{absolute}");
    }

    #[cfg(unix)]
    #[test]
    fn symlink_out_of_the_directory_is_refused() {
        let (dir, jail) = jail();
        let outside = tempfile::tempdir().expect("outside dir");
        std::fs::write(outside.path().join("secret.txt"), "s").expect("write");
        std::os::unix::fs::symlink(outside.path().join("secret.txt"), dir.path().join("link"))
            .expect("symlink");
        let err = jail.read_text("link").expect_err("symlink escape");
        assert!(err.contains("outside"), "{err}");
    }

    #[test]
    fn directory_and_oversize_file_are_refused() {
        let (dir, jail) = jail();
        std::fs::create_dir(dir.path().join("d")).expect("mkdir");
        assert!(
            jail.read_text("d")
                .expect_err("dir")
                .contains("regular file")
        );
        let big = std::fs::File::create(dir.path().join("big")).expect("create");
        big.set_len(MAX_FILE_BYTES + 1).expect("set_len");
        assert!(jail.read_text("big").expect_err("big").contains("limit"));
    }
}
