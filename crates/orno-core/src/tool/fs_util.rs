//! Blocking-filesystem helpers shared by the file tools.

use std::io::Write as _;
use std::path::Path;

use crate::error::ToolError;

/// Largest file `Read` returns in full and `Edit` loads at all, so a runaway
/// call cannot pull an unbounded file into memory or the next prompt.
pub(super) const MAX_FILE_BYTES: u64 = 10 * 1024 * 1024;

/// Open `path` for reading without following a symlink in its final
/// component, closing the swap window between the jail check and the open.
pub(super) fn open_nofollow(name: &str, path: &Path) -> Result<std::fs::File, ToolError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed())
            .open(path)
            .map_err(|e| {
                if e.raw_os_error().is_some_and(is_symlink_refusal) {
                    tracing::warn!(tool.name = name, file.path = %path.display(), "refused symlink at open");
                    ToolError::Denied {
                        code: crate::events::ToolDenialCode::Symlink,
                        reason: format!("refusing to follow a symlink at `{}`", path.display()),
                    }
                } else {
                    ToolError::from_io(name, &path.display().to_string(), e)
                }
            })
    }
    #[cfg(not(unix))]
    {
        std::fs::File::open(path)
            .map_err(|e| ToolError::from_io(name, &path.display().to_string(), e))
    }
}

/// The errno `open` returns when `O_NOFOLLOW` meets a symlink: `ELOOP` per
/// POSIX, `EMLINK` on `freebsd` and `dragonfly`, `EFTYPE` on `netbsd`.
#[cfg(unix)]
fn is_symlink_refusal(raw: i32) -> bool {
    use rustix::io::Errno;
    #[cfg(any(target_os = "freebsd", target_os = "dragonfly"))]
    let platform = Errno::MLINK;
    #[cfg(target_os = "netbsd")]
    let platform = Errno::FTYPE;
    #[cfg(not(any(target_os = "freebsd", target_os = "dragonfly", target_os = "netbsd")))]
    let platform = Errno::LOOP;
    raw == Errno::LOOP.raw_os_error() || raw == platform.raw_os_error()
}

/// Run blocking filesystem work on the blocking pool so a slow disk or
/// pipe cannot stall a runtime worker.
pub(super) async fn run_blocking<T, F>(name: &'static str, f: F) -> Result<T, ToolError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ToolError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ToolError::Invocation {
            name: name.to_string(),
            source: Box::new(std::io::Error::other(format!("blocking task failed: {e}"))),
        })?
}

/// Stage `content` in a sibling temp file and rename it onto `target`, so
/// readers never see a half-written file. Creates missing parent
/// directories and keeps the permissions of an existing target.
pub(super) fn atomic_write(name: &str, target: &Path, content: &[u8]) -> Result<(), ToolError> {
    let invocation = |e: std::io::Error| ToolError::Invocation {
        name: name.to_string(),
        source: Box::new(e),
    };

    let parent = target.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(parent) = parent {
        std::fs::create_dir_all(parent).map_err(invocation)?;
    }
    let mut temp = tempfile::NamedTempFile::new_in(parent.unwrap_or_else(|| Path::new(".")))
        .map_err(invocation)?;
    temp.as_file_mut().write_all(content).map_err(invocation)?;
    // NamedTempFile is created 0600; without this an edit would silently
    // strip the executable bit from a 0755 script.
    if let Ok(meta) = std::fs::metadata(target) {
        temp.as_file()
            .set_permissions(meta.permissions())
            .map_err(invocation)?;
    }
    temp.as_file().sync_all().map_err(invocation)?;
    temp.persist(target).map_err(|e| invocation(e.error))?;
    Ok(())
}
