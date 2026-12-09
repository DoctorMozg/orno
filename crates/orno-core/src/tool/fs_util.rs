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

/// Whether `atomic_write` may replace a file already at the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Overwrite {
    Allow,
    Refuse,
}

/// What `atomic_write` did to the target path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WriteOutcome {
    Created,
    Overwrote,
}

/// Stage `content` in a sibling temp file and move it onto `target`, so
/// readers never see a half-written file. Creates missing parent
/// directories. An existing target keeps its permissions; a new file gets
/// the umask-derived default. With `Overwrite::Refuse` the move fails
/// instead of replacing, atomically, so a concurrent creator is not clobbered.
pub(super) fn atomic_write(
    name: &str,
    target: &Path,
    content: &[u8],
    overwrite: Overwrite,
) -> Result<WriteOutcome, ToolError> {
    let invocation = |e: std::io::Error| ToolError::Invocation {
        name: name.to_string(),
        source: Box::new(e),
    };

    let parent = target.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(parent) = parent {
        std::fs::create_dir_all(parent).map_err(invocation)?;
    }
    let mut builder = tempfile::Builder::new();
    // The temp file would otherwise be 0600. 0666 is cut down by the umask
    // at creation, which gives a new file the mode `touch` would.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let mut temp = builder
        .tempfile_in(parent.unwrap_or_else(|| Path::new(".")))
        .map_err(invocation)?;
    temp.as_file_mut().write_all(content).map_err(invocation)?;

    let existing = std::fs::metadata(target).ok();
    // Without this an edit would silently strip the executable bit from a
    // 0755 script.
    if let Some(meta) = &existing {
        temp.as_file()
            .set_permissions(meta.permissions())
            .map_err(invocation)?;
    }
    temp.as_file().sync_all().map_err(invocation)?;

    match overwrite {
        Overwrite::Allow => {
            temp.persist(target).map_err(|e| invocation(e.error))?;
        },
        Overwrite::Refuse => {
            temp.persist_noclobber(target).map_err(|e| {
                if e.error.kind() == std::io::ErrorKind::AlreadyExists {
                    ToolError::invalid_input(
                        name,
                        format!("{} already exists and overwrite is false", target.display()),
                    )
                } else {
                    invocation(e.error)
                }
            })?;
        },
    }
    Ok(if existing.is_some() {
        WriteOutcome::Overwrote
    } else {
        WriteOutcome::Created
    })
}
