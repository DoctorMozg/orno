//! Blocking-filesystem helpers shared by the file tools.

#[cfg(not(unix))]
mod fallback;
#[cfg(unix)]
mod unix;

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use tokio::sync::oneshot;

use super::ToolInvocation;
use super::path_guard::{Access, check_writable, denied, ensure_regular_file, resolve_in_roots};
use crate::error::ToolError;
use crate::events::ToolDenialCode;

#[cfg(not(unix))]
use fallback::Target;
#[cfg(unix)]
use unix::Target;

/// Largest file `Read` returns in full and `Edit` loads at all, so a runaway
/// call cannot pull an unbounded file into memory or the next prompt.
pub(super) const MAX_FILE_BYTES: u64 = 10 * 1024 * 1024;

/// Open `path` for reading without following a symlink in its final
/// component, closing the swap window between the jail check and the open.
pub(super) fn open_nofollow(name: &str, path: &Path) -> Result<File, ToolError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK)
                    .bits()
                    .cast_signed(),
            )
            .open(path)
            .map_err(|e| file_error(name, path, e))
    }
    #[cfg(not(unix))]
    {
        std::fs::File::open(path).map_err(|e| file_error(name, path, e))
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
pub(crate) async fn run_blocking<T, F>(name: &'static str, f: F) -> Result<T, ToolError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ToolError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ToolError::Invocation {
            name: name.to_string(),
            source: Box::new(io::Error::other(format!("blocking task failed: {e}"))),
        })?
}

pub(super) fn path_denial(path: &Path, error: &io::Error) -> Option<ToolError> {
    #[cfg(unix)]
    let refused_link = error.raw_os_error().is_some_and(is_symlink_refusal);
    #[cfg(windows)]
    let refused_link = error.raw_os_error() == Some(1921);
    #[cfg(not(any(unix, windows)))]
    let refused_link = false;

    if refused_link
        || matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
        ) && path.symlink_metadata().is_ok_and(|meta| meta.is_symlink())
    {
        Some(denied(
            ToolDenialCode::Symlink,
            format!("refusing to follow a symlink at `{}`", path.display()),
        ))
    } else if error.kind() == io::ErrorKind::NotADirectory {
        Some(denied(
            ToolDenialCode::InvalidPath,
            format!("a component of `{}` is not a directory", path.display()),
        ))
    } else {
        None
    }
}

fn file_error(name: &str, path: &Path, error: io::Error) -> ToolError {
    path_denial(path, &error)
        .unwrap_or_else(|| ToolError::from_io(name, &path.display().to_string(), error))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mutation {
    Write,
    Edit,
}

impl Mutation {
    fn name(self) -> &'static str {
        match self {
            Self::Write => "Write",
            Self::Edit => "Edit",
        }
    }
}

/// Keep the borrowed privacy policy on the async side while the worker holds the checked target.
pub(super) async fn mutate_file(
    inv: &ToolInvocation<'_>,
    requested: String,
    mutation: Mutation,
    identity: CommitIdentity,
    transform: impl FnOnce(Option<File>, &Path) -> Result<Vec<u8>, ToolError> + Send + 'static,
) -> Result<PathBuf, ToolError> {
    let roots = inv.roots.to_vec();
    let name = mutation.name();
    let (publish, candidate) = oneshot::channel::<PathBuf>();
    let (approve, permission) = oneshot::channel();
    let worker = run_blocking(name, move || {
        let path = resolve_in_roots(&roots, &requested, Access::Read)?;
        let root = check_writable(&roots, &path)?;
        ensure_regular_file(&path, Access::Write, true)?;
        let target = Target::prepare(&root, &path, mutation)?;

        if publish.send(path.clone()).is_err() || permission.blocking_recv().is_err() {
            return Err(identity_denial());
        }
        if check_writable(&roots, &path)? != root {
            return Err(identity_denial());
        }
        target.commit(identity, transform, |ancestor| {
            let current_root = check_writable(&roots, &path)?;
            // Creating parents can activate a narrower grant below the existing ancestor.
            if current_root == root
                || (mutation == Mutation::Write
                    && current_root.as_path() != ancestor
                    && current_root.starts_with(ancestor))
            {
                Ok(())
            } else {
                Err(identity_denial())
            }
        })?;
        Ok(path)
    });
    let privacy = inv.privacy();
    let check_identity = async {
        if let Ok(candidate) = candidate.await {
            privacy.check_identity(&candidate.to_string_lossy())?;
            let _ = approve.send(());
        }
        Ok(())
    };
    tokio::try_join!(worker, check_identity)
        .map(|(path, ())| path)
        .map_err(|e| privacy.protect_jail_diagnostic(e))
}

#[derive(Clone, Copy)]
pub(super) enum CommitIdentity {
    Observed,
    #[cfg(all(test, unix))]
    Mismatch,
}

fn identity_denial() -> ToolError {
    denied(
        ToolDenialCode::InvalidPath,
        "file or parent identity changed before mutation".into(),
    )
}
