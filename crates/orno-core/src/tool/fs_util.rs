//! Blocking-filesystem helpers shared by the file tools.

use std::fs::File;
use std::io;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use tokio::sync::oneshot;

use super::path_guard::{Access, check_writable, denied, ensure_regular_file, resolve_in_roots};
use super::{ToolInvocation, protect_jail_diagnostic};
use crate::error::ToolError;
use crate::events::ToolDenialCode;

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
pub(super) async fn run_blocking<T, F>(name: &'static str, f: F) -> Result<T, ToolError>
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
    let check_identity = async {
        if let Ok(candidate) = candidate.await {
            inv.check_effect_identity(&candidate.to_string_lossy())?;
            let _ = approve.send(());
        }
        Ok(())
    };
    tokio::try_join!(worker, check_identity)
        .map(|(path, ())| path)
        .map_err(|e| protect_jail_diagnostic(inv, e))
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

#[cfg(unix)]
use unix::Target;

#[cfg(unix)]
mod unix {
    use std::ffi::OsStr;
    use std::path::Component;

    use rustix::fs::{self, AtFlags, FileType, Mode, OFlags, Stat};
    use rustix::io::Errno;
    use std::os::fd::OwnedFd;

    use super::*;

    pub(super) struct Target<'a> {
        path: &'a Path,
        ancestor: &'a Path,
        anchor: OwnedFd,
        leaf: Option<Stat>,
        mutation: Mutation,
    }

    impl<'a> Target<'a> {
        pub(super) fn prepare(
            root: &Path,
            path: &'a Path,
            mutation: Mutation,
        ) -> Result<Self, ToolError> {
            let parent = path.parent().ok_or_else(identity_denial)?;
            let relative = parent.strip_prefix(root).map_err(|_| identity_denial())?;
            let mut anchor =
                open_absolute_dir(root).map_err(|e| file_error(mutation.name(), root, e))?;
            let mut ancestor = parent;
            let depth = relative.components().count();
            for (index, component) in relative.components().enumerate() {
                let name = component.as_os_str();
                match open_dir(&anchor, name) {
                    Ok(fd) => anchor = fd,
                    Err(Errno::NOENT) if mutation == Mutation::Write => {
                        ancestor = parent
                            .ancestors()
                            .nth(depth - index)
                            .expect("parent contains the root");
                        break;
                    },
                    Err(e) => return Err(file_error(mutation.name(), parent, e.into())),
                }
            }
            let leaf = if ancestor == parent {
                let name = path.file_name().ok_or_else(identity_denial)?;
                stat_leaf(&anchor, name).map_err(|e| file_error(mutation.name(), path, e.into()))?
            } else {
                None
            };
            if let Some(stat) = leaf {
                require_regular(path, &stat)?;
            }
            Ok(Self {
                path,
                ancestor,
                anchor,
                leaf,
                mutation,
            })
        }

        pub(super) fn commit(
            self,
            identity: CommitIdentity,
            transform: impl FnOnce(Option<File>, &Path) -> Result<Vec<u8>, ToolError>,
            check_grant: impl FnOnce(&Path) -> Result<(), ToolError>,
        ) -> Result<(), ToolError> {
            let parent = self.path.parent().ok_or_else(identity_denial)?;
            let name = self.path.file_name().ok_or_else(identity_denial)?;
            let io = |e| file_error(self.mutation.name(), self.path, e);
            verify_dir(self.mutation, self.ancestor, &self.anchor)?;
            let relative = parent
                .strip_prefix(self.ancestor)
                .map_err(|_| identity_denial())?;
            let mut dir = self.anchor;
            for part in relative.components() {
                let part = part.as_os_str();
                match fs::mkdirat(&dir, part, Mode::RWXU | Mode::RWXG | Mode::RWXO) {
                    Ok(()) | Err(Errno::EXIST) => {},
                    Err(e) => return Err(io(e.into())),
                }
                dir = open_dir(&dir, part).map_err(|e| io(e.into()))?;
            }
            verify_dir(self.mutation, parent, &dir)?;

            let input = if self.mutation == Mutation::Edit {
                let fd = fs::openat(
                    &dir,
                    name,
                    OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(|e| io(e.into()))?;
                let stat = fs::fstat(&fd).map_err(|e| io(e.into()))?;
                require_regular(self.path, &stat)?;
                verify_leaf(self.leaf, Some(stat), CommitIdentity::Observed)?;
                Some(File::from(fd))
            } else {
                None
            };
            let content = transform(input, self.path)?;
            let mut staged = Staged::new(&dir).map_err(|e| io(e.into()))?;
            staged.file.write_all(&content).map_err(io)?;
            if let Some(stat) = self.leaf {
                fs::fchmod(&staged.file, Mode::from_raw_mode(stat.st_mode))
                    .map_err(|e| io(e.into()))?;
            }
            staged.file.sync_all().map_err(io)?;

            check_grant(self.ancestor)?;
            verify_dir(self.mutation, parent, &dir)?;
            let current = stat_leaf(&dir, name).map_err(|e| io(e.into()))?;
            if let Some(stat) = current {
                require_regular(self.path, &stat)?;
            }
            verify_leaf(self.leaf, current, identity)?;
            staged.persist(name).map_err(|e| io(e.into()))
        }
    }

    fn open_dir(fd: &OwnedFd, name: &OsStr) -> rustix::io::Result<OwnedFd> {
        match fs::openat(fd, name, dir_flags(), Mode::empty()) {
            Err(Errno::NOTDIR)
                if fs::statat(fd, name, AtFlags::SYMLINK_NOFOLLOW).is_ok_and(|stat| {
                    FileType::from_raw_mode(stat.st_mode) == FileType::Symlink
                }) =>
            {
                Err(Errno::LOOP)
            },
            result => result,
        }
    }

    fn dir_flags() -> OFlags {
        #[cfg(target_os = "linux")]
        let access = OFlags::PATH;
        #[cfg(not(target_os = "linux"))]
        let access = OFlags::RDONLY;
        access | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
    }

    fn open_absolute_dir(path: &Path) -> io::Result<OwnedFd> {
        let mut parts = path.components();
        if parts.next() != Some(Component::RootDir) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an absolute Unix path",
            ));
        }
        let mut dir = fs::open("/", dir_flags(), Mode::empty())?;
        for part in parts {
            let Component::Normal(name) = part else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected a canonical Unix path",
                ));
            };
            dir = open_dir(&dir, name)?;
        }
        Ok(dir)
    }

    fn stat_leaf(dir: &OwnedFd, name: &OsStr) -> rustix::io::Result<Option<Stat>> {
        match fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => Ok(Some(stat)),
            Err(Errno::NOENT) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn verify_dir(mutation: Mutation, path: &Path, dir: &OwnedFd) -> Result<(), ToolError> {
        verify_dir_with(mutation, path, || {
            let reopened = open_absolute_dir(path)?;
            let expected = fs::fstat(dir)?;
            let current = fs::fstat(reopened)?;
            Ok((expected.st_dev, expected.st_ino) == (current.st_dev, current.st_ino))
        })
    }

    fn verify_dir_with(
        mutation: Mutation,
        path: &Path,
        matches_identity: impl FnOnce() -> io::Result<bool>,
    ) -> Result<(), ToolError> {
        if matches_identity().map_err(|e| file_error(mutation.name(), path, e))? {
            Ok(())
        } else {
            Err(identity_denial())
        }
    }

    fn verify_leaf(
        expected: Option<Stat>,
        current: Option<Stat>,
        identity: CommitIdentity,
    ) -> Result<(), ToolError> {
        let key = |stat: Stat| (stat.st_dev, stat.st_ino);
        let expected = match identity {
            CommitIdentity::Observed => expected.map(key),
            #[cfg(all(test, unix))]
            CommitIdentity::Mismatch => {
                Some(current.map_or((0, 0), |stat| (stat.st_dev, stat.st_ino ^ 1)))
            },
        };
        if expected == current.map(key) {
            Ok(())
        } else {
            Err(identity_denial())
        }
    }

    fn require_regular(path: &Path, stat: &Stat) -> Result<(), ToolError> {
        let kind = FileType::from_raw_mode(stat.st_mode);
        if kind == FileType::RegularFile {
            return Ok(());
        }
        let code = if kind == FileType::Symlink {
            ToolDenialCode::Symlink
        } else {
            ToolDenialCode::InvalidPath
        };
        Err(denied(
            code,
            format!("path `{}` is not a regular file", path.display()),
        ))
    }

    struct Staged<'a> {
        dir: &'a OwnedFd,
        name: String,
        file: File,
        remove: bool,
    }

    impl<'a> Staged<'a> {
        fn new(dir: &'a OwnedFd) -> rustix::io::Result<Self> {
            let name = format!(".orno-{}", ulid::Ulid::generate());
            let fd = fs::openat(
                dir,
                name.as_str(),
                OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?;
            Ok(Self {
                dir,
                name,
                file: File::from(fd),
                remove: true,
            })
        }

        fn owns_name(&self) -> rustix::io::Result<bool> {
            let opened = fs::fstat(&self.file)?;
            let named = stat_leaf(self.dir, self.name.as_ref())?;
            Ok(named
                .is_some_and(|stat| (stat.st_dev, stat.st_ino) == (opened.st_dev, opened.st_ino)))
        }

        fn persist(mut self, target: &OsStr) -> rustix::io::Result<()> {
            if !self.owns_name()? {
                return Err(Errno::STALE);
            }
            fs::renameat(self.dir, self.name.as_str(), self.dir, target)?;
            self.remove = false;
            Ok(())
        }
    }

    impl Drop for Staged<'_> {
        fn drop(&mut self) {
            if !self.remove {
                return;
            }
            let result = self.owns_name().and_then(|owned| {
                if owned {
                    fs::unlinkat(self.dir, self.name.as_str(), AtFlags::empty())
                } else {
                    Ok(())
                }
            });
            if let Err(e) = result
                && e != Errno::NOENT
            {
                tracing::warn!(error = %e, "could not remove staged file");
            }
        }
    }

    // U12 directory revalidation tests begin.
    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::error::RecoverableKind;

        #[test]
        fn directory_revalidation_retains_timeout_context() {
            let path = Path::new("/fixture/ordinary-directory");
            let err = verify_dir_with(Mutation::Write, path, || {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "directory check timed out",
                ))
            })
            .unwrap_err();

            match err {
                ToolError::Recoverable {
                    name,
                    kind: RecoverableKind::Timeout,
                    message,
                } => {
                    assert_eq!(name, "Write");
                    assert!(
                        message.contains("/fixture/ordinary-directory"),
                        "got {message:?}"
                    );
                    assert!(
                        message.contains("directory check timed out"),
                        "got {message:?}"
                    );
                },
                other => panic!("expected a recoverable timeout, got {other:?}"),
            }
        }

        #[rstest::rstest]
        #[case::plain(false, false)]
        #[case::credentials(false, true)]
        #[case::pii(true, false)]
        #[test]
        fn directory_revalidation_preserves_io_kind_with_safe_diagnostic(
            #[case] pii: bool,
            #[case] credentials: bool,
        ) {
            const PRIVATE_LABEL: &str = "synthetic-directory-label";
            let path = Path::new("/fixture").join(PRIVATE_LABEL);
            let config: crate::middleware::MiddlewareConfig =
                serde_json::from_value(serde_json::json!({
                    "pii": {"recognizers": [{
                        "id": "directory_fixture",
                        "kind": "regex",
                        "pattern": PRIVATE_LABEL,
                        "action": "redact"
                    }]}
                }))
                .unwrap();
            let middleware = config.resolve(None);
            let redactor = crate::events::Redactor::new(&std::collections::BTreeMap::from([(
                "SYNTHETIC_LABEL".to_owned(),
                PRIVATE_LABEL.to_owned(),
            )]));
            let inv = ToolInvocation {
                middleware: pii.then_some(&middleware),
                redactor: credentials.then_some(&redactor),
                ..ToolInvocation::for_test("call-1")
            };

            let err = verify_dir_with(Mutation::Edit, &path, || {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "directory check refused by the filesystem at {}",
                        path.display()
                    ),
                ))
            })
            .unwrap_err();
            let err = protect_jail_diagnostic(&inv, err);

            match err {
                ToolError::Invocation { name, source } => {
                    assert_eq!(name, "Edit");
                    assert_eq!(
                        source.downcast_ref::<io::Error>().unwrap().kind(),
                        io::ErrorKind::PermissionDenied
                    );
                    let diagnostic = crate::execution::render_error_chain(source.as_ref());
                    assert_eq!(diagnostic.contains(PRIVATE_LABEL), !pii && !credentials);
                },
                other => panic!("expected an I/O invocation failure, got {other:?}"),
            }
        }

        #[test]
        fn directory_revalidation_refuses_mismatch_and_accepts_matching_identity() {
            let path = Path::new("/fixture/ordinary-directory");
            let err = verify_dir_with(Mutation::Write, path, || Ok(false)).unwrap_err();
            assert!(matches!(
                err,
                ToolError::Denied {
                    code: ToolDenialCode::InvalidPath,
                    ..
                }
            ));
            verify_dir_with(Mutation::Write, path, || Ok(true)).unwrap();
        }
    }
    // U12 directory revalidation tests end.
}

#[cfg(not(unix))]
struct Target<'a> {
    path: &'a Path,
    parent: &'a Path,
    ancestor: &'a Path,
    mutation: Mutation,
}

#[cfg(not(unix))]
impl<'a> Target<'a> {
    fn prepare(root: &Path, path: &'a Path, mutation: Mutation) -> Result<Self, ToolError> {
        let parent = path.parent().ok_or_else(identity_denial)?;
        let mut ancestor = parent;
        if mutation == Mutation::Write {
            while let Err(e) = ancestor.symlink_metadata() {
                if e.kind() != io::ErrorKind::NotFound {
                    return Err(file_error(mutation.name(), ancestor, e));
                }
                ancestor = ancestor.parent().ok_or_else(identity_denial)?;
            }
        }
        if !ancestor.starts_with(root) {
            return Err(identity_denial());
        }
        verify_canonical_directory(mutation, ancestor)?;
        Ok(Self {
            path,
            parent,
            ancestor,
            mutation,
        })
    }

    fn commit(
        self,
        _identity: CommitIdentity,
        transform: impl FnOnce(Option<File>, &Path) -> Result<Vec<u8>, ToolError>,
        check_grant: impl FnOnce(&Path) -> Result<(), ToolError>,
    ) -> Result<(), ToolError> {
        let path = self.path;
        let parent = self.parent;
        let io = |e| file_error(self.mutation.name(), path, e);
        if self.mutation == Mutation::Write {
            verify_canonical_directory(self.mutation, self.ancestor)?;
            std::fs::create_dir_all(parent).map_err(io)?;
        }
        verify_canonical_directory(self.mutation, parent)?;
        ensure_regular_file(path, Access::Write, true)?;
        let input = if self.mutation == Mutation::Edit {
            Some(File::open(path).map_err(io)?)
        } else {
            None
        };
        let content = transform(input, path)?;
        let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(io)?;
        temp.as_file_mut().write_all(&content).map_err(io)?;
        match path.symlink_metadata() {
            Ok(meta) if meta.is_file() => temp
                .as_file()
                .set_permissions(meta.permissions())
                .map_err(io)?,
            Ok(_) => return Err(identity_denial()),
            Err(e) if e.kind() == io::ErrorKind::NotFound && self.mutation == Mutation::Write => {},
            Err(e) => return Err(io(e)),
        }
        temp.as_file().sync_all().map_err(io)?;
        check_grant(self.ancestor)?;
        verify_canonical_directory(self.mutation, parent)?;
        ensure_regular_file(path, Access::Write, true)?;
        temp.persist(path).map_err(|e| io(e.error))?;
        Ok(())
    }
}

#[cfg(not(unix))]
fn verify_canonical_directory(mutation: Mutation, path: &Path) -> Result<(), ToolError> {
    let actual = path
        .canonicalize()
        .map_err(|e| file_error(mutation.name(), path, e))?;
    if actual == path {
        Ok(())
    } else {
        Err(identity_denial())
    }
}
