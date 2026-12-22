//! The pipeline directory as a filesystem jail for imports and `file()`.

#[cfg(unix)]
use std::collections::VecDeque;
#[cfg(unix)]
use std::ffi::{CString, OsStr, OsString};
use std::io::{self, Read};
#[cfg(unix)]
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStringExt;
#[cfg(unix)]
use std::path::Component;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::Arc;

#[cfg(unix)]
use rustix::fs::{AtFlags, FileType, Mode, OFlags, Stat};
#[cfg(unix)]
use rustix::io::Errno;

use crate::error::ScriptError;

/// Maximum bytes read from an entry script, imported module, or `file()` call,
/// so a script cannot exhaust the 64 MiB VM heap.
pub(crate) const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;

#[cfg(unix)]
const MAX_SYMLINK_HOPS: usize = 40;

enum BoundedReadError {
    NotRegularFile,
    TooLarge(u64),
    #[cfg(unix)]
    NegativeSize,
    Io(io::Error),
}

impl From<io::Error> for BoundedReadError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<BoundedReadError> for io::Error {
    fn from(err: BoundedReadError) -> Self {
        match err {
            BoundedReadError::NotRegularFile => {
                Self::new(io::ErrorKind::InvalidInput, "not a regular file")
            },
            BoundedReadError::TooLarge(len) => Self::new(
                io::ErrorKind::InvalidData,
                format!("file is {len} bytes, over the {MAX_FILE_BYTES}-byte limit"),
            ),
            #[cfg(unix)]
            BoundedReadError::NegativeSize => {
                Self::new(io::ErrorKind::InvalidInput, "negative file size")
            },
            BoundedReadError::Io(err) => err,
        }
    }
}

impl BoundedReadError {
    fn into_pipeline_err(self, display: &str) -> String {
        match self {
            Self::NotRegularFile => format!("`{display}` is not a regular file"),
            Self::TooLarge(_) => format!("`{display}` exceeds the {MAX_FILE_BYTES}-byte limit"),
            #[cfg(unix)]
            Self::NegativeSize => format!("cannot read `{display}`: negative file size"),
            Self::Io(err) => format!("cannot read `{display}`: {err}"),
        }
    }
}

/// Read up to 4 MiB from a regular file without following a final symlink on
/// Unix or blocking on a writerless Unix FIFO.
pub fn read_bounded_regular_file(path: &Path) -> io::Result<Vec<u8>> {
    #[cfg(unix)]
    {
        let (bytes, _stat, _file) = read_bounded_regular_file_with_stat(path)?;
        Ok(bytes)
    }
    #[cfg(not(unix))]
    {
        let file = std::fs::File::open(path)?;
        read_bounded_regular_from_file(&file).map_err(io::Error::from)
    }
}

#[cfg(unix)]
fn clear_nonblock(fd: &OwnedFd) -> rustix::io::Result<()> {
    let flags = rustix::fs::fcntl_getfl(fd)?;
    if flags.contains(OFlags::NONBLOCK) {
        rustix::fs::fcntl_setfl(fd, flags.difference(OFlags::NONBLOCK))?;
    }
    Ok(())
}

#[cfg(unix)]
fn verified_regular_fd(fd: OwnedFd) -> Result<(std::fs::File, Stat, u64), BoundedReadError> {
    let stat = rustix::fs::fstat(&fd).map_err(io::Error::from)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Err(BoundedReadError::NotRegularFile);
    }
    clear_nonblock(&fd).map_err(io::Error::from)?;
    let len = u64::try_from(stat.st_size).map_err(|_| BoundedReadError::NegativeSize)?;
    Ok((std::fs::File::from(fd), stat, len))
}

#[cfg(unix)]
fn open_regular_with_stat(path: &Path) -> Result<(std::fs::File, Stat, u64), BoundedReadError> {
    let fd = rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    verified_regular_fd(fd)
}

#[cfg(unix)]
pub(crate) fn read_bounded_regular_file_with_stat(
    path: &Path,
) -> io::Result<(Vec<u8>, Stat, std::fs::File)> {
    let (file, stat, len) = open_regular_with_stat(path)?;
    let bytes = read_bounded_regular_from_verified_file(&file, len)?;
    Ok((bytes, stat, file))
}

#[cfg(not(unix))]
fn read_bounded_regular_from_file(file: &std::fs::File) -> Result<Vec<u8>, BoundedReadError> {
    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Err(BoundedReadError::NotRegularFile);
    }
    read_bounded_regular_from_verified_file(file, meta.len())
}

fn read_bounded_regular_from_verified_file(
    file: &std::fs::File,
    len: u64,
) -> Result<Vec<u8>, BoundedReadError> {
    if len > MAX_FILE_BYTES {
        return Err(BoundedReadError::TooLarge(len));
    }
    let cap = usize::try_from(len).unwrap_or(0);
    let mut buf = Vec::with_capacity(cap);
    let mut limited = file.take(MAX_FILE_BYTES + 1);
    limited.read_to_end(&mut buf)?;
    if buf.len() as u64 > MAX_FILE_BYTES {
        return Err(BoundedReadError::TooLarge(buf.len() as u64));
    }
    Ok(buf)
}

#[cfg(not(unix))]
fn read_bounded_utf8_from_file(file: &std::fs::File, display: &str) -> Result<String, String> {
    let bytes = read_bounded_regular_from_file(file).map_err(|e| e.into_pipeline_err(display))?;
    String::from_utf8(bytes).map_err(|e| format!("cannot read `{display}`: invalid UTF-8: {e}"))
}

#[cfg(unix)]
fn read_bounded_utf8_from_verified_file(
    file: &std::fs::File,
    len: u64,
    display: &str,
) -> Result<String, String> {
    let bytes = read_bounded_regular_from_verified_file(file, len)
        .map_err(|e| e.into_pipeline_err(display))?;
    String::from_utf8(bytes).map_err(|e| format!("cannot read `{display}`: invalid UTF-8: {e}"))
}

#[cfg(unix)]
enum Step {
    CurDir,
    Parent,
    Normal(OsString),
}

#[cfg(unix)]
fn path_requires_dir(path: &Path) -> bool {
    let bytes = path.as_os_str().as_encoded_bytes();
    bytes == b"." || bytes.ends_with(b"/") || bytes.ends_with(b"/.")
}

#[cfg(unix)]
fn extract_parent_and_name(file: &Path) -> io::Result<(&Path, &OsStr)> {
    let entry_basename = file.file_name().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "script path has no file name")
    })?;
    let raw_parent = match file.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    Ok((raw_parent, entry_basename))
}

/// Follow a final-component entry symlink chain to the real file's path. The
/// result is only a hint: the caller still opens it with `O_NOFOLLOW` and pins it.
#[cfg(unix)]
fn resolve_entry_link(file: &Path) -> io::Result<PathBuf> {
    let mut path = file.to_path_buf();
    let mut hops = 0;
    while FileType::from_raw_mode(rustix::fs::lstat(&path)?.st_mode) == FileType::Symlink {
        hops += 1;
        if hops > MAX_SYMLINK_HOPS {
            return Err(Errno::LOOP.into());
        }
        let target = PathBuf::from(OsString::from_vec(
            rustix::fs::readlink(&path, Vec::new())?.into_bytes(),
        ));
        // Not normalized lexically: the kernel must walk `..` from the link's real directory.
        path = match path.parent() {
            Some(link_dir) if target.is_relative() => link_dir.join(target),
            _ => target,
        };
    }
    if hops > 0 {
        tracing::debug!(
            script.entry = %file.display(),
            script.resolved = %path.display(),
            symlink.hops = hops,
            "followed symlinked pipeline entry"
        );
    }
    Ok(path)
}

#[cfg(unix)]
fn verify_parent_identity(raw_parent: &Path, expected_root: &Stat) -> io::Result<()> {
    let parent_st = rustix::fs::stat(raw_parent).map_err(io::Error::from)?;
    if FileType::from_raw_mode(parent_st.st_mode) != FileType::Directory
        || (parent_st.st_dev, parent_st.st_ino) != (expected_root.st_dev, expected_root.st_ino)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "pipeline directory identity changed before anchoring",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn verified_regular_file(fd: OwnedFd, display: &str) -> Result<(std::fs::File, u64), String> {
    let (file, _stat, len) = verified_regular_fd(fd).map_err(|e| e.into_pipeline_err(display))?;
    Ok((file, len))
}

#[cfg(unix)]
fn inspect_expected_root(raw_parent: &Path) -> io::Result<(PathBuf, Stat)> {
    let parent_st = rustix::fs::stat(raw_parent).map_err(io::Error::from)?;
    if FileType::from_raw_mode(parent_st.st_mode) != FileType::Directory {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "script parent is not a directory",
        ));
    }
    let root = raw_parent.canonicalize()?;
    let root_lstat = rustix::fs::lstat(&root).map_err(io::Error::from)?;
    if FileType::from_raw_mode(root_lstat.st_mode) != FileType::Directory {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "canonical pipeline directory is not a directory",
        ));
    }
    if (parent_st.st_dev, parent_st.st_ino) != (root_lstat.st_dev, root_lstat.st_ino) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "pipeline directory identity changed before anchoring",
        ));
    }
    Ok((root, root_lstat))
}

#[cfg(unix)]
fn open_verified_root(
    root: &Path,
    entry_basename: &OsStr,
    expected_root: &Stat,
    expected_entry: &Stat,
) -> io::Result<OwnedFd> {
    let root_fd = rustix::fs::open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;

    let opened_root_st = rustix::fs::fstat(&root_fd).map_err(io::Error::from)?;
    if FileType::from_raw_mode(opened_root_st.st_mode) != FileType::Directory
        || (opened_root_st.st_dev, opened_root_st.st_ino)
            != (expected_root.st_dev, expected_root.st_ino)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "pipeline directory identity changed while anchoring",
        ));
    }

    let entry_st = rustix::fs::statat(&root_fd, entry_basename, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(io::Error::from)?;
    if FileType::from_raw_mode(entry_st.st_mode) != FileType::RegularFile
        || (entry_st.st_dev, entry_st.st_ino) != (expected_entry.st_dev, expected_entry.st_ino)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "script entry identity changed while anchoring",
        ));
    }

    Ok(root_fd)
}

#[cfg(unix)]
fn is_nofollow_symlink_errno(err: Errno) -> bool {
    if err == Errno::LOOP {
        return true;
    }
    #[cfg(any(target_os = "freebsd", target_os = "dragonfly"))]
    if err == Errno::MLINK {
        return true;
    }
    #[cfg(target_os = "netbsd")]
    if err == Errno::FTYPE {
        return true;
    }
    false
}

#[cfg(unix)]
struct Traversal<'a> {
    jail: &'a PipelineDir,
    display: &'a str,
    dir_stack: Vec<(OsString, OwnedFd)>,
    remaining: VecDeque<Step>,
    hops: usize,
}

#[cfg(unix)]
impl<'a> Traversal<'a> {
    fn new(jail: &'a PipelineDir, display: &'a str) -> Self {
        Self {
            jail,
            display,
            dir_stack: Vec::new(),
            remaining: VecDeque::new(),
            hops: 0,
        }
    }

    fn current_dir(&self) -> BorrowedFd<'_> {
        self.dir_stack
            .last()
            .map_or_else(|| self.jail.root_fd.as_fd(), |(_, fd)| fd.as_fd())
    }

    fn current_path(&self, leaf: Option<&OsStr>) -> PathBuf {
        let mut resolved = self.jail.root.clone();
        for (comp, _) in &self.dir_stack {
            resolved.push(comp);
        }
        if let Some(name) = leaf {
            resolved.push(name);
        }
        resolved
    }

    fn parse_relative_steps(&self, path: &Path, require_dir: bool) -> Result<Vec<Step>, String> {
        let mut steps = Vec::new();
        for comp in path.components() {
            match comp {
                Component::CurDir => {},
                Component::ParentDir => steps.push(Step::Parent),
                Component::Normal(name) => steps.push(Step::Normal(name.to_os_string())),
                Component::RootDir | Component::Prefix(_) => {
                    return Err(format!(
                        "`{}` resolves outside the pipeline directory",
                        self.display
                    ));
                },
            }
        }
        if require_dir || path_requires_dir(path) {
            steps.push(Step::CurDir);
        }
        Ok(steps)
    }

    fn enqueue_relative(&mut self, path: &Path) -> Result<(), String> {
        for step in self.parse_relative_steps(path, false)? {
            self.remaining.push_back(step);
        }
        Ok(())
    }

    fn pop_parent(&mut self) -> Result<(), String> {
        if self.dir_stack.pop().is_none() {
            return Err(format!(
                "`{}` resolves outside the pipeline directory",
                self.display
            ));
        }
        Ok(())
    }

    fn strip_absolute_jail_prefix<'p>(&self, target: &'p Path) -> Result<&'p Path, String> {
        target
            .strip_prefix(&self.jail.root)
            .map_err(|_| format!("`{}` resolves outside the pipeline directory", self.display))
    }

    fn follow_symlink(&mut self, target_cstr: CString) -> Result<(), String> {
        self.hops += 1;
        if self.hops > MAX_SYMLINK_HOPS {
            return Err(format!(
                "cannot resolve `{}`: too many levels of symbolic links",
                self.display
            ));
        }
        let target = PathBuf::from(OsString::from_vec(target_cstr.into_bytes()));
        let force_dir = path_requires_dir(&target);
        let rel_target = if target.is_absolute() {
            let stripped = self.strip_absolute_jail_prefix(&target)?;
            self.dir_stack.clear();
            stripped
        } else {
            target.as_path()
        };
        let steps = self.parse_relative_steps(rel_target, force_dir)?;
        for step in steps.into_iter().rev() {
            self.remaining.push_front(step);
        }
        Ok(())
    }

    fn step_into_dir(&mut self, name: OsString) -> Result<(), String> {
        let opened = rustix::fs::openat(
            self.current_dir(),
            &name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        );
        match opened {
            Ok(fd) => {
                self.dir_stack.push((name, fd));
                Ok(())
            },
            Err(err) if is_nofollow_symlink_errno(err) || err == Errno::NOTDIR => {
                if let Ok(target) = rustix::fs::readlinkat(self.current_dir(), &name, Vec::new()) {
                    self.follow_symlink(target)
                } else {
                    Err(format!(
                        "cannot resolve `{}`: {}",
                        self.display,
                        io::Error::from(err)
                    ))
                }
            },
            Err(err) => Err(format!(
                "cannot resolve `{}`: {}",
                self.display,
                io::Error::from(err)
            )),
        }
    }

    fn enter_base(&mut self, from_dir: &Path) -> Result<(), String> {
        let Ok(base_rel) = from_dir.strip_prefix(&self.jail.root) else {
            return Err(format!(
                "`{}` resolves outside the pipeline directory",
                self.display
            ));
        };
        self.enqueue_relative(base_rel)?;
        while let Some(step) = self.remaining.pop_front() {
            match step {
                Step::CurDir => {},
                Step::Parent => self.pop_parent()?,
                Step::Normal(name) => self.step_into_dir(name)?,
            }
        }
        Ok(())
    }

    fn resolve(mut self, from_dir: &Path, rel: &Path) -> Result<PathBuf, String> {
        self.enter_base(from_dir)?;
        self.enqueue_relative(rel)?;
        while let Some(step) = self.remaining.pop_front() {
            match step {
                Step::CurDir => {},
                Step::Parent => self.pop_parent()?,
                Step::Normal(name) if !self.remaining.is_empty() => self.step_into_dir(name)?,
                Step::Normal(name) => {
                    let st =
                        rustix::fs::statat(self.current_dir(), &name, AtFlags::SYMLINK_NOFOLLOW)
                            .map_err(|e| {
                                format!("cannot resolve `{}`: {}", self.display, io::Error::from(e))
                            })?;
                    if FileType::from_raw_mode(st.st_mode) == FileType::Symlink {
                        let target = rustix::fs::readlinkat(self.current_dir(), &name, Vec::new())
                            .map_err(|e| {
                                format!("cannot resolve `{}`: {}", self.display, io::Error::from(e))
                            })?;
                        self.follow_symlink(target)?;
                    } else {
                        return Ok(self.current_path(Some(&name)));
                    }
                },
            }
        }
        Ok(self.current_path(None))
    }

    /// Open an already-resolved module path under the root descriptor without
    /// following symlinks on any directory or leaf component.
    fn open_resolved_regular_no_symlinks(
        self,
        rel_path: &Path,
        require_dir: bool,
    ) -> Result<(std::fs::File, u64), String> {
        let steps = self.parse_relative_steps(rel_path, require_dir)?;
        let mut names = Vec::with_capacity(steps.len());
        for step in steps {
            match step {
                Step::CurDir => {
                    return Err(format!("`{}` is not a regular file", self.display));
                },
                Step::Parent => {
                    return Err(format!(
                        "`{}` resolves outside the pipeline directory",
                        self.display
                    ));
                },
                Step::Normal(name) => names.push(name),
            }
        }
        let Some(leaf) = names.pop() else {
            return Err(format!("`{}` is not a regular file", self.display));
        };
        let mut parent: Option<OwnedFd> = None;
        for name in names {
            let dir = parent
                .as_ref()
                .map_or_else(|| self.jail.root_fd.as_fd(), OwnedFd::as_fd);
            let fd = rustix::fs::openat(
                dir,
                &name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|err| format!("cannot read `{}`: {}", self.display, io::Error::from(err)))?;
            parent = Some(fd);
        }
        let dir = parent
            .as_ref()
            .map_or_else(|| self.jail.root_fd.as_fd(), OwnedFd::as_fd);
        let fd = rustix::fs::openat(
            dir,
            &leaf,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|err| format!("cannot read `{}`: {}", self.display, io::Error::from(err)))?;
        verified_regular_file(fd, self.display)
    }

    fn open_regular(mut self, rel_path: &Path) -> Result<(std::fs::File, u64), String> {
        self.enqueue_relative(rel_path)?;
        while let Some(step) = self.remaining.pop_front() {
            match step {
                Step::CurDir => {},
                Step::Parent => self.pop_parent()?,
                Step::Normal(name) if !self.remaining.is_empty() => self.step_into_dir(name)?,
                Step::Normal(name) => match rustix::fs::openat(
                    self.current_dir(),
                    &name,
                    OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                ) {
                    Ok(fd) => return verified_regular_file(fd, self.display),
                    Err(err) if is_nofollow_symlink_errno(err) => {
                        let target = rustix::fs::readlinkat(self.current_dir(), &name, Vec::new())
                            .map_err(|e| {
                                format!("cannot resolve `{}`: {}", self.display, io::Error::from(e))
                            })?;
                        self.follow_symlink(target)?;
                    },
                    Err(err) => {
                        return Err(format!(
                            "cannot read `{}`: {}",
                            self.display,
                            io::Error::from(err)
                        ));
                    },
                },
            }
        }
        Err(format!("`{}` is not a regular file", self.display))
    }
}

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
