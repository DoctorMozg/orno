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
        read_bounded_regular_from_file(&file)
    }
}

#[cfg(unix)]
pub(crate) fn read_bounded_regular_file_with_stat(
    path: &Path,
) -> io::Result<(Vec<u8>, Stat, std::fs::File)> {
    let fd = rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let stat = rustix::fs::fstat(&fd).map_err(io::Error::from)?;
    let file = std::fs::File::from(fd);
    let bytes = read_bounded_regular_from_file(&file)?;
    Ok((bytes, stat, file))
}

fn read_bounded_regular_from_file(file: &std::fs::File) -> io::Result<Vec<u8>> {
    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    if meta.len() > MAX_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "file is {} bytes, over the {MAX_FILE_BYTES}-byte limit",
                meta.len()
            ),
        ));
    }
    let cap = usize::try_from(meta.len()).unwrap_or(0);
    let mut buf = Vec::with_capacity(cap);
    let mut limited = file.take(MAX_FILE_BYTES + 1);
    limited.read_to_end(&mut buf)?;
    if buf.len() as u64 > MAX_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("file exceeds the {MAX_FILE_BYTES}-byte limit"),
        ));
    }
    Ok(buf)
}

fn read_bounded_utf8_from_file(file: &std::fs::File, display: &str) -> Result<String, String> {
    let bytes = read_bounded_regular_from_file(file).map_err(|e| {
        if e.kind() == io::ErrorKind::InvalidInput {
            format!("`{display}` is not a regular file")
        } else if e.kind() == io::ErrorKind::InvalidData {
            format!("`{display}` exceeds the {MAX_FILE_BYTES}-byte limit")
        } else {
            format!("cannot read `{display}`: {e}")
        }
    })?;
    String::from_utf8(bytes).map_err(|e| format!("cannot read `{display}`: invalid UTF-8: {e}"))
}

#[cfg(unix)]
enum Step {
    Parent,
    Normal(OsString),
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

    fn enqueue_relative(&mut self, path: &Path) -> Result<(), String> {
        for comp in path.components() {
            match comp {
                Component::CurDir => {},
                Component::ParentDir => self.remaining.push_back(Step::Parent),
                Component::Normal(name) => {
                    self.remaining.push_back(Step::Normal(name.to_os_string()));
                },
                Component::RootDir | Component::Prefix(_) => {
                    return Err(format!(
                        "`{}` resolves outside the pipeline directory",
                        self.display
                    ));
                },
            }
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

    fn follow_symlink(&mut self, target_cstr: CString) -> Result<(), String> {
        self.hops += 1;
        if self.hops > MAX_SYMLINK_HOPS {
            return Err(format!(
                "cannot resolve `{}`: too many levels of symbolic links",
                self.display
            ));
        }
        let target = PathBuf::from(OsString::from_vec(target_cstr.into_bytes()));
        let rel_target = if target.is_absolute() {
            let stripped = target.strip_prefix(&self.jail.root).map_err(|_| {
                format!("`{}` resolves outside the pipeline directory", self.display)
            })?;
            self.dir_stack.clear();
            stripped
        } else {
            target.as_path()
        };
        let mut steps = Vec::new();
        for comp in rel_target.components() {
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

    fn open_regular(mut self, rel_path: &Path) -> Result<std::fs::File, String> {
        self.enqueue_relative(rel_path)?;
        while let Some(step) = self.remaining.pop_front() {
            match step {
                Step::Parent => self.pop_parent()?,
                Step::Normal(name) if !self.remaining.is_empty() => self.step_into_dir(name)?,
                Step::Normal(name) => match rustix::fs::openat(
                    self.current_dir(),
                    &name,
                    OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                ) {
                    Ok(fd) => {
                        let file = std::fs::File::from(fd);
                        let meta = file
                            .metadata()
                            .map_err(|e| format!("cannot read `{}`: {e}", self.display))?;
                        if !meta.file_type().is_file() {
                            return Err(format!("`{}` is not a regular file", self.display));
                        }
                        return Ok(file);
                    },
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
    #[cfg(any(test, not(unix)))]
    pub(crate) fn of_file(file: &Path) -> Result<(Self, PathBuf), ScriptError> {
        #[cfg(unix)]
        {
            let io_err = |source| ScriptError::Io {
                path: file.display().to_string(),
                source,
            };
            let fd = rustix::fs::open(
                file,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(io::Error::from)
            .map_err(io_err)?;
            let entry_stat = rustix::fs::fstat(&fd)
                .map_err(io::Error::from)
                .map_err(io_err)?;
            if FileType::from_raw_mode(entry_stat.st_mode) != FileType::RegularFile {
                return Err(io_err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "not a regular file",
                )));
            }
            let pinned = Self::pin_for_entry_with_hook(file, &entry_stat, || {})?;
            drop(fd);
            Ok(pinned)
        }
        #[cfg(not(unix))]
        {
            let io_err = |source| ScriptError::Io {
                path: file.display().to_string(),
                source,
            };
            let opened = std::fs::File::open(file).map_err(io_err)?;
            if !opened.metadata().map_err(io_err)?.file_type().is_file() {
                return Err(io_err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "not a regular file",
                )));
            }
            let canonical = file.canonicalize().map_err(io_err)?;
            let root = canonical
                .parent()
                .ok_or_else(|| {
                    ScriptError::Engine(format!(
                        "`{}` has no parent directory",
                        canonical.display()
                    ))
                })?
                .to_path_buf();
            Ok((Self { root }, canonical))
        }
    }

    /// Pin and verify the jail root directory descriptor against the expected
    /// parent `(dev, ino)` and opened entry `(dev, ino)`.
    #[cfg(unix)]
    pub(crate) fn pin_for_entry_with_hook(
        file: &Path,
        expected_entry_stat: &Stat,
        before_root_open: impl FnOnce(),
    ) -> Result<(Self, PathBuf), ScriptError> {
        let io_err = |source| ScriptError::Io {
            path: file.display().to_string(),
            source,
        };
        let entry_basename = file.file_name().ok_or_else(|| {
            io_err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "script path has no file name",
            ))
        })?;
        let raw_parent = match file.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };

        let (root, expected_root) = inspect_expected_root(raw_parent).map_err(io_err)?;
        before_root_open();
        let root_fd =
            open_verified_root(&root, entry_basename, &expected_root, expected_entry_stat)
                .map_err(io_err)?;
        let main = root.join(entry_basename);
        Ok((
            Self {
                root,
                root_fd: Arc::new(root_fd),
            },
            main,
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
            let Ok(rel) = canonical.strip_prefix(&self.root) else {
                return Err(format!("`{display}` is outside the pipeline directory"));
            };
            let file = Traversal::new(self, &display).open_regular(rel)?;
            read_bounded_utf8_from_file(&file, &display)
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
            let file = Traversal::new(self, rel).open_regular(Path::new(rel))?;
            read_bounded_utf8_from_file(&file, rel)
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
