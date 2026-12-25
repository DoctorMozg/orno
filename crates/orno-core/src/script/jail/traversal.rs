//! Unix descriptor-anchored component traversal inside [`PipelineDir`].

use std::collections::VecDeque;
use std::ffi::{CString, OsStr, OsString};
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStringExt;
use std::path::{Component, Path, PathBuf};

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

use super::bounded::verified_regular_file;
use super::{MAX_SYMLINK_HOPS, PipelineDir};

enum Step {
    CurDir,
    Parent,
    Normal(OsString),
}

pub(super) fn path_requires_dir(path: &Path) -> bool {
    let bytes = path.as_os_str().as_encoded_bytes();
    bytes == b"." || bytes.ends_with(b"/") || bytes.ends_with(b"/.")
}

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

pub(super) struct Traversal<'a> {
    jail: &'a PipelineDir,
    display: &'a str,
    dir_stack: Vec<(OsString, OwnedFd)>,
    remaining: VecDeque<Step>,
    hops: usize,
}

impl<'a> Traversal<'a> {
    pub(super) fn new(jail: &'a PipelineDir, display: &'a str) -> Self {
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

    pub(super) fn resolve(mut self, from_dir: &Path, rel: &Path) -> Result<PathBuf, String> {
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
    pub(super) fn open_resolved_regular_no_symlinks(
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

    pub(super) fn open_regular(mut self, rel_path: &Path) -> Result<(std::fs::File, u64), String> {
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
