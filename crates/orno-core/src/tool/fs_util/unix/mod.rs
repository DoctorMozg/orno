//! Descriptor-anchored atomic file mutation on Unix (`openat`/`renameat`/`fstat`).

use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Write as _};
use std::os::fd::OwnedFd;
use std::path::{Component, Path};

use rustix::fs::{self, AtFlags, FileType, Mode, OFlags, Stat};
use rustix::io::Errno;

use crate::error::ToolError;
use crate::events::ToolDenialCode;

use super::super::path_guard::denied;
use super::{CommitIdentity, Mutation, file_error, identity_denial};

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
            if fs::statat(fd, name, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::Symlink) =>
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
        let name = crate::util::ids::temp_file_name();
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
        Ok(named.is_some_and(|stat| (stat.st_dev, stat.st_ino) == (opened.st_dev, opened.st_ino)))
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

#[cfg(test)]
mod tests;
