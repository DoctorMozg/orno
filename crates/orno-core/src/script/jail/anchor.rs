//! Unix entry-symlink resolution and TOCTOU-checked jail root anchoring.

use std::ffi::{OsStr, OsString};
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};

use rustix::fs::{AtFlags, FileType, Mode, OFlags, Stat};
use rustix::io::Errno;

use super::MAX_SYMLINK_HOPS;

pub(super) fn extract_parent_and_name(file: &Path) -> io::Result<(&Path, &OsStr)> {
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
pub(super) fn resolve_entry_link(file: &Path) -> io::Result<PathBuf> {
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
        tracing::event!(
            target: "orno_core::script::jail",
            tracing::Level::DEBUG,
            script.entry = %file.display(),
            script.resolved = %path.display(),
            symlink.hops = hops,
            "followed symlinked pipeline entry"
        );
    }
    Ok(path)
}

pub(super) fn verify_parent_identity(raw_parent: &Path, expected_root: &Stat) -> io::Result<()> {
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

pub(super) fn inspect_expected_root(raw_parent: &Path) -> io::Result<(PathBuf, Stat)> {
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

pub(super) fn open_verified_root(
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
