//! Bounded regular-file reads for pipeline scripts and modules.

use std::io::{self, Read};
#[cfg(unix)]
use std::os::fd::OwnedFd;
use std::path::Path;

#[cfg(unix)]
use rustix::fs::{FileType, Mode, OFlags, Stat};

/// Maximum bytes read from an entry script, imported module, or `file()` call,
/// so a script cannot exhaust the 64 MiB VM heap.
pub(super) const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;

pub(super) enum BoundedReadError {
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
pub(super) fn verified_regular_file(
    fd: OwnedFd,
    display: &str,
) -> Result<(std::fs::File, u64), String> {
    let (file, _stat, len) = verified_regular_fd(fd).map_err(|e| e.into_pipeline_err(display))?;
    Ok((file, len))
}

#[cfg(unix)]
pub(super) fn open_regular_with_stat(
    path: &Path,
) -> Result<(std::fs::File, Stat, u64), BoundedReadError> {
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
pub(super) fn read_bounded_utf8_from_file(
    file: &std::fs::File,
    display: &str,
) -> Result<String, String> {
    let bytes = read_bounded_regular_from_file(file).map_err(|e| e.into_pipeline_err(display))?;
    String::from_utf8(bytes).map_err(|e| format!("cannot read `{display}`: invalid UTF-8: {e}"))
}

#[cfg(unix)]
pub(super) fn read_bounded_utf8_from_verified_file(
    file: &std::fs::File,
    len: u64,
    display: &str,
) -> Result<String, String> {
    let bytes = read_bounded_regular_from_verified_file(file, len)
        .map_err(|e| e.into_pipeline_err(display))?;
    String::from_utf8(bytes).map_err(|e| format!("cannot read `{display}`: invalid UTF-8: {e}"))
}
