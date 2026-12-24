//! NDJSON tape I/O for run recordings.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::Serialize;
use serde::de::DeserializeOwned;

type IoHook = Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>;

/// Checkpoints reached while loading a replay tape in scheduler tests.
#[cfg(all(test, unix, feature = "script"))]
pub(crate) enum ReplayLoadCheckpoint {
    CrashTail(u64),
    Scheduled(usize),
}

#[cfg(all(test, unix, feature = "script"))]
pub(crate) type ReplayLoadProbe = Arc<dyn Fn(ReplayLoadCheckpoint) + Send + Sync>;

#[cfg(all(test, unix, feature = "script"))]
tokio::task_local! {
    pub(crate) static REPLAY_LOAD_PROBE: ReplayLoadProbe;
}

/// Fault and timing injection for tape I/O tests across crate boundaries.
#[doc(hidden)]
#[derive(Default)]
pub struct TapeIoHooks {
    pub before_open: Option<IoHook>,
    pub before_append: Option<IoHook>,
    pub before_sync: Option<IoHook>,
}

/// Tape output created exclusively with mode 0600 on Unix.
pub struct TapeFile {
    path: PathBuf,
    writer: Mutex<Writer>,
    hooks: TapeIoHooks,
}

struct Writer {
    file: File,
    failed: Option<std::io::Error>,
}

impl Writer {
    fn write(
        &mut self,
        operation: impl FnOnce(&mut File) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        if self.failed.is_none() {
            self.failed = operation(&mut self.file).err();
        }
        match &self.failed {
            Some(error) => Err(copy_io_error(error)),
            None => Ok(()),
        }
    }
}

impl std::fmt::Debug for TapeFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TapeFile")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl TapeFile {
    /// Create a new tape at `path`, failing if the path already exists.
    #[cfg(test)]
    pub fn create(path: impl Into<PathBuf>) -> std::io::Result<Self> {
        Self::create_with_hooks(path, TapeIoHooks::default())
    }

    /// Create a new tape with injectable I/O checkpoints.
    #[doc(hidden)]
    pub fn create_with_hooks(
        path: impl Into<PathBuf>,
        hooks: TapeIoHooks,
    ) -> std::io::Result<Self> {
        let path = path.into();
        run_hook(hooks.before_open.as_ref())?;
        let mut opts = OpenOptions::new();
        opts.append(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(&path)?;
        Ok(Self {
            path,
            writer: Mutex::new(Writer { file, failed: None }),
            hooks,
        })
    }

    /// Serialize one complete line before writing it to the OS page cache.
    pub fn append<T: Serialize>(&self, entry: &T) -> std::io::Result<()> {
        let mut line = serde_json::to_vec(entry)
            .map_err(|error| std::io::Error::other(format!("tape serialize failed: {error}")))?;
        line.push(b'\n');
        self.with_writer(|file| {
            run_hook(self.hooks.before_append.as_ref())?;
            file.write_all(&line)
        })
    }

    /// Durably synchronize all completed appends or report the first I/O failure.
    pub fn flush(&self) -> std::io::Result<()> {
        self.with_writer(|file| {
            run_hook(self.hooks.before_sync.as_ref())?;
            file.sync_all()
        })
    }

    fn with_writer(
        &self,
        operation: impl FnOnce(&mut File) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        self.writer
            .lock()
            .map_err(|_| std::io::Error::other("tape writer panicked"))?
            .write(operation)
    }
}

pub(crate) fn copy_io_error(error: &std::io::Error) -> std::io::Error {
    match error.raw_os_error() {
        Some(code) => std::io::Error::from_raw_os_error(code),
        None => std::io::Error::new(error.kind(), error.to_string()),
    }
}

fn run_hook(hook: Option<&IoHook>) -> std::io::Result<()> {
    hook.map_or(Ok(()), |hook| hook())
}

fn at_path(path: &Path, error: &std::io::Error) -> std::io::Error {
    std::io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

/// Distinguishes filesystem errors from malformed JSON body lines.
pub(crate) enum TapeReadError {
    Io(std::io::Error),
    CorruptBody {
        line: u64,
        #[cfg_attr(
            all(feature = "script", not(test)),
            expect(dead_code, reason = "read by test read_tape helper")
        )]
        source: serde_json::Error,
    },
}

/// One open NDJSON recording, read line by line so the first line can be
/// checked before the rest is decoded from the same open file.
pub(crate) struct TapeReader {
    path: PathBuf,
    reader: BufReader<File>,
    line_number: u64,
}

impl TapeReader {
    pub(crate) fn open(path: &Path) -> std::io::Result<Self> {
        let file = File::open(path).map_err(|error| at_path(path, &error))?;
        Ok(Self {
            path: path.to_path_buf(),
            reader: BufReader::new(file),
            line_number: 0,
        })
    }

    /// The next non-blank raw line and whether it ended with `\n`.
    pub(crate) fn next_raw(&mut self) -> std::io::Result<Option<(Vec<u8>, bool)>> {
        let mut line = Vec::new();
        loop {
            line.clear();
            let read = self
                .reader
                .read_until(b'\n', &mut line)
                .map_err(|error| at_path(&self.path, &error))?;
            if read == 0 {
                return Ok(None);
            }
            self.line_number += 1;
            if !line.trim_ascii().is_empty() {
                let terminated = line.ends_with(b"\n");
                return Ok(Some((line, terminated)));
            }
        }
    }

    /// Decode the remaining lines; a malformed final line without `\n` is dropped and reported.
    /// Any other malformed line is an error naming the line number.
    pub(crate) fn decode_rest<T: DeserializeOwned>(
        mut self,
    ) -> Result<(Vec<T>, bool), TapeReadError> {
        let mut entries = Vec::new();
        while let Some((line, terminated)) = self.next_raw().map_err(TapeReadError::Io)? {
            match serde_json::from_slice(&line) {
                Ok(entry) => entries.push(entry),
                Err(_) if !terminated => {
                    tracing::warn!(
                        file.path = %self.path.display(),
                        line = self.line_number,
                        "skipping truncated final tape line",
                    );
                    #[cfg(all(test, unix, feature = "script"))]
                    let _ = REPLAY_LOAD_PROBE
                        .try_with(|probe| probe(ReplayLoadCheckpoint::CrashTail(self.line_number)));
                    return Ok((entries, true));
                },
                Err(source) => {
                    return Err(TapeReadError::CorruptBody {
                        line: self.line_number,
                        source,
                    });
                },
            }
        }
        Ok((entries, false))
    }
}

/// Load every NDJSON record of `path`, dropping a torn final line.
#[cfg(test)]
pub(crate) fn read_tape<T: DeserializeOwned>(path: impl AsRef<Path>) -> std::io::Result<Vec<T>> {
    let path = path.as_ref();
    let (entries, _) = TapeReader::open(path)?
        .decode_rest()
        .map_err(|err| match err {
            TapeReadError::Io(source) => source,
            TapeReadError::CorruptBody { line, source } => {
                std::io::Error::other(format!("{}:{line}: {source}", path.display()))
            },
        })?;
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use tempfile::TempDir;

    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Entry {
        key: String,
        value: u32,
    }

    fn entry(key: &str, value: u32) -> Entry {
        Entry {
            key: key.into(),
            value,
        }
    }

    #[test]
    fn round_trip_preserves_order() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let tape = TapeFile::create(&path).unwrap();
        let entries = vec![entry("a", 1), entry("b", 2), entry("c", 3)];
        for e in &entries {
            tape.append(e).unwrap();
        }
        tape.flush().unwrap();

        assert_eq!(read_tape::<Entry>(&path).unwrap(), entries);
    }

    #[test]
    fn create_fails_when_file_exists() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        std::fs::write(&path, b"").unwrap();

        let err = TapeFile::create(&path).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    }

    #[cfg(unix)]
    #[test]
    fn create_sets_mode_0o600() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        TapeFile::create(&path).unwrap().flush().unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "tape file must not be world-readable");
    }

    #[test]
    fn read_skips_blank_lines_and_names_corrupt_line() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let good = serde_json::to_string(&entry("ok", 0)).unwrap();
        std::fs::write(&path, format!("{good}\n\n{good}\nnot-json\n")).unwrap();

        let err = read_tape::<Entry>(&path).unwrap_err().to_string();
        assert!(err.contains(&path.display().to_string()), "{err}");
        assert!(err.contains(":4:"), "{err}");
    }

    #[test]
    fn truncated_final_line_is_skipped() {
        // A crash mid-append leaves an unterminated last line; the
        // entries before it are still a valid tape.
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let good = serde_json::to_string(&entry("ok", 0)).unwrap();
        std::fs::write(&path, format!("{good}\n{{\"key\":\"x")).unwrap();

        assert_eq!(read_tape::<Entry>(&path).unwrap(), vec![entry("ok", 0)]);
    }

    #[test]
    fn append_reaches_disk_before_flush() {
        // Cancellation tombstones are appended from `Drop`, where no
        // later `flush()` is guaranteed to run.
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let tape = TapeFile::create(&path).unwrap();

        tape.append(&entry("a", 1)).unwrap();

        let expected = format!("{}\n", serde_json::to_string(&entry("a", 1)).unwrap());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), expected);
    }

    #[test]
    fn append_surfaces_serialize_failure_without_writing() {
        struct FailSer;
        impl Serialize for FailSer {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("deliberate failure"))
            }
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let tape = TapeFile::create(&path).unwrap();

        let err = tape.append(&FailSer).unwrap_err();
        assert!(err.to_string().contains("tape serialize failed"), "{err}");
        tape.flush().unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
    }

    #[test]
    fn valid_final_record_without_a_newline_is_kept() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let final_entry = entry("last", 7);
        std::fs::write(&path, serde_json::to_vec(&final_entry).unwrap()).unwrap();
        assert_eq!(read_tape::<Entry>(&path).unwrap(), vec![final_entry]);
    }

    #[test]
    fn nonexistent_tape_reports_the_path_and_io_kind() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("missing.ndjson");
        let error = read_tape::<Entry>(&path).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        assert!(error.to_string().contains(&path.display().to_string()));
    }

    #[test]
    fn flush_waits_for_durable_sync_and_latches_the_failure() {
        use std::sync::{Arc, Mutex, mpsc};
        use std::time::Duration;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let (entered, sync_started) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let blocked = Mutex::new(blocked);
        let tape = Arc::new(
            TapeFile::create_with_hooks(
                &path,
                TapeIoHooks {
                    before_sync: Some(Arc::new(move || {
                        entered.send(()).unwrap();
                        blocked
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                        Err(std::io::Error::other("durable sync failed"))
                    })),
                    ..TapeIoHooks::default()
                },
            )
            .unwrap(),
        );
        tape.append(&entry("written", 1)).unwrap();
        let flushing = std::thread::spawn({
            let tape = tape.clone();
            move || tape.flush()
        });

        sync_started.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(
            read_tape::<Entry>(&path).unwrap(),
            vec![entry("written", 1)]
        );
        assert!(
            !flushing.is_finished(),
            "page-cache visibility cannot complete flush"
        );
        release.send(()).unwrap();
        let error = flushing.join().unwrap().unwrap_err();
        assert!(error.to_string().contains("durable sync failed"));
        assert!(tape.append(&entry("unsafe", 2)).is_err());
        drop(tape);
        assert_eq!(
            read_tape::<Entry>(&path).unwrap(),
            vec![entry("written", 1)]
        );
    }

    #[test]
    fn append_io_failure_prevents_later_writes_and_is_reported_by_flush() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tape.ndjson");
        let attempts = Arc::new(AtomicUsize::new(0));
        let tape = TapeFile::create_with_hooks(
            &path,
            TapeIoHooks {
                before_append: Some(Arc::new({
                    let attempts = attempts.clone();
                    move || {
                        if attempts.fetch_add(1, Ordering::SeqCst) == 1 {
                            return Err(std::io::Error::other("append failed"));
                        }
                        Ok(())
                    }
                })),
                before_sync: Some(Arc::new(|| Err(std::io::Error::other("sync failed")))),
                ..TapeIoHooks::default()
            },
        )
        .unwrap();

        tape.append(&entry("written", 1)).unwrap();
        assert!(tape.append(&entry("failed", 2)).is_err());
        assert!(tape.append(&entry("unsafe", 3)).is_err());
        let error = tape.flush().unwrap_err();
        assert!(error.to_string().contains("append failed"));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        drop(tape);
        assert_eq!(
            read_tape::<Entry>(&path).unwrap(),
            vec![entry("written", 1)]
        );
    }
}
