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
